use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, RecordBatchOptions, StringViewArray,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_cast::{cast, cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::dlq::{
    merge_dlq_masks, split_valid_and_dlq, split_valid_and_dlq_with_weights, DlqEntry, DlqErrorCode,
    EgressSplitWithWeights, LazyDlqBuilder,
};
use crate::envelope::{frame_flags, FrameEnvelope};
use crate::error::CoreError;
use crate::null_mask::LogicalNullMask;
pub use crate::view_norm::{assert_view_invariant, normalize_schema_to_views, normalize_to_views};

/// Unified zero-serialization micro-batch carrier flowing across the `DeltaRing` ring.
///
/// Canonical invariants:
/// - `dlq_mask.is_some() <==> (envelope.flags & HAS_DLQ_MASK) != 0 <==> dlq_count() > 0`
/// - `z_weights == None`: `0` bytes overhead on pure `+1` append/batch streams.
#[derive(Clone, Debug)]
pub struct DeltaBatch {
    pub envelope: FrameEnvelope,
    pub payload: RecordBatch,
    pub dlq_mask: Option<BooleanBuffer>,
    pub dlq_entries: Vec<DlqEntry>,
    pub z_weights: Option<ScalarBuffer<i32>>,
}

impl DeltaBatch {
    pub fn try_new(
        envelope: FrameEnvelope,
        payload: RecordBatch,
        dlq_mask: Option<BooleanBuffer>,
        z_weights: Option<ScalarBuffer<i32>>,
    ) -> Result<Self, CoreError> {
        let payload = normalize_to_views(payload)?;
        Self::try_new_preserving_schema(envelope, payload, dlq_mask, z_weights)
    }

    /// Constructs a [`DeltaBatch`] enforcing all envelope/mask/weight invariants without casting
    /// `Utf8`/`Binary` columns into `Utf8View`/`BinaryView` (used on standard-wire sink paths).
    pub fn try_new_preserving_schema(
        mut envelope: FrameEnvelope,
        payload: RecordBatch,
        dlq_mask: Option<BooleanBuffer>,
        z_weights: Option<ScalarBuffer<i32>>,
    ) -> Result<Self, CoreError> {
        let rows = payload.num_rows();
        let row_count = u32::try_from(rows).map_err(|_| CoreError::BatchTooLarge { rows })?;

        if let Some(ref mask) = dlq_mask {
            if mask.len() != rows {
                return Err(CoreError::MaskLengthMismatch { expected: rows, actual: mask.len() });
            }
        }
        if let Some(ref weights) = z_weights {
            if weights.len() != rows {
                return Err(CoreError::MaskLengthMismatch { expected: rows, actual: weights.len() });
            }
        }

        let dlq_mask = dlq_mask.filter(|m| m.count_set_bits() > 0);
        envelope.row_count = row_count;
        envelope.flags &= !(frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS);
        if dlq_mask.is_some() {
            envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        if z_weights.is_some() {
            envelope.flags |= frame_flags::HAS_Z_WEIGHTS;
        }

        Ok(Self {
            envelope,
            payload,
            dlq_mask,
            dlq_entries: Vec::new(),
            z_weights,
        })
    }

    /// Creates a zero-row control frame (`WatermarkHeartbeat`, `SchemaEvolution`, `EpochBarrier`, etc.).
    pub fn new_control(mut envelope: FrameEnvelope, schema: Arc<Schema>) -> Self {
        envelope.row_count = 0;
        envelope.flags &= !(frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS);
        let schema = normalize_schema_to_views(&schema);
        Self {
            envelope,
            payload: RecordBatch::new_empty(schema),
            dlq_mask: None,
            dlq_entries: Vec::new(),
            z_weights: None,
        }
    }

    #[inline]
    pub fn num_rows(&self) -> usize {
        self.payload.num_rows()
    }

    #[inline]
    pub fn dlq_count(&self) -> usize {
        self.dlq_mask.as_ref().map_or(0, |m| m.count_set_bits())
    }

    #[inline]
    pub fn is_row_valid(&self, row: usize) -> bool {
        self.dlq_mask.as_ref().is_none_or(|m| !m.value(row))
    }

    #[inline]
    pub fn z_weight(&self, row: usize) -> i32 {
        self.z_weights.as_ref().map_or(1, |w| w[row])
    }

    #[inline]
    fn column_index(&self, name: &str) -> Result<usize, CoreError> {
        self.payload
            .schema()
            .index_of(name)
            .map_err(|_| CoreError::ColumnNotFound(name.to_string()))
    }

    fn cast_safe_column(src: &ArrayRef, target: &DataType) -> Result<ArrayRef, CoreError> {
        if src.data_type() == target {
            Ok(Arc::clone(src))
        } else {
            let opts = CastOptions { safe: true, ..Default::default() };
            Ok(cast_with_options(src, target, &opts)?)
        }
    }

    fn commit_dlq(&mut self, dlq: LazyDlqBuilder) -> Result<(), CoreError> {
        let (added_mask, mut entries) = dlq.finish();
        if added_mask.is_some() {
            self.dlq_mask = merge_dlq_masks(self.dlq_mask.as_ref(), added_mask.as_ref())?;
            self.dlq_entries.append(&mut entries);
            self.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        Ok(())
    }

    /// Lifetime-free `StringViewArray` handle clone (`O(1)` `Arc` bump, zero string byte copy).
    pub fn col_str_view(&self, name: &str) -> Result<StringViewArray, CoreError> {
        let col = self.payload.column(self.column_index(name)?);
        col.as_any().downcast_ref::<StringViewArray>().cloned().ok_or_else(|| {
            CoreError::TypeMismatch {
                column: name.to_string(),
                expected: "Utf8View",
                actual: format!("{:?}", col.data_type()),
            }
        })
    }

    /// Reads or safely casts column `name` into `Float64Array` without aborting on dirty rows.
    ///
    /// Newly faulted rows set the 1-bit `dlq_mask` and substitute `0.0`; pre-existing dirty rows
    /// are sanitized to `0.0` without duplicating `DlqEntry`.
    pub fn col_f64_or_dlq(&mut self, name: &str) -> Result<Float64Array, CoreError> {
        let idx = self.column_index(name)?;
        if let Some(f64_arr) = self.payload.column(idx).as_any().downcast_ref::<Float64Array>() {
            if f64_arr.null_count() == 0 && f64_arr.values().iter().all(|v| v.is_finite()) {
                return Ok(f64_arr.clone());
            }
        }
        let src = Arc::clone(self.payload.column(idx));
        let rows = self.num_rows();
        let casted = Self::cast_safe_column(&src, &DataType::Float64)?;
        let f64_arr = casted.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
            CoreError::TypeMismatch {
                column: name.to_string(),
                expected: "Float64",
                actual: format!("{:?}", casted.data_type()),
            }
        })?;

        let src_nulls = LogicalNullMask::from_array(src.as_ref());
        let mut dlq = LazyDlqBuilder::new(rows);
        let mut clean_vals: Option<Vec<f64>> = None;
        for row in 0..rows {
            let is_null = f64_arr.is_null(row);
            let val = if is_null { 0.0 } else { f64_arr.value(row) };
            if is_null || !val.is_finite() {
                if self.is_row_valid(row) {
                    let code = if is_null {
                        if src_nulls.is_null(row) {
                            DlqErrorCode::ConstraintViolation
                        } else {
                            DlqErrorCode::CastOrNumericOverflow
                        }
                    } else {
                        DlqErrorCode::NonFiniteFloat
                    };
                    dlq.mark_dirty(row, code);
                }
                let buf = clean_vals.get_or_insert_with(|| {
                    (0..row)
                        .map(|i| if f64_arr.is_null(i) { 0.0 } else { f64_arr.value(i) })
                        .collect()
                });
                buf.push(0.0);
            } else if let Some(ref mut buf) = clean_vals {
                buf.push(val);
            }
        }

        self.commit_dlq(dlq)?;
        Ok(clean_vals.map_or_else(|| f64_arr.clone(), Float64Array::from))
    }

    /// Reads an `Int64Array` column, marking newly faulted `NULL`/unparseable rows into `dlq_mask`.
    pub fn col_i64_or_dlq(&mut self, name: &str) -> Result<Int64Array, CoreError> {
        let idx = self.column_index(name)?;
        if let Some(i64_arr) = self.payload.column(idx).as_any().downcast_ref::<Int64Array>() {
            if i64_arr.null_count() == 0 {
                return Ok(i64_arr.clone());
            }
        }
        let src = Arc::clone(self.payload.column(idx));
        let rows = self.num_rows();
        let casted = Self::cast_safe_column(&src, &DataType::Int64)?;
        let i64_arr = casted.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
            CoreError::TypeMismatch {
                column: name.to_string(),
                expected: "Int64",
                actual: format!("{:?}", casted.data_type()),
            }
        })?;

        let src_nulls = LogicalNullMask::from_array(src.as_ref());
        let mut dlq = LazyDlqBuilder::new(rows);
        let mut clean_vals: Option<Vec<i64>> = None;
        for row in 0..rows {
            if i64_arr.is_null(row) {
                if self.is_row_valid(row) {
                    let code = if src_nulls.is_null(row) {
                        DlqErrorCode::ConstraintViolation
                    } else {
                        DlqErrorCode::CastOrNumericOverflow
                    };
                    dlq.mark_dirty(row, code);
                }
                let buf = clean_vals.get_or_insert_with(|| {
                    (0..row)
                        .map(|i| if i64_arr.is_null(i) { 0 } else { i64_arr.value(i) })
                        .collect()
                });
                buf.push(0);
            } else if let Some(ref mut buf) = clean_vals {
                buf.push(i64_arr.value(row));
            }
        }

        self.commit_dlq(dlq)?;
        Ok(clean_vals.map_or_else(|| i64_arr.clone(), Int64Array::from))
    }

    /// Evaluates `f(row_idx, z_weight)` strictly on valid rows (`dlq_mask == false`).
    #[inline]
    pub fn map_valid_rows_f64<F>(&self, mut f: F) -> Float64Array
    where
        F: FnMut(usize, i32) -> f64,
    {
        let rows = self.num_rows();
        let mut out = Vec::with_capacity(rows);
        match (&self.dlq_mask, &self.z_weights) {
            (None, None) => (0..rows).for_each(|r| out.push(f(r, 1))),
            (None, Some(w)) => (0..rows).for_each(|r| out.push(f(r, w[r]))),
            (Some(mask), weights_opt) => {
                for row in 0..rows {
                    if mask.value(row) {
                        out.push(0.0);
                    } else {
                        out.push(f(row, weights_opt.as_ref().map_or(1, |w| w[row])));
                    }
                }
            }
        }
        Float64Array::from(out)
    }

    /// Appends or replaces column `name` with explicit `nullable` stability contract.
    pub fn with_column_nullable(
        mut self,
        name: &str,
        col: ArrayRef,
        nullable: bool,
    ) -> Result<Self, CoreError> {
        if col.len() != self.num_rows() {
            return Err(CoreError::MaskLengthMismatch {
                expected: self.num_rows(),
                actual: col.len(),
            });
        }
        let col = match col.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => cast(&col, &DataType::Utf8View)?,
            DataType::Binary | DataType::LargeBinary => cast(&col, &DataType::BinaryView)?,
            _ => col,
        };

        let schema = self.payload.schema();
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        let mut cols: Vec<ArrayRef> = self.payload.columns().to_vec();
        let new_field = Arc::new(Field::new(
            name,
            col.data_type().clone(),
            nullable || col.logical_null_count() > 0,
        ));
        if let Ok(existing_idx) = schema.index_of(name) {
            fields[existing_idx] = new_field;
            cols[existing_idx] = col;
        } else {
            fields.push(new_field);
            cols.push(col);
        }

        let next_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
        let opts = RecordBatchOptions::new().with_row_count(Some(self.num_rows()));
        self.payload = RecordBatch::try_new_with_options(next_schema, cols, &opts)?;
        Ok(self)
    }

    /// Appends a pre-normalized column using a caller-cached `out_schema`, avoiding per-frame
    /// `Field` / `Schema` / metadata allocations on the hot path.
    #[inline]
    pub fn with_prevalidated_column(
        mut self,
        out_schema: SchemaRef,
        col: ArrayRef,
    ) -> Result<Self, CoreError> {
        let rows = self.num_rows();
        if col.len() != rows {
            return Err(CoreError::MaskLengthMismatch { expected: rows, actual: col.len() });
        }
        if matches!(
            col.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        ) {
            let name = out_schema.fields().last().map_or_else(String::new, |f| f.name().clone());
            return Err(CoreError::NonViewColumn { column: name, actual: format!("{:?}", col.data_type()) });
        }
        let mut cols = Vec::with_capacity(self.payload.num_columns() + 1);
        cols.extend_from_slice(self.payload.columns());
        cols.push(col);
        let opts = RecordBatchOptions::new().with_row_count(Some(rows));
        self.payload = RecordBatch::try_new_with_options(out_schema, cols, &opts)?;
        Ok(self)
    }

    /// Appends or replaces column `name`, preserving existing field nullability on replacement.
    pub fn with_column(self, name: &str, col: ArrayRef) -> Result<Self, CoreError> {
        let existing_nullable = self.payload.schema().field_with_name(name).is_ok_and(|f| f.is_nullable());
        self.with_column_nullable(name, col, existing_nullable)
    }

    /// Partitions this batch into `(valid_payload, optional_dlq_payload)` for Sink & `Aux DLQ`.
    pub fn split_for_egress(&self) -> Result<(RecordBatch, Option<RecordBatch>), CoreError> {
        split_valid_and_dlq(&self.payload, self.dlq_mask.as_ref())
    }

    /// Partitions this batch into `(valid_payload, valid_z_weights, optional_dlq_payload)`.
    pub fn split_for_egress_with_weights(&self) -> Result<EgressSplitWithWeights, CoreError> {
        split_valid_and_dlq_with_weights(&self.payload, self.dlq_mask.as_ref(), self.z_weights.as_ref())
    }

    /// Owned zero-clone egress partition: moves `payload` and `z_weights` directly without
    /// cloning when no dirty rows exist, falling back to vectorized DLQ filtering otherwise.
    #[inline]
    pub fn into_egress_with_weights(self) -> Result<EgressSplitWithWeights, CoreError> {
        let rows = self.payload.num_rows();
        if let Some(ref w) = self.z_weights {
            if w.len() != rows {
                return Err(CoreError::MaskLengthMismatch { expected: rows, actual: w.len() });
            }
        }
        match self.dlq_mask {
            None => Ok((self.payload, self.z_weights, None)),
            Some(ref mask) if mask.len() == rows && mask.count_set_bits() == 0 => {
                Ok((self.payload, self.z_weights, None))
            }
            Some(ref mask) => split_valid_and_dlq_with_weights(
                &self.payload, Some(mask), self.z_weights.as_ref(),
            ),
        }
    }
}
