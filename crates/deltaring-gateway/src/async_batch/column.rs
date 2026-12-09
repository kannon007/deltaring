//! Shared pure-synchronous Arrow key encoder and output column materializer for both live
//! `AsyncBatchOperator` and offline `DeterministicCacheEnrichCartridge`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray,
};
#[cfg(feature = "async-callout")]
use arrow_row::Rows;
use arrow_row::{RowConverter, SortField};
use arrow_schema::DataType;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    deterministic_hash64, frame_flags, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};

use crate::async_batch::budget::{AsyncBatchConfig, DegradePolicy, OutputColumnType};
use crate::async_batch::cache::{CachedResponse, InputHash128};

/// Canonical `arrow-row` encoding + 128-bit domain-separated hashes for a batch's `input_columns`.
pub(crate) struct EncodedBatchKeys {
    #[cfg(feature = "async-callout")]
    rows: Rows,
    hashes: Vec<InputHash128>,
}

impl EncodedBatchKeys {
    /// Encodes `input_columns` via `arrow-row` and computes a nullability-free `InputHash128` per row.
    ///
    /// Domain separation hashes ONLY length-prefixed `(input_columns.len(), col_name, canonical DataType)`,
    /// normalizing `Utf8`/`LargeUtf8 -> Utf8View` and `Binary`/`LargeBinary -> BinaryView` while
    /// explicitly excluding `Field::is_nullable()` and `Field::metadata()` so live `nullable=false`
    /// and Parquet/evolved replay `nullable=true` batches produce identical keys.
    pub(crate) fn encode(batch: &RecordBatch, input_columns: &[String]) -> Result<Self, CoreError> {
        let schema = batch.schema();
        let mut sort_fields = Vec::with_capacity(input_columns.len());
        let mut arrays = Vec::with_capacity(input_columns.len());
        let mut domain_buf = Vec::with_capacity(64);
        domain_buf.extend_from_slice(&(input_columns.len() as u32).to_le_bytes());

        for name in input_columns {
            let idx = schema
                .index_of(name)
                .map_err(|_| CoreError::ColumnNotFound(name.clone()))?;
            let field = schema.field(idx);
            let canonical_dt = canonical_domain_type(field.data_type());
            let dt_tag = format!("{canonical_dt:?}");

            domain_buf.extend_from_slice(&(name.len() as u32).to_le_bytes());
            domain_buf.extend_from_slice(name.as_bytes());
            domain_buf.extend_from_slice(&(dt_tag.len() as u32).to_le_bytes());
            domain_buf.extend_from_slice(dt_tag.as_bytes());

            sort_fields.push(SortField::new(field.data_type().clone()));
            arrays.push(Arc::clone(batch.column(idx)));
        }

        let mut domain_lo_buf = Vec::with_capacity(domain_buf.len() + 4);
        domain_lo_buf.extend_from_slice(b"LOv1");
        domain_lo_buf.extend_from_slice(&domain_buf);
        let domain_hash_hi = deterministic_hash64(&domain_buf);
        let domain_hash_lo = deterministic_hash64(&domain_lo_buf);

        let converter = RowConverter::new(sort_fields)?;
        let rows = converter.convert_columns(&arrays)?;

        let num_rows = batch.num_rows();
        let mut hashes = Vec::with_capacity(num_rows);
        let mut scratch = Vec::with_capacity(64);
        for row in 0..num_rows {
            let raw = rows.row(row);
            hashes.push(InputHash128::from_domain_and_row(
                domain_hash_hi,
                domain_hash_lo,
                raw.as_ref(),
                &mut scratch,
            ));
        }

        Ok(Self {
            #[cfg(feature = "async-callout")]
            rows,
            hashes,
        })
    }

    #[inline]
    pub(crate) fn hash_of(&self, row: usize) -> InputHash128 {
        self.hashes[row]
    }

    #[cfg(feature = "async-callout")]
    #[inline]
    pub(crate) fn raw_key_bytes(&self, row: usize) -> Vec<u8> {
        self.rows.row(row).as_ref().to_vec()
    }
}

fn canonical_domain_type(dt: &DataType) -> DataType {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
        DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
        other => other.clone(),
    }
}

/// Validates `config.input_columns` exist and attaches a 0-row nullable output column.
pub(crate) fn attach_empty_output_column(
    batch: DeltaBatch,
    config: &AsyncBatchConfig,
) -> Result<DeltaBatch, CoreError> {
    let schema = batch.payload.schema();
    for name in &config.input_columns {
        if schema.index_of(name).is_err() {
            return Err(CoreError::ColumnNotFound(name.clone()));
        }
    }
    let empty_col: ArrayRef = match config.output_type {
        OutputColumnType::Float64 => Arc::new(Float64Array::from(Vec::<Option<f64>>::new())),
        OutputColumnType::Int64 => Arc::new(Int64Array::from(Vec::<Option<i64>>::new())),
        OutputColumnType::Utf8View => Arc::new(StringViewArray::from(Vec::<Option<&str>>::new())),
        OutputColumnType::BinaryView => {
            Arc::new(BinaryViewArray::from(Vec::<Option<&[u8]>>::new()))
        }
    };
    batch.with_column_nullable(&config.output_column, empty_col, true)
}

/// Materializes the enriched output column (`nullable = true` unconditionally for batch-size
/// schema parity) and applies `DegradePolicy` routing via a single ascending sweep over
/// `degraded_mask`, returning `(enriched_batch, newly_degraded_valid_rows)`.
pub(crate) fn attach_enriched_column(
    mut batch: DeltaBatch,
    config: &AsyncBatchConfig,
    row_values: &[Option<CachedResponse>],
    degraded_mask: &mut [bool],
) -> Result<(DeltaBatch, u64), CoreError> {
    let num_rows = batch.num_rows();
    if row_values.len() != num_rows {
        return Err(CoreError::MaskLengthMismatch {
            expected: num_rows,
            actual: row_values.len(),
        });
    }
    if degraded_mask.len() != num_rows {
        return Err(CoreError::MaskLengthMismatch {
            expected: num_rows,
            actual: degraded_mask.len(),
        });
    }

    let out_col: ArrayRef = match config.output_type {
        OutputColumnType::Float64 => {
            let mut vals = Vec::with_capacity(num_rows);
            for (row, item) in row_values.iter().enumerate() {
                match item {
                    Some(CachedResponse::Float64(v)) => vals.push(Some(*v)),
                    Some(CachedResponse::Null) | None => vals.push(None),
                    Some(_) => {
                        vals.push(None);
                        degraded_mask[row] = true;
                    }
                }
            }
            Arc::new(Float64Array::from(vals))
        }
        OutputColumnType::Int64 => {
            let mut vals = Vec::with_capacity(num_rows);
            for (row, item) in row_values.iter().enumerate() {
                match item {
                    Some(CachedResponse::Int64(v)) => vals.push(Some(*v)),
                    Some(CachedResponse::Null) | None => vals.push(None),
                    Some(_) => {
                        vals.push(None);
                        degraded_mask[row] = true;
                    }
                }
            }
            Arc::new(Int64Array::from(vals))
        }
        OutputColumnType::Utf8View => {
            let mut vals: Vec<Option<&str>> = Vec::with_capacity(num_rows);
            for (row, item) in row_values.iter().enumerate() {
                match item {
                    Some(CachedResponse::Utf8(s)) => vals.push(Some(s.as_str())),
                    Some(CachedResponse::Null) | None => vals.push(None),
                    Some(_) => {
                        vals.push(None);
                        degraded_mask[row] = true;
                    }
                }
            }
            Arc::new(StringViewArray::from(vals))
        }
        OutputColumnType::BinaryView => {
            let mut vals: Vec<Option<&[u8]>> = Vec::with_capacity(num_rows);
            for (row, item) in row_values.iter().enumerate() {
                match item {
                    Some(CachedResponse::Binary(b)) => vals.push(Some(b.as_slice())),
                    Some(CachedResponse::Null) | None => vals.push(None),
                    Some(_) => {
                        vals.push(None);
                        degraded_mask[row] = true;
                    }
                }
            }
            Arc::new(BinaryViewArray::from(vals))
        }
    };

    let mut dlq =
        (config.degrade_policy == DegradePolicy::MarkDlq).then(|| LazyDlqBuilder::new(num_rows));
    let mut newly_degraded = 0u64;
    for (row, &is_degraded) in degraded_mask.iter().enumerate() {
        if is_degraded && batch.is_row_valid(row) {
            newly_degraded += 1;
            if let Some(builder) = dlq.as_mut() {
                builder.mark_dirty(row, DlqErrorCode::ExternalCalloutDegraded);
            }
        }
    }

    if let Some(builder) = dlq {
        let (added_mask, mut entries) = builder.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
    }

    let out = batch.with_column_nullable(&config.output_column, out_col, true)?;
    Ok((out, newly_degraded))
}
