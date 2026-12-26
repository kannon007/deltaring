//! Cross-Engine Schema Alignment, `1-Bit dlq_mask` Safe Coercion & 64-VNode Fingerprint Scanner
//! (`deltaring-connector::runner::coercion`).

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{new_null_array, Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{
    normalize_schema_to_views, split_valid_and_dlq_with_weights, DlqErrorCode, LazyDlqBuilder,
    DeltaBatch,
};

use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker};
use crate::model::{ConnectorError, TableId, TableSpec};
use crate::runner::coercion_num::cast_column_dlq_safe;
use crate::source_api::{SourceMetadata, SplitEnumerator, SplitReader};

pub(crate) fn lookup_source_col_index(
    src_schema: &Schema,
    dst_name: &str,
    case_sensitive: bool,
) -> Option<usize> {
    src_schema
        .column_with_name(dst_name)
        .map(|(i, _)| i)
        .or_else(|| {
            (!case_sensitive).then(|| {
                src_schema
                    .fields()
                    .iter()
                    .position(|f| f.name().eq_ignore_ascii_case(dst_name))
            })?
        })
}

pub(crate) fn has_overflow_or_doc_column(schema: &Schema, case_sensitive: bool) -> bool {
    schema.fields().iter().any(|f| {
        let n = f.name();
        if case_sensitive {
            n == crate::schema_planner::OVERFLOW_JSON_COLUMN || n == "_doc"
        } else {
            n.eq_ignore_ascii_case(crate::schema_planner::OVERFLOW_JSON_COLUMN)
                || n.eq_ignore_ascii_case("_doc")
        }
    })
}

pub(crate) fn is_pk_col(pk_columns: &[String], col_name: &str, case_sensitive: bool) -> bool {
    pk_columns.iter().any(|k| {
        if case_sensitive {
            k == col_name
        } else {
            k.eq_ignore_ascii_case(col_name)
        }
    })
}

/// Aligns a source [`DeltaBatch`] to `sink_spec` (`schema` + `pk_columns`), preserving all rows
/// while isolating:
/// - pre-existing source `dlq_mask` bits,
/// - `NULL` primary keys on keyed sinks (`DlqErrorCode::ConstraintViolation`),
/// - `NOT NULL` constraint violations on active `+1` columns (`DlqErrorCode::ConstraintViolation`),
/// - cross-engine cast overflows (`Int*/UInt* <-> Decimal128`, `Boolean <-> Decimal128`, negative
///   scales, fractional remainders, non-finite floats) into `1-bit dlq_mask`.
pub fn align_batch_to_sink_spec(
    qbatch: &DeltaBatch,
    sink_spec: &TableSpec,
    changed_cols_mask: Option<&[bool]>,
    case_sensitive: bool,
) -> Result<(DeltaBatch, Option<RecordBatch>), ConnectorError> {
    let (aligned, dlq_opt) =
        align_batch_to_sink_spec_with_meta(qbatch, sink_spec, changed_cols_mask, case_sensitive)?;
    Ok((aligned, dlq_opt.map(|(rb, _, _)| rb)))
}

struct LazyRowErrMeta {
    n: usize,
    codes: Vec<Option<DlqErrorCode>>,
    cols: Vec<Option<String>>,
}

impl LazyRowErrMeta {
    #[inline]
    fn new(n: usize) -> Self {
        Self { n, codes: Vec::new(), cols: Vec::new() }
    }

    #[inline]
    fn ensure(&mut self) {
        if self.codes.is_empty() {
            self.codes = vec![None; self.n];
            self.cols = vec![None; self.n];
        }
    }

    #[inline]
    fn set_if_empty(&mut self, r: usize, code: DlqErrorCode, col: Option<&str>) {
        self.ensure();
        if self.codes[r].is_none() {
            self.codes[r] = Some(code);
            if let Some(c) = col {
                self.cols[r] = Some(c.to_string());
            }
        }
    }

    #[inline]
    fn set_pre(&mut self, r: usize, code: DlqErrorCode) {
        self.ensure();
        self.codes[r] = Some(code);
    }
}

/// Same as [`align_batch_to_sink_spec`], additionally returning per-DLQ-row error codes and
/// offending column names for structured Parquet DLQ persistence (`B3.1`).
#[allow(clippy::type_complexity)]
pub fn align_batch_to_sink_spec_with_meta(
    qbatch: &DeltaBatch,
    sink_spec: &TableSpec,
    changed_cols_mask: Option<&[bool]>,
    case_sensitive: bool,
) -> Result<(DeltaBatch, Option<(RecordBatch, Vec<DlqErrorCode>, Vec<Option<String>>)>), ConnectorError> {
    let n = qbatch.num_rows();
    let src_schema = qbatch.payload.schema();
    let dst_schema: &SchemaRef = &sink_spec.schema;
    let mut dlq = LazyDlqBuilder::new(n);
    let mut err_meta = LazyRowErrMeta::new(n);

    if !qbatch.dlq_entries.is_empty() || qbatch.dlq_mask.is_some() {
        let mut pre_coded = if !qbatch.dlq_entries.is_empty() {
            HashSet::with_capacity(qbatch.dlq_entries.len())
        } else {
            HashSet::new()
        };
        for entry in &qbatch.dlq_entries {
            let r = entry.row_offset as usize;
            if r < n {
                dlq.mark_dirty(r, entry.code);
                err_meta.set_pre(r, entry.code);
                pre_coded.insert(r);
            }
        }
        if let Some(ref mask) = qbatch.dlq_mask {
            for r in 0..n {
                if mask.value(r) && !pre_coded.contains(&r) {
                    dlq.mark_dirty(r, DlqErrorCode::ParseError);
                    err_meta.set_pre(r, DlqErrorCode::ParseError);
                }
            }
        }
    }

    let z_weights = qbatch.z_weights.as_deref();
    let mut aligned_cols: Vec<ArrayRef> = Vec::with_capacity(dst_schema.fields().len());
    for dst_field in dst_schema.fields() {
        let is_pk = is_pk_col(&sink_spec.pk_columns, dst_field.name(), case_sensitive);
        let src_lookup = lookup_source_col_index(src_schema.as_ref(), dst_field.name(), case_sensitive);
        let col_active = is_pk
            || match (changed_cols_mask, src_lookup) {
                (Some(m), Some(si)) if si < m.len() => m[si],
                (Some(_), None) => false,
                (None, _) => true,
                _ => true,
            };

        match src_lookup {
            Some(src_idx) => {
                let src_col = qbatch.payload.column(src_idx);
                let casted = cast_column_dlq_safe(src_col, dst_field.data_type(), &mut dlq)?;
                let casted_nulls = casted.null_count();
                if casted_nulls > src_col.null_count() {
                    for r in 0..n {
                        if casted.is_null(r) && !src_col.is_null(r) {
                            err_meta.set_if_empty(
                                r,
                                DlqErrorCode::CastOrNumericOverflow,
                                Some(dst_field.name()),
                            );
                        }
                    }
                }
                if casted_nulls > 0 && (is_pk || (!dst_field.is_nullable() && col_active)) {
                    for r in 0..n {
                        if casted.is_null(r) {
                            let is_neg = z_weights.is_some_and(|w| w[r] < 0);
                            if is_pk || !is_neg {
                                dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                                err_meta.set_if_empty(
                                    r,
                                    DlqErrorCode::ConstraintViolation,
                                    Some(dst_field.name()),
                                );
                            }
                        }
                    }
                }
                aligned_cols.push(casted);
            }
            None => {
                if is_pk {
                    return Err(ConnectorError::InvalidInput(format!(
                        "source batch missing sink primary key column '{}'",
                        dst_field.name()
                    )));
                }
                if !dst_field.is_nullable() && col_active && n > 0 {
                    for r in 0..n {
                        let is_neg = z_weights.is_some_and(|w| w[r] < 0);
                        if !is_neg {
                            dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                            err_meta.set_if_empty(
                                r,
                                DlqErrorCode::ConstraintViolation,
                                Some(dst_field.name()),
                            );
                        }
                    }
                }
                aligned_cols.push(new_null_array(dst_field.data_type(), n));
            }
        }
    }

    let needs_carrier = dst_schema
        .fields()
        .iter()
        .enumerate()
        .any(|(i, f)| !f.is_nullable() && aligned_cols[i].null_count() > 0);
    let batch_schema = if needs_carrier {
        let fields: Vec<Field> = dst_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                Field::new(
                    f.name(),
                    f.data_type().clone(),
                    f.is_nullable() || aligned_cols[i].null_count() > 0,
                )
                .with_metadata(f.metadata().clone())
            })
            .collect();
        Arc::new(Schema::new_with_metadata(fields, dst_schema.metadata().clone()))
    } else {
        Arc::clone(dst_schema)
    };
    let opts = RecordBatchOptions::new().with_row_count(Some(n));
    let aligned_rb = RecordBatch::try_new_with_options(batch_schema, aligned_cols, &opts)?;
    let (final_mask, final_entries) = dlq.finish();
    let dlq_with_meta = if let Some(ref m) = final_mask {
        for entry in &final_entries {
            let r = entry.row_offset as usize;
            if r < n {
                err_meta.set_if_empty(r, entry.code, None);
            }
        }
        let (_, _, dlq_src_rb) = split_valid_and_dlq_with_weights(
            &qbatch.payload,
            Some(m),
            qbatch.z_weights.as_ref(),
        )?;
        dlq_src_rb.map(|rb| {
            let mut codes = Vec::with_capacity(rb.num_rows());
            let mut cols = Vec::with_capacity(rb.num_rows());
            for r in 0..n {
                if m.value(r) {
                    codes.push(err_meta.codes.get(r).copied().flatten().unwrap_or(DlqErrorCode::ParseError));
                    cols.push(err_meta.cols.get(r).cloned().flatten());
                }
            }
            (rb, codes, cols)
        })
    } else {
        None
    };

    let mut env = qbatch.envelope;
    env.row_count = n as u32;
    let mut aligned_qb = DeltaBatch::try_new_preserving_schema(
        env,
        aligned_rb,
        final_mask,
        qbatch.z_weights.clone(),
    )?;
    aligned_qb.dlq_entries = final_entries;
    Ok((aligned_qb, dlq_with_meta))
}

fn build_cross_engine_canonical_spec(native: &TableSpec) -> TableSpec {
    let view_schema = normalize_schema_to_views(&native.schema);
    let fields: Vec<Field> = view_schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::UInt64 => DataType::Decimal128(20, 0),
                other => other.clone(),
            };
            Field::new(f.name().to_ascii_lowercase(), dt, f.is_nullable())
                .with_metadata(f.metadata().clone())
        })
        .collect();
    let pks = native.pk_columns.iter().map(|k| k.to_ascii_lowercase()).collect();
    TableSpec::new(native.id.clone(), Arc::new(Schema::new(fields)), pks)
}

/// Scans an entire table through any `SourceMetadata + SplitEnumerator + SplitReader`
/// and returns committed per-`VNode` content fingerprints.
pub fn scan_table_vnode_fingerprints<S>(
    reader: &mut S,
    table: &TableId,
    canonical_spec: Option<&TableSpec>,
    split_rows: usize,
    vnode_count: u16,
) -> Result<Vec<u64>, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader,
{
    let native_spec = reader.table_spec(table)?;
    let target_spec = match canonical_spec {
        Some(spec) => {
            let mut norm = spec.clone();
            norm.schema = normalize_schema_to_views(&spec.schema);
            norm
        }
        None => build_cross_engine_canonical_spec(&native_spec),
    };
    let mut tracker = VNodeFingerprintTracker::new(
        &target_spec.schema,
        &target_spec.pk_columns,
        vnode_count,
        FingerprintMode::StatelessFullImage,
    )?;
    let mut cur = None;
    while let Some((split, next_cur)) =
        reader.next_split(&native_spec, cur.as_ref(), split_rows.max(1))?
    {
        cur = Some(next_cur);
        let batches: Vec<DeltaBatch> = reader
            .read_split(&native_spec, &split)?
            .collect::<Result<Vec<_>, _>>()?;
        for qb in &batches {
            let (aligned, _) = align_batch_to_sink_spec(qb, &target_spec, None, false)?;
            tracker.observe_zset_batch(&aligned)?;
        }
    }
    Ok(tracker.commit_epoch()?.to_vec())
}
