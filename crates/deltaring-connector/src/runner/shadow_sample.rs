//! Deterministic Sample Capture for Commercial `C3` Shadow Diff (`--sample-source` Parquet,
//! JSONL, or Read-Only Live Source Sampling).

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch, StringViewArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{Map, Value};

use crate::job::JobSpec;
use crate::model::{ChangelogBatch, ConnectorError, TableId, TableSpec};
use crate::runner::dry_run::slice_delta_batch;
use crate::runner::job_runner::{discover_matched_tables, JobConnectorHost};

const Z_WEIGHT_COL: &str = "_z_weight";
const WATERMARK_TS_COL: &str = "_watermark_ts";

/// Loads identical sample batches once from `--sample-source` (Parquet file/dir or JSONL file)
/// OR read-only from `baseline.source` when `--sample-source` is omitted.
pub fn load_shadow_samples(
    baseline: &JobSpec,
    host: &mut dyn JobConnectorHost,
    sample_source: Option<&Path>,
    table_filter: Option<&str>,
    pk_override: Option<&[String]>,
    limit: usize,
) -> Result<(TableSpec, Vec<ChangelogBatch>), ConnectorError> {
    let limit = limit.max(1);
    let (mut spec, batches) = match sample_source {
        Some(path) => load_samples_from_file_or_dir(baseline, path, table_filter, limit)?,
        None => sample_once_from_source(baseline, host, table_filter, limit)?,
    };
    if let Some(pks) = pk_override {
        for pk in pks {
            if spec.schema.column_with_name(pk).is_none() {
                return Err(ConnectorError::InvalidInput(format!(
                    "--pk column '{pk}' not found in sample schema"
                )));
            }
        }
        spec.pk_columns = pks.to_vec();
    }
    Ok((spec, batches))
}

fn sample_once_from_source(
    baseline: &JobSpec,
    host: &mut dyn JobConnectorHost,
    table_filter: Option<&str>,
    limit: usize,
) -> Result<(TableSpec, Vec<ChangelogBatch>), ConnectorError> {
    let mut source = host.open_batch_source(&baseline.source, baseline.resolved_pipeline_id())?;
    let mut matched = discover_matched_tables(&mut *source, &baseline.tables)?;
    if let Some(tf) = table_filter {
        matched.retain(|t| {
            t.id.qualified_name() == tf
                || format!("{}.{}", t.id.namespace, t.id.name) == tf
                || t.id.name == tf
        });
    }
    let tspec = matched
        .into_iter()
        .next()
        .ok_or_else(|| ConnectorError::InvalidInput("no source table matched for shadow-diff".into()))?;
    let mut out = Vec::new();
    let mut collected = 0usize;
    let mut cur = None;
    while collected < limit {
        let Some((split, next_cur)) = source.next_split(&tspec, cur.as_ref(), limit - collected)? else {
            break;
        };
        cur = Some(next_cur);
        for qb_res in source.read_split(&tspec, &split)? {
            let qb = qb_res?;
            if qb.num_rows() == 0 { continue; }
            let take = (limit - collected).min(qb.num_rows());
            let sliced = if take == qb.num_rows() { qb } else { slice_delta_batch(&qb, 0, take)? };
            collected += sliced.num_rows();
            out.push(ChangelogBatch::from_deltaring(sliced));
            if collected >= limit { break; }
        }
    }
    Ok((tspec, out))
}

fn load_samples_from_file_or_dir(
    baseline: &JobSpec,
    path: &Path,
    table_filter: Option<&str>,
    limit: usize,
) -> Result<(TableSpec, Vec<ChangelogBatch>), ConnectorError> {
    let tid = resolve_sample_table_id(baseline, table_filter, path);
    let is_jsonl = path.is_file()
        && path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| e.eq_ignore_ascii_case("jsonl") || e.eq_ignore_ascii_case("ndjson"));
    if is_jsonl {
        return load_jsonl_samples(baseline, path, tid, limit);
    }
    let mut files = Vec::new();
    if path.is_file() {
        files.push(path.to_path_buf());
    } else if path.is_dir() {
        for ent in fs::read_dir(path)? {
            let p = ent?.path();
            if p.is_file() && p.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("parquet")) {
                files.push(p);
            }
        }
        files.sort();
    } else {
        return Err(ConnectorError::InvalidInput(format!("sample_source '{}' not found", path.display())));
    }
    if files.is_empty() {
        return Err(ConnectorError::InvalidInput(format!("no .parquet files found in '{}'", path.display())));
    }

    let mut out = Vec::new();
    let mut collected = 0usize;
    let mut final_schema = None;
    for fp in files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&fp)?)
            .map_err(|e| ConnectorError::InvalidInput(format!("open sample parquet '{}': {e}", fp.display())))?
            .build()
            .map_err(|e| ConnectorError::InvalidInput(format!("read sample parquet '{}': {e}", fp.display())))?;
        for bres in reader {
            let rb = bres?;
            if rb.num_rows() == 0 { continue; }
            let take = (limit - collected).min(rb.num_rows());
            let sliced = if take == rb.num_rows() { rb } else { rb.slice(0, take) };
            let cb = parquet_batch_to_changelog(sliced)?;
            final_schema.get_or_insert_with(|| cb.batch.payload.schema());
            collected += cb.batch.num_rows();
            out.push(cb);
            if collected >= limit { break; }
        }
        if collected >= limit { break; }
    }
    let schema = final_schema.ok_or_else(|| ConnectorError::InvalidInput("sample parquet contains 0 rows".into()))?;
    let pk = infer_pk_from_baseline(baseline, &schema);
    Ok((TableSpec::new(tid, schema, pk), out))
}

fn parquet_batch_to_changelog(rb: RecordBatch) -> Result<ChangelogBatch, ConnectorError> {
    let schema = rb.schema();
    let z_weights = rb
        .column_by_name(Z_WEIGHT_COL)
        .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
        .map(|a| ScalarBuffer::from((0..a.len()).map(|i| a.value(i)).collect::<Vec<i32>>()));
    let wm_ts = rb
        .column_by_name(WATERMARK_TS_COL)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .and_then(|a| (0..a.len()).map(|i| a.value(i)).max())
        .unwrap_or(0);
    let keep: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name() != Z_WEIGHT_COL && f.name() != WATERMARK_TS_COL)
        .map(|(i, _)| i)
        .collect();
    let payload = if keep.len() == rb.num_columns() { rb } else { rb.project(&keep)? };
    let env = FrameEnvelope::new_data(1, 1, 0, 1, wm_ts, 1, payload.num_rows() as u32);
    Ok(ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, payload, None, z_weights)?))
}

fn load_jsonl_samples(
    baseline: &JobSpec,
    path: &Path,
    tid: TableId,
    limit: usize,
) -> Result<(TableSpec, Vec<ChangelogBatch>), ConnectorError> {
    let reader = BufReader::new(File::open(path)?);
    let mut rows: Vec<Map<String, Value>> = Vec::new();
    let mut col_names: BTreeSet<String> = BTreeSet::new();
    for line in reader.lines() {
        let l = line?;
        let t = l.trim();
        if t.is_empty() { continue; }
        let val: Value = serde_json::from_str(t)
            .map_err(|e| ConnectorError::InvalidInput(format!("parse sample JSONL: {e}")))?;
        let obj = val.as_object().ok_or_else(|| ConnectorError::InvalidInput("sample JSONL line must be object".into()))?;
        for k in obj.keys() {
            if k != Z_WEIGHT_COL && k != WATERMARK_TS_COL { col_names.insert(k.clone()); }
        }
        rows.push(obj.clone());
        if rows.len() >= limit { break; }
    }
    if rows.is_empty() {
        return Err(ConnectorError::InvalidInput("sample JSONL contains 0 rows".into()));
    }
    let mut fields = Vec::with_capacity(col_names.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_names.len());
    for col in &col_names {
        let dt = infer_json_col_type(&rows, col);
        fields.push(Field::new(col, dt.clone(), true));
        arrays.push(build_json_arrow_col(&rows, col, &dt));
    }
    let has_z = rows.iter().any(|r| r.contains_key(Z_WEIGHT_COL));
    let z_weights = has_z.then(|| {
        ScalarBuffer::from(
            rows.iter()
                .map(|r| r.get(Z_WEIGHT_COL).and_then(Value::as_i64).unwrap_or(1) as i32)
                .collect::<Vec<i32>>(),
        )
    });
    let wm_ts = rows.iter().filter_map(|r| r.get(WATERMARK_TS_COL).and_then(Value::as_i64)).max().unwrap_or(0);
    let schema = Arc::new(Schema::new(fields));
    let rb = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
    let env = FrameEnvelope::new_data(1, 1, 0, 1, wm_ts, 1, rb.num_rows() as u32);
    let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, z_weights)?);
    let pk = infer_pk_from_baseline(baseline, &schema);
    Ok((TableSpec::new(tid, schema, pk), vec![cb]))
}

fn infer_json_col_type(rows: &[Map<String, Value>], col: &str) -> DataType {
    let (mut saw_int, mut saw_float, mut saw_bool, mut saw_str) = (false, false, false, false);
    for r in rows {
        match r.get(col) {
            None | Some(Value::Null) => {}
            Some(Value::Bool(_)) => saw_bool = true,
            Some(Value::Number(n)) if n.is_i64() => saw_int = true,
            Some(Value::Number(_)) => saw_float = true,
            Some(_) => saw_str = true,
        }
    }
    if saw_str { DataType::Utf8View }
    else if saw_float { DataType::Float64 }
    else if saw_int { DataType::Int64 }
    else if saw_bool { DataType::Boolean }
    else { DataType::Utf8View }
}

fn build_json_arrow_col(rows: &[Map<String, Value>], col: &str, dt: &DataType) -> ArrayRef {
    match dt {
        DataType::Int64 => Arc::new(Int64Array::from(rows.iter().map(|r| r.get(col).and_then(Value::as_i64)).collect::<Vec<_>>())),
        DataType::Float64 => Arc::new(Float64Array::from(rows.iter().map(|r| r.get(col).and_then(Value::as_f64)).collect::<Vec<_>>())),
        DataType::Boolean => Arc::new(BooleanArray::from(rows.iter().map(|r| r.get(col).and_then(Value::as_bool)).collect::<Vec<_>>())),
        _ => Arc::new(StringViewArray::from(
            rows.iter()
                .map(|r| match r.get(col) {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) => Some(s.clone()),
                    Some(other) => Some(other.to_string()),
                })
                .collect::<Vec<_>>(),
        )),
    }
}

fn resolve_sample_table_id(baseline: &JobSpec, table_filter: Option<&str>, path: &Path) -> TableId {
    if let Some(raw) = table_filter.or_else(|| baseline.transform.as_ref().and_then(|t| t.table.as_deref())) {
        return match raw.split_once('.') {
            Some((ns, name)) => TableId::new(ns, name),
            None => TableId::new("default", raw),
        };
    }
    match &baseline.source {
        crate::job::SourceConfig::Files(f) => return TableId::new(&f.namespace, &f.table),
        crate::job::SourceConfig::Iceberg { namespace, table, .. } => return TableId::new(namespace, table),
        crate::job::SourceConfig::IcebergRest(c) => return TableId::new(&c.namespace, &c.table),
        _ => {}
    }
    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("sample");
    TableId::new("default", stem)
}

fn infer_pk_from_baseline(baseline: &JobSpec, schema: &Schema) -> Vec<String> {
    if let crate::job::SourceConfig::Files(ref f) = baseline.source {
        if !f.pk_columns.is_empty() && f.pk_columns.iter().all(|c| schema.column_with_name(c).is_some()) {
            return f.pk_columns.clone();
        }
    }
    Vec::new()
}
