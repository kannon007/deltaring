//! Atomic Rolling Zstd Parquet DLQ Store, Disk-Quota Rotation & Replay Support (`B3.1–B3.2`).

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{
    Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::DlqErrorCode;
use deltaring_state::{sync_parent_dir, write_file_atomic};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

use crate::job::redact_secrets;
use crate::model::ConnectorError;
use crate::runner::dlq_codec::record_batch_row_to_json;

/// Stage where a DLQ row was isolated, guiding `deltaring dlq replay` on whether to re-run
/// the stateless transform stage (`PreTransform`), refuse fail-closed (`InTransform`), or write
/// directly to sink (`PostTransform`).
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DlqOriginStage {
    PreTransform,
    InTransform,
    PostTransform,
}

impl DlqOriginStage {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PreTransform => "pre_transform",
            Self::InTransform => "in_transform",
            Self::PostTransform => "post_transform",
        }
    }

    pub fn parse_opt(raw: Option<&str>) -> Option<Self> {
        match raw {
            Some("pre_transform") => Some(Self::PreTransform),
            Some("in_transform") => Some(Self::InTransform),
            Some("post_transform") => Some(Self::PostTransform),
            _ => None,
        }
    }
}

/// Structured DLQ batch carrying per-row error codes, offending column names, and source context.
#[derive(Clone, Debug)]
pub struct StructuredDlqBatch {
    pub table_name: String,
    pub source_cursor: Option<String>,
    pub ts_unix_ms: i64,
    pub rows: RecordBatch,
    pub row_codes: Vec<DlqErrorCode>,
    pub row_columns: Vec<Option<String>>,
    pub dlq_stage: Option<DlqOriginStage>,
}

/// Decoded single DLQ row returned by `deltaring dlq list / export / replay`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqRecordRow {
    pub pipeline_id: u32,
    pub table_name: String,
    pub table_ord: u32,
    pub epoch_id: u64,
    pub source_cursor: Option<String>,
    pub error_code: String,
    pub error_column: Option<String>,
    pub raw_payload: String,
    pub ts_unix_ms: i64,
    #[serde(default)]
    pub dlq_stage: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqReplayIndex {
    pub replayed_epochs: BTreeSet<(u32, u64)>,
}

impl DlqReplayIndex {
    pub fn load(dlq_dir: &Path) -> Result<Self, ConnectorError> {
        let p = dlq_dir.join("dlq_index.json");
        if !p.exists() {
            return Ok(Self::default());
        }
        let bytes = fs::read(&p)?;
        serde_json::from_slice(&bytes)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt dlq_index.json: {e}")))
    }

    pub fn save(&self, dlq_dir: &Path) -> Result<(), ConnectorError> {
        fs::create_dir_all(dlq_dir)?;
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| ConnectorError::Protocol(format!("serialize dlq_index.json: {e}")))?;
        write_file_atomic(&dlq_dir.join("dlq_index.json"), &bytes)?;
        Ok(())
    }
}

pub fn dlq_error_code_name(code: DlqErrorCode) -> &'static str {
    match code {
        DlqErrorCode::CastOrNumericOverflow => "CastOrNumericOverflow",
        DlqErrorCode::NonFiniteFloat => "NonFiniteFloat",
        DlqErrorCode::MalformedPayload => "MalformedPayload",
        DlqErrorCode::ConstraintViolation => "ConstraintViolation",
        DlqErrorCode::ParseError => "ParseError",
        DlqErrorCode::WasmTrap => "WasmTrap",
        DlqErrorCode::ExternalCalloutDegraded => "ExternalCalloutDegraded",
    }
}

pub fn canonical_dlq_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pipeline_id", DataType::UInt32, false),
        Field::new("table_name", DataType::Utf8View, false),
        Field::new("table_ord", DataType::UInt32, false),
        Field::new("epoch_id", DataType::UInt64, false),
        Field::new("source_cursor", DataType::Utf8View, true),
        Field::new("error_code", DataType::Utf8View, false),
        Field::new("error_column", DataType::Utf8View, true),
        Field::new("raw_payload", DataType::BinaryView, false),
        Field::new("ts_unix_ms", DataType::Int64, false),
        Field::new("dlq_stage", DataType::Utf8View, true),
    ]))
}

pub(crate) fn write_dlq_parquet_file(
    path: &Path, schema: SchemaRef, batch: &RecordBatch, props: WriterProperties, sync: bool, ctx: &str,
) -> Result<(), ConnectorError> {
    let f = File::create(path)?;
    let mut w = ArrowWriter::try_new(f, schema, Some(props))
        .map_err(|e| ConnectorError::Protocol(format!("{ctx} init: {e}")))?;
    w.write(batch).map_err(|e| ConnectorError::Protocol(format!("{ctx} write: {e}")))?;
    let f = w.into_inner().map_err(|e| ConnectorError::Protocol(format!("{ctx} close: {e}")))?;
    if sync { f.sync_all()?; }
    Ok(())
}

pub fn dlq_parquet_filename(pipeline_id: u32, table_ord: u32, epoch_id: u64) -> String {
    format!("dlq_p{pipeline_id}_t{table_ord}_e{epoch_id:08}.parquet")
}

/// Atomically writes one epoch's structured DLQ rows as Zstd Parquet and plans `max_dlq_bytes`
/// disk-quota rotation WITHOUT unlinking excess files yet (so callers commit `rotated_dlq_rows`
/// in `sync_manifest.json` BEFORE deleting old Parquet files).
#[allow(clippy::too_many_arguments)]
pub fn write_structured_dlq_parquet_staged(
    dlq_dir: &Path,
    pipeline_id: u32,
    table_ord: u32,
    epoch_id: u64,
    batches: &[StructuredDlqBatch],
    max_dlq_bytes: u64,
    secrets: &[&str],
    already_staged: &BTreeSet<PathBuf>,
) -> Result<(u64, Vec<PathBuf>), ConnectorError> {
    let total_rows: usize = batches.iter().map(|b| b.rows.num_rows()).sum();
    if total_rows == 0 {
        return Ok((0, Vec::new()));
    }
    fs::create_dir_all(dlq_dir)?;

    let (mut pids, mut tables, mut ords, mut epochs) = (
        Vec::with_capacity(total_rows), Vec::with_capacity(total_rows),
        Vec::with_capacity(total_rows), Vec::with_capacity(total_rows),
    );
    let (mut cursors, mut codes, mut cols, mut payloads, mut ts_list, mut stages) = (
        Vec::<Option<String>>::with_capacity(total_rows), Vec::with_capacity(total_rows),
        Vec::<Option<String>>::with_capacity(total_rows), Vec::<Vec<u8>>::with_capacity(total_rows),
        Vec::with_capacity(total_rows), Vec::<Option<&str>>::with_capacity(total_rows),
    );

    let fallback_ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);

    for sb in batches {
        let nr = sb.rows.num_rows();
        let ts = if sb.ts_unix_ms != 0 { sb.ts_unix_ms } else { fallback_ts };
        let stage_str = sb.dlq_stage.map(DlqOriginStage::as_str);
        for r in 0..nr {
            pids.push(pipeline_id);
            tables.push(sb.table_name.clone());
            ords.push(table_ord);
            epochs.push(epoch_id);
            cursors.push(sb.source_cursor.as_deref().map(|c| redact_secrets(c, secrets)));
            let code = sb.row_codes.get(r).copied().unwrap_or(DlqErrorCode::ParseError);
            codes.push(dlq_error_code_name(code).to_string());
            cols.push(sb.row_columns.get(r).cloned().flatten().map(|c| redact_secrets(&c, secrets)));
            let json_str = redact_secrets(&record_batch_row_to_json(&sb.rows, r), secrets);
            payloads.push(json_str.into_bytes());
            ts_list.push(ts);
            stages.push(stage_str);
        }
    }

    let schema = canonical_dlq_schema();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt32Array::from(pids)), Arc::new(StringViewArray::from(tables)),
            Arc::new(UInt32Array::from(ords)), Arc::new(UInt64Array::from(epochs)),
            Arc::new(StringViewArray::from(cursors)), Arc::new(StringViewArray::from(codes)),
            Arc::new(StringViewArray::from(cols)),
            Arc::new(BinaryViewArray::from_iter_values(payloads.iter().map(Vec::as_slice))),
            Arc::new(Int64Array::from(ts_list)), Arc::new(StringViewArray::from(stages)),
        ],
    )?;

    let fname = dlq_parquet_filename(pipeline_id, table_ord, epoch_id);
    let dst = dlq_dir.join(&fname);
    let tmp = dlq_dir.join(format!("{fname}.tmp"));
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by("DeltaRing-DLQ-v1".into())
        .build();
    write_dlq_parquet_file(&tmp, schema, &batch, props, true, "DLQ parquet writer")?;
    fs::rename(&tmp, &dst)?;
    sync_parent_dir(&dst)?;

    plan_dlq_quota_rotation(dlq_dir, &dst, max_dlq_bytes, already_staged)
}

/// Atomically writes one epoch's structured DLQ rows as Zstd Parquet and applies `max_dlq_bytes`
/// disk-quota rotation immediately, returning the exact count of rotated-out historical DLQ rows.
pub fn write_structured_dlq_parquet(
    dlq_dir: &Path,
    pipeline_id: u32,
    table_ord: u32,
    epoch_id: u64,
    batches: &[StructuredDlqBatch],
    max_dlq_bytes: u64,
    secrets: &[&str],
) -> Result<u64, ConnectorError> {
    let empty = BTreeSet::new();
    let (rows, to_remove) = write_structured_dlq_parquet_staged(
        dlq_dir, pipeline_id, table_ord, epoch_id, batches, max_dlq_bytes, secrets, &empty,
    )?;
    for p in to_remove {
        fs::remove_file(&p)?;
    }
    Ok(rows)
}

pub(crate) fn dlq_filename_sort_key(path: &Path) -> (u64, u32, u32, String) {
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or_default();
    if let Some(stem) = name.strip_prefix("dlq_p").and_then(|s| s.strip_suffix(".parquet")) {
        let mut parts = stem.split('_');
        if let (Some(p), Some(t), Some(e)) = (parts.next(), parts.next(), parts.next()) {
            if let (Ok(pid), Some(ts), Some(es)) = (p.parse::<u32>(), t.strip_prefix('t'), e.strip_prefix('e')) {
                if let (Ok(ord), Ok(ep)) = (ts.parse::<u32>(), es.parse::<u64>()) {
                    return (ep, ord, pid, name.to_string());
                }
            }
        }
    }
    (u64::MAX, u32::MAX, u32::MAX, name.to_string())
}

fn plan_dlq_quota_rotation(
    dlq_dir: &Path,
    keep_file: &Path,
    max_bytes: u64,
    already_staged: &BTreeSet<PathBuf>,
) -> Result<(u64, Vec<PathBuf>), ConnectorError> {
    let mut entries: Vec<(PathBuf, u64)> = Vec::new();
    let mut total_bytes = 0u64;
    for ent in fs::read_dir(dlq_dir)? {
        let ent = ent?;
        let p = ent.path();
        if p.extension().and_then(|e| e.to_str()) == Some("parquet") && !already_staged.contains(&p) {
            let sz = ent.metadata()?.len();
            total_bytes = total_bytes.saturating_add(sz);
            entries.push((p, sz));
        }
    }
    if total_bytes <= max_bytes || entries.len() <= 1 {
        return Ok((0, Vec::new()));
    }
    entries.sort_by_key(|(p, _)| dlq_filename_sort_key(p));
    let mut rotated_rows = 0u64;
    let mut to_remove = Vec::new();
    for (p, sz) in entries {
        if total_bytes <= max_bytes {
            break;
        }
        if p == keep_file {
            continue;
        }
        rotated_rows = rotated_rows.saturating_add(count_parquet_rows(&p)?);
        to_remove.push(p);
        total_bytes = total_bytes.saturating_sub(sz);
    }
    Ok((rotated_rows, to_remove))
}

pub fn count_parquet_rows(path: &Path) -> Result<u64, ConnectorError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| ConnectorError::Protocol(format!("read parquet footer '{}': {e}", path.display())))?;
    let rows: i64 = builder.metadata().row_groups().iter().map(|rg| rg.num_rows()).sum();
    Ok(rows.max(0) as u64)
}

pub fn list_dlq_parquet_files(dlq_dir: &Path) -> Result<Vec<PathBuf>, ConnectorError> {
    if !dlq_dir.is_dir() {
        return Ok(Vec::new());
    }
    let mut files: Vec<PathBuf> = fs::read_dir(dlq_dir)?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("parquet"))
        .collect();
    files.sort_by_key(|p| dlq_filename_sort_key(p));
    Ok(files)
}

/// Reads structured DLQ rows from `dlq_dir`, optionally filtered by table, epoch range, and limit.
pub fn read_dlq_records(
    dlq_dir: &Path,
    table_filter: Option<&str>,
    from_epoch: Option<u64>,
    to_epoch: Option<u64>,
    limit: Option<usize>,
) -> Result<Vec<DlqRecordRow>, ConnectorError> {
    let mut out = Vec::new();
    for path in list_dlq_parquet_files(dlq_dir)? {
        let file = File::open(&path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(|e| ConnectorError::Protocol(format!("open DLQ parquet '{}': {e}", path.display())))?
            .build()
            .map_err(|e| ConnectorError::Protocol(format!("build DLQ reader: {e}")))?;
        for batch_res in reader {
            let b = batch_res?;
            let pids = b.column(0).as_any().downcast_ref::<UInt32Array>().ok_or_else(|| ConnectorError::Protocol("bad pipeline_id col".into()))?;
            let tbls = b.column(1).as_any().downcast_ref::<StringViewArray>().ok_or_else(|| ConnectorError::Protocol("bad table_name col".into()))?;
            let ords = b.column(2).as_any().downcast_ref::<UInt32Array>().ok_or_else(|| ConnectorError::Protocol("bad table_ord col".into()))?;
            let eps = b.column(3).as_any().downcast_ref::<UInt64Array>().ok_or_else(|| ConnectorError::Protocol("bad epoch_id col".into()))?;
            let curs = b.column(4).as_any().downcast_ref::<StringViewArray>().ok_or_else(|| ConnectorError::Protocol("bad source_cursor col".into()))?;
            let codes = b.column(5).as_any().downcast_ref::<StringViewArray>().ok_or_else(|| ConnectorError::Protocol("bad error_code col".into()))?;
            let cols = b.column(6).as_any().downcast_ref::<StringViewArray>().ok_or_else(|| ConnectorError::Protocol("bad error_column col".into()))?;
            let raws = b.column(7).as_any().downcast_ref::<BinaryViewArray>().ok_or_else(|| ConnectorError::Protocol("bad raw_payload col".into()))?;
            let tss = b.column(8).as_any().downcast_ref::<Int64Array>().ok_or_else(|| ConnectorError::Protocol("bad ts_unix_ms col".into()))?;
            let stages = b
                .schema()
                .index_of("dlq_stage")
                .ok()
                .and_then(|idx| b.column(idx).as_any().downcast_ref::<StringViewArray>());

            for r in 0..b.num_rows() {
                let tname = tbls.value(r);
                let ep = eps.value(r);
                if let Some(tf) = table_filter {
                    if tname != tf && !tname.ends_with(&format!(".{tf}")) {
                        continue;
                    }
                }
                if from_epoch.is_some_and(|lo| ep < lo) || to_epoch.is_some_and(|hi| ep > hi) {
                    continue;
                }
                out.push(DlqRecordRow {
                    pipeline_id: pids.value(r),
                    table_name: tname.to_string(),
                    table_ord: ords.value(r),
                    epoch_id: ep,
                    source_cursor: (!curs.is_null(r)).then(|| curs.value(r).to_string()),
                    error_code: codes.value(r).to_string(),
                    error_column: (!cols.is_null(r)).then(|| cols.value(r).to_string()),
                    raw_payload: String::from_utf8_lossy(raws.value(r)).into_owned(),
                    ts_unix_ms: tss.value(r),
                    dlq_stage: stages.and_then(|s| (!s.is_null(r)).then(|| s.value(r).to_string())),
                });
                if limit.is_some_and(|l| out.len() >= l) {
                    return Ok(out);
                }
            }
        }
    }
    Ok(out)
}
