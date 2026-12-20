//! Native Local FS / S3 Object-Store Parquet, JSONL & CSV Incremental Source (`lakehouse::files_source`).
//!
//! Operates over [`SyncObjectBackend`] (Local FS or [`S3SyncBackend`], zero `tokio`):
//! - Lexicographic file discovery + glob filter + incremental `OpaqueCursor` (`key > last_key`)
//! - Lazy one-file-at-a-time Parquet streaming (locked `parquet 60.2`), chunked JSONL streaming
//!   (`JsonlCodec`), and CSV decoding (`CsvCodec`) with 1-bit `dlq_mask` per-row isolation
//! - Optional `infer_hive_partitions: true` parsing `col=val` path segments into Arrow columns.

#![forbid(unsafe_code)]

#[cfg(feature = "formats")]
use std::collections::HashSet;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use deltaring_connector::{
    columns_to_arrow_schema, ConnectorError, FilesFormatSpec, FilesSinkConfig, FilesSourceConfig,
    NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
#[cfg(feature = "formats")]
use crate::lakehouse::files_hive::{inject_hive_into_delta_batch, parse_hive_path_segments};
use crate::lakehouse::files_hive::{inject_hive_partition_columns, merge_hive_schema};
use crate::lakehouse::storage::SyncObjectBackend;

#[derive(Clone, Debug)]
pub struct ObjectStoreFilesSourceConfig {
    pub table_id: TableId, pub prefix: String, pub glob: Option<String>, pub format: FilesFormatSpec,
    pub explicit_schema: Option<SchemaRef>, pub pk_columns: Vec<String>, pub delimiter: u8,
    pub has_header: bool, pub null_literal: Option<String>, pub batch_size: usize, pub pipeline_id: u32,
}

#[derive(Serialize, Deserialize)]
struct FilesSplitPayload { keys: Vec<String> }

/// Pure-sync incremental Parquet / JSONL / CSV object-store source.
pub struct ObjectStoreFilesSource {
    backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSourceConfig, infer_hive_partitions: bool,
    after_key_excl: Option<String>, discovered_keys: Option<Vec<String>>, cached_schema: Option<SchemaRef>,
}

impl ObjectStoreFilesSource {
    pub fn from_source_config(backend: Arc<dyn SyncObjectBackend>, c: &FilesSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        let explicit_schema = if c.schema.is_empty() { None } else { Some(columns_to_arrow_schema(&c.schema)?) };
        let delim = c.delimiter.as_deref().and_then(|s| s.as_bytes().first().copied()).unwrap_or(b',');
        Ok(Self::new(backend, ObjectStoreFilesSourceConfig {
            table_id: TableId::new(&c.namespace, &c.table), prefix: c.prefix.clone(), glob: c.glob.clone(),
            format: c.format, explicit_schema, pk_columns: c.pk_columns.clone(), delimiter: delim,
            has_header: c.has_header, null_literal: c.null_literal.clone(), batch_size: c.batch_size, pipeline_id,
        }).with_infer_hive_partitions(c.infer_hive_partitions))
    }

    pub fn from_sink_config(backend: Arc<dyn SyncObjectBackend>, c: &FilesSinkConfig, target: &TableId, pk_columns: &[String], pipeline_id: u32) -> Result<Self, ConnectorError> {
        let delim = c.delimiter.as_deref().and_then(|s| s.as_bytes().first().copied()).unwrap_or(b',');
        Ok(Self::new(backend, ObjectStoreFilesSourceConfig {
            table_id: target.clone(), prefix: c.prefix.clone(), glob: None, format: c.format,
            explicit_schema: None, pk_columns: pk_columns.to_vec(), delimiter: delim,
            has_header: c.write_header, null_literal: c.null_literal.clone(), batch_size: 4096, pipeline_id,
        }).with_infer_hive_partitions(c.exclude_partition_cols && !c.partition_by.is_empty()))
    }

    pub fn new(backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSourceConfig) -> Self {
        Self { backend, cfg, infer_hive_partitions: false, after_key_excl: None, discovered_keys: None, cached_schema: None }
    }

    /// Enables or disables injecting parsed Hive `col=val` path segments into emitted batches.
    pub fn with_infer_hive_partitions(mut self, infer: bool) -> Self {
        self.infer_hive_partitions = infer; self.cached_schema = None; self
    }

    fn ensure_discovered(&mut self) -> Result<&[String], LakehouseError> {
        if self.discovered_keys.is_none() {
            let ext = match self.cfg.format {
                FilesFormatSpec::Parquet => ".parquet", FilesFormatSpec::Csv => ".csv", FilesFormatSpec::Jsonl => ".jsonl",
            };
            let mut keys: Vec<String> = self.backend.list_prefix(&self.cfg.prefix)?.into_iter().map(|m| m.key)
                .filter(|k| match &self.cfg.glob {
                    Some(g) => glob_match(g, k) || k.rsplit('/').next().is_some_and(|n| glob_match(g, n)),
                    None => k.to_ascii_lowercase().ends_with(ext),
                })
                .filter(|k| self.after_key_excl.as_deref().is_none_or(|last| k.as_str() > last))
                .collect();
            keys.sort();
            self.discovered_keys = Some(keys);
        }
        Ok(self.discovered_keys.as_deref().expect("discovered"))
    }

    fn resolve_schema(&mut self) -> Result<SchemaRef, LakehouseError> {
        if let Some(ref s) = self.cached_schema { return Ok(Arc::clone(s)); }
        if let Some(explicit) = self.cfg.explicit_schema.clone() {
            let resolved = if self.infer_hive_partitions {
                self.ensure_discovered()?.first().cloned().map_or(explicit.clone(), |k| merge_hive_schema(&explicit, &k))
            } else { explicit };
            self.cached_schema = Some(Arc::clone(&resolved));
            return Ok(resolved);
        }
        let first_key = self.ensure_discovered()?.first().cloned().ok_or_else(|| {
            LakehouseError::InvalidInput(format!("no matching files found under '{}' (provide explicit schema for empty prefix)", self.backend.root_uri()))
        })?;
        let raw = self.backend.get(&first_key)?;
        let file_schema = match self.cfg.format {
            FilesFormatSpec::Parquet => normalize_view_schema(ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw))?.schema().as_ref()),
            FilesFormatSpec::Csv => infer_csv_header_schema(&raw, self.cfg.delimiter)?,
            FilesFormatSpec::Jsonl => infer_jsonl_schema(&raw)?,
        };
        let schema = if self.infer_hive_partitions { merge_hive_schema(&file_schema, &first_key) } else { file_schema };
        self.cached_schema = Some(Arc::clone(&schema));
        Ok(schema)
    }
}

fn normalize_view_schema(schema: &Schema) -> SchemaRef {
    Arc::new(Schema::new(schema.fields().iter().map(|f| {
        let dt = match f.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
            DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
            other => other.clone(),
        };
        Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone())
    }).collect::<Vec<_>>()))
}

fn infer_csv_header_schema(raw: &[u8], delim: u8) -> Result<SchemaRef, LakehouseError> {
    let text = std::str::from_utf8(raw).map_err(|_| LakehouseError::InvalidInput("CSV file is not valid UTF-8".into()))?;
    let first = text.lines().find(|l| !l.trim().is_empty()).ok_or_else(|| LakehouseError::InvalidInput("empty CSV file cannot infer schema".into()))?;
    Ok(Arc::new(Schema::new(first.split(delim as char).enumerate().map(|(i, col)| {
        let clean = col.trim().trim_matches('"');
        Field::new(if clean.is_empty() { format!("col_{i}") } else { clean.to_string() }, DataType::Utf8View, true)
    }).collect::<Vec<_>>())))
}

fn infer_jsonl_schema(raw: &[u8]) -> Result<SchemaRef, LakehouseError> {
    let (mut ordered, mut idx_map, mut valid_objs) = (Vec::<(String, Option<DataType>)>::new(), HashMap::<String, usize>::new(), 0usize);
    for line in raw.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l)) {
        if line.iter().all(|b| b.is_ascii_whitespace()) { continue; }
        let Ok(serde_json::Value::Object(map)) = serde_json::from_slice::<serde_json::Value>(line) else { continue };
        valid_objs += 1;
        for (k, v) in map {
            let dt = match v {
                serde_json::Value::Null => None, serde_json::Value::Bool(_) => Some(DataType::Boolean),
                serde_json::Value::Number(n) if n.is_i64() => Some(DataType::Int64),
                serde_json::Value::Number(n) if n.is_u64() => Some(DataType::UInt64),
                serde_json::Value::Number(_) => Some(DataType::Float64), _ => Some(DataType::Utf8View),
            };
            if let Some(&pos) = idx_map.get(&k) {
                ordered[pos].1 = match (ordered[pos].1.clone(), dt) {
                    (None, x) | (x, None) => x, (Some(a), Some(b)) if a == b => Some(a),
                    (Some(DataType::Int64), Some(DataType::Float64)) | (Some(DataType::Float64), Some(DataType::Int64)) => Some(DataType::Float64),
                    _ => Some(DataType::Utf8View),
                };
            } else { idx_map.insert(k.clone(), ordered.len()); ordered.push((k, dt)); }
        }
        if valid_objs >= 16 { break; }
    }
    if valid_objs == 0 || ordered.is_empty() {
        return Err(LakehouseError::InvalidInput("empty or malformed JSONL file cannot infer schema (provide explicit schema)".into()));
    }
    Ok(Arc::new(Schema::new(ordered.into_iter().map(|(k, dt)| Field::new(k, dt.unwrap_or(DataType::Utf8View), true)).collect::<Vec<_>>())))
}

#[cfg(feature = "formats")]
fn build_file_decode_schema(target: &SchemaRef, rel_key: &str, present: &HashSet<String>) -> (SchemaRef, bool) {
    let hive_cols: HashSet<String> = parse_hive_path_segments(rel_key).into_iter().map(|(k, _)| k).collect();
    if hive_cols.is_empty() { return (Arc::clone(target), false); }
    let fields: Vec<Arc<Field>> = target.fields().iter().filter(|f| !hive_cols.contains(f.name()) || present.contains(f.name())).cloned().collect();
    if fields.len() == target.fields().len() || fields.is_empty() { (Arc::clone(target), false) }
    else { (Arc::new(Schema::new_with_metadata(fields, target.metadata().clone())), true) }
}

#[cfg(feature = "formats")]
fn first_jsonl_keys(raw: &[u8]) -> HashSet<String> {
    raw.split(|&b| b == b'\n').map(|l| l.strip_suffix(b"\r").unwrap_or(l))
        .filter(|l| !l.iter().all(|b| b.is_ascii_whitespace()))
        .find_map(|l| match serde_json::from_slice::<serde_json::Value>(l).ok()? {
            serde_json::Value::Object(m) => Some(m.into_iter().map(|(k, _)| k).collect()), _ => None,
        }).unwrap_or_default()
}

#[cfg(feature = "formats")]
fn csv_present_columns(raw: &[u8], delim: u8, has_header: bool, target: &SchemaRef, rel_key: &str) -> HashSet<String> {
    let Ok(text) = std::str::from_utf8(raw) else { return HashSet::new() };
    let Some(first) = text.lines().find(|l| !l.trim().is_empty()) else { return HashSet::new() };
    if has_header { return first.split(delim as char).map(|c| c.trim().trim_matches('"').to_string()).collect(); }
    let hive_cols: HashSet<String> = parse_hive_path_segments(rel_key).into_iter().map(|(k, _)| k).collect();
    let hive_in_target = target.fields().iter().filter(|f| hive_cols.contains(f.name())).count();
    if first.split(delim as char).count() + hive_in_target == target.fields().len() { HashSet::new() }
    else { target.fields().iter().map(|f| f.name().clone()).collect() }
}

fn glob_match(pat: &str, text: &str) -> bool {
    let ((p, t), (mut pi, mut ti, mut star, mut m)) = ((pat.as_bytes(), text.as_bytes()), (0usize, 0usize, None, 0usize));
    while ti < t.len() {
        if pi < p.len() && (p[pi] == t[ti] || p[pi] == b'?') { pi += 1; ti += 1; }
        else if pi < p.len() && p[pi] == b'*' { star = Some(pi); pi += 1; m = ti; }
        else if let Some(sp) = star { pi = sp + 1; m += 1; ti = m; }
        else { return false; }
    }
    while pi < p.len() && p[pi] == b'*' { pi += 1; }
    pi == p.len()
}

#[cfg(feature = "formats")]
struct ActiveJsonlFile { key: String, raw: Vec<u8>, offset: usize, decode_schema: SchemaRef, inject_hive: bool }

struct FilesSplitIter {
    backend: Arc<dyn SyncObjectBackend>, format: FilesFormatSpec, target_schema: SchemaRef,
    infer_hive_partitions: bool,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] delimiter: u8,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] has_header: bool,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] null_literal: Option<String>,
    batch_size: usize, pipeline_id: u32, split_id: u64, seq: u32,
    pending_keys: VecDeque<String>, active_parquet: Option<(String, ParquetRecordBatchReader)>,
    #[cfg(feature = "formats")] active_jsonl: Option<ActiveJsonlFile>,
    done: bool,
}

impl FilesSplitIter {
    #[cfg(feature = "formats")]
    fn next_jsonl_chunk(&mut self, file: &mut ActiveJsonlFile) -> Result<Option<DeltaBatch>, ConnectorError> {
        use crate::formats::{JsonlCodec, StreamFormatCodec};
        let mut lines: Vec<(&[u8], i64)> = Vec::with_capacity(self.batch_size.min(1024));
        while file.offset < file.raw.len() && lines.len() < self.batch_size {
            let start = file.offset;
            let end = match file.raw[start..].iter().position(|&b| b == b'\n') {
                Some(p) => { file.offset = start + p + 1; start + p }
                None => { file.offset = file.raw.len(); file.raw.len() }
            };
            let slice = file.raw[start..end].strip_suffix(b"\r").unwrap_or(&file.raw[start..end]);
            if !slice.iter().all(|b| b.is_ascii_whitespace()) { lines.push((slice, 0)); }
        }
        if lines.is_empty() { return Ok(None); }
        let mut db = JsonlCodec.decode_batch(&lines, &file.decode_schema, self.pipeline_id, 1, self.split_id + 1)?.batch;
        if file.inject_hive { db = inject_hive_into_delta_batch(db, &file.key, &self.target_schema)?; }
        Ok(Some(db))
    }

    fn decode_csv_file(&mut self, key: &str, raw: &[u8]) -> Result<Option<DeltaBatch>, ConnectorError> {
        #[cfg(feature = "formats")]
        {
            use crate::formats::{CsvCodec, StreamFormatCodec};
            let (decode_schema, inject_hive) = if self.infer_hive_partitions {
                build_file_decode_schema(&self.target_schema, key, &csv_present_columns(raw, self.delimiter, self.has_header, &self.target_schema, key))
            } else { (Arc::clone(&self.target_schema), false) };
            let codec = CsvCodec { delimiter: self.delimiter, quote: b'"', escape: None, has_header: self.has_header, null_literal: self.null_literal.clone() };
            let mut db = codec.decode_batch(&[(raw, 0)], &decode_schema, self.pipeline_id, 1, self.split_id + 1)?.batch;
            if db.num_rows() == 0 { return Ok(None); }
            if inject_hive { db = inject_hive_into_delta_batch(db, key, &self.target_schema)?; }
            Ok(Some(db))
        }
        #[cfg(not(feature = "formats"))]
        { let _ = (key, raw); Err(ConnectorError::InvalidInput("CSV files source requires feature 'formats'".into())) }
    }
}

impl Iterator for FilesSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done { return None; }
        loop {
            if let Some((key, mut reader)) = self.active_parquet.take() {
                match reader.next() {
                    Some(Ok(rb)) => {
                        self.active_parquet = Some((key.clone(), reader));
                        if rb.num_rows() == 0 { continue; }
                        let hive_key = if self.infer_hive_partitions { key.as_str() } else { "" };
                        match inject_hive_partition_columns(&rb, hive_key, &self.target_schema) {
                            Ok(casted) => {
                                let env = FrameEnvelope::new_data(self.pipeline_id, 1, 0, self.split_id + 1, 0, self.seq, casted.num_rows() as u32);
                                self.seq = self.seq.saturating_add(1);
                                return Some(DeltaBatch::try_new(env, casted, None, None).map_err(Into::into));
                            }
                            Err(e) => { self.done = true; return Some(Err(e.into())); }
                        }
                    }
                    Some(Err(e)) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                    None => continue,
                }
            }
            #[cfg(feature = "formats")]
            if let Some(mut jf) = self.active_jsonl.take() {
                match self.next_jsonl_chunk(&mut jf) {
                    Ok(Some(db)) => { self.active_jsonl = Some(jf); return Some(Ok(db)); }
                    Ok(None) => continue,
                    Err(e) => { self.done = true; return Some(Err(e)); }
                }
            }
            let Some(key) = self.pending_keys.pop_front() else { self.done = true; return None; };
            let raw = match self.backend.get(&key) { Ok(b) => b, Err(e) => { self.done = true; return Some(Err(e.into())); } };
            match self.format {
                FilesFormatSpec::Parquet => match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw)).and_then(|b| b.with_batch_size(self.batch_size).build()) {
                    Ok(r) => self.active_parquet = Some((key, r)),
                    Err(e) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                },
                FilesFormatSpec::Csv => match self.decode_csv_file(&key, &raw) {
                    Ok(Some(batch)) => return Some(Ok(batch)),
                    Ok(None) => continue,
                    Err(e) => { self.done = true; return Some(Err(e)); }
                },
                FilesFormatSpec::Jsonl => {
                    #[cfg(feature = "formats")]
                    {
                        let (decode_schema, inject_hive) = if self.infer_hive_partitions {
                            build_file_decode_schema(&self.target_schema, &key, &first_jsonl_keys(&raw))
                        } else { (Arc::clone(&self.target_schema), false) };
                        self.active_jsonl = Some(ActiveJsonlFile { key, raw, offset: 0, decode_schema, inject_hive });
                    }
                    #[cfg(not(feature = "formats"))]
                    { self.done = true; return Some(Err(ConnectorError::InvalidInput("JSONL files source requires feature 'formats'".into()))); }
                }
            }
        }
    }
}

impl SourceMetadata for ObjectStoreFilesSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: true, emits_full_before_image: false, emits_unchanged_large_cols: true }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(vec![self.cfg.table_id.clone()]) }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.cfg.table_id { return Err(ConnectorError::InvalidInput("files source table mismatch".into())); }
        Ok(TableSpec::new(self.cfg.table_id.clone(), self.resolve_schema()?, self.cfg.pk_columns.clone()))
    }
}

impl SplitEnumerator for ObjectStoreFilesSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let start = cursor.map_or(Ok(0usize), |c| c.0.as_slice().try_into().map(|a| u64::from_le_bytes(a) as usize).map_err(|_| ConnectorError::Protocol("corrupt files SplitCursor".into())))?;
        let keys = self.ensure_discovered()?;
        if start >= keys.len() { return Ok(None); }
        let end = (start + 1).min(keys.len());
        let payload = serde_json::to_vec(&FilesSplitPayload { keys: keys[start..end].to_vec() }).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: start as u64, payload }, SplitCursor((end as u64).to_le_bytes().to_vec()))))
    }
    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(self.ensure_discovered()?.last().map(|k| OpaqueCursor::opaque_token(k.as_bytes().to_vec())))
    }
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        if let Some(cur) = since {
            self.after_key_excl = Some(String::from_utf8(cur.raw_bytes().to_vec()).map_err(|_| ConnectorError::Protocol("non-UTF8 files incremental cursor".into()))?);
            self.discovered_keys = None;
        }
        Ok(())
    }
}

impl SplitReader for ObjectStoreFilesSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: FilesSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Box::new(FilesSplitIter {
            backend: Arc::clone(&self.backend), format: self.cfg.format, target_schema: Arc::clone(&spec.schema),
            infer_hive_partitions: self.infer_hive_partitions, delimiter: self.cfg.delimiter, has_header: self.cfg.has_header,
            null_literal: self.cfg.null_literal.clone(), batch_size: self.cfg.batch_size.max(1),
            pipeline_id: self.cfg.pipeline_id, split_id: split.split_id, seq: 1,
            pending_keys: VecDeque::from(p.keys), active_parquet: None,
            #[cfg(feature = "formats")] active_jsonl: None,
            done: false,
        }))
    }
}
