//! Native Local FS / S3 Object-Store Parquet, JSONL & CSV Incremental Source (`lakehouse::files_source`).
//!
//! Operates over [`SyncObjectBackend`] (Local FS or [`S3SyncBackend`], zero `tokio`):
//! - Lexicographic file discovery + glob filter + partition-aware incremental `OpaqueCursor`
//! - Lazy one-file-at-a-time Parquet streaming (locked `parquet 60.2`), chunked JSONL streaming
//!   (`JsonlCodec`), and chunked CSV streaming (`CsvCodec`) with 1-bit `dlq_mask` per-row isolation
//! - Optional `infer_hive_partitions: true` parsing `col=val` path segments into Arrow columns.

#![forbid(unsafe_code)]

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_schema::SchemaRef;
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
use crate::lakehouse::files_hive::inject_hive_into_delta_batch;
use crate::lakehouse::files_hive::{inject_hive_partition_columns, merge_hive_schema};
#[cfg(feature = "formats")]
use crate::lakehouse::files_source_util::{
    build_file_decode_schema, first_jsonl_keys, ActiveCsvFile,
};
use crate::lakehouse::files_source_util::{
    extract_files_resume_cursor, glob_match, infer_csv_schema, infer_jsonl_schema,
    normalize_view_schema, strip_prefix_for_hive, FilesEmitTracker, FilesIncrementalCursor,
    FilesSplitCursor,
};
use crate::lakehouse::storage::{normalize_list_prefix, ObjectMetaInfo, SyncObjectBackend};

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
    backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSourceConfig,
    norm_hive_prefix: String, infer_hive_partitions: bool,
    incremental_mode: bool, incremental_cursor: Option<FilesIncrementalCursor>,
    emit_tracker: FilesEmitTracker,
    discovered_objects: Option<Vec<ObjectMetaInfo>>, scan_hint: usize,
    last_emitted_split_cursor: Option<Vec<u8>>, fallback_schema_key: Option<String>,
    cached_schema: Option<SchemaRef>, prefetched_first: Option<(String, Vec<u8>)>,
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
        let norm_hive_prefix = cfg.prefix.replace('\\', "/").trim_matches('/').to_string();
        Self {
            backend, cfg, norm_hive_prefix, infer_hive_partitions: false, incremental_mode: false,
            incremental_cursor: None, emit_tracker: FilesEmitTracker::default(),
            discovered_objects: None, scan_hint: 0,
            last_emitted_split_cursor: None, fallback_schema_key: None,
            cached_schema: None, prefetched_first: None,
        }
    }

    /// Enables or disables injecting parsed Hive `col=val` path segments into emitted batches.
    pub fn with_infer_hive_partitions(mut self, infer: bool) -> Self {
        self.infer_hive_partitions = infer; self.cached_schema = None; self
    }

    fn ensure_discovered(&mut self) -> Result<&[ObjectMetaInfo], LakehouseError> {
        if self.discovered_objects.is_none() {
            let ext = match self.cfg.format {
                FilesFormatSpec::Parquet => ".parquet", FilesFormatSpec::Csv => ".csv", FilesFormatSpec::Jsonl => ".jsonl",
            };
            let norm_prefix = normalize_list_prefix(&self.cfg.prefix)?;
            let mut matched: Vec<ObjectMetaInfo> = self.backend.list_prefix(&self.cfg.prefix)?.into_iter()
                .filter(|m| norm_prefix.is_empty() || m.key.starts_with(&norm_prefix))
                .filter(|m| match &self.cfg.glob {
                    Some(g) => glob_match(g, &m.key) || m.key.rsplit('/').next().is_some_and(|n| glob_match(g, n)),
                    None => m.key.to_ascii_lowercase().ends_with(ext),
                })
                .collect();
            if self.incremental_mode {
                matched.sort_by(|a, b| {
                    a.last_modified_ms.unwrap_or(i64::MIN).cmp(&b.last_modified_ms.unwrap_or(i64::MIN))
                        .then_with(|| a.key.cmp(&b.key))
                });
            } else {
                matched.sort_by(|a, b| a.key.cmp(&b.key));
            }
            self.fallback_schema_key = matched.first().map(|m| m.key.clone());
            let new_objs: Vec<ObjectMetaInfo> = matched
                .into_iter()
                .filter(|m| self.incremental_cursor.as_ref().is_none_or(|c| c.is_new_object(&m.key, m.last_modified_ms)))
                .collect();
            self.discovered_objects = Some(new_objs);
        }
        Ok(self.discovered_objects.as_deref().expect("discovered"))
    }

    fn resolve_schema(&mut self) -> Result<SchemaRef, LakehouseError> {
        if let Some(ref s) = self.cached_schema { return Ok(Arc::clone(s)); }
        let _ = self.ensure_discovered()?;
        let first_new_key = self.discovered_objects.as_deref().and_then(|v| v.first()).map(|m| m.key.clone());
        let sample_key = first_new_key.clone().or_else(|| self.fallback_schema_key.clone());
        if let Some(explicit) = self.cfg.explicit_schema.clone() {
            let resolved = if self.infer_hive_partitions {
                sample_key.map_or(explicit.clone(), |k| {
                    let hk = strip_prefix_for_hive(&k, &self.norm_hive_prefix);
                    merge_hive_schema(&explicit, &hk)
                })
            } else { explicit };
            self.cached_schema = Some(Arc::clone(&resolved));
            return Ok(resolved);
        }
        let first_key = sample_key.ok_or_else(|| {
            LakehouseError::InvalidInput(format!("no matching files found under '{}' (provide explicit schema for empty prefix)", self.backend.root_uri()))
        })?;
        let raw = self.backend.get(&first_key)?;
        let file_schema = match self.cfg.format {
            FilesFormatSpec::Parquet => normalize_view_schema(ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw.clone()))?.schema().as_ref()),
            FilesFormatSpec::Csv => infer_csv_schema(&raw, self.cfg.delimiter, self.cfg.has_header)?,
            FilesFormatSpec::Jsonl => infer_jsonl_schema(&raw)?,
        };
        let schema = if self.infer_hive_partitions {
            let hk = strip_prefix_for_hive(&first_key, &self.norm_hive_prefix);
            merge_hive_schema(&file_schema, &hk)
        } else { file_schema };
        if first_new_key.as_deref() == Some(first_key.as_str()) {
            self.prefetched_first = Some((first_key, raw));
        }
        self.cached_schema = Some(Arc::clone(&schema));
        Ok(schema)
    }
}

#[cfg(feature = "formats")]
struct ActiveJsonlFile { hive_key: String, raw: Vec<u8>, offset: usize, decode_schema: SchemaRef, inject_hive: bool }

struct FilesSplitIter {
    backend: Arc<dyn SyncObjectBackend>, format: FilesFormatSpec, target_schema: SchemaRef,
    norm_hive_prefix: String, infer_hive_partitions: bool,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] delimiter: u8,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] has_header: bool,
    #[cfg_attr(not(feature = "formats"), allow(dead_code))] null_literal: Option<String>,
    batch_size: usize, pipeline_id: u32, split_id: u64, seq: u32,
    pending_keys: VecDeque<String>, prefetched: Option<(String, Vec<u8>)>,
    active_parquet: Option<(String, ParquetRecordBatchReader)>,
    #[cfg(feature = "formats")] active_jsonl: Option<ActiveJsonlFile>,
    #[cfg(feature = "formats")] active_csv: Option<ActiveCsvFile>,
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
        if file.inject_hive { db = inject_hive_into_delta_batch(db, &file.hive_key, &self.target_schema)?; }
        Ok(Some(db))
    }

    fn take_or_fetch(&mut self, key: &str) -> Result<Vec<u8>, LakehouseError> {
        if self.prefetched.as_ref().is_some_and(|(k, _)| k == key) {
            return Ok(self.prefetched.take().expect("prefetched").1);
        }
        self.backend.get(key)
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
                        let stripped = if self.infer_hive_partitions {
                            strip_prefix_for_hive(&key, &self.norm_hive_prefix)
                        } else { std::borrow::Cow::Borrowed("") };
                        match inject_hive_partition_columns(&rb, &stripped, &self.target_schema) {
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
            #[cfg(feature = "formats")]
            if let Some(mut cf) = self.active_csv.take() {
                match cf.next_chunk(self.batch_size, self.pipeline_id, self.split_id, &self.target_schema) {
                    Ok(Some(db)) => { self.active_csv = Some(cf); return Some(Ok(db)); }
                    Ok(None) => continue,
                    Err(e) => { self.done = true; return Some(Err(e)); }
                }
            }
            let Some(key) = self.pending_keys.pop_front() else { self.done = true; return None; };
            let raw = match self.take_or_fetch(&key) { Ok(b) => b, Err(e) => { self.done = true; return Some(Err(e.into())); } };
            match self.format {
                FilesFormatSpec::Parquet => match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw)).and_then(|b| b.with_batch_size(self.batch_size).build()) {
                    Ok(r) => self.active_parquet = Some((key, r)),
                    Err(e) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                },
                FilesFormatSpec::Csv => {
                    #[cfg(feature = "formats")]
                    {
                        let hive_key = strip_prefix_for_hive(&key, &self.norm_hive_prefix).into_owned();
                        self.active_csv = Some(ActiveCsvFile::open(
                            hive_key, raw, self.delimiter, self.has_header, self.null_literal.clone(),
                            &self.target_schema, self.infer_hive_partitions,
                        ));
                    }
                    #[cfg(not(feature = "formats"))]
                    { self.done = true; return Some(Err(ConnectorError::InvalidInput("CSV files source requires feature 'formats'".into()))); }
                }
                FilesFormatSpec::Jsonl => {
                    #[cfg(feature = "formats")]
                    {
                        let hive_key = strip_prefix_for_hive(&key, &self.norm_hive_prefix).into_owned();
                        let (decode_schema, inject_hive) = if self.infer_hive_partitions {
                            build_file_decode_schema(&self.target_schema, &hive_key, &first_jsonl_keys(&raw))
                        } else { (Arc::clone(&self.target_schema), false) };
                        self.active_jsonl = Some(ActiveJsonlFile { hive_key, raw, offset: 0, decode_schema, inject_hive });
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
        let mut spec = TableSpec::new(self.cfg.table_id.clone(), self.resolve_schema()?, self.cfg.pk_columns.clone());
        spec.properties.insert("deltaring.incremental_lineage".into(), "files".into());
        Ok(spec)
    }
}

impl SplitEnumerator for ObjectStoreFilesSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let parsed_cur: Option<FilesSplitCursor> = match cursor {
            None => None,
            Some(c) => {
                let sc: FilesSplitCursor = serde_json::from_slice(&c.0)
                    .map_err(|e| ConnectorError::Protocol(format!("corrupt files SplitCursor: {e}")))?;
                if !matches!(sc.v, 1 | 2) {
                    return Err(ConnectorError::Protocol(format!("unsupported files SplitCursor version {}", sc.v)));
                }
                Some(sc)
            }
        };
        if !self.incremental_mode && parsed_cur.as_ref().is_some_and(|c| c.is_incremental || c.incremental.is_some()) {
            self.incremental_mode = true;
            self.discovered_objects = None; self.scan_hint = 0; self.last_emitted_split_cursor = None;
            self.emit_tracker.clear();
        }
        let same_as_last = cursor.is_some() && cursor.map(|c| c.0.as_slice()) == self.last_emitted_split_cursor.as_deref();
        let warm_v2_cur = parsed_cur.as_ref().filter(|sc| sc.v == 2 && sc.incremental.is_none() && self.emit_tracker.match_emit_seq(sc).is_some())
            .map(|sc| (sc.last_key.clone(), sc.last_mtime_ms));
        let base_inc = self.incremental_mode.then(|| {
            parsed_cur.as_ref().and_then(|c| c.incremental.clone())
                .or_else(|| self.incremental_cursor.clone()).unwrap_or_else(FilesIncrementalCursor::new_v3)
        });
        let scan_hint = self.scan_hint;
        let objs = self.ensure_discovered()?;
        let found_idx = if let Some(ref inc) = base_inc {
            let start_idx = if same_as_last {
                scan_hint
            } else if let Some((ref lk, lm)) = warm_v2_cur {
                objs.iter().position(|m| m.key == *lk && m.last_modified_ms == lm).map_or(0, |i| i + 1)
            } else { 0 };
            objs.get(start_idx..).and_then(|sl| sl.iter().position(|m| inc.is_new_object(&m.key, m.last_modified_ms))).map(|rel| start_idx + rel)
        } else {
            let idx = parsed_cur.as_ref().map_or(0, |sc| objs.partition_point(|m| m.key.as_str() <= sc.last_key.as_str()));
            (idx < objs.len()).then_some(idx)
        };
        let Some(idx) = found_idx else { return Ok(None); };
        let obj = objs[idx].clone();
        let emit_seq = self.incremental_mode.then(|| self.emit_tracker.record_emitted(&obj.key, obj.last_modified_ms));
        let next_cur_bytes = serde_json::to_vec(&FilesSplitCursor {
            v: 2,
            last_key: obj.key.clone(),
            last_mtime_ms: if self.incremental_mode { obj.last_modified_ms } else { None },
            is_incremental: self.incremental_mode,
            emit_seq,
            incremental: None,
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        self.scan_hint = idx + 1;
        self.last_emitted_split_cursor = Some(next_cur_bytes.clone());
        let payload = serde_json::to_vec(&FilesSplitPayload { keys: vec![obj.key.clone()] }).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: deltaring_core::deterministic_hash64(obj.key.as_bytes()), payload }, SplitCursor(next_cur_bytes))))
    }
    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let objs = self.ensure_discovered()?.to_vec();
        let mut merged = self.incremental_cursor.clone().unwrap_or_else(FilesIncrementalCursor::new_v3);
        if let Some(max_ts) = objs.iter().filter_map(|m| m.last_modified_ms).max() { merged.advance_high_water_mtime(max_ts); }
        for obj in &objs { merged.record_object(&obj.key, obj.last_modified_ms)?; }
        if merged.is_empty() { return Ok(None); }
        Ok(Some(merged.to_opaque()?))
    }
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        self.incremental_mode = true;
        self.incremental_cursor = since.map(FilesIncrementalCursor::from_opaque).transpose()?;
        self.discovered_objects = None; self.scan_hint = 0; self.last_emitted_split_cursor = None;
        self.emit_tracker.clear();
        self.fallback_schema_key = None; self.prefetched_first = None;
        Ok(())
    }
    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        extract_files_resume_cursor(&cursor.0, self.incremental_cursor.as_ref(), &self.emit_tracker)
    }
}

impl SplitReader for ObjectStoreFilesSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: FilesSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let prefetched = if self.prefetched_first.as_ref().is_some_and(|(k, _)| p.keys.iter().any(|pk| pk == k)) {
            self.prefetched_first.take()
        } else {
            None
        };
        Ok(Box::new(FilesSplitIter {
            backend: Arc::clone(&self.backend), format: self.cfg.format, target_schema: Arc::clone(&spec.schema),
            norm_hive_prefix: self.norm_hive_prefix.clone(), infer_hive_partitions: self.infer_hive_partitions, delimiter: self.cfg.delimiter, has_header: self.cfg.has_header,
            null_literal: self.cfg.null_literal.clone(), batch_size: self.cfg.batch_size.max(1),
            pipeline_id: self.cfg.pipeline_id, split_id: split.split_id, seq: 1,
            pending_keys: VecDeque::from(p.keys), prefetched, active_parquet: None,
            #[cfg(feature = "formats")] active_jsonl: None,
            #[cfg(feature = "formats")] active_csv: None,
            done: false,
        }))
    }
}
