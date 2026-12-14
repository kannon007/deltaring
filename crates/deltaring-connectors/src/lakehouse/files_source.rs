//! Native Local FS / S3 Object-Store Parquet & CSV Incremental Source (`lakehouse::files_source`).
//!
//! Operates over [`SyncObjectBackend`] (Local FS or [`S3SyncBackend`], zero `tokio`):
//! - Lexicographic file discovery + glob filter + incremental `OpaqueCursor` (`key > last_key`)
//! - Lazy one-file-at-a-time Parquet streaming (locked `parquet 60.2`) and CSV decoding reusing
//!   M1 `formats::CsvCodec` with 1-bit `dlq_mask` per-row isolation.

use std::collections::VecDeque;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use deltaring_connector::{
    ConnectorError, FilesFormatSpec, NamespaceFilter, OpaqueCursor, SourceCapabilities,
    SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::storage::SyncObjectBackend;

#[derive(Clone, Debug)]
pub struct ObjectStoreFilesSourceConfig {
    pub table_id: TableId,
    pub prefix: String,
    pub glob: Option<String>,
    pub format: FilesFormatSpec,
    pub explicit_schema: Option<SchemaRef>,
    pub pk_columns: Vec<String>,
    pub delimiter: u8,
    pub has_header: bool,
    pub null_literal: Option<String>,
    pub batch_size: usize,
    pub pipeline_id: u32,
}

#[derive(Serialize, Deserialize)]
struct FilesSplitPayload {
    keys: Vec<String>,
}

/// Pure-sync incremental Parquet / CSV object-store source.
pub struct ObjectStoreFilesSource {
    backend: Arc<dyn SyncObjectBackend>,
    cfg: ObjectStoreFilesSourceConfig,
    after_key_excl: Option<String>,
    discovered_keys: Option<Vec<String>>,
    cached_schema: Option<SchemaRef>,
}

impl ObjectStoreFilesSource {
    pub fn new(backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSourceConfig) -> Self {
        Self { backend, cfg, after_key_excl: None, discovered_keys: None, cached_schema: None }
    }

    fn ensure_discovered(&mut self) -> Result<&[String], LakehouseError> {
        if self.discovered_keys.is_none() {
            let ext = match self.cfg.format {
                FilesFormatSpec::Parquet => ".parquet",
                FilesFormatSpec::Csv => ".csv",
            };
            let items = self.backend.list_prefix(&self.cfg.prefix)?;
            let mut keys: Vec<String> = items
                .into_iter()
                .map(|m| m.key)
                .filter(|k| {
                    if let Some(ref g) = self.cfg.glob {
                        glob_match(g, k) || k.rsplit('/').next().is_some_and(|n| glob_match(g, n))
                    } else {
                        k.to_ascii_lowercase().ends_with(ext)
                    }
                })
                .filter(|k| self.after_key_excl.as_deref().is_none_or(|last| k.as_str() > last))
                .collect();
            keys.sort();
            self.discovered_keys = Some(keys);
        }
        Ok(self.discovered_keys.as_deref().expect("discovered"))
    }

    fn resolve_schema(&mut self) -> Result<SchemaRef, LakehouseError> {
        if let Some(ref s) = self.cached_schema {
            return Ok(Arc::clone(s));
        }
        if let Some(ref explicit) = self.cfg.explicit_schema {
            self.cached_schema = Some(Arc::clone(explicit));
            return Ok(Arc::clone(explicit));
        }
        let first_key = self
            .ensure_discovered()?
            .first()
            .cloned()
            .ok_or_else(|| {
                LakehouseError::InvalidInput(format!(
                    "no matching files found under '{}' (provide explicit schema for empty prefix)",
                    self.backend.root_uri()
                ))
            })?;
        let raw = self.backend.get(&first_key)?;
        let schema = match self.cfg.format {
            FilesFormatSpec::Parquet => {
                let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw))?;
                normalize_view_schema(builder.schema().as_ref())
            }
            FilesFormatSpec::Csv => infer_csv_header_schema(&raw, self.cfg.delimiter)?,
        };
        self.cached_schema = Some(Arc::clone(&schema));
        Ok(schema)
    }
}

fn normalize_view_schema(schema: &Schema) -> SchemaRef {
    let fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|f| {
            let dt = match f.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => DataType::Utf8View,
                DataType::Binary | DataType::LargeBinary => DataType::BinaryView,
                other => other.clone(),
            };
            Field::new(f.name(), dt, f.is_nullable()).with_metadata(f.metadata().clone())
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn cast_batch_to_view_schema(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, LakehouseError> {
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        let idx = batch.schema().index_of(tf.name()).map_err(|_| {
            LakehouseError::InvalidInput(format!("file column '{}' missing from schema", tf.name()))
        })?;
        let c = batch.column(idx);
        if c.data_type() == tf.data_type() {
            cols.push(Arc::clone(c));
        } else {
            cols.push(cast_with_options(c, tf.data_type(), &opts)?);
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(target), cols)?)
}

fn infer_csv_header_schema(raw: &[u8], delim: u8) -> Result<SchemaRef, LakehouseError> {
    let text = std::str::from_utf8(raw)
        .map_err(|_| LakehouseError::InvalidInput("CSV file is not valid UTF-8".into()))?;
    let first_line = text
        .lines()
        .find(|l| !l.trim().is_empty())
        .ok_or_else(|| LakehouseError::InvalidInput("empty CSV file cannot infer schema".into()))?;
    let fields: Vec<Field> = first_line
        .split(delim as char)
        .enumerate()
        .map(|(i, col)| {
            let clean = col.trim().trim_matches('"');
            let name = if clean.is_empty() { format!("col_{i}") } else { clean.to_string() };
            Field::new(name, DataType::Utf8View, true)
        })
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

fn glob_match(pat: &str, text: &str) -> bool {
    let (p, t) = (pat.as_bytes(), text.as_bytes());
    let (mut pi, mut ti, mut star, mut m) = (0usize, 0usize, None, 0usize);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == t[ti] || p[pi] == b'?') {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star = Some(pi);
            pi += 1;
            m = ti;
        } else if let Some(sp) = star {
            pi = sp + 1;
            m += 1;
            ti = m;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

struct FilesSplitIter {
    backend: Arc<dyn SyncObjectBackend>,
    format: FilesFormatSpec,
    target_schema: SchemaRef,
    delimiter: u8,
    has_header: bool,
    null_literal: Option<String>,
    batch_size: usize,
    pipeline_id: u32,
    split_id: u64,
    seq: u32,
    pending_keys: VecDeque<String>,
    active_parquet: Option<ParquetRecordBatchReader>,
    done: bool,
}

impl FilesSplitIter {
    fn decode_csv_file(&mut self, raw: &[u8]) -> Result<Option<DeltaBatch>, ConnectorError> {
        #[cfg(feature = "formats")]
        {
            use crate::formats::{CsvCodec, StreamFormatCodec};
            let codec = CsvCodec {
                delimiter: self.delimiter,
                quote: b'"',
                escape: None,
                has_header: self.has_header,
                null_literal: self.null_literal.clone(),
            };
            let cb = codec.decode_batch(
                &[(raw, 0)],
                &self.target_schema,
                self.pipeline_id,
                1,
                self.split_id + 1,
            )?;
            if cb.batch.num_rows() == 0 {
                return Ok(None);
            }
            Ok(Some(cb.batch))
        }
        #[cfg(not(feature = "formats"))]
        {
            let _ = raw;
            Err(ConnectorError::InvalidInput("CSV files source requires feature 'formats'".into()))
        }
    }
}

impl Iterator for FilesSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done { return None; }
        loop {
            if let Some(mut reader) = self.active_parquet.take() {
                match reader.next() {
                    Some(Ok(rb)) => {
                        self.active_parquet = Some(reader);
                        if rb.num_rows() == 0 { continue; }
                        match cast_batch_to_view_schema(&rb, &self.target_schema) {
                            Ok(casted) => {
                                let env = FrameEnvelope::new_data(
                                    self.pipeline_id, 1, 0, self.split_id + 1, 0, self.seq, casted.num_rows() as u32,
                                );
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
            let Some(key) = self.pending_keys.pop_front() else { self.done = true; return None; };
            let raw = match self.backend.get(&key) {
                Ok(b) => b,
                Err(e) => { self.done = true; return Some(Err(e.into())); }
            };
            match self.format {
                FilesFormatSpec::Parquet => {
                    match ParquetRecordBatchReaderBuilder::try_new(Bytes::from(raw))
                        .and_then(|b| b.with_batch_size(self.batch_size).build())
                    {
                        Ok(r) => self.active_parquet = Some(r),
                        Err(e) => { self.done = true; return Some(Err(LakehouseError::from(e).into())); }
                    }
                }
                FilesFormatSpec::Csv => match self.decode_csv_file(&raw) {
                    Ok(Some(batch)) => return Some(Ok(batch)),
                    Ok(None) => continue,
                    Err(e) => { self.done = true; return Some(Err(e)); }
                },
            }
        }
    }
}

impl SourceMetadata for ObjectStoreFilesSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: false, supports_exported_snapshot: true,
            emits_full_before_image: false, emits_unchanged_large_cols: true,
        }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.cfg.table_id.clone()])
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if table != &self.cfg.table_id {
            return Err(ConnectorError::InvalidInput("files source table mismatch".into()));
        }
        let schema = self.resolve_schema()?;
        Ok(TableSpec::new(self.cfg.table_id.clone(), schema, self.cfg.pk_columns.clone()))
    }
}

impl SplitEnumerator for ObjectStoreFilesSource {
    fn next_split(
        &mut self,
        _: &TableSpec,
        cursor: Option<&SplitCursor>,
        _target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let start = cursor.map_or(Ok(0usize), |c| {
            c.0.as_slice()
                .try_into()
                .map(|a| u64::from_le_bytes(a) as usize)
                .map_err(|_| ConnectorError::Protocol("corrupt files SplitCursor".into()))
        })?;
        let keys = self.ensure_discovered()?;
        if start >= keys.len() {
            return Ok(None);
        }
        let end = (start + 1).min(keys.len());
        let payload = serde_json::to_vec(&FilesSplitPayload { keys: keys[start..end].to_vec() })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((
            SplitDesc { split_id: start as u64, payload },
            SplitCursor((end as u64).to_le_bytes().to_vec()),
        )))
    }

    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let keys = self.ensure_discovered()?;
        Ok(keys.last().map(|k| OpaqueCursor::opaque_token(k.as_bytes().to_vec())))
    }

    fn configure_incremental_from(
        &mut self,
        _: &TableId,
        since: Option<&OpaqueCursor>,
    ) -> Result<(), ConnectorError> {
        if let Some(cur) = since {
            let s = String::from_utf8(cur.raw_bytes().to_vec())
                .map_err(|_| ConnectorError::Protocol("non-UTF8 files incremental cursor".into()))?;
            self.after_key_excl = Some(s);
            self.discovered_keys = None;
        }
        Ok(())
    }
}

impl SplitReader for ObjectStoreFilesSource {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: FilesSplitPayload =
            serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Box::new(FilesSplitIter {
            backend: Arc::clone(&self.backend),
            format: self.cfg.format,
            target_schema: Arc::clone(&spec.schema),
            delimiter: self.cfg.delimiter,
            has_header: self.cfg.has_header,
            null_literal: self.cfg.null_literal.clone(),
            batch_size: self.cfg.batch_size.max(1),
            pipeline_id: self.cfg.pipeline_id,
            split_id: split.split_id,
            seq: 1,
            pending_keys: VecDeque::from(p.keys),
            active_parquet: None,
            done: false,
        }))
    }
}
