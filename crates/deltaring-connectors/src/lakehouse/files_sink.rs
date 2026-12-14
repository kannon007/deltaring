//! Native Local FS / S3 Object-Store Partitioned Rolling Parquet & CSV Sink (`lakehouse::files_sink`).
//!
//! Operates over [`SyncObjectBackend`] (Local FS or [`S3SyncBackend`], zero `tokio`):
//! - Hive-style `col=val` partitioning (`partition_by`), row/byte rolling (`max_rows_per_file`,
//!   `max_bytes_per_file`), and deterministic idempotent filenames with `head` duplicate check +
//!   `put_if_absent` atomic CAS.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_connector::{
    CommitGuarantee, ConnectorError, FilesFormatSpec, PreparedToken, SinkCapabilities, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_core::deterministic_hash64;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::http_sync::uri_encode_component;
use crate::lakehouse::storage::{normalize_rel_path, SyncObjectBackend};

#[derive(Clone, Debug)]
pub struct ObjectStoreFilesSinkConfig {
    pub table_id: TableId,
    pub prefix: String,
    pub format: FilesFormatSpec,
    pub partition_by: Vec<String>,
    pub max_rows_per_file: usize,
    pub max_bytes_per_file: usize,
    pub delimiter: u8,
    pub write_header: bool,
    pub null_literal: Option<String>,
    pub pipeline_id: u32,
}

#[derive(Serialize, Deserialize)]
struct FilesToken {
    epoch_id: u64,
    noop: bool,
}

/// Pure-sync Local FS / S3 partitioned rolling Parquet & CSV sink.
pub struct ObjectStoreFilesSink {
    backend: Arc<dyn SyncObjectBackend>,
    cfg: ObjectStoreFilesSinkConfig,
    table_ord: u32,
    schema: Option<SchemaRef>,
    staged: Vec<RecordBatch>,
    prepared: Option<(u64, Vec<RecordBatch>)>,
    last_written_keys: Vec<String>,
}

impl ObjectStoreFilesSink {
    pub fn new(backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSinkConfig) -> Self {
        let ord = ((deterministic_hash64(cfg.table_id.canonical_key().as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        Self {
            backend,
            cfg,
            table_ord: ord,
            schema: None,
            staged: Vec::new(),
            prepared: None,
            last_written_keys: Vec::new(),
        }
    }

    pub fn last_written_keys(&self) -> &[String] {
        &self.last_written_keys
    }

    fn caps(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas,
            accepts_ordered_op_stream: false,
            supports_upsert: false,
            supports_delete_by_key: false,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }

    fn partition_key_for_row(&self, batch: &RecordBatch, row: usize) -> Result<String, LakehouseError> {
        let mut segs = Vec::with_capacity(self.cfg.partition_by.len());
        for col_name in &self.cfg.partition_by {
            let idx = batch.schema().index_of(col_name).map_err(|_| {
                LakehouseError::InvalidInput(format!("files sink partition column '{col_name}' missing"))
            })?;
            let val_s = format_scalar_for_dir(batch.column(idx).as_ref(), row)?;
            segs.push(format!("{col_name}={val_s}"));
        }
        Ok(segs.join("/"))
    }

    fn split_by_partitions(&self, batch: &RecordBatch) -> Result<Vec<(String, RecordBatch)>, LakehouseError> {
        if self.cfg.partition_by.is_empty() {
            return Ok(vec![(String::new(), batch.clone())]);
        }
        let mut groups: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for r in 0..batch.num_rows() {
            let key = self.partition_key_for_row(batch, r)?;
            groups.entry(key).or_default().push(r as u32);
        }
        let mut out = Vec::with_capacity(groups.len());
        for (dir, idxs) in groups {
            let sub = take_record_batch(batch, &UInt32Array::from(idxs))?;
            out.push((dir, sub));
        }
        Ok(out)
    }

    fn encode_file_bytes(&self, batch: &RecordBatch) -> Result<Vec<u8>, LakehouseError> {
        match self.cfg.format {
            FilesFormatSpec::Parquet => {
                let slice = [batch.clone()];
                let (bytes, _) = export_batches_to_parquet_with_metadata(
                    &slice,
                    ParquetFloatEncoding::ByteStreamSplit,
                    true,
                )?
                .ok_or_else(|| LakehouseError::InvalidInput("empty parquet output".into()))?;
                Ok(bytes)
            }
            FilesFormatSpec::Csv => self.encode_csv_bytes(batch),
        }
    }

    fn encode_csv_bytes(&self, batch: &RecordBatch) -> Result<Vec<u8>, LakehouseError> {
        #[cfg(feature = "formats")]
        {
            use crate::formats::{CsvCodec, StreamFormatCodec};
            use deltaring_connector::ChangelogBatch;
            use deltaring_core::{DeltaBatch, FrameEnvelope};
            let mut out = Vec::new();
            if self.cfg.write_header {
                let hdr: Vec<String> = batch.schema().fields().iter().map(|f| f.name().clone()).collect();
                let sep = (self.cfg.delimiter as char).to_string();
                out.extend_from_slice(hdr.join(&sep).as_bytes());
                out.push(b'\n');
            }
            let codec = CsvCodec {
                delimiter: self.cfg.delimiter,
                quote: b'"',
                escape: None,
                has_header: false,
                null_literal: self.cfg.null_literal.clone(),
            };
            let env = FrameEnvelope::new_data(self.cfg.pipeline_id, 1, 0, 1, 0, 1, batch.num_rows() as u32);
            let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, batch.clone(), None, None)?);
            let msgs = codec.encode_batch(&cb, &[])?;
            for m in msgs {
                if let Some(v) = m.value {
                    out.extend_from_slice(&v);
                    out.push(b'\n');
                }
            }
            Ok(out)
        }
        #[cfg(not(feature = "formats"))]
        {
            let _ = batch;
            Err(LakehouseError::InvalidInput("CSV files sink requires feature 'formats'".into()))
        }
    }

    fn write_epoch_files(&mut self, epoch_id: u64, batches: &[RecordBatch]) -> Result<(u64, bool), LakehouseError> {
        let non_empty: Vec<RecordBatch> = batches.iter().filter(|b| b.num_rows() > 0).cloned().collect();
        if non_empty.is_empty() {
            return Ok((0, false));
        }
        let schema = non_empty[0].schema();
        let combined = concat_batches(&schema, &non_empty)?;
        let parts = self.split_by_partitions(&combined)?;
        let norm_prefix = normalize_rel_path(&self.cfg.prefix)?;
        let ext = match self.cfg.format {
            FilesFormatSpec::Parquet => "parquet",
            FilesFormatSpec::Csv => "csv",
        };
        let max_rows = self.cfg.max_rows_per_file.max(1);
        let max_bytes = self.cfg.max_bytes_per_file.max(1024);

        let mut total_rows = 0u64;
        let mut all_skipped = true;
        let mut written_keys = Vec::new();
        let mut file_idx = 0u32;

        for (pdir, part_batch) in parts {
            let mut offset = 0usize;
            while offset < part_batch.num_rows() {
                let mut take = (part_batch.num_rows() - offset).min(max_rows);
                let mut slice = part_batch.slice(offset, take);
                let mut payload = self.encode_file_bytes(&slice)?;
                while payload.len() > max_bytes && take > 1 {
                    take = (take / 2).max(1);
                    slice = part_batch.slice(offset, take);
                    payload = self.encode_file_bytes(&slice)?;
                }
                let fname = format!(
                    "part_p{}_t{}_e{epoch_id:012}_{file_idx:04}.{ext}",
                    self.cfg.pipeline_id, self.table_ord
                );
                let rel = match (norm_prefix.is_empty(), pdir.is_empty()) {
                    (true, true) => fname,
                    (false, true) => format!("{norm_prefix}/{fname}"),
                    (true, false) => format!("{pdir}/{fname}"),
                    (false, false) => format!("{norm_prefix}/{pdir}/{fname}"),
                };
                if self.backend.head(&rel)?.is_none() {
                    match self.backend.put_if_absent(&rel, &payload, epoch_id.saturating_sub(1), epoch_id) {
                        Ok(()) => {
                            all_skipped = false;
                            total_rows += take as u64;
                        }
                        Err(LakehouseError::OptimisticLockConflict { .. }) => {}
                        Err(e) => return Err(e),
                    }
                }
                written_keys.push(rel);
                file_idx += 1;
                offset += take;
            }
        }
        self.last_written_keys = written_keys;
        Ok((total_rows, all_skipped))
    }
}

fn format_scalar_for_dir(col: &dyn Array, row: usize) -> Result<String, LakehouseError> {
    if col.is_null(row) {
        return Ok("__HIVE_DEFAULT_PARTITION__".into());
    }
    #[cfg(feature = "formats")]
    {
        let mut buf = String::new();
        let non_null = crate::formats::columnar::write_arrow_cell_text(&mut buf, col, row)
            .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        if !non_null {
            return Ok("__HIVE_DEFAULT_PARTITION__".into());
        }
        Ok(uri_encode_component(&buf))
    }
    #[cfg(not(feature = "formats"))]
    {
        let _ = (col, row);
        Ok(uri_encode_component("default"))
    }
}

impl SinkSchemaAdmin for ObjectStoreFilesSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.schema.as_ref().map(|s| TableSpec::new(table.clone(), Arc::clone(s), Vec::new())))
    }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, .. } = plan {
            self.schema = Some(Arc::clone(schema));
        }
        Ok(())
    }
}

impl TransactionalTableSink for ObjectStoreFilesSink {
    fn table_id(&self) -> &TableId { &self.cfg.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        self.prepared = None;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) | SinkWriteOp::Upsert { batch: b, .. } => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged.push(b.clone()); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("files sink only supports Append/Upsert batches".into())),
        }
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let batches = std::mem::take(&mut self.staged);
        let noop = batches.is_empty();
        self.prepared = Some((epoch_id, batches));
        Ok(PreparedToken(
            serde_json::to_vec(&FilesToken { epoch_id, noop })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        ))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let t: FilesToken = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if t.noop {
            self.prepared = None;
            return Ok(SinkReceipt {
                sink_kind: "files", epoch_or_version: t.epoch_id,
                physical_rows_written: 0, skipped_duplicate: false,
            });
        }
        let (_, batches) = self.prepared.take()
            .ok_or_else(|| ConnectorError::Transport("missing staged files epoch".into()))?;
        let (rows, skipped) = self.write_epoch_files(t.epoch_id, &batches)?;
        Ok(SinkReceipt {
            sink_kind: "files", epoch_or_version: t.epoch_id,
            physical_rows_written: rows, skipped_duplicate: skipped,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        self.prepared = None;
        Ok(())
    }
}
