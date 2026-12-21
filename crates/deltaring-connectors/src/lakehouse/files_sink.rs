//! Native Local FS / S3 Object-Store Partitioned Rolling Parquet / JSONL / CSV Sink (`lakehouse::files_sink`).
//!
//! Operates over [`SyncObjectBackend`] (Local FS or [`S3SyncBackend`], zero `tokio`):
//! - Hive-style `col=val` partitioning (`partition_by`, optional `exclude_partition_cols`),
//!   streaming row/byte rolling (`max_rows_per_file`, `max_bytes_per_file`), zero full-epoch
//!   `concat_batches`, and 4-way parallel partition encoding + deterministic CAS upload inside
//!   `prepare_epoch` with uncommitted key deletion on `abort_by_label`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, FilesCompressionSpec,
    FilesFormatSpec, FilesSinkConfig, PreparedToken, SinkCapabilities, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_core::deterministic_hash64;
use serde::{Deserialize, Serialize};

use crate::error::LakehouseError;
use crate::lakehouse::files_hive::group_batch_by_hive_partitions;
use crate::lakehouse::files_writer::{write_partition_files, FilesWriteParams, PartUploadState};
use crate::lakehouse::storage::{normalize_rel_path, SyncObjectBackend};

const MAX_PARALLEL_UPLOAD_WORKERS: usize = 4;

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
    #[serde(default)]
    staged_keys: Vec<String>,
}

#[derive(Debug, Default)]
struct PreparedFilesEpoch {
    epoch_id: u64,
    all_keys: Vec<String>,
    newly_created_keys: Vec<String>,
    physical_rows_written: u64,
    skipped_duplicate: bool,
}

/// Pure-sync Local FS / S3 partitioned rolling Parquet / JSONL / CSV sink.
pub struct ObjectStoreFilesSink {
    backend: Arc<dyn SyncObjectBackend>,
    cfg: ObjectStoreFilesSinkConfig,
    compression: FilesCompressionSpec,
    exclude_partition_cols: bool,
    table_ord: u32,
    schema: Option<SchemaRef>,
    staged: Vec<RecordBatch>,
    prepared: Option<PreparedFilesEpoch>,
    last_written_keys: Vec<String>,
}

impl ObjectStoreFilesSink {
    pub fn from_sink_config(
        backend: Arc<dyn SyncObjectBackend>,
        c: &FilesSinkConfig,
        target_table: &TableId,
        pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        let delim = c.delimiter.as_deref().and_then(|s| s.as_bytes().first().copied()).unwrap_or(b',');
        Ok(Self::new(backend, ObjectStoreFilesSinkConfig {
            table_id: target_table.clone(), prefix: c.prefix.clone(), format: c.format,
            partition_by: c.partition_by.clone(), max_rows_per_file: c.max_rows_per_file,
            max_bytes_per_file: c.max_bytes_per_file, delimiter: delim, write_header: c.write_header,
            null_literal: c.null_literal.clone(), pipeline_id,
        }).with_compression(c.compression).with_exclude_partition_cols(c.exclude_partition_cols))
    }

    pub fn new(backend: Arc<dyn SyncObjectBackend>, cfg: ObjectStoreFilesSinkConfig) -> Self {
        let ord = ((deterministic_hash64(cfg.table_id.canonical_key().as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        Self {
            backend, cfg, compression: FilesCompressionSpec::default(), exclude_partition_cols: false,
            table_ord: ord, schema: None, staged: Vec::new(), prepared: None, last_written_keys: Vec::new(),
        }
    }

    /// Configures Parquet compression codec (`zstd` | `snappy` | `none`).
    pub fn with_compression(mut self, compression: FilesCompressionSpec) -> Self {
        self.compression = compression;
        self
    }

    /// Configures whether Hive partition columns are omitted from output data files.
    pub fn with_exclude_partition_cols(mut self, exclude: bool) -> Self {
        self.exclude_partition_cols = exclude;
        self
    }

    pub fn last_written_keys(&self) -> &[String] { &self.last_written_keys }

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

    fn cleanup_prepared(&mut self) {
        if let Some(prep) = self.prepared.take() {
            for rel in &prep.newly_created_keys { let _ = self.backend.delete(rel); }
        }
    }

    fn upload_partitions_parallel(
        &self,
        params: &FilesWriteParams,
        partitions: &[(String, Vec<RecordBatch>)],
    ) -> Result<PreparedFilesEpoch, LakehouseError> {
        let created_registry: Mutex<Vec<String>> = Mutex::new(Vec::new());
        let workers = partitions.len().min(MAX_PARALLEL_UPLOAD_WORKERS);
        let per_part: Result<Vec<(usize, PartUploadState)>, LakehouseError> = if workers <= 1 {
            write_partition_files(self.backend.as_ref(), params, 0, &partitions[0].0, &partitions[0].1, &created_registry)
                .map(|st| vec![(0, st)])
        } else {
            let (next_idx, failed) = (AtomicUsize::new(0), AtomicBool::new(false));
            let mut results = Vec::with_capacity(workers);
            std::thread::scope(|s| {
                let handles: Vec<_> = (0..workers).map(|_| {
                    let (be, next_r, fail_r, reg_r) = (Arc::clone(&self.backend), &next_idx, &failed, &created_registry);
                    s.spawn(move || -> Result<Vec<(usize, PartUploadState)>, LakehouseError> {
                        let mut local = Vec::new();
                        while !fail_r.load(Ordering::Relaxed) {
                            let pidx = next_r.fetch_add(1, Ordering::Relaxed);
                            if pidx >= partitions.len() { break; }
                            let (ref pdir, ref batches) = partitions[pidx];
                            match write_partition_files(be.as_ref(), params, pidx, pdir, batches, reg_r) {
                                Ok(st) => local.push((pidx, st)),
                                Err(e) => { fail_r.store(true, Ordering::Relaxed); return Err(e); }
                            }
                        }
                        Ok(local)
                    })
                }).collect();
                for h in handles {
                    results.push(h.join().unwrap_or_else(|_| Err(LakehouseError::Transport("files upload worker panicked".into()))));
                }
            });
            let (mut merged, mut first_err) = (Vec::with_capacity(partitions.len()), None);
            for r in results {
                match r { Ok(v) => merged.extend(v), Err(e) if first_err.is_none() => first_err = Some(e), Err(_) => {} }
            }
            match first_err { Some(e) => Err(e), None => Ok(merged) }
        };

        let mut ordered = match per_part {
            Ok(v) => v,
            Err(e) => {
                for k in created_registry.into_inner().unwrap_or_else(|p| p.into_inner()) { let _ = self.backend.delete(&k); }
                return Err(e);
            }
        };
        ordered.sort_by_key(|(pidx, _)| *pidx);
        let mut prep = PreparedFilesEpoch { epoch_id: params.epoch_id, ..Default::default() };
        for (_, st) in ordered {
            prep.all_keys.extend(st.all_keys);
            prep.newly_created_keys.extend(st.newly_created_keys);
            prep.physical_rows_written = prep.physical_rows_written.saturating_add(st.physical_rows_written);
        }
        prep.skipped_duplicate = prep.newly_created_keys.is_empty() && !prep.all_keys.is_empty();
        Ok(prep)
    }
}

impl SinkSchemaAdmin for ObjectStoreFilesSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps() }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.schema.as_ref().map(|s| TableSpec::new(table.clone(), Arc::clone(s), Vec::new())))
    }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => {}
            TableSchemaPlan::CreateTable { schema, .. } => self.schema = Some(Arc::clone(schema)),
            TableSchemaPlan::Evolve(actions) => {
                self.schema = Some(apply_evolutions_to_schema(self.schema.as_deref(), actions));
            }
        }
        Ok(())
    }
}

impl TransactionalTableSink for ObjectStoreFilesSink {
    fn table_id(&self) -> &TableId { &self.cfg.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.caps() }

    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "ObjectStoreFilesSink does not support WriteMode::OverwriteTable/OverwritePartition (append-only object files sink)".into(),
            ));
        }
        self.cleanup_prepared();
        self.staged.clear();
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged.push(b.clone()); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput(
                "ObjectStoreFilesSink is append-only (supports_upsert = false)".into(),
            )),
        }
    }

    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        self.cleanup_prepared();
        let batches = std::mem::take(&mut self.staged);
        let mut grouped: BTreeMap<String, Vec<RecordBatch>> = BTreeMap::new();
        for batch in &batches {
            if batch.num_rows() == 0 { continue; }
            for (pdir, sub) in group_batch_by_hive_partitions(batch, &self.cfg.partition_by, self.exclude_partition_cols)? {
                if sub.num_rows() > 0 { grouped.entry(pdir).or_default().push(sub); }
            }
        }
        if grouped.is_empty() {
            self.prepared = Some(PreparedFilesEpoch { epoch_id, ..Default::default() });
            return Ok(PreparedToken(
                serde_json::to_vec(&FilesToken { epoch_id, noop: true, staged_keys: Vec::new() })
                    .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
            ));
        }
        let params = FilesWriteParams {
            norm_prefix: normalize_rel_path(&self.cfg.prefix)?, format: self.cfg.format, compression: self.compression,
            max_rows_per_file: self.cfg.max_rows_per_file, max_bytes_per_file: self.cfg.max_bytes_per_file,
            delimiter: self.cfg.delimiter, write_header: self.cfg.write_header,
            null_literal: self.cfg.null_literal.clone(), pipeline_id: self.cfg.pipeline_id,
            table_ord: self.table_ord, epoch_id,
        };
        let partitions: Vec<(String, Vec<RecordBatch>)> = grouped.into_iter().collect();
        let prep = self.upload_partitions_parallel(&params, &partitions)?;
        let staged_keys = prep.newly_created_keys.clone();
        self.prepared = Some(prep);
        Ok(PreparedToken(
            serde_json::to_vec(&FilesToken { epoch_id, noop: false, staged_keys })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        ))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let t: FilesToken = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if t.noop {
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "files", epoch_or_version: t.epoch_id, physical_rows_written: 0, skipped_duplicate: false });
        }
        let prep = self.prepared.take().ok_or_else(|| ConnectorError::Transport("missing staged files epoch".into()))?;
        if prep.epoch_id != t.epoch_id {
            for rel in &prep.newly_created_keys { let _ = self.backend.delete(rel); }
            return Err(ConnectorError::Protocol(format!("files commit token epoch {} != prepared {}", t.epoch_id, prep.epoch_id)));
        }
        self.last_written_keys = prep.all_keys;
        Ok(SinkReceipt {
            sink_kind: "files", epoch_or_version: t.epoch_id,
            physical_rows_written: prep.physical_rows_written, skipped_duplicate: prep.skipped_duplicate,
        })
    }

    fn abort_by_label(&mut self, _: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        if self.prepared.is_some() { self.cleanup_prepared(); return Ok(()); }
        if let Some(tok) = token {
            if let Ok(parsed) = serde_json::from_slice::<FilesToken>(&tok.0) {
                for rel in &parsed.staged_keys { let _ = self.backend.delete(rel); }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    use arrow_array::{Int32Array, Int64Array, StringArray, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use bytes::Bytes;
    use deltaring_connector::{
        align_batch_to_sink_spec, align_sink_table_schema, SourceCapabilities, SyncRunnerConfig,
    };
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    use crate::lakehouse::storage::LocalFsBackend;

    #[test]
    fn apply_plan_evolve_updates_schema_for_added_and_widened_columns() {
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let dir = std::env::temp_dir().join(format!("deltaring_files_evolve_{}_{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let tid = TableId::new("public", "orders");
        let mut sink = ObjectStoreFilesSink::new(
            Arc::clone(&backend),
            ObjectStoreFilesSinkConfig {
                table_id: tid.clone(), prefix: "orders".into(), format: FilesFormatSpec::Parquet,
                partition_by: Vec::new(), max_rows_per_file: 1000, max_bytes_per_file: 1024 * 1024,
                delimiter: b',', write_header: true, null_literal: None, pipeline_id: 1,
            },
        );

        let schema_v1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("amount", DataType::Int32, true),
        ]));
        let spec_v1 = TableSpec::new(tid.clone(), Arc::clone(&schema_v1), vec!["id".into()]);
        let cfg = SyncRunnerConfig::default();
        let (aligned_v1, changed_v1) = align_sink_table_schema(SourceCapabilities::default(), &spec_v1, &mut sink, &cfg).unwrap();
        assert!(changed_v1);
        assert_eq!(aligned_v1.schema.fields().len(), 2);

        // Online DDL: widen `amount` Int32 -> Int64 and ADD COLUMN `extra` Utf8View
        let schema_v2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("amount", DataType::Int64, true),
            Field::new("extra", DataType::Utf8View, true),
        ]));
        let spec_v2 = TableSpec::new(tid.clone(), Arc::clone(&schema_v2), vec!["id".into()]);
        let (aligned_v2, changed_v2) = align_sink_table_schema(SourceCapabilities::default(), &spec_v2, &mut sink, &cfg).unwrap();
        assert!(changed_v2, "TableSchemaPlan::Evolve must update ObjectStoreFilesSink schema");
        assert_eq!(aligned_v2.schema.fields().len(), 3);
        assert_eq!(aligned_v2.schema.field_with_name("amount").unwrap().data_type(), &DataType::Int64);
        assert_eq!(aligned_v2.schema.field_with_name("extra").unwrap().data_type(), &DataType::Utf8View);

        // Second alignment with same schema must now be a NoOp!
        let (_, changed_again) = align_sink_table_schema(SourceCapabilities::default(), &spec_v2, &mut sink, &cfg).unwrap();
        assert!(!changed_again, "evolved schema must persist so repeated align is a NoOp");

        // Align and commit a batch containing widened i64 > i32::MAX and the newly added `extra` column!
        let big_amt = i64::from(i32::MAX) + 500;
        let rb = RecordBatch::try_new(
            Arc::clone(&schema_v2),
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![Some(big_amt)])),
                Arc::new(StringViewArray::from(vec![Some("note_v2")])),
            ],
        ).unwrap();
        let db = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 2, 1), rb, None, None).unwrap();
        let (aligned_db, _) = align_batch_to_sink_spec(&db, &aligned_v2, None, false).unwrap();
        assert_eq!(aligned_db.dlq_count(), 0, "widened Int64 must NOT be routed to DLQ");

        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&aligned_db.payload)).unwrap();
        let tok = sink.prepare_epoch("e1", 1).unwrap();
        let receipt = sink.commit_epoch(&tok).unwrap();
        assert_eq!(receipt.physical_rows_written, 1);

        let key = &sink.last_written_keys()[0];
        let pq_bytes = Bytes::from(backend.get(key).unwrap());
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(pq_bytes).unwrap().build().unwrap();
        let out = reader.next().unwrap().unwrap();
        assert_eq!(out.num_columns(), 3);
        assert_eq!(out.column_by_name("amount").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), big_amt);
        let extra_col = out.column_by_name("extra").unwrap();
        let extra_val = extra_col
            .as_any()
            .downcast_ref::<StringViewArray>()
            .map(|a| a.value(0))
            .or_else(|| extra_col.as_any().downcast_ref::<StringArray>().map(|a| a.value(0)))
            .expect("extra string column");
        assert_eq!(extra_val, "note_v2");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
