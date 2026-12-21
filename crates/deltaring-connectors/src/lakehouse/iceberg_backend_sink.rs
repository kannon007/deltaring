//! Pure-Sync Iceberg v2 Transactional Sink over [`SyncObjectBackend`]
//! (`deltaring-connectors::lakehouse::iceberg_backend_sink`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::SchemaRef;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::lakehouse::avro_ocf::ManifestDataFile;
use crate::lakehouse::iceberg_backend::{load_latest_metadata_from_backend, SyncIcebergV2Committer};
use crate::lakehouse::iceberg_backend_stage::PreparedBackendOutcome;
use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
use crate::lakehouse::iceberg_meta::{evolve_fields_from_specs, unify_arrow_fields};
use crate::lakehouse::iceberg_model::IcebergTableState;
use crate::lakehouse::iceberg_parallel_put::write_initial_load_parallel;
use crate::lakehouse::iceberg_parquet_scan::iceberg_schema_to_arrow;
use crate::lakehouse::iceberg_stats::normalize_batch_for_iceberg;
use crate::lakehouse::iceberg_stream_writer::{
    commit_initial_load_files_atomic, IcebergStreamWriter, IcebergStreamWriterConfig,
};
use crate::lakehouse::iceberg_fold::{collect_overwrite_batches, fold_ordered_keyed_ops, StagedIcebergOp};

const PARALLEL_INIT_MIN_ROWS: usize = 32_768;

#[derive(Serialize, Deserialize)]
struct SyncIcebergToken {
    epoch_id: u64,
    noop: bool,
    #[serde(default)]
    written_rels: Vec<String>,
}

#[derive(Debug)]
enum PreparedSinkEpoch {
    Backend(PreparedBackendOutcome),
    InitialLoad { data_files: Vec<ManifestDataFile>, schema: SchemaRef, written_rels: Vec<String> },
}

#[derive(Debug)]
pub struct SyncIcebergTransactionalSink {
    table_id: TableId,
    pk_columns: Vec<String>,
    committed_at_ms: i64,
    active_mode: WriteMode,
    committer: SyncIcebergV2Committer,
    staged: Vec<StagedIcebergOp>,
    prepared: Option<(u64, PreparedSinkEpoch)>,
}

impl SyncIcebergTransactionalSink {
    pub fn new(table_id: TableId, pk_columns: Vec<String>, committer: SyncIcebergV2Committer) -> Self {
        Self {
            table_id, pk_columns, committed_at_ms: 0, active_mode: WriteMode::Append,
            committer, staged: Vec::new(), prepared: None,
        }
    }

    pub fn set_commit_timestamp_ms(&mut self, ts_ms: i64) { self.committed_at_ms = ts_ms; }
    pub fn committer(&self) -> &SyncIcebergV2Committer { &self.committer }
    pub fn committer_mut(&mut self) -> &mut SyncIcebergV2Committer { &mut self.committer }

    fn check_table(&self, table: &TableId) -> Result<(), ConnectorError> {
        if table != &self.table_id {
            return Err(ConnectorError::InvalidInput(format!(
                "SyncIcebergTransactionalSink bound to '{}' cannot operate on '{table}'",
                self.table_id
            )));
        }
        Ok(())
    }

    fn abort_prepared(&mut self) {
        match self.prepared.take() {
            Some((_, PreparedSinkEpoch::Backend(PreparedBackendOutcome::Staged(s)))) => {
                self.committer.abort_staged_backend(*s);
            }
            Some((_, PreparedSinkEpoch::InitialLoad { written_rels, .. })) => {
                for rel in &written_rels { let _ = self.committer.backend().delete(rel); }
            }
            _ => {}
        }
    }

    fn can_use_initial_load_stream(&self, ops: &[StagedIcebergOp]) -> bool {
        if self.committed_at_ms != 0 || self.active_mode == WriteMode::OverwriteTable { return false; }
        let meta = self.committer.current_metadata();
        let is_empty_table = meta.and_then(|m| m.current_snapshot_id).is_none();
        let is_unpartitioned = self.committer.partition_specs.is_empty()
            && meta.is_none_or(|m| {
                m.partition_specs.iter().find(|s| s.spec_id == m.default_spec_id).is_none_or(|ps| ps.fields.is_empty())
            });
        let has_deletes = ops.iter().any(|o| matches!(o, StagedIcebergOp::DeleteKeys(_)));
        is_empty_table && is_unpartitioned && !has_deletes
    }

    fn try_prepare_initial_load_stream(
        &self,
        epoch_id: u64,
        ops: &[StagedIcebergOp],
    ) -> Result<Option<PreparedSinkEpoch>, ConnectorError> {
        let batches: Vec<RecordBatch> =
            if ops.iter().any(|o| matches!(o, StagedIcebergOp::Upsert(_))) && !self.pk_columns.is_empty() {
                let (ups, dels) = fold_ordered_keyed_ops(ops, &self.pk_columns)?;
                if !dels.is_empty() { return Ok(None); }
                ups
            } else {
                ops.iter()
                    .filter_map(|o| match o {
                        StagedIcebergOp::Append(b) | StagedIcebergOp::Upsert(b) if b.num_rows() > 0 => Some(b.clone()),
                        _ => None,
                    })
                    .collect()
            };
        let mut norm = Vec::with_capacity(batches.len());
        for b in &batches {
            if b.num_rows() > 0 { norm.push(normalize_batch_for_iceberg(b)?); }
        }
        if norm.is_empty() {
            return Ok(Some(PreparedSinkEpoch::Backend(PreparedBackendOutcome::Noop {
                version: self.committer.current_version(),
            })));
        }
        let writer_schema = if let Some(meta) = self.committer.current_metadata() {
            let Some(active_ice) = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id) else {
                return Ok(None);
            };
            let active_arrow = iceberg_schema_to_arrow(active_ice)?;
            let fits_existing = norm.iter().all(|b| {
                let bs = b.schema();
                bs.fields().iter().enumerate().all(|(i, f)| {
                    active_arrow.field_with_name(f.name()).is_ok_and(|af| {
                        af.data_type() == f.data_type()
                            && (af.is_nullable() || (!f.is_nullable() && b.column(i).null_count() == 0))
                    })
                }) && active_arrow.fields().iter().all(|af| af.is_nullable() || bs.index_of(af.name()).is_ok())
            });
            if !fits_existing { return Ok(None); }
            active_arrow
        } else {
            evolve_fields_from_specs(None, unify_arrow_fields(&norm)?)?.0
        };
        let cfg = IcebergStreamWriterConfig { float_encoding: self.committer.float_encoding, ..Default::default() };
        let base_prefix = format!("epoch_{epoch_id:020}_init");
        let total_rows: usize = norm.iter().map(RecordBatch::num_rows).sum();
        let workers = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(4).min(norm.len());
        let (data_files, committed_schema) = if norm.len() > 1 && total_rows >= PARALLEL_INIT_MIN_ROWS && workers > 1 {
            let files = write_initial_load_parallel(
                self.committer.backend(), &norm, &writer_schema, &base_prefix, &cfg, workers,
            )?;
            (files, writer_schema)
        } else {
            let mut writer = IcebergStreamWriter::new(
                Arc::clone(self.committer.backend()), writer_schema, "data", base_prefix, cfg,
            )?;
            let eff_schema = Arc::clone(writer.schema());
            for b in &norm {
                writer.push_batch(b)?;
            }
            (writer.finish()?, eff_schema)
        };
        if data_files.is_empty() {
            return Ok(Some(PreparedSinkEpoch::Backend(PreparedBackendOutcome::Noop {
                version: self.committer.current_version(),
            })));
        }
        let root_uri = self.committer.backend().root_uri();
        let written_rels = data_files
            .iter()
            .filter_map(|df| IcebergTableState::manifest_rel_path_from_uri(root_uri, &df.file_path).ok())
            .collect();
        Ok(Some(PreparedSinkEpoch::InitialLoad { data_files, schema: committed_schema, written_rels }))
    }

    fn prepare_standard_epoch(&self, epoch_id: u64, ops: Vec<StagedIcebergOp>) -> Result<PreparedSinkEpoch, ConnectorError> {
        if ops.iter().any(|o| matches!(o, StagedIcebergOp::Upsert(_) | StagedIcebergOp::DeleteKeys(_))) {
            let (ups, dels) = fold_ordered_keyed_ops(&ops, &self.pk_columns)?;
            Ok(PreparedSinkEpoch::Backend(self.committer.prepare_equality_epoch(&IcebergEqualityCommitRequest {
                epoch_id, committed_at_ms: self.committed_at_ms, upsert_batches: &ups,
                delete_key_batches: &dels, equality_columns: &self.pk_columns,
            })?))
        } else {
            let appends: Vec<RecordBatch> = ops
                .into_iter()
                .filter_map(|o| match o { StagedIcebergOp::Append(b) => Some(b), _ => None })
                .collect();
            Ok(PreparedSinkEpoch::Backend(
                self.committer.prepare_append_batches(epoch_id, self.committed_at_ms, &appends)?,
            ))
        }
    }

    fn caps(&self) -> SinkCapabilities {
        let keyed = !self.pk_columns.is_empty();
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas,
            accepts_ordered_op_stream: false,
            supports_upsert: keyed,
            supports_delete_by_key: keyed,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
}

impl SinkSchemaAdmin for SyncIcebergTransactionalSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps() }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        self.check_table(table)?;
        let Some(meta) = self.committer.current_metadata() else { return Ok(None); };
        let Some(act) = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id) else { return Ok(None); };
        Ok(Some(TableSpec::new(table.clone(), iceberg_schema_to_arrow(act)?, self.pk_columns.clone())))
    }

    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        self.check_table(table)?;
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.pk_columns = pk_columns.clone();
                self.committer.ensure_schema(schema.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let cur = self.committer.current_metadata().and_then(|m| {
                    m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).and_then(|a| iceberg_schema_to_arrow(a).ok())
                });
                let next = apply_evolutions_to_schema(cur.as_deref(), actions);
                self.committer.ensure_schema(next.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for SyncIcebergTransactionalSink {
    fn table_id(&self) -> &TableId { &self.table_id }
    fn capabilities(&self) -> SinkCapabilities { self.caps() }

    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        if matches!(mode, WriteMode::OverwritePartition(_)) {
            return Err(ConnectorError::PreflightRejected(
                "SyncIcebergTransactionalSink does not support WriteMode::OverwritePartition".into(),
            ));
        }
        self.abort_prepared();
        self.staged.clear();
        self.active_mode = mode;
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::Append(b.clone())); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                if self.pk_columns.is_empty() { return Err(ConnectorError::InvalidInput("Upsert requires primary key".into())); }
                if let Some(m) = changed_cols_mask {
                    if m.len() != batch.num_columns() {
                        return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
                    }
                    if m.iter().any(|&c| !c) {
                        return Err(ConnectorError::InvalidInput(format!(
                            "SyncIcebergTransactionalSink '{}' does not support partial-column Upsert masks (supports_partial_column_update = false)",
                            self.table_id
                        )));
                    }
                }
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::Upsert(batch.clone())); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(k) => {
                if self.pk_columns.is_empty() { return Err(ConnectorError::InvalidInput("DeleteByKey requires primary key".into())); }
                let n = k.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::DeleteKeys(k.clone())); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported op for SyncIcebergTransactionalSink".into())),
        }
    }

    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let ops = std::mem::take(&mut self.staged);
        let overwrite = self.active_mode == WriteMode::OverwriteTable;
        let outcome = if ops.is_empty() && !overwrite {
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::Noop { version: self.committer.current_version() })
        } else if self.committer.find_epoch_snapshot(epoch_id).is_some() {
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::AlreadyCommitted { version: self.committer.current_version() })
        } else if overwrite {
            let batches = collect_overwrite_batches(ops, &self.pk_columns)?;
            PreparedSinkEpoch::Backend(self.committer.prepare_overwrite_epoch(epoch_id, self.committed_at_ms, &batches)?)
        } else if self.can_use_initial_load_stream(&ops) {
            match self.try_prepare_initial_load_stream(epoch_id, &ops)? {
                Some(init_prepared) => init_prepared,
                None => self.prepare_standard_epoch(epoch_id, ops)?,
            }
        } else {
            self.prepare_standard_epoch(epoch_id, ops)?
        };
        let noop = matches!(outcome, PreparedSinkEpoch::Backend(PreparedBackendOutcome::Noop { .. }));
        let written_rels = match &outcome {
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::Staged(s)) => s.written_rels.clone(),
            PreparedSinkEpoch::InitialLoad { written_rels, .. } => written_rels.clone(),
            _ => Vec::new(),
        };
        self.prepared = Some((epoch_id, outcome));
        let tok = serde_json::to_vec(&SyncIcebergToken { epoch_id, noop, written_rels })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(PreparedToken(tok))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let t: SyncIcebergToken = serde_json::from_slice(&token.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if self.committer.find_epoch_snapshot(t.epoch_id).is_some() {
            self.abort_prepared();
            return Ok(SinkReceipt { sink_kind: "iceberg-v2", epoch_or_version: self.committer.current_version(), physical_rows_written: 0, skipped_duplicate: true });
        }
        if t.noop {
            self.prepared = None;
            return Ok(SinkReceipt { sink_kind: "iceberg-v2", epoch_or_version: self.committer.current_version(), physical_rows_written: 0, skipped_duplicate: false });
        }
        let (_, outcome) = self.prepared.take().ok_or_else(|| ConnectorError::Transport("missing staged epoch".into()))?;
        match outcome {
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::AlreadyCommitted { version }) => Ok(SinkReceipt {
                sink_kind: "iceberg-v2", epoch_or_version: version, physical_rows_written: 0, skipped_duplicate: true,
            }),
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::Noop { version }) => Ok(SinkReceipt {
                sink_kind: "iceberg-v2", epoch_or_version: version, physical_rows_written: 0, skipped_duplicate: false,
            }),
            PreparedSinkEpoch::Backend(PreparedBackendOutcome::Staged(staged)) => {
                let rec = self.committer.commit_staged_backend(*staged)?;
                Ok(SinkReceipt { sink_kind: "iceberg-v2", epoch_or_version: rec.metadata_version, physical_rows_written: rec.added_records, skipped_duplicate: false })
            }
            PreparedSinkEpoch::InitialLoad { data_files, schema, .. } => {
                let rec = commit_initial_load_files_atomic(&mut self.committer, data_files, Some(&schema), t.epoch_id, true)?;
                Ok(SinkReceipt { sink_kind: "iceberg-v2", epoch_or_version: rec.metadata_version, physical_rows_written: rec.added_records, skipped_duplicate: false })
            }
        }
    }

    fn abort_by_label(&mut self, _: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        let had_prepared = self.prepared.is_some();
        self.abort_prepared();
        if !had_prepared {
            if let Some(tok) = token {
                if let Ok(parsed) = serde_json::from_slice::<SyncIcebergToken>(&tok.0) {
                    if !parsed.written_rels.is_empty() {
                        let safe_to_delete = match load_latest_metadata_from_backend(self.committer.backend().as_ref()) {
                            Ok(Some((_, m, _))) => {
                                let ep_s = parsed.epoch_id.to_string();
                                !m.snapshots.iter().any(|s| {
                                    s.summary.get("deltaring.epoch_id").map(String::as_str) == Some(ep_s.as_str())
                                })
                            }
                            Ok(None) => true,
                            Err(_) => false,
                        };
                        if safe_to_delete {
                            for rel in &parsed.written_rels {
                                let _ = self.committer.backend().delete(rel);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use crate::lakehouse::storage::{LocalFsBackend, SyncObjectBackend};

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        p.push(format!("deltaring_backend_sink_{tag}_{}_{nanos}", std::process::id()));
        std::fs::create_dir_all(&p).expect("create temp dir");
        p
    }

    fn make_composite_pk_batch(rows: &[(&str, i64, i64)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let tenants: Vec<&str> = rows.iter().map(|r| r.0).collect();
        let ids: Vec<i64> = rows.iter().map(|r| r.1).collect();
        let vals: Vec<i64> = rows.iter().map(|r| r.2).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(vals)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn initial_load_uses_stream_writer_with_zero_equality_deletes_and_falls_back_after_first_snapshot() {
        let dir = temp_dir("stream_fastpath");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(
            TableId::new("default", "orders"),
            vec!["tenant".into(), "id".into()],
            committer,
        );

        // Epoch 1: composite-PK Upsert on empty unpartitioned table -> IcebergStreamWriter fast path, ZERO equality deletes!
        sink.begin_epoch("e1", 1, WriteMode::Upsert).unwrap();
        let b1 = make_composite_pk_batch(&[("t1", 1, 10), ("t1", 2, 20)]);
        let b2 = make_composite_pk_batch(&[("t1", 2, 25), ("t2", 1, 30)]);
        sink.write_op(SinkWriteOp::Upsert { batch: &b1, changed_cols_mask: None }).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &b2, changed_cols_mask: None }).unwrap();
        let tok1 = sink.prepare_epoch("e1", 1).unwrap();
        let rec1 = sink.commit_epoch(&tok1).unwrap();
        assert_eq!(rec1.physical_rows_written, 3);
        let snap1 = &sink.committer().current_metadata().unwrap().snapshots[0];
        assert_eq!(snap1.summary.get("total-delete-files").map(String::as_str), Some("0"));
        assert_eq!(snap1.summary.get("total-records").map(String::as_str), Some("3"));

        // Epoch 2: table is now non-empty -> seamlessly falls back to prepare_equality_epoch!
        sink.begin_epoch("e2", 2, WriteMode::Upsert).unwrap();
        let b3 = make_composite_pk_batch(&[("t1", 1, 100)]);
        sink.write_op(SinkWriteOp::Upsert { batch: &b3, changed_cols_mask: None }).unwrap();
        let tok2 = sink.prepare_epoch("e2", 2).unwrap();
        let rec2 = sink.commit_epoch(&tok2).unwrap();
        assert!(rec2.physical_rows_written >= 1);
        let snap2 = &sink.committer().current_metadata().unwrap().snapshots[1];
        assert_eq!(snap2.summary.get("total-delete-files").map(String::as_str), Some("1"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn abort_by_label_cleans_up_staged_initial_load_parquet_files() {
        let dir = temp_dir("abort_cleanup");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders_abort", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(
            TableId::new("default", "orders_abort"),
            Vec::new(),
            committer,
        );

        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        let b1 = make_composite_pk_batch(&[("t1", 1, 10), ("t1", 2, 20)]);
        sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
        let tok1 = sink.prepare_epoch("e1", 1).unwrap();
        assert!(!backend.list_prefix("data").unwrap().is_empty(), "expected staged Parquet file before abort");

        sink.abort_by_label("e1", Some(&tok1)).unwrap();
        assert!(backend.list_prefix("data").unwrap().is_empty(), "abort must delete uncommitted Parquet files");
        assert!(sink.committer().current_metadata().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn make_range_batch(start: i64, count: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("tenant", DataType::Utf8, false),
            Field::new("id", DataType::Int64, false),
            Field::new("val", DataType::Int64, false),
        ]));
        let tenants: Vec<&str> = vec!["t1"; count];
        let ids: Vec<i64> = (start..start + count as i64).collect();
        let vals: Vec<i64> = ids.iter().map(|i| i * 3).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(tenants)),
                Arc::new(Int64Array::from(ids)),
                Arc::new(Int64Array::from(vals)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn parallel_initial_load_writes_multiple_worker_files_and_commits_single_snapshot() {
        let dir = temp_dir("parallel_init");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders_par", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(TableId::new("default", "orders_par"), Vec::new(), committer);

        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        for w in 0..4 {
            let b = make_range_batch(w * 10_000, 10_000);
            sink.write_op(SinkWriteOp::Append(&b)).unwrap();
        }
        let tok = sink.prepare_epoch("e1", 1).unwrap();
        let files = backend.list_prefix("data").unwrap();
        let expected_workers = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4).min(4);
        assert_eq!(files.len(), expected_workers, "expected one Parquet file per parallel worker");
        if expected_workers > 1 {
            assert!(files.iter().any(|f| f.key.contains("_init_w0_")));
            assert!(files.iter().any(|f| f.key.contains("_init_w1_")));
        }
        let rec = sink.commit_epoch(&tok).unwrap();
        assert_eq!(rec.physical_rows_written, 40_000);
        let meta = sink.committer().current_metadata().unwrap();
        assert_eq!(meta.snapshots.len(), 1);
        assert_eq!(meta.snapshots[0].summary.get("total-records").map(String::as_str), Some("40000"));
        assert_eq!(meta.snapshots[0].summary.get("total-delete-files").map(String::as_str), Some("0"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[derive(Debug)]
    struct FailSecondPutBackend {
        inner: Arc<dyn SyncObjectBackend>,
        puts: std::sync::atomic::AtomicUsize,
    }

    impl SyncObjectBackend for FailSecondPutBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn get(&self, rel_path: &str) -> Result<Vec<u8>, crate::error::LakehouseError> { self.inner.get(rel_path) }
        fn get_if_exists(&self, rel_path: &str) -> Result<Option<Vec<u8>>, crate::error::LakehouseError> {
            self.inner.get_if_exists(rel_path)
        }
        fn head(&self, rel_path: &str) -> Result<Option<crate::lakehouse::storage::ObjectMetaInfo>, crate::error::LakehouseError> {
            self.inner.head(rel_path)
        }
        fn put(&self, rel_path: &str, bytes: &[u8]) -> Result<(), crate::error::LakehouseError> {
            let n = self.puts.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n == 1 {
                return Err(crate::error::LakehouseError::Transport("injected put failure".into()));
            }
            self.inner.put(rel_path, bytes)
        }
        fn put_if_absent(&self, rel_path: &str, bytes: &[u8], expected: u64, next: u64) -> Result<(), crate::error::LakehouseError> {
            self.inner.put_if_absent(rel_path, bytes, expected, next)
        }
        fn delete(&self, rel_path: &str) -> Result<(), crate::error::LakehouseError> { self.inner.delete(rel_path) }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<crate::lakehouse::storage::ObjectMetaInfo>, crate::error::LakehouseError> {
            self.inner.list_prefix(prefix)
        }
    }

    #[test]
    fn parallel_initial_load_cleans_up_all_uploaded_files_when_any_worker_fails() {
        let dir = temp_dir("parallel_fail_cleanup");
        let inner: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(FailSecondPutBackend {
            inner: Arc::clone(&inner),
            puts: std::sync::atomic::AtomicUsize::new(0),
        });
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders_fail", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(TableId::new("default", "orders_fail"), Vec::new(), committer);

        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        for w in 0..4 {
            let b = make_range_batch(w * 10_000, 10_000);
            sink.write_op(SinkWriteOp::Append(&b)).unwrap();
        }
        let err = sink.prepare_epoch("e1", 1).unwrap_err();
        assert!(err.to_string().contains("injected put failure"), "unexpected error: {err}");
        assert!(
            inner.list_prefix("data").unwrap().is_empty(),
            "all uploaded Parquet files must be deleted when any parallel worker fails"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restart_abort_by_label_cleans_uncommitted_written_rels_and_preserves_committed() {
        let dir = temp_dir("restart_abort_token");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let tid = TableId::new("default", "orders_restart");

        // Epoch 1: prepare -> commit
        let c1 = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders_restart", Vec::new()).unwrap();
        let mut sink1 = SyncIcebergTransactionalSink::new(tid.clone(), Vec::new(), c1);
        sink1.set_commit_timestamp_ms(1_700_000_000_000);
        let b1 = make_range_batch(1, 5);
        sink1.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
        sink1.write_op(SinkWriteOp::Append(&b1)).unwrap();
        let tok1 = sink1.prepare_epoch("ep1", 1).unwrap();
        sink1.commit_epoch(&tok1).unwrap();
        let files_after_ep1 = backend.list_prefix("data").unwrap().len();
        assert_eq!(files_after_ep1, 1);

        // Epoch 2: prepare ONLY, then simulate process crash (drop sink1 without calling commit_epoch)
        let b2 = make_range_batch(10, 5);
        sink1.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
        sink1.write_op(SinkWriteOp::Append(&b2)).unwrap();
        let tok2 = sink1.prepare_epoch("ep2", 2).unwrap();
        drop(sink1);
        assert_eq!(backend.list_prefix("data").unwrap().len(), 2, "epoch 2 staged file exists on disk");

        // Fresh sink after restart (prepared == None): abort_by_label(tok2) MUST delete epoch 2's orphaned files!
        let c2 = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders_restart", Vec::new()).unwrap();
        let mut sink2 = SyncIcebergTransactionalSink::new(tid.clone(), Vec::new(), c2);
        sink2.abort_by_label("ep2", Some(&tok2)).unwrap();
        assert_eq!(backend.list_prefix("data").unwrap().len(), 1, "restart abort_by_label must clean uncommitted written_rels");

        // Calling abort_by_label with ALREADY-COMMITTED tok1 must NOT delete committed data files!
        sink2.abort_by_label("ep1", Some(&tok1)).unwrap();
        assert_eq!(backend.list_prefix("data").unwrap().len(), 1, "abort_by_label must never delete committed epoch files");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
