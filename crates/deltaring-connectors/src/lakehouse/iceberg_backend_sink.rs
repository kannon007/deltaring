//! Pure-Sync Iceberg v2 Transactional Sink over [`SyncObjectBackend`]
//! (`deltaring-connectors::lakehouse::iceberg_backend_sink`).
//!
//! Performs all CPU-intensive keyed folding, Parquet/Avro encoding, and immutable data/delete/manifest
//! uploads during `prepare_epoch` (parallelizable across tables in S1), leaving only the single
//! atomic metadata CAS `put_if_absent` inside `commit_epoch` and cleaning up uncommitted staged
//! files in `abort_by_label`.

use arrow_array::RecordBatch;
use deltaring_connector::{
    apply_evolutions_to_schema, CommitGuarantee, ConnectorError, PreparedToken, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, WriteMode,
};
use serde::{Deserialize, Serialize};

use crate::lakehouse::iceberg_backend::SyncIcebergV2Committer;
use crate::lakehouse::iceberg_backend_stage::PreparedBackendOutcome;
use crate::lakehouse::iceberg_delete::IcebergEqualityCommitRequest;
use crate::lakehouse::iceberg_parquet_scan::iceberg_schema_to_arrow;
use crate::lakehouse::iceberg_tx_sink::{fold_ordered_keyed_ops, StagedIcebergOp};

#[derive(Serialize, Deserialize)]
struct SyncIcebergToken {
    epoch_id: u64,
    noop: bool,
}

#[derive(Debug)]
pub struct SyncIcebergTransactionalSink {
    table_id: TableId,
    pk_columns: Vec<String>,
    committed_at_ms: i64,
    committer: SyncIcebergV2Committer,
    staged: Vec<StagedIcebergOp>,
    prepared: Option<(u64, PreparedBackendOutcome)>,
}

impl SyncIcebergTransactionalSink {
    pub fn new(table_id: TableId, pk_columns: Vec<String>, committer: SyncIcebergV2Committer) -> Self {
        Self {
            table_id,
            pk_columns,
            committed_at_ms: 0,
            committer,
            staged: Vec::new(),
            prepared: None,
        }
    }

    pub fn committer(&self) -> &SyncIcebergV2Committer {
        &self.committer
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
    fn capabilities(&self) -> SinkCapabilities {
        self.caps()
    }

    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let Some(meta) = self.committer.current_metadata() else { return Ok(None); };
        let Some(act) = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id) else {
            return Ok(None);
        };
        Ok(Some(TableSpec::new(table.clone(), iceberg_schema_to_arrow(act)?, self.pk_columns.clone())))
    }

    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::NoOp => Ok(()),
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.pk_columns = pk_columns.clone();
                self.committer.ensure_schema(schema.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
            TableSchemaPlan::Evolve(actions) => {
                let cur = self.committer.current_metadata().and_then(|m| {
                    m.schemas
                        .iter()
                        .find(|s| s.schema_id == m.current_schema_id)
                        .and_then(|a| iceberg_schema_to_arrow(a).ok())
                });
                let next = apply_evolutions_to_schema(cur.as_deref(), actions);
                self.committer.ensure_schema(next.as_ref(), self.committed_at_ms)?;
                Ok(())
            }
        }
    }
}

impl TransactionalTableSink for SyncIcebergTransactionalSink {
    fn table_id(&self) -> &TableId {
        &self.table_id
    }

    fn capabilities(&self) -> SinkCapabilities {
        self.caps()
    }

    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        if let Some((_, PreparedBackendOutcome::Staged(s))) = self.prepared.take() {
            self.committer.abort_staged_backend(*s);
        }
        self.staged.clear();
        Ok(())
    }

    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) => {
                let n = b.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::Append(b.clone())); }
                Ok(n)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                let n = batch.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::Upsert(batch.clone())); }
                Ok(n)
            }
            SinkWriteOp::DeleteByKey(k) => {
                let n = k.num_rows() as u64;
                if n > 0 { self.staged.push(StagedIcebergOp::DeleteKeys(k.clone())); }
                Ok(n)
            }
            _ => Err(ConnectorError::InvalidInput("unsupported op for SyncIcebergTransactionalSink".into())),
        }
    }

    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        let ops = std::mem::take(&mut self.staged);
        let outcome = if ops.is_empty() {
            PreparedBackendOutcome::Noop { version: self.committer.current_version() }
        } else if ops.iter().any(|o| matches!(o, StagedIcebergOp::Upsert(_) | StagedIcebergOp::DeleteKeys(_))) {
            let (ups, dels) = fold_ordered_keyed_ops(&ops, &self.pk_columns)?;
            self.committer.prepare_equality_epoch(&IcebergEqualityCommitRequest {
                epoch_id,
                committed_at_ms: self.committed_at_ms,
                upsert_batches: &ups,
                delete_key_batches: &dels,
                equality_columns: &self.pk_columns,
            })?
        } else {
            let appends: Vec<RecordBatch> = ops
                .into_iter()
                .filter_map(|o| match o { StagedIcebergOp::Append(b) => Some(b), _ => None })
                .collect();
            self.committer.prepare_append_batches(epoch_id, self.committed_at_ms, &appends)?
        };
        let noop = matches!(outcome, PreparedBackendOutcome::Noop { .. });
        self.prepared = Some((epoch_id, outcome));
        Ok(PreparedToken(
            serde_json::to_vec(&SyncIcebergToken { epoch_id, noop })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        ))
    }

    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let t: SyncIcebergToken = serde_json::from_slice(&token.0)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if self.committer.find_epoch_snapshot(t.epoch_id).is_some() {
            if let Some((_, PreparedBackendOutcome::Staged(s))) = self.prepared.take() {
                self.committer.abort_staged_backend(*s);
            }
            return Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: self.committer.current_version(),
                physical_rows_written: 0,
                skipped_duplicate: true,
            });
        }
        if t.noop {
            self.prepared = None;
            return Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: self.committer.current_version(),
                physical_rows_written: 0,
                skipped_duplicate: false,
            });
        }
        let (_, outcome) = self
            .prepared
            .take()
            .ok_or_else(|| ConnectorError::Transport("missing staged epoch".into()))?;
        match outcome {
            PreparedBackendOutcome::AlreadyCommitted { version } => Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: version,
                physical_rows_written: 0,
                skipped_duplicate: true,
            }),
            PreparedBackendOutcome::Noop { version } => Ok(SinkReceipt {
                sink_kind: "iceberg-v2",
                epoch_or_version: version,
                physical_rows_written: 0,
                skipped_duplicate: false,
            }),
            PreparedBackendOutcome::Staged(staged) => {
                let rec = self.committer.commit_staged_backend(*staged)?;
                Ok(SinkReceipt {
                    sink_kind: "iceberg-v2",
                    epoch_or_version: rec.metadata_version,
                    physical_rows_written: rec.added_records,
                    skipped_duplicate: false,
                })
            }
        }
    }

    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        if let Some((_, PreparedBackendOutcome::Staged(s))) = self.prepared.take() {
            self.committer.abort_staged_backend(*s);
        }
        Ok(())
    }
}
