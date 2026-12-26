//! Round 2 P0 & P1 Regression Tests (`#220` #1, #3, #4, #5, #6, #7, #8, #9) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    fingerprint_file_path, invalidate_table_fingerprint_state, purge_table_fingerprint_keys,
};
use deltaring_connector::{
    diff_job_specs, parse_job_yaml_expanded, run_job_reconcile, run_shadow_diff,
    scan_table_vnode_fingerprints, BatchTransformStage, CdcEvent, ChangelogBatch, CommitGuarantee,
    ConnectorError, CursorFence, DiffImpact, FsSyncCheckpointStore, IpcSidecarBridge,
    JobConnectorHost, JobControlSignals, JobRunner, JobSpec, ManagedBatchSource, ManagedTableSink,
    MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter,
    OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReconcileMode, ReconcileOptions,
    ResourceGuard, ResourceGuardConfig, ShadowDiffOptions, SidecarCdcWire, SidecarControlReq,
    SidecarControlResp, SidecarError, SidecarFrame, SidecarTransport, SinkCapabilities, SinkConfig,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger,
    SyncPhase, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec, TableSyncProgress,
    TableVoqState, TransactionalTableSink, TransformedEpoch, VoqConfig, WriteMode,
    FINGERPRINT_OPERATOR_ID,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::{BackpressureAction, StagedRingEpoch};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn ephem_key(tag: &str) -> String {
    ["ephem", "r2", tag, "0123456789abcdef"].join("_")
}

fn schema_id_val() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn schema_id_name_ssn() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
    ]))
}

fn make_batch_2(ids: &[i64], vals: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_val(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32), rb, None, None).unwrap()
}

fn make_batch_3(ids: &[i64], names: &[&str], ssns: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_name_ssn(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(names.to_vec())),
            Arc::new(StringViewArray::from(ssns.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32), rb, None, None).unwrap()
}

// =========================================================================
// Shared Mock Sink / Source / Stage Helpers
// =========================================================================

#[derive(Default)]
struct SharedSinkState {
    rows: BTreeMap<i64, String>,
    fail_next_prepares: usize,
    fail_on_val_substr: Option<String>,
    commit_count: usize,
}

struct MockSink {
    tid: TableId,
    spec: TableSpec,
    st: Arc<Mutex<SharedSinkState>>,
}

impl SinkSchemaAdmin for MockSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for MockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..batch.num_rows() {
                    let v = vals.value(r).to_string();
                    if let Some(ref bad) = g.fail_on_val_substr {
                        if v.contains(bad) {
                            return Err(ConnectorError::Protocol(format!("injected sink error on '{v}'")));
                        }
                    }
                    g.rows.insert(ids.value(r), v);
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() { g.rows.remove(&ids.value(r)); }
                Ok(batch.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        if g.fail_next_prepares > 0 {
            g.fail_next_prepares -= 1;
            return Err(ConnectorError::Protocol("injected prepare error".into()));
        }
        Ok(PreparedToken(lbl.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        g.commit_count += 1;
        Ok(SinkReceipt { sink_kind: "mock", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

struct ScriptedCdc {
    fence_cur: OpaqueCursor,
    events: Arc<Mutex<VecDeque<CdcEvent>>>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::ExportedSnapshot { snapshot_id: "snap1".into(), cursor: self.fence_cur.clone() })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.lock().unwrap().pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct TrackingJoinStage {
    seen_tables: Arc<Mutex<Vec<TableId>>>,
}

impl BatchTransformStage for TrackingJoinStage {
    fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(s.clone()) }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn transform_and_stage_epoch(
        &mut self,
        table: &TableId,
        _: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        self.seen_tables.lock().unwrap().push(table.clone());
        let rows: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
        Ok(TransformedEpoch {
            batches: batches.to_vec(),
            ring_ledger: SyncIronLedger {
                source_rows: rows,
                synthesized_rows: 0,
                sink_committed_rows: rows,
                filtered_rows: 0,
                aux_dlq_rows: 0,
            },
            dlq_batches: vec![],
            dlq_codes: vec![],
            dlq_columns: vec![],
            dlq_stages: vec![],
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { true }
}

// =========================================================================
// P0 #1: Routed 2-table join independent per-source cursors & quarantine
// =========================================================================

#[test]
fn r2_p0_1a_routed_join_independent_cursors_no_loss_or_regression_on_restart() {
    let ckpt_dir = ScopedTempDir::new("r2_p0_1a_join_cursors");
    let left = TableId::new("public", "orders");
    let right = TableId::new("public", "customers");
    let joined = TableId::new("public", "enriched_orders");
    let left_spec = TableSpec::new(left.clone(), schema_id_val(), vec!["id".into()]);
    let right_spec = TableSpec::new(right.clone(), schema_id_val(), vec!["id".into()]);
    let joined_spec = TableSpec::new(joined.clone(), schema_id_val(), vec!["id".into()]);
    let sink_st = Arc::new(Mutex::new(SharedSinkState {
        fail_on_val_substr: Some("fail_orders".into()),
        ..Default::default()
    }));
    let seen = Arc::new(Mutex::new(Vec::<TableId>::new()));

    let mk_driver = |st: &Arc<Mutex<SharedSinkState>>, seen_ref: &Arc<Mutex<Vec<TableId>>>| {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(ckpt_dir.path()).unwrap();
        let mut drv = MultiTableVoqDriver::new(
            7, SourceCapabilities::default(),
            VoqConfig { max_txn_mem_bytes: 1024 * 1024, max_consecutive_table_errors: 3 },
            store, ckpt_store,
        )
        .unwrap();
        let sink = Box::new(MockSink { tid: joined.clone(), spec: joined_spec.clone(), st: Arc::clone(st) });
        let stage = Box::new(TrackingJoinStage { seen_tables: Arc::clone(seen_ref) });
        drv.register_routed_join_tables(left_spec.clone(), right_spec.clone(), sink, WriteMode::Upsert, stage)
            .unwrap();
        drv
    };

    // Session 1: ingest orders@10 and customers@20. Sorted flush runs customers (LSN 20) first -> succeeds;
    // orders (LSN 10) hits injected failure -> NOT committed yet!
    {
        let mut drv = mk_driver(&sink_st, &seen);
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![
            CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[101], &["fail_orders"])),
            },
            CdcEvent::Data {
                xid: None, table: right.clone(), cursor: OpaqueCursor::from_u64(20),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[201], &["cust_ok"])),
            },
        ])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let rep = drv.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);
        let ck = drv.checkpoint();
        assert_eq!(
            ck.state.table_progress.get(&right.canonical_key()).and_then(|p| p.committed_cursor.clone()),
            Some(OpaqueCursor::from_u64(20)),
            "customers must persist cursor=20 under its own source key"
        );
        assert!(
            !ck.state.table_progress.contains_key(&left.canonical_key()),
            "uncommitted orders leg must NOT inherit customers' cursor=20"
        );
    }

    // Session 2 (restart after crash before orders committed): clear sink fault and replay BOTH events!
    sink_st.lock().unwrap().fail_on_val_substr = None;
    seen.lock().unwrap().clear();
    {
        let mut drv = mk_driver(&sink_st, &seen);
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![
            CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[101], &["orders_ok"])),
            },
            CdcEvent::Data {
                xid: None, table: right.clone(), cursor: OpaqueCursor::from_u64(20),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[201], &["cust_dup"])),
            },
        ])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let rep = drv.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep.table_epochs_committed, 1, "ONLY orders@10 must commit; customers@20 must be deduplicated");
        assert_eq!(*seen.lock().unwrap(), vec![left.clone()]);
        assert_eq!(sink_st.lock().unwrap().rows.get(&101).map(String::as_str), Some("orders_ok"));
        assert_eq!(sink_st.lock().unwrap().rows.get(&201).map(String::as_str), Some("cust_ok"));
        let ck = drv.checkpoint();
        assert_eq!(
            ck.state.table_progress.get(&left.canonical_key()).and_then(|p| p.committed_cursor.clone()),
            Some(OpaqueCursor::from_u64(10))
        );
        assert_eq!(
            ck.state.table_progress.get(&right.canonical_key()).and_then(|p| p.committed_cursor.clone()),
            Some(OpaqueCursor::from_u64(20)),
            "orders@10 commit MUST NOT regress customers cursor backwards from 20 to 10"
        );
    }

    // Session 3 (restart again): replaying orders@10 and customers@20 must commit ZERO epochs!
    seen.lock().unwrap().clear();
    {
        let mut drv = mk_driver(&sink_st, &seen);
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![
            CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[101], &["orders_dup"])),
            },
            CdcEvent::Data {
                xid: None, table: right.clone(), cursor: OpaqueCursor::from_u64(20),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[201], &["cust_dup2"])),
            },
        ])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let rep = drv.step_cdc_round(&mut cdc, 16).unwrap();
        assert_eq!(rep.table_epochs_committed, 0, "neither already-committed join leg may double-apply");
        assert!(seen.lock().unwrap().is_empty());
    }
}

#[test]
fn r2_p0_1b_routed_join_quarantine_isolated_from_sibling_and_honored_on_restart() {
    let ckpt_dir = ScopedTempDir::new("r2_p0_1b_join_quarantine");
    let left = TableId::new("public", "orders");
    let right = TableId::new("public", "customers");
    let joined = TableId::new("public", "enriched_orders");
    let left_spec = TableSpec::new(left.clone(), schema_id_val(), vec!["id".into()]);
    let right_spec = TableSpec::new(right.clone(), schema_id_val(), vec!["id".into()]);
    let joined_spec = TableSpec::new(joined.clone(), schema_id_val(), vec!["id".into()]);
    let sink_st = Arc::new(Mutex::new(SharedSinkState {
        fail_on_val_substr: Some("poison".into()),
        ..Default::default()
    }));
    let seen = Arc::new(Mutex::new(Vec::new()));

    let mk_driver = || {
        let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
        let ckpt_store = FsSyncCheckpointStore::new(ckpt_dir.path()).unwrap();
        let mut drv = MultiTableVoqDriver::new(
            8, SourceCapabilities::default(),
            VoqConfig { max_txn_mem_bytes: 1024 * 1024, max_consecutive_table_errors: 2 },
            store, ckpt_store,
        )
        .unwrap();
        let sink = Box::new(MockSink { tid: joined.clone(), spec: joined_spec.clone(), st: Arc::clone(&sink_st) });
        let stage = Box::new(TrackingJoinStage { seen_tables: Arc::clone(&seen) });
        drv.register_routed_join_tables(left_spec.clone(), right_spec.clone(), sink, WriteMode::Upsert, stage)
            .unwrap();
        drv
    };

    // Quarantine `orders` (2 consecutive errors), then flush `customers@30` cleanly.
    {
        let mut drv = mk_driver();
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
            xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(10),
            batch: ChangelogBatch::from_deltaring(make_batch_2(&[1], &["poison"])),
        }])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let _ = drv.step_cdc_round(&mut cdc, 8).unwrap();
        let rep2 = drv.step_cdc_round(&mut cdc, 8).unwrap();
        assert_eq!(rep2.newly_quarantined, vec![left.clone()]);

        // Sibling `customers` flush MUST NOT wipe `orders` quarantine in checkpoint!
        let evs2 = Arc::new(Mutex::new(VecDeque::from(vec![CdcEvent::Data {
            xid: None, table: right.clone(), cursor: OpaqueCursor::from_u64(30),
            batch: ChangelogBatch::from_deltaring(make_batch_2(&[2], &["healthy_customer"])),
        }])));
        let mut cdc2 = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs2 };
        let rep3 = drv.step_cdc_round(&mut cdc2, 8).unwrap();
        assert_eq!(rep3.table_epochs_committed, 1);
        assert!(matches!(
            drv.checkpoint().state.table_progress.get(&left.canonical_key()).map(|p| &p.phase),
            Some(SyncPhase::Quarantined { .. })
        ));
    }

    // Restart: `orders` MUST remain Quarantined, while `customers` stays active with cursor=30!
    {
        let mut drv = mk_driver();
        assert!(matches!(drv.table_voq_state(&left), Some(TableVoqState::Quarantined { .. })));
        assert_eq!(drv.quarantined_table_ids(), vec![left.clone()]);
        assert_eq!(drv.active_table_ids(), vec![right.clone()]);
        let evs = Arc::new(Mutex::new(VecDeque::from(vec![
            CdcEvent::Data {
                xid: None, table: left.clone(), cursor: OpaqueCursor::from_u64(40),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[3], &["should_drop"])),
            },
            CdcEvent::Data {
                xid: None, table: right.clone(), cursor: OpaqueCursor::from_u64(30),
                batch: ChangelogBatch::from_deltaring(make_batch_2(&[2], &["dup_cust"])),
            },
        ])));
        let mut cdc = ScriptedCdc { fence_cur: OpaqueCursor::from_u64(1), events: evs };
        let rep = drv.step_cdc_round(&mut cdc, 8).unwrap();
        assert_eq!(rep.table_epochs_committed, 0, "quarantined left and committed right must not execute");
    }
}

// =========================================================================
// P0 #3: Read-only reconcile refuses stateful live scan & never touches prod ring/mirror
// =========================================================================

struct MemMultiSource {
    specs: Vec<TableSpec>,
    data: BTreeMap<TableId, Vec<DeltaBatch>>,
}

impl SourceMetadata for MemMultiSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: true, supports_exported_snapshot: true, ..Default::default() }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.iter().map(|s| s.id.clone()).collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.iter().find(|s| &s.id == table).cloned()
            .ok_or_else(|| ConnectorError::InvalidInput(format!("unknown table {table}")))
    }
}

impl SplitEnumerator for MemMultiSource {
    fn next_split(&mut self, spec: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let idx = cur.map_or(0usize, |c| usize::from(c.0[0]));
        let total = self.data.get(&spec.id).map_or(0, Vec::len);
        if idx >= total { return Ok(None); }
        Ok(Some((SplitDesc { split_id: idx as u64, payload: vec![] }, SplitCursor(vec![(idx + 1) as u8]))))
    }
}

impl SplitReader for MemMultiSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let b = self.data.get(&spec.id).and_then(|v| v.get(split.split_id as usize)).cloned();
        Ok(Box::new(b.into_iter().map(Ok)))
    }
}

struct StatefulProbeStage {
    transform_calls: Arc<AtomicUsize>,
    persistent: bool,
}

impl BatchTransformStage for StatefulProbeStage {
    fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(s.clone()) }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn transform_and_stage_epoch(&mut self, _: &TableId, _: u64, b: &[ChangelogBatch]) -> Result<TransformedEpoch, ConnectorError> {
        self.transform_calls.fetch_add(1, Ordering::SeqCst);
        let n: u64 = b.iter().map(|x| x.batch.num_rows() as u64).sum();
        Ok(TransformedEpoch {
            batches: b.to_vec(),
            ring_ledger: SyncIronLedger { source_rows: n, synthesized_rows: 0, sink_committed_rows: n, filtered_rows: 0, aux_dlq_rows: 0 },
            dlq_batches: vec![], dlq_codes: vec![], dlq_columns: vec![], dlq_stages: vec![], staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { true }
    fn has_persistent_checkpoint(&self) -> bool { self.persistent }
}

struct ReconcileGuardHost {
    spec_tbl: TableSpec,
    rows: Vec<DeltaBatch>,
    observed_tx_ckpt_dirs: Vec<PathBuf>,
    observed_tx_mirrors: Vec<bool>,
    transform_calls: Arc<AtomicUsize>,
}

impl JobConnectorHost for ReconcileGuardHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemMultiSource {
            specs: vec![self.spec_tbl.clone()],
            data: BTreeMap::from([(self.spec_tbl.id.clone(), self.rows.clone())]),
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemMultiSource {
            specs: vec![self.spec_tbl.clone()],
            data: BTreeMap::from([(self.spec_tbl.id.clone(), self.rows.clone())]),
        }))
    }
    fn build_table_transform(&mut self, spec: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        self.observed_tx_ckpt_dirs.push(spec.state.checkpoint_dir.clone());
        self.observed_tx_mirrors.push(spec.state.checkpoint_mirror.is_some());
        Ok(Some(Box::new(StatefulProbeStage {
            transform_calls: Arc::clone(&self.transform_calls),
            persistent: true,
        })))
    }
}

#[test]
fn r2_p0_3_reconcile_live_refuses_stateful_and_isolates_prod_ring_and_mirror() {
    let prod_dir = ScopedTempDir::new("r2_p0_3_prod");
    let mirror_dir = ScopedTempDir::new("r2_p0_3_mirror");
    let sentinel = b"PROD_RING_GROUP_PARQUET_SENTINEL_V1";
    let prod_grp = prod_dir.join("ring").join("t1").join("groups").join("group_00_epoch_00000001.parquet");
    let mir_grp = mirror_dir.join("ring").join("t1").join("groups").join("group_00_epoch_00000001.parquet");
    fs::create_dir_all(prod_grp.parent().unwrap()).unwrap();
    fs::create_dir_all(mir_grp.parent().unwrap()).unwrap();
    fs::write(&prod_grp, sentinel).unwrap();
    fs::write(&mir_grp, sentinel).unwrap();

    let yaml = format!(
        "version: 1\nname: r2_p0_3_stateful_reconcile\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  sql: \"SELECT id, val FROM t1\"\n\
         state:\n  checkpoint_dir: \"{}\"\n  checkpoint_mirror:\n    dir: \"{}\"\n",
        prod_dir.path().to_string_lossy().replace('\\', "/"),
        mirror_dir.path().to_string_lossy().replace('\\', "/"),
    );
    let job = parse_job_yaml_expanded(&yaml).unwrap();
    let tid = TableId::new("public", "t1");
    let tspec = TableSpec::new(tid, schema_id_val(), vec!["id".into()]);
    let calls = Arc::new(AtomicUsize::new(0));
    let mut host = ReconcileGuardHost {
        spec_tbl: tspec,
        rows: vec![make_batch_2(&[1, 2], &["a", "b"])],
        observed_tx_ckpt_dirs: vec![],
        observed_tx_mirrors: vec![],
        transform_calls: Arc::clone(&calls),
    };

    let err = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Live, ..Default::default() }).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "stateful live reconcile must reject with PreflightRejected, got {err}");
    assert_eq!(calls.load(Ordering::SeqCst), 0, "stateful transform_and_stage_epoch must never execute during live reconcile");
    assert!(!host.observed_tx_ckpt_dirs.is_empty());
    assert!(host.observed_tx_ckpt_dirs.iter().all(|d| d != prod_dir.path()), "build_table_transform must receive isolated temp dir, never prod checkpoint_dir");
    assert!(host.observed_tx_mirrors.iter().all(|&m| !m), "build_table_transform must never attach prod S2 checkpoint_mirror");
    assert_eq!(fs::read(&prod_grp).unwrap(), sentinel);
    assert_eq!(fs::read(&mir_grp).unwrap(), sentinel);
}

// =========================================================================
// P1 #4: Concurrent multi-table backfill with key_tracked_fingerprints: true
// =========================================================================

struct BackfillHost {
    specs: Vec<TableSpec>,
    data: BTreeMap<TableId, Vec<DeltaBatch>>,
    sinks: Arc<Mutex<BTreeMap<TableId, Arc<Mutex<SharedSinkState>>>>>,
    stop_after_backfill: Arc<AtomicBool>,
}

struct StopImmediatelyCdc {
    stop_flag: Arc<AtomicBool>,
}

impl MultiplexedCdcStream for StopImmediatelyCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::ExportedSnapshot { snapshot_id: "s0".into(), cursor: OpaqueCursor::from_u64(10) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        self.stop_flag.store(true, Ordering::Release);
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

impl JobConnectorHost for BackfillHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemMultiSource { specs: self.specs.clone(), data: self.data.clone() }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(StopImmediatelyCdc { stop_flag: Arc::clone(&self.stop_after_backfill) }))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, pks: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let st = self.sinks.lock().unwrap().entry(target.clone()).or_default().clone();
        Ok(Box::new(MockSink { tid: target.clone(), spec: TableSpec::new(target.clone(), schema_id_val(), pks.to_vec()), st }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, pks: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let rows_map = self.sinks.lock().unwrap().get(target).map(|s| s.lock().unwrap().rows.clone()).unwrap_or_default();
        let ids: Vec<i64> = rows_map.keys().copied().collect();
        let vals: Vec<&str> = rows_map.values().map(String::as_str).collect();
        let batches = if ids.is_empty() { vec![] } else { vec![make_batch_2(&ids, &vals)] };
        Ok(Box::new(MemMultiSource {
            specs: vec![TableSpec::new(target.clone(), schema_id_val(), pks.to_vec())],
            data: BTreeMap::from([(target.clone(), batches)]),
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
fn r2_p1_4_concurrent_multitable_backfill_key_tracked_fingerprints_no_fjall_race() {
    let dir = ScopedTempDir::new("r2_p1_4_backfill_fjall");
    let mut specs = Vec::new();
    let mut data = BTreeMap::new();
    for t in 1..=4i64 {
        let tid = TableId::new("public", format!("tbl_{t}"));
        specs.push(TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]));
        // 6 splits per table to maximize concurrent Fjall commit overlap across all 4 threads!
        let splits: Vec<DeltaBatch> = (0..6i64)
            .map(|s| {
                let base = t * 1000 + s * 10;
                make_batch_2(&[base + 1, base + 2, base + 3], &["a", "b", "c"])
            })
            .collect();
        data.insert(tid, splits);
    }
    let yaml = format!(
        "version: 1\nname: r2_p1_4_concurrent_fp\nread_mode: snapshot_then_cdc\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: testdb\n  user: postgres\n  slot_name: dr_r2_slot\n  publication: dr_r2_pub\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         limits:\n  table_parallelism: 4\n  snapshot_parallelism: 1\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.path().to_string_lossy().replace('\\', "/"),
    );
    let job = parse_job_yaml_expanded(&yaml).unwrap();
    let signals = JobControlSignals::new(None);
    let mut host = BackfillHost {
        specs: specs.clone(),
        data: data.clone(),
        sinks: Arc::new(Mutex::new(BTreeMap::new())),
        stop_after_backfill: signals.shutdown_flag(),
    };

    JobRunner::run(&job, None, &mut host, &signals).expect("concurrent 4-table key-tracked backfill must not race in Fjall");

    let rep = run_job_reconcile(&job, &mut host, &ReconcileOptions { mode: ReconcileMode::Checkpoint, ..Default::default() }).unwrap();
    assert!(rep.all_matched, "all 4 tables must reconcile 100% via zero-scan checkpoint fingerprints: {rep:?}");
    assert_eq!(rep.tables.len(), 4);
    assert!(rep.tables.iter().all(|t| t.mode_used == "checkpoint"));
}

// =========================================================================
// P1 #5: IpcSidecarBridge::ack_cursor never regresses respawn resume cursor
// =========================================================================

type RecordedSeeks = Arc<Mutex<Vec<(usize, Option<OpaqueCursor>)>>>;
type ScriptedSidecarEvents = Arc<Mutex<VecDeque<(Option<SidecarCdcWire>, Option<DeltaBatch>, bool)>>>;

struct ScriptedSidecarTransport {
    session: usize,
    seen_seeks: RecordedSeeks,
    events: ScriptedSidecarEvents,
    pending_frames: VecDeque<SidecarFrame>,
    crash_next_read: bool,
}

impl SidecarTransport for ScriptedSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        if let SidecarFrame::Control(bytes) = frame {
            let req: SidecarControlReq = serde_json::from_slice(bytes).unwrap();
            match req {
                SidecarControlReq::AckCursor { .. } => {
                    let resp = serde_json::to_vec(&SidecarControlResp::Unit).unwrap();
                    self.pending_frames.push_back(SidecarFrame::Control(resp));
                }
                SidecarControlReq::NextCdcEvent { after_cursor } => {
                    self.seen_seeks.lock().unwrap().push((self.session, after_cursor));
                    if let Some((wire_opt, batch_opt, crash)) = self.events.lock().unwrap().pop_front() {
                        if crash {
                            self.crash_next_read = true;
                        } else if let Some(w) = wire_opt {
                            let resp = serde_json::to_vec(&SidecarControlResp::Cdc(w)).unwrap();
                            self.pending_frames.push_back(SidecarFrame::Control(resp));
                            if let Some(qb) = batch_opt {
                                self.pending_frames.push_back(SidecarFrame::Batch(qb));
                            }
                        } else {
                            let resp = serde_json::to_vec(&SidecarControlResp::Cdc(SidecarCdcWire::None)).unwrap();
                            self.pending_frames.push_back(SidecarFrame::Control(resp));
                        }
                    } else {
                        let resp = serde_json::to_vec(&SidecarControlResp::Cdc(SidecarCdcWire::None)).unwrap();
                        self.pending_frames.push_back(SidecarFrame::Control(resp));
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        if self.crash_next_read {
            self.crash_next_read = false;
            return Ok(None); // Unexpected EOF -> triggers respawn!
        }
        Ok(self.pending_frames.pop_front())
    }
    fn terminate(&mut self) {}
}

#[test]
fn r2_p1_5_sidecar_bridge_ack_cursor_never_regresses_respawn_cursor() {
    for (c1, c2) in [
        (OpaqueCursor::from_u64(10), OpaqueCursor::from_u64(20)),
        (OpaqueCursor::opaque_token(b"mongo_tok_1".to_vec()), OpaqueCursor::opaque_token(b"mongo_tok_2".to_vec())),
    ] {
        let seen_seeks = Arc::new(Mutex::new(Vec::new()));
        let session_id = Arc::new(AtomicUsize::new(0));
        let tbl_a = TableId::new("public", "a");
        let tbl_b = TableId::new("public", "b");
        let events = Arc::new(Mutex::new(VecDeque::from(vec![
            (
                Some(SidecarCdcWire::Data { xid: None, table: tbl_a, cursor: c1.clone(), row_kinds: None, changed_cols_mask: None }),
                Some(make_batch_2(&[1], &["a1"])),
                false,
            ),
            (
                Some(SidecarCdcWire::Data { xid: None, table: tbl_b, cursor: c2.clone(), row_kinds: None, changed_cols_mask: None }),
                Some(make_batch_2(&[2], &["b2"])),
                false,
            ),
            // Next read crashes sidecar -> respawns -> session 2 must seek to c2, NEVER regressed c1!
            (None, None, true),
            (None, None, false),
        ])));
        let ss = Arc::clone(&seen_seeks);
        let evs = Arc::clone(&events);
        let sid = Arc::clone(&session_id);
        let spawner = Box::new(move || -> Result<Box<dyn SidecarTransport>, ConnectorError> {
            let s = sid.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(Box::new(ScriptedSidecarTransport {
                session: s,
                seen_seeks: Arc::clone(&ss),
                events: Arc::clone(&evs),
                pending_frames: VecDeque::new(),
                crash_next_read: false,
            }))
        });
        let mut bridge = IpcSidecarBridge::new(
            spawner, "mock", TableId::new("public", "a"),
            SourceCapabilities::default(),
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
                supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
                supports_partial_column_update: false, supports_partition_overwrite: false,
                supports_online_ddl: true, case_sensitive_identifiers: true,
            },
        );

        assert!(bridge.next_event().unwrap().is_some()); // delivers c1
        assert!(bridge.next_event().unwrap().is_some()); // delivers c2
        bridge.ack_cursor(&c1).unwrap(); // acks older c1 while c2 is still queued/spilled!
        let _ = bridge.next_event().unwrap(); // crashes session 1, respawns session 2!
        assert_eq!(bridge.respawn_count(), 1);
        let seeks = seen_seeks.lock().unwrap();
        let respawn_seek = seeks.iter().find(|(s, _)| *s == 2).expect("session 2 seek recorded");
        assert_eq!(respawn_seek.1.as_ref(), Some(&c2), "respawn seek MUST stay at c2 and never regress to c1");
    }
}

// =========================================================================
// P1 #6: Refusing unarmed incremental fingerprint + Fjall purge + online recovery checksum clear
// =========================================================================

#[test]
fn r2_p1_6a_cleared_fingerprint_purges_fjall_and_refuses_to_rearm_when_epoch_nonzero() {
    let dir = ScopedTempDir::new("r2_p1_6a_fp_purge");
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");
    let s1 = TableSpec::new(t1.clone(), schema_id_val(), vec!["id".into()]);
    let s2 = TableSpec::new(t2.clone(), schema_id_val(), vec!["id".into()]);

    let fjall_dir = dir.join("fjall");
    {
        let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).unwrap());
        let mut fp1 = TableFingerprintSession::open_or_init(dir.path(), 1, 0, &s1, 16, Some(Arc::clone(&fjall)), vec![]).unwrap();
        let mut fp2 = TableFingerprintSession::open_or_init(dir.path(), 2, 0, &s2, 16, Some(Arc::clone(&fjall)), vec![]).unwrap();
        assert!(fp1.is_enabled() && fp2.is_enabled());
        let b1 = make_batch_2(&[1, 2], &["a", "b"]);
        let b2 = make_batch_2(&[10, 20], &["x", "y"]);
        let mut sums = BTreeMap::new();
        fp1.stage_epoch_upsert_delete(1, &[&b1.payload], &[], &[&b1], &mut sums).unwrap();
        fp1.publish_staged().unwrap();
        fp2.stage_epoch_upsert_delete(1, &[&b2.payload], &[], &[&b2], &mut sums).unwrap();
        fp2.publish_staged().unwrap();
        assert!(fingerprint_file_path(dir.path(), 1).exists());
        assert!(fingerprint_file_path(dir.path(), 2).exists());
    }

    // Invalidate table_ord=1: must delete t1.bin AND purge ALL ord=1 Fjall keys while keeping ord=2 intact!
    invalidate_table_fingerprint_state(dir.path(), 1, 16, None).unwrap();
    assert!(!fingerprint_file_path(dir.path(), 1).exists());
    assert!(fingerprint_file_path(dir.path(), 2).exists());

    let fjall: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(&fjall_dir, 4 * 1024 * 1024).unwrap());
    let mut ord1_keys = 0usize;
    let mut ord2_keys = 0usize;
    for v in 0..16u16 {
        ord1_keys += fjall.scan_prefix_page(v, FINGERPRINT_OPERATOR_ID, &1u32.to_be_bytes(), None, 100, 65536).unwrap().items.len();
        ord2_keys += fjall.scan_prefix_page(v, FINGERPRINT_OPERATOR_ID, &2u32.to_be_bytes(), None, 100, 65536).unwrap().items.len();
    }
    assert_eq!(ord1_keys, 0, "ord=1 Fjall fingerprint keys must be purged");
    assert_eq!(ord2_keys, 2, "sibling ord=2 Fjall fingerprint keys must stay untouched");

    // Re-inject a stale key under ord=1, then simulate restart with expected_table_epoch = 5 > 0 and no t1.bin:
    let mut stale_key = 1u32.to_be_bytes().to_vec();
    stale_key.extend_from_slice(b"stale_pk");
    fjall.write_batch(3, FINGERPRINT_OPERATOR_ID, &[(&stale_key, Some(&42u64.to_le_bytes()))]).unwrap();
    let ep = fjall.committed_epoch().unwrap() + 1;
    fjall.commit_epoch(ep).unwrap();

    let mut restarted = TableFingerprintSession::open_or_init(dir.path(), 1, 5, &s1, 16, Some(Arc::clone(&fjall)), vec![]).unwrap();
    assert!(!restarted.is_enabled(), "open_or_init MUST refuse to arm when expected_table_epoch > 0 and t1.bin is missing");
    assert_eq!(purge_table_fingerprint_keys(fjall.as_ref(), 1, 16).unwrap(), 0, "open_or_init refusal must purge stale Fjall keys");

    // Next live CDC epoch (6) on disabled session MUST NOT write a poisoned t1.bin!
    let cdc_b = make_batch_2(&[1], &["updated"]);
    let mut sums = BTreeMap::new();
    restarted.stage_epoch_upsert_delete(6, &[&cdc_b.payload], &[], &[&cdc_b], &mut sums).unwrap();
    restarted.publish_staged().unwrap();
    assert!(!fingerprint_file_path(dir.path(), 1).exists(), "disabled session MUST NOT emit poisoned t1.bin");

    // Verify ground-truth scan on t2 still matches untouched t2.bin.
    let mut src2 = MemMultiSource { specs: vec![s2], data: BTreeMap::from([(t2.clone(), vec![make_batch_2(&[10, 20], &["x", "y"])])]) };
    let truth2 = scan_table_vnode_fingerprints(&mut src2, &t2, None, 100, 16).unwrap();
    let loaded2 = deltaring_connector::decode_fingerprint_file(&fs::read(fingerprint_file_path(dir.path(), 2)).unwrap()).unwrap();
    assert_eq!(loaded2.buckets, truth2);
}

#[test]
fn r2_p1_6b_prepare_table_for_online_recovery_clears_and_persists_numeric_checksums() {
    let dir = ScopedTempDir::new("r2_p1_6b_online_rec");
    let tid = TableId::new("public", "acct");
    let tspec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
    let mut init_ckpt = PersistedSyncCheckpoint { pipeline_id: 9, ..Default::default() };
    init_ckpt.table_numeric_checksums.insert(tid.canonical_key(), BTreeMap::from([("id".into(), 999_000_000)]));
    init_ckpt.state.table_progress.insert(
        tid.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "test".into() },
            split_cursor: None, inflight_splits: vec![], high_fence: None, committed_cursor: None,
        },
    );
    let mut store = MemorySyncCheckpointStore::default();
    store.save(&init_ckpt).unwrap();

    let mut drv = MultiTableVoqDriver::new(
        9, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), store,
    )
    .unwrap();
    let sink = Box::new(MockSink { tid: tid.clone(), spec: tspec.clone(), st: Arc::new(Mutex::new(SharedSinkState::default())) });
    drv.register_table_sink(tspec.clone(), sink, WriteMode::Upsert).unwrap();
    assert!(drv.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()));

    let _ = drv.prepare_table_for_online_recovery(tspec, None).unwrap();
    assert!(
        !drv.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()),
        "prepare_table_for_online_recovery must clear stale table_numeric_checksums"
    );
    // Also verify on FsSyncCheckpointStore that the cleared checksum is persisted to disk!
    let mut fs_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    fs_store.save(&init_ckpt).unwrap();
    let mut drv_fs = MultiTableVoqDriver::new(
        9, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), fs_store,
    )
    .unwrap();
    let sink2 = Box::new(MockSink { tid: tid.clone(), spec: TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]), st: Arc::new(Mutex::new(SharedSinkState::default())) });
    drv_fs.register_table_sink(TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]), sink2, WriteMode::Upsert).unwrap();
    let _ = drv_fs.prepare_table_for_online_recovery(TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]), None).unwrap();
    let reloaded = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(!reloaded.table_numeric_checksums.contains_key(&tid.canonical_key()), "cleared numeric checksums must persist in sync_manifest.json");
}

// =========================================================================
// P1 #7: ResourceGuard::poll sync disk re-check preserves cgroup quota.limit_bytes
// =========================================================================

#[test]
fn r2_p1_7_resource_guard_sync_disk_recheck_preserves_cgroup_rss_limit() {
    let dir = ScopedTempDir::new("r2_p1_7_guard");
    // Case A: config.max_rss_bytes = None (relying solely on Linux cgroup memory.max).
    let cfg_cgroup_only = ResourceGuardConfig {
        max_rss_bytes: None,
        min_free_disk_bytes: u64::MAX / 4, // guarantees cached < 2 * min_free -> triggers sync disk re-check!
        sample_interval_ms: 60_000,
    };
    let mut g1 = ResourceGuard::start(cfg_cgroup_only, dir.path(), None, 4);
    g1.apply_observed_samples(Some(900), Some(1000), Some(1));
    let snap1 = g1.poll().unwrap();
    assert_eq!(snap1.rss_limit_bytes, 1000, "sync disk re-check must NOT clobber cgroup limit_bytes to 0");
    assert_eq!(snap1.mem_action, BackpressureAction::FreezeSourceCredits);
    assert!(g1.controller().is_frozen(), "90% RSS against cgroup limit must freeze ingestion");

    // Case B: config.max_rss_bytes = Some(2000), tighter cgroup limit = Some(1000).
    let cfg_both = ResourceGuardConfig {
        max_rss_bytes: Some(2000),
        min_free_disk_bytes: u64::MAX / 4,
        sample_interval_ms: 60_000,
    };
    let mut g2 = ResourceGuard::start(cfg_both, dir.path(), None, 4);
    g2.apply_observed_samples(Some(900), Some(1000), Some(1));
    let snap2 = g2.poll().unwrap();
    assert_eq!(snap2.rss_limit_bytes, 1000, "sync disk re-check must NOT raise tighter cgroup limit to config.max_rss_bytes");
    assert!(g2.controller().is_frozen());
}

// =========================================================================
// P1 #8: shadow_diff enforces C2 new_column_guard_readonly (incl. cold rebuild)
// =========================================================================

struct MaskSpyStage {
    masked_cols: Arc<Mutex<BTreeSet<String>>>,
    fail_upgrade_preflight: bool,
    stateful: bool,
}

impl BatchTransformStage for MaskSpyStage {
    fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(s.clone()) }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn preflight_upgrade_compat(&self) -> Result<(), ConnectorError> {
        if self.fail_upgrade_preflight {
            Err(ConnectorError::Protocol("simulated stateful upgrade incompatibility".into()))
        } else {
            Ok(())
        }
    }
    fn transform_and_stage_epoch(&mut self, _: &TableId, _: u64, batches: &[ChangelogBatch]) -> Result<TransformedEpoch, ConnectorError> {
        let masked = self.masked_cols.lock().unwrap().clone();
        let mut out = Vec::with_capacity(batches.len());
        let mut rows = 0u64;
        for cb in batches {
            let rb = &cb.batch.payload;
            rows += rb.num_rows() as u64;
            let cols: Vec<_> = rb.schema().fields().iter().enumerate().map(|(i, f)| {
                if masked.contains(f.name()) && *f.data_type() == DataType::Utf8View {
                    let red: Vec<&str> = (0..rb.num_rows()).map(|_| "MASKED_PII").collect();
                    Arc::new(StringViewArray::from(red)) as Arc<dyn Array>
                } else {
                    Arc::clone(rb.column(i))
                }
            }).collect();
            let new_rb = RecordBatch::try_new(rb.schema(), cols)?;
            let new_db = DeltaBatch::try_new(cb.batch.envelope, new_rb, cb.batch.dlq_mask.clone(), cb.batch.z_weights.clone())?;
            out.push(ChangelogBatch::from_deltaring(new_db));
        }
        Ok(TransformedEpoch {
            batches: out,
            ring_ledger: SyncIronLedger { source_rows: rows, synthesized_rows: 0, sink_committed_rows: rows, filtered_rows: 0, aux_dlq_rows: 0 },
            dlq_batches: vec![], dlq_codes: vec![], dlq_columns: vec![], dlq_stages: vec![], staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { self.stateful }
    fn register_fail_closed_mask_columns(&mut self, cols: &[String]) -> Result<(), ConnectorError> {
        let mut g = self.masked_cols.lock().unwrap();
        for c in cols { g.insert(c.clone()); }
        Ok(())
    }
}

struct ShadowC2Host {
    spec_tbl: TableSpec,
    rows: Vec<DeltaBatch>,
    fail_first_preflight: bool,
    builds: usize,
    all_masked_handles: Vec<Arc<Mutex<BTreeSet<String>>>>,
    stateful: bool,
}

impl JobConnectorHost for ShadowC2Host {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemMultiSource {
            specs: vec![self.spec_tbl.clone()],
            data: BTreeMap::from([(self.spec_tbl.id.clone(), self.rows.clone())]),
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        self.builds += 1;
        let h = Arc::new(Mutex::new(BTreeSet::new()));
        self.all_masked_handles.push(Arc::clone(&h));
        let fail_pf = self.fail_first_preflight && self.builds == 1;
        Ok(Some(Box::new(MaskSpyStage { masked_cols: h, fail_upgrade_preflight: fail_pf, stateful: self.stateful })))
    }
}

#[test]
fn r2_p1_8_shadow_diff_enforces_c2_new_column_guard_pause_mask_and_cold_rebuild() {
    let snap_dir = ScopedTempDir::new("r2_p1_8_snap");
    let tid = TableId::new("public", "users");
    let tspec = TableSpec::new(tid.clone(), schema_id_name_ssn(), vec!["id".into()]);
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1, committed_epoch: 5, ..Default::default() };
    ckpt.table_epochs.insert(tid.canonical_key(), 5);
    ckpt.state.table_ordinals.insert(tid.canonical_key(), 1);
    ckpt.baseline_declared_columns.insert(tid.canonical_key(), vec!["id".into(), "name".into()]);
    FsSyncCheckpointStore::new(snap_dir.path()).unwrap().save(&ckpt).unwrap();

    let key = ephem_key("shadow_c2");
    let mk_job = |policy: &str| {
        let yaml = format!(
            "version: 1\nname: shadow_c2_{policy}\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: {policy}\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            snap_dir.path().to_string_lossy().replace('\\', "/")
        );
        parse_job_yaml_expanded(&yaml).unwrap()
    };

    // (A) PauseTable MUST reject undeclared 'ssn' column!
    let pause_job = mk_job("pause_table");
    let mut h_base = ShadowC2Host {
        spec_tbl: tspec.clone(), rows: vec![make_batch_3(&[1], &["alice"], &["999-00-1111"])],
        fail_first_preflight: false, builds: 0, all_masked_handles: vec![], stateful: false,
    };
    let mut h_cand = ShadowC2Host {
        spec_tbl: tspec.clone(), rows: vec![make_batch_3(&[1], &["alice"], &["999-00-1111"])],
        fail_first_preflight: false, builds: 0, all_masked_handles: vec![], stateful: false,
    };
    let err = run_shadow_diff(&pause_job, &pause_job, &mut h_base, &mut h_cand, &ShadowDiffOptions {
        snapshot_dir: Some(snap_dir.path().to_path_buf()), ..Default::default()
    }).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "PauseTable must reject undeclared column in shadow_diff, got {err}");

    // (B) MaskDefault MUST register 'ssn' on BOTH warm baseline AND cold-rebuilt candidate arm!
    let mask_job = mk_job("mask_default");
    let mut h_base2 = ShadowC2Host {
        spec_tbl: tspec.clone(), rows: vec![make_batch_3(&[1], &["alice"], &["999-00-1111"])],
        fail_first_preflight: false, builds: 0, all_masked_handles: vec![], stateful: true,
    };
    let mut h_cand2 = ShadowC2Host {
        spec_tbl: tspec, rows: vec![make_batch_3(&[1], &["alice"], &["999-00-1111"])],
        fail_first_preflight: true, builds: 0, all_masked_handles: vec![], stateful: true,
    };
    let rep = run_shadow_diff(&mask_job, &mask_job, &mut h_base2, &mut h_cand2, &ShadowDiffOptions {
        snapshot_dir: Some(snap_dir.path().to_path_buf()),
        allow_cold_candidate: true,
        ..Default::default()
    }).unwrap();
    assert!(rep.candidate_cold_start, "candidate should have undergone cold rebuild");
    assert_eq!(h_cand2.builds, 2, "candidate stage must be built twice (warm fail + cold rebuild)");
    assert!(h_base2.all_masked_handles[0].lock().unwrap().contains("ssn"), "baseline arm must mask undeclared 'ssn'");
    assert!(h_cand2.all_masked_handles[1].lock().unwrap().contains("ssn"), "cold-rebuilt candidate arm must ALSO mask undeclared 'ssn'");
    let rendered = serde_json::to_string(&rep).unwrap();
    assert!(!rendered.contains("999-00-1111"), "plaintext undeclared PII must NEVER leak into shadow diff report");
}

// =========================================================================
// P1 #9: SIGHUP reload & diff reject mutating `tables` when `join_route` is active
// =========================================================================

#[test]
fn r2_p1_9_join_route_rejects_live_tables_reload_and_diff_marks_restart_required() {
    let base_yaml = r#"
version: 1
name: r2_join_reload
read_mode: cdc_only
write_mode: upsert
source:
  kind: postgres
  host: 127.0.0.1
  port: 5432
  database: testdb
  user: postgres
  slot_name: dr_r2_join_slot
  publication: dr_r2_join_pub
tables:
  include: ["orders", "customers"]
transform:
  sql: "SELECT o.id, c.name FROM orders o JOIN customers c ON o.cid = c.id"
  join_route:
    tables: ["orders", "customers"]
    target_table: enriched_orders
sink:
  kind: files
  format: parquet
  path: /tmp/out
state:
  checkpoint_dir: /tmp/ckpt_r2_join_reload
"#;
    let spec = parse_job_yaml_expanded(base_yaml).unwrap();
    let mut mutated = spec.clone();
    mutated.tables.include = vec!["orders".into(), "customers".into(), "extra_tbl".into()];

    let err = spec.validate_reload_compat(&mutated).unwrap_err();
    assert!(matches!(err, ConnectorError::InvalidInput(_)), "mutating tables under join_route must fail SIGHUP reload compat");
    let diff = diff_job_specs(&spec, &mutated).unwrap();
    let tbl_entry = diff.changes.iter().find(|c| c.field == "tables").expect("tables diff entry");
    assert_eq!(tbl_entry.impact, DiffImpact::RestartRequired);
    assert!(diff.max_impact >= DiffImpact::RestartRequired);

    // Non-join_route job still permits live tables filter reload as ReloadSafe.
    let mut plain = spec.clone();
    plain.transform = None;
    let mut plain_upd = plain.clone();
    plain_upd.tables.include = vec!["orders".into()];
    assert!(plain.validate_reload_compat(&plain_upd).is_ok());
    let plain_diff = diff_job_specs(&plain, &plain_upd).unwrap();
    assert_eq!(plain_diff.max_impact, DiffImpact::ReloadSafe);
}
