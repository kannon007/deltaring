//! Round 8 P0/P1 Regression Tests (`#339` #1-#4) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{commit_changelog_epoch_with_stage, SyncRunnerConfig};
use deltaring_connector::{
    parse_job_yaml_expanded, BatchTransformStage, CdcEvent, ChangelogBatch, CommitGuarantee,
    ConnectorError, CursorFence, JobConnectorHost, JobControlSignals, JobRunner, JobSpec,
    JobStatus, ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint,
    PreRingBatchEnricher, PreparedToken, RingTransformStage, RowKind, SinkCapabilities, SinkConfig,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncPhase, TableId,
    TableSchemaPlan, TableSpec, TableSyncProgress, TableVoqState, TransactionalTableSink,
    VoqConfig, VoqCoordinator, WriteMode,
};
use deltaring_core::{frame_flags, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};
use deltaring_ring::{DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore, VNodeState};

fn schema_id_val() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
    ]))
}

fn schema_id_val_extra() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
        Field::new("extra", DataType::Utf8View, true),
    ]))
}

fn schema_orders() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("risk_score", DataType::Float64, true),
        Field::new("bio", DataType::Utf8View, true),
    ]))
}

fn mk_id_val_cb(pid: u32, ep: u64, rows: &[(i64, Option<i64>)]) -> ChangelogBatch {
    let rb = RecordBatch::try_new(
        schema_id_val(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32), rb, None, None)
            .unwrap(),
    )
}

// =========================================================================
// #339 P0 #1: VOQ requeue fallback seq, cancel_async_ddl prior capture,
//             and SchemaChanged save-before-mark_table_committed
// =========================================================================

#[test]
fn r8_p0_1a_cancel_async_ddl_requeue_fallback_pins_global_min_cursor() {
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut voq = VoqCoordinator::new(VoqConfig::default(), store).unwrap();
    let tid = TableId::new("public", "orders");
    let spec_v2 = TableSpec::new(tid.clone(), schema_id_val_extra(), vec!["id".into()]);

    // Repro (a) from #339:
    // Register tid with initial_safe_cursor = committed_cursor = Some(100).
    // Ingest Data(200) and SchemaChanged(300), begin_async_ddl_all_segments,
    // commit segs[0] (200) -> inflight_prior_safe = None, fail segs[1] -> cancel_async_ddl.
    voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
    voq.register_table(tid.clone(), Some(OpaqueCursor::from_u64(100)));
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid.clone(),
        cursor: OpaqueCursor::from_u64(200),
        batch: mk_id_val_cb(81, 1, &[(1, Some(10))]),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::SchemaChanged {
        xid: None,
        table: tid.clone(),
        new_spec: spec_v2.clone(),
        cursor: OpaqueCursor::from_u64(300),
    })
    .unwrap();

    let segs = voq.begin_async_ddl_all_segments(&tid).unwrap();
    assert_eq!(segs.len(), 2);
    voq.mark_table_committed(&tid, OpaqueCursor::from_u64(200));
    voq.cancel_async_ddl(&tid, vec![segs[1].clone()]).unwrap();
    assert_eq!(
        voq.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(200)),
        "fallback prior after partial async-DDL commit MUST pin global_min_cursor at 200, never 300"
    );

    // Multi-segment cancel_async_ddl (segs[0] fails before any commit):
    // BOTH segments must inherit inflight_prior_safe so committing segs[0] later still pins segs[1].
    let store2: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut voq2 = VoqCoordinator::new(VoqConfig::default(), store2).unwrap();
    voq2.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
    voq2.register_table(tid.clone(), Some(OpaqueCursor::from_u64(100)));
    voq2.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid.clone(),
        cursor: OpaqueCursor::from_u64(200),
        batch: mk_id_val_cb(81, 1, &[(1, Some(10))]),
    })
    .unwrap();
    voq2.ingest_event(CdcEvent::SchemaChanged {
        xid: None,
        table: tid.clone(),
        new_spec: spec_v2.clone(),
        cursor: OpaqueCursor::from_u64(300),
    })
    .unwrap();
    let segs2 = voq2.begin_async_ddl_all_segments(&tid).unwrap();
    voq2.cancel_async_ddl(&tid, segs2).unwrap();
    assert_eq!(voq2.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(100)));
    let popped0 = voq2.pop_next_segment(&tid).unwrap();
    assert!(matches!(popped0, deltaring_connector::TableVoqSegment::Data(_)));
    voq2.mark_table_committed(&tid, OpaqueCursor::from_u64(200));
    assert_eq!(
        voq2.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(100)),
        "second requeued segment MUST also retain inflight_prior_safe instead of advancing to 300"
    );

    // Multi-table invariant: Table A's fallback prior (200) MUST NOT beat Table B's earlier
    // uncommitted item (prior_safe = (seq=2, cur=150))!
    let store3: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut voq3 = VoqCoordinator::new(VoqConfig::default(), store3).unwrap();
    let tid_a = TableId::new("public", "ta");
    let tid_b = TableId::new("public", "tb");
    voq3.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
    voq3.register_table(tid_a.clone(), Some(OpaqueCursor::from_u64(100)));
    voq3.register_table(tid_b.clone(), Some(OpaqueCursor::from_u64(100)));
    voq3.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid_b.clone(),
        cursor: OpaqueCursor::from_u64(150),
        batch: mk_id_val_cb(81, 1, &[(1, Some(1))]),
    })
    .unwrap();
    let b1 = voq3.pop_next_segment(&tid_b).unwrap();
    assert!(matches!(b1, deltaring_connector::TableVoqSegment::Data(_)));
    voq3.mark_table_committed(&tid_b, OpaqueCursor::from_u64(150));
    // Now Table B has uncommitted Data(180) stamped with prior_safe = (seq=2, cur=150).
    voq3.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid_b.clone(),
        cursor: OpaqueCursor::from_u64(180),
        batch: mk_id_val_cb(81, 2, &[(2, Some(2))]),
    })
    .unwrap();
    voq3.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid_a.clone(),
        cursor: OpaqueCursor::from_u64(200),
        batch: mk_id_val_cb(81, 3, &[(3, Some(3))]),
    })
    .unwrap();
    voq3.ingest_event(CdcEvent::SchemaChanged {
        xid: None,
        table: tid_a.clone(),
        new_spec: TableSpec::new(tid_a.clone(), schema_id_val_extra(), vec!["id".into()]),
        cursor: OpaqueCursor::from_u64(300),
    })
    .unwrap();
    let segs_a = voq3.begin_async_ddl_all_segments(&tid_a).unwrap();
    voq3.mark_table_committed(&tid_a, OpaqueCursor::from_u64(200));
    voq3.cancel_async_ddl(&tid_a, vec![segs_a[1].clone()]).unwrap();
    assert_eq!(
        voq3.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(150)),
        "fallback prior (200) on Table A MUST NOT override Table B's earlier uncommitted prior (150)"
    );

    // Non-monotonic opaque token cursor: fallback MUST fail closed (None), never advancing to tok_300!
    let store4: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut voq4 = VoqCoordinator::new(VoqConfig::default(), store4).unwrap();
    voq4.set_initial_safe_cursor(Some(OpaqueCursor::opaque_token(b"tok_100".to_vec())));
    voq4.register_table(tid.clone(), Some(OpaqueCursor::opaque_token(b"tok_100".to_vec())));
    voq4.ingest_event(CdcEvent::Data {
        xid: None,
        table: tid.clone(),
        cursor: OpaqueCursor::opaque_token(b"tok_200".to_vec()),
        batch: mk_id_val_cb(81, 1, &[(1, Some(1))]),
    })
    .unwrap();
    voq4.ingest_event(CdcEvent::SchemaChanged {
        xid: None,
        table: tid.clone(),
        new_spec: spec_v2,
        cursor: OpaqueCursor::opaque_token(b"tok_300".to_vec()),
    })
    .unwrap();
    let segs4 = voq4.begin_async_ddl_all_segments(&tid).unwrap();
    voq4.mark_table_committed(&tid, OpaqueCursor::opaque_token(b"tok_200".to_vec()));
    voq4.cancel_async_ddl(&tid, vec![segs4[1].clone()]).unwrap();
    assert_eq!(
        voq4.compute_global_min_cursor(),
        None,
        "non-monotonic opaque cursor fallback MUST fail closed rather than advancing past uncommitted DDL"
    );
}

#[derive(Clone)]
struct FailOnceCkptStore {
    inner: MemorySyncCheckpointStore,
    fail_next: Arc<AtomicBool>,
}

impl SyncCheckpointStore for FailOnceCkptStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        self.inner.load()
    }
    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        if self.fail_next.swap(false, Ordering::AcqRel) {
            return Err(ConnectorError::Transport("injected transient ckpt save failure".into()));
        }
        self.inner.save(ckpt)
    }
}

type StagedRow = (i64, Vec<Option<String>>, Option<Vec<bool>>);

struct SimpleTableSink {
    tid: TableId,
    caps: SinkCapabilities,
    spec: Arc<Mutex<Option<TableSpec>>>,
    rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
    staged: Vec<StagedRow>,
}

impl SimpleTableSink {
    fn new(tid: TableId, supports_partial: bool) -> Self {
        Self {
            tid,
            caps: SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                supports_partial_column_update: supports_partial,
                supports_exact_keyless_delete: false,
                accepts_ordered_op_stream: false,
                case_sensitive_identifiers: false,
            },
            spec: Arc::new(Mutex::new(None)),
            rows: Arc::new(Mutex::new(BTreeMap::new())),
            staged: Vec::new(),
        }
    }
}

impl SinkSchemaAdmin for SimpleTableSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.spec.lock().unwrap().clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            *self.spec.lock().unwrap() = Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for SimpleTableSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let (batch, mask) = match op {
            SinkWriteOp::Upsert { batch, changed_cols_mask } => (batch, changed_cols_mask.map(|m| m.to_vec())),
            SinkWriteOp::Append(batch) => (batch, None),
            _ => return Ok(0),
        };
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..batch.num_rows() {
            let mut vals = Vec::with_capacity(batch.num_columns());
            for c in 0..batch.num_columns() {
                let col = batch.column(c);
                let s = if col.is_null(r) {
                    None
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    Some(a.value(r).to_string())
                } else if let Some(a) = col.as_any().downcast_ref::<Float64Array>() {
                    Some(format!("{:.2}", a.value(r)))
                } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                    Some(a.value(r).to_string())
                } else {
                    Some("?".into())
                };
                vals.push(s);
            }
            self.staged.push((ids.value(r), vals, mask.clone()));
        }
        Ok(batch.num_rows() as u64)
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let n = self.staged.len() as u64;
        for (pk, vals, mask) in self.staged.drain(..) {
            if let Some(m) = mask {
                let entry = g.entry(pk).or_insert_with(|| vec![None; vals.len()]);
                if entry.len() < vals.len() {
                    entry.resize(vals.len(), None);
                }
                for (i, v) in vals.into_iter().enumerate() {
                    if m.get(i).copied().unwrap_or(true) {
                        entry[i] = v;
                    }
                }
            } else {
                g.insert(pk, vals);
            }
        }
        Ok(SinkReceipt {
            sink_kind: "simple_mock",
            epoch_or_version: 1,
            physical_rows_written: n,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

struct RecordingCdc {
    events: VecDeque<CdcEvent>,
    acked: Vec<OpaqueCursor>,
}

impl MultiplexedCdcStream for RecordingCdc {
    fn register_table_schema(&mut self, _: &TableSpec) -> Result<(), ConnectorError> { Ok(()) }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.events.pop_front()) }
    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        self.acked.push(cursor.clone());
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
}

#[test]
fn r8_p0_1b_schema_changed_ckpt_save_failure_preserves_inflight_prior_and_cursor() {
    let tid = TableId::new("public", "orders");
    let spec_v1 = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
    let spec_v2 = TableSpec::new(tid.clone(), schema_id_val_extra(), vec!["id".into()]);
    let fail_next = Arc::new(AtomicBool::new(false));
    let store = FailOnceCkptStore {
        inner: MemorySyncCheckpointStore::default(),
        fail_next: Arc::clone(&fail_next),
    };
    let state: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(82, caps, VoqConfig::default(), state, store)
        .unwrap()
        .with_bubble_transient_disconnects(true);
    driver.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
    driver
        .register_table_sink(spec_v1, Box::new(SimpleTableSink::new(tid.clone(), true)), WriteMode::Upsert)
        .unwrap();

    // Round 1: commit Data(200) cleanly so committed_cursor = 200 and global_min_cursor = 200.
    let mut cdc = RecordingCdc {
        events: VecDeque::from(vec![CdcEvent::Data {
            xid: None,
            table: tid.clone(),
            cursor: OpaqueCursor::from_u64(200),
            batch: mk_id_val_cb(82, 1, &[(1, Some(10))]),
        }]),
        acked: Vec::new(),
    };
    let rep1 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep1.acked_global_cursor, Some(OpaqueCursor::from_u64(200)));
    assert_eq!(cdc.acked, vec![OpaqueCursor::from_u64(200)]);

    // Round 2 (Repro (b) from #339): deliver SchemaChanged(300) and fail ckpt_store.save!
    cdc.events.push_back(CdcEvent::SchemaChanged {
        xid: None,
        table: tid.clone(),
        new_spec: spec_v2,
        cursor: OpaqueCursor::from_u64(300),
    });
    fail_next.store(true, Ordering::Release);
    let err = driver.step_cdc_round(&mut cdc, 16).unwrap_err();
    assert!(matches!(err, ConnectorError::Transport(_)));

    // Verify in-memory ckpt did NOT bump table_progress to 300, global_min_cursor stayed 200,
    // and SchemaChanged(300) is requeued with prior_safe pinning global_min_cursor at 200!
    assert_eq!(driver.checkpoint().state.global_min_cursor, Some(OpaqueCursor::from_u64(200)));
    assert_eq!(
        driver.checkpoint().state.table_progress[&tid.canonical_key()].committed_cursor,
        Some(OpaqueCursor::from_u64(200))
    );
    assert_eq!(cdc.acked, vec![OpaqueCursor::from_u64(200)]);

    // Round 3: drain_committed_for_shutdown / next round retries the requeued SchemaChanged(300)
    // and advances global_min_cursor to 300 ONLY after durable save succeeds!
    let rep3 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep3.ddl_evolutions_applied, 1);
    assert_eq!(rep3.acked_global_cursor, Some(OpaqueCursor::from_u64(300)));
    assert_eq!(cdc.acked, vec![OpaqueCursor::from_u64(200), OpaqueCursor::from_u64(300)]);
}

// =========================================================================
// #339 P0 #2: Per-table source_caps on SIGHUP-added tables & fail-closed
//             partial mask guard in prepare_table_epoch
// =========================================================================

struct PerTableBatchSource {
    specs: BTreeMap<TableId, TableSpec>,
    caps: BTreeMap<TableId, SourceCapabilities>,
}

impl SourceMetadata for PerTableBatchSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        }
    }
    fn table_capabilities(&mut self, table: &TableId) -> Result<SourceCapabilities, ConnectorError> {
        Ok(self.caps.get(table).copied().unwrap_or_else(|| self.capabilities()))
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput(table.to_string()))
    }
}

impl SplitEnumerator for PerTableBatchSource {
    fn next_split(
        &mut self,
        _: &TableSpec,
        _: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        Ok(None)
    }
}

impl SplitReader for PerTableBatchSource {
    fn read_split(
        &mut self,
        _: &TableSpec,
        _: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        Ok(Box::new(std::iter::empty()))
    }
}

struct SighupRejectHost {
    specs: BTreeMap<TableId, TableSpec>,
    caps: BTreeMap<TableId, SourceCapabilities>,
    yaml_path: std::path::PathBuf,
    yaml_v2: String,
    signals: JobControlSignals,
    cdc_registered: Arc<Mutex<Vec<TableId>>>,
    sink_supports_partial: bool,
}

struct SighupRejectCdc {
    yaml_path: std::path::PathBuf,
    yaml_v2: String,
    signals: JobControlSignals,
    cdc_registered: Arc<Mutex<Vec<TableId>>>,
    polls: usize,
}

impl MultiplexedCdcStream for SighupRejectCdc {
    fn register_table_schema(&mut self, table: &TableSpec) -> Result<(), ConnectorError> {
        self.cdc_registered.lock().unwrap().push(table.id.clone());
        Ok(())
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        self.polls += 1;
        if self.polls == 1 {
            fs::write(&self.yaml_path, &self.yaml_v2)?;
            self.signals.request_reload();
        } else if self.polls >= 3 {
            self.signals.request_shutdown();
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::ExportedSnapshot {
            snapshot_id: "snap_r8".into(),
            cursor: OpaqueCursor::from_u64(10),
        })
    }
}

impl JobConnectorHost for SighupRejectHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(PerTableBatchSource {
            specs: self.specs.clone(),
            caps: self.caps.clone(),
        }))
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        _: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(SighupRejectCdc {
            yaml_path: self.yaml_path.clone(),
            yaml_v2: self.yaml_v2.clone(),
            signals: self.signals.clone(),
            cdc_registered: Arc::clone(&self.cdc_registered),
            polls: 0,
        }))
    }
    fn open_table_sink(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(SimpleTableSink::new(target.clone(), self.sink_supports_partial)))
    }
    fn build_table_transform(
        &mut self,
        _: &JobSpec,
        _: &TableSpec,
        _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
fn r8_p0_2a_sighup_added_table_validates_own_source_caps_and_rejects_toast_mismatch() {
    for read_mode in ["cdc_only", "snapshot_then_cdc"] {
        let dir = ScopedTempDir::new(&format!("r8_p0_2a_{read_mode}"));
        let t_full = TableId::new("public", "t_full");
        let t_def = TableId::new("public", "t_default");
        let yaml_path = dir.path().join("job.yaml");
        let mk_yaml = |inc: &str| {
            format!(
                "version: 1\nname: r8_p0_2a_{read_mode}\npipeline_id: 802\nread_mode: {read_mode}\nwrite_mode: upsert\n\
                 source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
                 sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
                 tables:\n  include: [{inc}]\n\
                 state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 5\n",
                dir.path().to_string_lossy().replace('\\', "/")
            )
        };
        let yaml_v1 = mk_yaml("\"public.t_full\"");
        let yaml_v2 = mk_yaml("\"public.t_full\", \"public.t_default\"");
        fs::write(&yaml_path, &yaml_v1).unwrap();
        let spec: JobSpec = parse_job_yaml_expanded(&yaml_v1).unwrap();
        let signals = JobControlSignals::new(None);
        let cdc_registered = Arc::new(Mutex::new(Vec::new()));

        let mut specs = BTreeMap::new();
        specs.insert(t_full.clone(), TableSpec::new(t_full.clone(), schema_orders(), vec!["id".into()]));
        specs.insert(t_def.clone(), TableSpec::new(t_def.clone(), schema_orders(), vec!["id".into()]));
        let mut caps = BTreeMap::new();
        caps.insert(
            t_full.clone(),
            SourceCapabilities {
                supports_cdc: true,
                supports_exported_snapshot: true,
                emits_full_before_image: true,
                emits_unchanged_large_cols: true,
            },
        );
        caps.insert(
            t_def.clone(),
            SourceCapabilities {
                supports_cdc: true,
                supports_exported_snapshot: true,
                emits_full_before_image: false,
                emits_unchanged_large_cols: false,
            },
        );
        let mut host = SighupRejectHost {
            specs,
            caps,
            yaml_path: yaml_path.clone(),
            yaml_v2,
            signals: signals.clone(),
            cdc_registered: Arc::clone(&cdc_registered),
            sink_supports_partial: false,
        };
        JobRunner::run(&spec, Some(&yaml_path), &mut host, &signals).unwrap();

        let status_raw = fs::read_to_string(dir.path().join("status.json")).unwrap();
        let status: JobStatus = serde_json::from_str(&status_raw).unwrap();
        let reload_err = status
            .last_reload_error
            .as_deref()
            .expect("SIGHUP add of REPLICA IDENTITY DEFAULT table onto full-row sink MUST record reload error");
        assert!(
            reload_err.contains("unchanged large/TOAST"),
            "unexpected reload error for {read_mode}: {reload_err}"
        );
        assert_eq!(status.active_tables, vec!["public.t_full".to_string()]);
        assert!(
            !cdc_registered.lock().unwrap().contains(&t_def),
            "rejected table MUST NOT register on CDC stream"
        );
    }

    // Live SchemaChanged DDL on a table registered with per-table caps (emits_full_before_image=false)
    // inside a driver whose startup source_caps has emits_full_before_image=true MUST validate
    // against entry.source_caps (rejecting drop of PK to keyless Upsert).
    let tid = TableId::new("public", "dyn_tbl");
    let full_caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let table_caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: false,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(
        83,
        full_caps,
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        MemorySyncCheckpointStore::default(),
    )
    .unwrap();
    let keyed_spec = TableSpec::new(tid.clone(), schema_id_val(), vec!["id".into()]);
    let keyless_spec = TableSpec::new(tid.clone(), schema_id_val(), Vec::new());
    driver
        .register_table_sink_with_transform_and_caps(
            keyed_spec,
            Box::new(SimpleTableSink::new(tid.clone(), true)),
            WriteMode::Upsert,
            None,
            table_caps,
        )
        .unwrap();
    let mut cdc = RecordingCdc {
        events: VecDeque::from(vec![CdcEvent::SchemaChanged {
            xid: None,
            table: tid.clone(),
            new_spec: keyless_spec,
            cursor: OpaqueCursor::from_u64(50),
        }]),
        acked: Vec::new(),
    };
    let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep.newly_quarantined, vec![tid.clone()]);
    assert!(matches!(driver.table_voq_state(&tid), Some(TableVoqState::Quarantined { .. })));
}

#[test]
fn r8_p0_2b_prepare_table_epoch_fails_closed_on_omitted_partial_mask_without_partial_sink() {
    let tid = TableId::new("public", "toast_orders");
    let spec = TableSpec::new(tid.clone(), schema_orders(), vec!["id".into()]);
    let mut sink = SimpleTableSink::new(tid.clone(), false); // full-row-rewrite sink (!supports_partial_column_update)
    let rows_arc = Arc::clone(&sink.rows);
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 84, ..Default::default() };
    let mut store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 84,
        table_ord: 1,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };

    // Epoch 1: full insert `(1, "AAPL", 0.50, "keep-toast-bio")`.
    let rb1 = RecordBatch::try_new(
        schema_orders(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("AAPL")])),
            Arc::new(Float64Array::from(vec![Some(0.50)])),
            Arc::new(StringViewArray::from(vec![Some("keep-toast-bio")])),
        ],
    )
    .unwrap();
    let cb1 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(84, 1, 0, 1, 10, 1, 1), rb1, None, None).unwrap(),
    );
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: Some(OpaqueCursor::from_u64(1)),
    };
    commit_changelog_epoch_with_stage(
        &[cb1], &spec, &mut sink, &mut ckpt, &mut store, WriteMode::Upsert, prog.clone(), &cfg, None,
    )
    .unwrap();
    assert_eq!(rows_arc.lock().unwrap()[&1][3].as_deref(), Some("keep-toast-bio"));

    // Epoch 2: simulate live `ALTER TABLE ... REPLICA IDENTITY DEFAULT` emitting partial UPDATE
    // with `bio = NULL` and `changed_cols_mask = Some([true, true, true, false])`.
    let rb2 = RecordBatch::try_new(
        schema_orders(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("NVDA")])),
            Arc::new(Float64Array::from(vec![Some(0.99)])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    let cb2 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(84, 1, 0, 2, 20, 1, 1), rb2, None, None).unwrap(),
    )
    .with_changed_cols(vec![true, true, true, false]);

    let err = commit_changelog_epoch_with_stage(
        std::slice::from_ref(&cb2),
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        prog.clone(),
        &cfg,
        None,
    )
    .unwrap_err();
    assert!(
        matches!(err, ConnectorError::PreflightRejected(_)),
        "expected PreflightRejected on omitted partial mask without partial sink, got {err:?}"
    );
    assert_eq!(
        rows_arc.lock().unwrap()[&1][3].as_deref(),
        Some("keep-toast-bio"),
        "existing TOAST column MUST NOT be overwritten with NULL"
    );

    // Also verify Append mode on a partial-capable sink fails closed (can_partial == false in Append)!
    let mut partial_sink = SimpleTableSink::new(tid, true);
    let err_append = commit_changelog_epoch_with_stage(
        &[cb2],
        &spec,
        &mut partial_sink,
        &mut ckpt,
        &mut store,
        WriteMode::Append,
        prog,
        &cfg,
        None,
    )
    .unwrap_err();
    assert!(matches!(err_append, ConnectorError::PreflightRejected(_)));
}

// =========================================================================
// #339 P1 #3: Exact reachability DP in filter_kinds_after_ring_dlq
// =========================================================================

struct MaskEmailAndJsonCartridge;

impl OperatorCartridge for MaskEmailAndJsonCartridge {
    fn contract(&self) -> deltaring_core::CartridgeContract {
        deltaring_core::CartridgeContract {
            name: "mask_email_and_json",
            read_columns: &["email", "payload"],
            write_columns: &["email", "payload"],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let sc = batch.payload.schema();
        let email_idx = sc.index_of("email").unwrap();
        let payload_idx = sc.index_of("payload").unwrap();
        let emails = batch.payload.column(email_idx).as_any().downcast_ref::<StringViewArray>().unwrap();
        let payloads = batch.payload.column(payload_idx).as_any().downcast_ref::<StringViewArray>().unwrap();
        let mut dlq = LazyDlqBuilder::new(batch.num_rows());
        let mut out_emails = Vec::with_capacity(batch.num_rows());
        let mut out_payloads = Vec::with_capacity(batch.num_rows());
        for r in 0..batch.num_rows() {
            out_emails.push(Some(format!("hmac:{}", emails.value(r))));
            if payloads.value(r) == "{bad" {
                dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
                out_payloads.push(None);
            } else {
                out_payloads.push(Some("{\"a\":\"masked\"}".to_string()));
            }
        }
        let mut cols = batch.payload.columns().to_vec();
        cols[email_idx] = Arc::new(StringViewArray::from(out_emails));
        cols[payload_idx] = Arc::new(StringViewArray::from(out_payloads));
        batch.payload = RecordBatch::try_new(sc, cols).map_err(CoreError::Arrow)?;
        let (mask, mut entries) = dlq.finish();
        if let Some(m) = mask {
            batch.dlq_mask = Some(m);
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        Ok(batch)
    }
}

#[test]
fn r8_p1_3_ring_dlq_exact_dp_rejects_ambiguous_6_row_and_solves_backtracking() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("email", DataType::Utf8View, false),
        Field::new("tier", DataType::Utf8View, false),
        Field::new("payload", DataType::Utf8View, true),
    ]));
    let tid = TableId::new("public", "events");
    let mk_stage = || {
        let rt = DeterministicRingRuntime::new(None, vec![Box::new(MaskEmailAndJsonCartridge)], None);
        RingTransformStage::new(85, 1, false, rt, None)
            .with_partial_mask_passthrough(BTreeSet::from(["email".to_string(), "payload".to_string()]))
    };

    // 1) Exact 6-row ambiguous repro from #339 (w = +1: Insert in DLQ, UpdateAfter in OUT):
    // Greedy can_finish falsely returned Some([Insert, Insert, Insert]); exact DP MUST return None!
    let rb_ambig = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["u1", "u2", "u3", "u4", "u5", "u6"])),
            Arc::new(StringViewArray::from(vec!["gold", "gold", "silver", "gold", "gold", "silver"])),
            Arc::new(StringViewArray::from(vec!["{bad", "{bad", "{bad", "{\"a\":1}", "{\"a\":1}", "{\"a\":1}"])),
        ],
    )
    .unwrap();
    let cb_ambig_pos = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(85, 1, 0, 1, 100, 1, 6),
            rb_ambig.clone(),
            None,
            Some(ScalarBuffer::from(vec![1i32; 6])),
        )
        .unwrap(),
    )
    .with_row_kinds(ScalarBuffer::from(vec![
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
    ]));
    let tr_pos = mk_stage().transform_and_stage_epoch(&tid, 1, &[cb_ambig_pos]).unwrap();
    assert_eq!(tr_pos.batches[0].batch.num_rows(), 3);
    assert_eq!(tr_pos.dlq_batches[0].num_rows(), 3);
    assert_eq!(
        tr_pos.batches[0].row_kinds, None,
        "ambiguous 6-row DLQ alignment MUST return None, never mislabeled Insert"
    );

    // 2) Same 6-row ambiguous pattern with w = -1 (UpdateBefore in DLQ, Delete in OUT):
    let cb_ambig_neg = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(85, 1, 0, 2, 200, 1, 6),
            rb_ambig,
            None,
            Some(ScalarBuffer::from(vec![-1i32; 6])),
        )
        .unwrap(),
    )
    .with_row_kinds(ScalarBuffer::from(vec![
        RowKind::UpdateBefore as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateBefore as u8,
        RowKind::Delete as u8,
        RowKind::Delete as u8,
        RowKind::Delete as u8,
    ]));
    let tr_neg = mk_stage().transform_and_stage_epoch(&tid, 2, &[cb_ambig_neg]).unwrap();
    assert_eq!(
        tr_neg.batches[0].row_kinds, None,
        "ambiguous 6-row w=-1 alignment MUST return None, never mislabeling Delete as UpdateBefore"
    );

    // 3) Backtracking-required UNAMBIGUOUS 6-row case:
    // r=0..2: ["gold","gold","silver"] -> DLQ (Insert); r=3..5: ["gold","gold","bronze"] -> OUT (UpdateAfter).
    // Greedy can_finish failed here, whereas exact DP recovers exact [UpdateAfter x3]!
    let rb_backtrack = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec!["u1", "u2", "u3", "u4", "u5", "u6"])),
            Arc::new(StringViewArray::from(vec!["gold", "gold", "silver", "gold", "gold", "bronze"])),
            Arc::new(StringViewArray::from(vec!["{bad", "{bad", "{bad", "{\"a\":1}", "{\"a\":1}", "{\"a\":1}"])),
        ],
    )
    .unwrap();
    let cb_bt = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(85, 1, 0, 3, 300, 1, 6),
            rb_backtrack,
            None,
            Some(ScalarBuffer::from(vec![1i32; 6])),
        )
        .unwrap(),
    )
    .with_row_kinds(ScalarBuffer::from(vec![
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::Insert as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateAfter as u8,
    ]));
    let tr_bt = mk_stage().transform_and_stage_epoch(&tid, 3, &[cb_bt]).unwrap();
    assert_eq!(
        tr_bt.batches[0].row_kinds.as_deref(),
        Some(&[RowKind::UpdateAfter as u8; 3][..]),
        "exact DP MUST backtrack cleanly and recover unambiguous [UpdateAfter; 3]"
    );

    // 4) Guard against empty surviving_kinds slice (ks.first()? must not panic).
    let rb_one = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(vec!["u9"])),
            Arc::new(StringViewArray::from(vec!["gold"])),
            Arc::new(StringViewArray::from(vec!["{\"a\":1}"])),
        ],
    )
    .unwrap();
    let cb_empty_ks = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(85, 1, 0, 4, 400, 1, 1), rb_one, None, None).unwrap(),
    )
    .with_row_kinds(ScalarBuffer::from(Vec::<u8>::new()));
    let tr_empty = mk_stage().transform_and_stage_epoch(&tid, 4, &[cb_empty_ks]).unwrap();
    assert_eq!(tr_empty.batches[0].row_kinds, None);
}

// =========================================================================
// #339 P1 #4: PreRingBatchEnricher in-place column replacement sets mask=true
//             and excludes enricher_output_col from ring/privacy mask rejection
// =========================================================================

struct InPlaceRiskScoreEnricher {
    in_cols: Vec<String>,
    out_col: String,
    score: f64,
}

impl PreRingBatchEnricher for InPlaceRiskScoreEnricher {
    fn enrich_batch(&mut self, batch: DeltaBatch) -> Result<DeltaBatch, ConnectorError> {
        let n = batch.num_rows();
        let arr = Arc::new(Float64Array::from(vec![Some(self.score); n]));
        Ok(batch.with_column_nullable(&self.out_col, arr, true)?)
    }
    fn output_column_name(&self) -> Option<&str> {
        Some(&self.out_col)
    }
    fn input_columns(&self) -> &[String] {
        &self.in_cols
    }
}

#[test]
fn r8_p1_4_callout_inplace_column_replacement_sets_mask_true_and_allows_privacy_on_output() {
    let tid = TableId::new("public", "orders");
    let spec = TableSpec::new(tid.clone(), schema_orders(), vec!["id".into()]);
    let fc_cols = Arc::new(RwLock::new(BTreeSet::from(["risk_score".to_string()])));

    let rt = DeterministicRingRuntime::new(None, Vec::new(), None);
    let mut stage = RingTransformStage::new(86, 1, false, rt, None)
        .with_pre_enricher(Box::new(InPlaceRiskScoreEnricher {
            in_cols: vec!["symbol".into()],
            out_col: "risk_score".into(),
            score: 0.99,
        }))
        .with_fail_closed_mask_cols(Arc::clone(&fc_cols))
        .with_partial_mask_passthrough(BTreeSet::from(["risk_score".to_string()]));

    // 1) Partial UPDATE (1, "NVDA", NULL, NULL) with mask [true, true, false, false]:
    //    `symbol` (input) is present, `risk_score` (existing output col, also in static_read_cols
    //    & fail_closed_mask_cols) is omitted, `bio` (untouched TOAST col) is omitted.
    let rb_upd = RecordBatch::try_new(
        schema_orders(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("NVDA")])),
            Arc::new(Float64Array::from(vec![None::<f64>])),
            Arc::new(StringViewArray::from(vec![None::<&str>])),
        ],
    )
    .unwrap();
    let cb_upd = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(86, 1, 0, 2, 20, 1, 1), rb_upd, None, None).unwrap(),
    )
    .with_changed_cols(vec![true, true, false, false]);

    let tr = stage.transform_and_stage_epoch(&tid, 2, std::slice::from_ref(&cb_upd)).unwrap();
    assert_eq!(
        tr.batches[0].changed_cols_mask.as_deref(),
        Some(&[true, true, true, false][..]),
        "in-place callout output column MUST force mask bit to true while preserving false on untouched bio"
    );

    // 2) End-to-end into a partial-update sink: verify `risk_score = 0.99` is written and `bio` is preserved!
    let mut sink = SimpleTableSink::new(tid.clone(), true);
    let rows_arc = Arc::clone(&sink.rows);
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 86, ..Default::default() };
    let mut store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 86,
        table_ord: 1,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: Some(OpaqueCursor::from_u64(1)),
    };
    let rb_init = RecordBatch::try_new(
        schema_orders(),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("AAPL")])),
            Arc::new(Float64Array::from(vec![Some(0.10)])),
            Arc::new(StringViewArray::from(vec![Some("original-toast-bio")])),
        ],
    )
    .unwrap();
    let cb_init = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(86, 1, 0, 1, 10, 1, 1), rb_init, None, None).unwrap(),
    );
    commit_changelog_epoch_with_stage(
        &[cb_init], &spec, &mut sink, &mut ckpt, &mut store, WriteMode::Upsert, prog.clone(), &cfg, None,
    )
    .unwrap();

    commit_changelog_epoch_with_stage(
        &[cb_upd],
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        prog,
        &cfg,
        Some(&mut stage),
    )
    .unwrap();
    let row = rows_arc.lock().unwrap()[&1].clone();
    assert_eq!(row[1].as_deref(), Some("NVDA"));
    assert_eq!(row[2].as_deref(), Some("0.99"), "in-place enriched risk_score MUST be written to sink");
    assert_eq!(row[3].as_deref(), Some("original-toast-bio"), "untouched bio MUST be preserved");

    // 3) Omitting an enricher input column (`symbol`, mask[1]=false) MUST STILL fail closed!
    let cb_missing_in = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(86, 1, 0, 3, 30, 1, 1),
            RecordBatch::try_new(
                schema_orders(),
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(StringViewArray::from(vec![None::<&str>])),
                    Arc::new(Float64Array::from(vec![None::<f64>])),
                    Arc::new(StringViewArray::from(vec![Some("new-bio")])),
                ],
            )
            .unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
    .with_changed_cols(vec![true, false, false, true]);
    let err_in = stage.transform_and_stage_epoch(&tid, 3, &[cb_missing_in]).err().unwrap();
    assert!(matches!(err_in, ConnectorError::PreflightRejected(_)));

    // 4) Omitting a non-enricher-output fail-closed column (`bio`) MUST STILL fail closed!
    stage.register_fail_closed_mask_columns(&["bio".into()]).unwrap();
    let cb_missing_bio = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(86, 1, 0, 4, 40, 1, 1),
            RecordBatch::try_new(
                schema_orders(),
                vec![
                    Arc::new(Int64Array::from(vec![1])),
                    Arc::new(StringViewArray::from(vec![Some("MSFT")])),
                    Arc::new(Float64Array::from(vec![None::<f64>])),
                    Arc::new(StringViewArray::from(vec![None::<&str>])),
                ],
            )
            .unwrap(),
            None,
            None,
        )
        .unwrap(),
    )
    .with_changed_cols(vec![true, true, false, false]);
    let err_bio = stage.transform_and_stage_epoch(&tid, 4, &[cb_missing_bio]).err().unwrap();
    assert!(matches!(err_bio, ConnectorError::PreflightRejected(_)));
}
