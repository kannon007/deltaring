//! Round 11 P0/P1 Regression Tests (`#393` #1-#5 & #7) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    run_table_snapshot_sync_with_options, SnapshotRunOptions, SyncRunnerConfig,
};
use deltaring_connector::{
    fingerprint_file_path, parse_job_yaml_expanded, recover_quarantined_table,
    request_online_table_recovery, run_job_reconcile, run_shadow_diff, BatchTransformStage,
    CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence,
    FsSyncCheckpointStore, JobConnectorHost, JobControlSignals, JobRunner, JobSpec, JobStatus,
    ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint, PreparedToken,
    ReadMode, ReconcileOptions, RingTransformStage, ShadowDiffOptions, SinkCapabilities,
    SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig,
    SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore,
    SyncIronLedger, SyncPhase, TableId, TableSchemaPlan, TableSpec, TableSyncProgress,
    TransactionalTableSink, TransformedEpoch, VoqConfig, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::{CheckpointCoordinator, DeterministicRingRuntime, StagedRingEpoch};
use deltaring_state::{MemStateStore, ScopedTempDir};

type RowCell = Option<String>;
type TableRowsMap = Arc<Mutex<BTreeMap<i64, Vec<RowCell>>>>;
type AppendedLog = Arc<Mutex<Vec<Vec<RowCell>>>>;
type SplitRows = Vec<(i64, RowCell)>;
type TableSplitsMap = BTreeMap<TableId, Vec<(String, SplitRows)>>;

fn schema_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]))
}

fn schema_order_items() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("item_no", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
    ]))
}

fn schema_order_qty_only() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("qty", DataType::Int64, false),
    ]))
}

fn mk_id_name_db(pid: u32, ep: u64, rows: &[(i64, Option<&str>)]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_name(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn make_job_spec_yaml(
    dir: &ScopedTempDir,
    name: &str,
    pid: u32,
    read_mode: &str,
    write_mode: &str,
    include_expr: &str,
    table_parallelism: usize,
) -> String {
    format!(
        "version: 1\nname: {name}\npipeline_id: {pid}\nread_mode: {read_mode}\nwrite_mode: {write_mode}\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [{include_expr}]\n\
         limits:\n  table_parallelism: {table_parallelism}\n  retry_initial_backoff_ms: 1\n  retry_max_backoff_ms: 5\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 2\n",
        dir.path().to_string_lossy().replace('\\', "/")
    )
}

enum StagedOp {
    Upsert { pk: i64, vals: Vec<RowCell> },
    Delete(i64),
    Append(Vec<RowCell>),
    Overwrite,
}

struct MockSink {
    tid: TableId,
    caps: SinkCapabilities,
    spec: Arc<Mutex<Option<TableSpec>>>,
    rows: TableRowsMap,
    appended: AppendedLog,
    write_modes: Arc<Mutex<Vec<WriteMode>>>,
    staged: Vec<StagedOp>,
}

impl MockSink {
    fn new(
        tid: TableId,
        rows: TableRowsMap,
        appended: AppendedLog,
        write_modes: Arc<Mutex<Vec<WriteMode>>>,
    ) -> Self {
        Self {
            tid,
            caps: SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_partition_overwrite: true,
                supports_online_ddl: true,
                supports_partial_column_update: false,
                supports_exact_keyless_delete: false,
                accepts_ordered_op_stream: false,
                case_sensitive_identifiers: false,
            },
            spec: Arc::new(Mutex::new(None)),
            rows,
            appended,
            write_modes,
            staged: Vec::new(),
        }
    }

    fn decode_row(batch: &RecordBatch, r: usize) -> Vec<RowCell> {
        (0..batch.num_columns())
            .map(|c| {
                let col = batch.column(c);
                if col.is_null(r) {
                    None
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    Some(a.value(r).to_string())
                } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                    Some(a.value(r).to_string())
                } else {
                    Some("?".into())
                }
            })
            .collect()
    }
}

impl SinkSchemaAdmin for MockSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.spec.lock().unwrap().clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            *self.spec.lock().unwrap() =
                Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for MockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.write_modes.lock().unwrap().push(mode.clone());
        self.staged.clear();
        if matches!(mode, WriteMode::OverwriteTable | WriteMode::OverwritePartition(_)) {
            self.staged.push(StagedOp::Overwrite);
        }
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged.push(StagedOp::Delete(ids.value(r)));
                }
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged.push(StagedOp::Upsert {
                        pk: ids.value(r),
                        vals: Self::decode_row(batch, r),
                    });
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::Append(batch) | SinkWriteOp::OverwritePartition { batch, .. } => {
                for r in 0..batch.num_rows() {
                    let vals = Self::decode_row(batch, r);
                    if let Some(ids) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                        self.staged.push(StagedOp::Upsert { pk: ids.value(r), vals: vals.clone() });
                    }
                    self.staged.push(StagedOp::Append(vals));
                }
                Ok(batch.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let mut app = self.appended.lock().unwrap();
        let mut n = 0u64;
        for op in self.staged.drain(..) {
            match op {
                StagedOp::Overwrite => {
                    g.clear();
                    app.clear();
                }
                StagedOp::Delete(pk) => {
                    g.remove(&pk);
                    n += 1;
                }
                StagedOp::Upsert { pk, vals } => {
                    g.insert(pk, vals);
                    n += 1;
                }
                StagedOp::Append(vals) => {
                    app.push(vals);
                    n += 1;
                }
            }
        }
        Ok(SinkReceipt {
            sink_kind: "r11_mock",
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

struct MockBatchSource {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    caps: SourceCapabilities,
    read_log: Arc<Mutex<Vec<(TableId, String)>>>,
    inc_high_water: Option<OpaqueCursor>,
    seen_since: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    since_filter: Option<u64>,
}

impl SourceMetadata for MockBatchSource {
    fn capabilities(&self) -> SourceCapabilities { self.caps }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput(table.to_string()))
    }
}

impl SplitEnumerator for MockBatchSource {
    fn configure_incremental_from(
        &mut self,
        _: &TableId,
        since: Option<&OpaqueCursor>,
    ) -> Result<(), ConnectorError> {
        self.seen_since.lock().unwrap().push(since.cloned());
        self.since_filter = since.and_then(OpaqueCursor::to_u64);
        Ok(())
    }

    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(self.inc_high_water.clone())
    }

    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let Some(list) = self.splits.get(&spec.id) else { return Ok(None); };
        let idx = match cursor {
            None => 0,
            Some(c) => std::str::from_utf8(&c.0).unwrap_or("0").parse::<usize>().unwrap_or(list.len()),
        };
        if idx >= list.len() {
            return Ok(None);
        }
        let split_name = list[idx].0.clone();
        Ok(Some((
            SplitDesc { split_id: (idx + 1) as u64, payload: split_name.into_bytes() },
            SplitCursor((idx + 1).to_string().into_bytes()),
        )))
    }
}

impl SplitReader for MockBatchSource {
    fn pin_exported_snapshot(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let split_name = String::from_utf8_lossy(&split.payload).into_owned();
        self.read_log.lock().unwrap().push((spec.id.clone(), split_name.clone()));
        let rows = self
            .splits
            .get(&spec.id)
            .and_then(|v| v.iter().find(|(s, _)| s == &split_name))
            .map(|(_, r)| r.clone())
            .unwrap_or_default();
        let filtered: Vec<(i64, Option<&str>)> = rows
            .iter()
            .filter(|(id, _)| self.since_filter.is_none_or(|hw| (*id as u64) > hw))
            .map(|(id, n)| (*id, n.as_deref()))
            .collect();
        if filtered.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        Ok(Box::new(std::iter::once(Ok(mk_id_name_db(1100, 1, &filtered)))))
    }
}

struct ScriptedCdc {
    fences: VecDeque<CursorFence>,
    events: VecDeque<CdcEvent>,
    signals: JobControlSignals,
    idle_polls: usize,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(self
            .fences
            .pop_front()
            .unwrap_or(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(999) }))
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(ev) = self.events.pop_front() {
            return Ok(Some(ev));
        }
        self.idle_polls += 1;
        if self.idle_polls >= 2 {
            self.signals.request_shutdown();
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct StatefulSpyStage {
    stateful: bool,
    ring_epoch: u64,
    seen_rows: Arc<AtomicUsize>,
}

impl BatchTransformStage for StatefulSpyStage {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        Ok(source_spec.clone())
    }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { self.stateful }
    fn checkpoint_committed_epoch(&self) -> Result<u64, ConnectorError> { Ok(self.ring_epoch) }
    fn transform_and_stage_epoch(
        &mut self,
        _: &TableId,
        _: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let total: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
        self.seen_rows.fetch_add(total as usize, Ordering::AcqRel);
        Ok(TransformedEpoch {
            batches: batches.to_vec(),
            ring_ledger: SyncIronLedger {
                source_rows: total,
                synthesized_rows: 0,
                sink_committed_rows: total,
                filtered_rows: 0,
                aux_dlq_rows: 0,
            },
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
}

struct R11Host {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    source_caps: SourceCapabilities,
    sink_rows: Arc<Mutex<BTreeMap<TableId, TableRowsMap>>>,
    sink_appended: Arc<Mutex<BTreeMap<TableId, AppendedLog>>>,
    sink_write_modes: Arc<Mutex<Vec<WriteMode>>>,
    read_log: Arc<Mutex<Vec<(TableId, String)>>>,
    seen_resume_cursors: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    seen_since: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    inc_high_water: Option<OpaqueCursor>,
    fences: Mutex<VecDeque<CursorFence>>,
    events: Mutex<VecDeque<CdcEvent>>,
    signals: JobControlSignals,
    enable_stateful_transform: bool,
    ring_epoch: u64,
    transform_seen_rows: Arc<AtomicUsize>,
    use_real_ring_dir: Option<std::path::PathBuf>,
}

impl R11Host {
    fn new(
        specs: BTreeMap<TableId, TableSpec>,
        splits: TableSplitsMap,
        source_caps: SourceCapabilities,
        signals: JobControlSignals,
    ) -> Self {
        Self {
            specs,
            splits,
            source_caps,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            sink_write_modes: Arc::new(Mutex::new(Vec::new())),
            read_log: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            seen_since: Arc::new(Mutex::new(Vec::new())),
            inc_high_water: None,
            fences: Mutex::new(VecDeque::new()),
            events: Mutex::new(VecDeque::new()),
            signals,
            enable_stateful_transform: false,
            ring_epoch: 0,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            use_real_ring_dir: None,
        }
    }
}

impl JobConnectorHost for R11Host {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MockBatchSource {
            specs: self.specs.clone(),
            splits: self.splits.clone(),
            caps: self.source_caps,
            read_log: Arc::clone(&self.read_log),
            inc_high_water: self.inc_high_water.clone(),
            seen_since: Arc::clone(&self.seen_since),
            since_filter: None,
        }))
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        self.seen_resume_cursors.lock().unwrap().push(resume_cursor.cloned());
        Ok(Box::new(ScriptedCdc {
            fences: std::mem::take(&mut *self.fences.lock().unwrap()),
            events: std::mem::take(&mut *self.events.lock().unwrap()),
            signals: self.signals.clone(),
            idle_polls: 0,
        }))
    }
    fn open_table_sink(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let rows = self.sink_rows.lock().unwrap().entry(target.clone()).or_default().clone();
        let app = self.sink_appended.lock().unwrap().entry(target.clone()).or_default().clone();
        Ok(Box::new(MockSink::new(target.clone(), rows, app, Arc::clone(&self.sink_write_modes))))
    }
    fn build_table_transform(
        &mut self,
        spec: &JobSpec,
        _: &TableSpec,
        ord: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        if let Some(ref ring_root) = self.use_real_ring_dir {
            let ring_dir = ring_root.join(format!("t{ord}"));
            let rt = DeterministicRingRuntime::new(None, Vec::new(), None);
            let coord = CheckpointCoordinator::new(&ring_dir, spec.resolved_pipeline_id());
            return Ok(Some(Box::new(RingTransformStage::new(
                spec.resolved_pipeline_id(),
                ord,
                true,
                rt,
                Some(coord),
            ))));
        }
        if self.enable_stateful_transform {
            Ok(Some(Box::new(StatefulSpyStage {
                stateful: true,
                ring_epoch: self.ring_epoch,
                seen_rows: Arc::clone(&self.transform_seen_rows),
            })))
        } else {
            Ok(None)
        }
    }
}

fn exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

fn non_exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

// =========================================================================
// #393 P0 #1: Multi-table global_min_cursor / prior_global_cur MUST NEVER
// leapfrog healthy seeded or unseeded sibling tables when global_min_cursor == None
// =========================================================================

#[test]
fn r11_p0_1_multi_table_global_min_cursor_never_leapfrogs_healthy_or_unseeded_siblings() {
    let t1 = TableId::new("public", "t1");
    let t2 = TableId::new("public", "t2");
    let specs = BTreeMap::from([
        (t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()])),
        (t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), vec!["id".into()])),
    ]);

    // --- Repro A1: Offline recover-table with seeded healthy sibling t1(100) and global_min_cursor == None ---
    {
        let dir = ScopedTempDir::new("r11_p0_1_repro_a1");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1101, ..Default::default() };
        ckpt.state.global_min_cursor = None;
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt.state.table_progress.insert(
            t2.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(50)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r11_p0_1a1", 1101, "cdc_only", "upsert", "\"public.t1\", \"public.t2\"", 1);
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let splits = BTreeMap::from([(t2.clone(), vec![("s1".into(), vec![(20, Some("t2_snap".into()))])])]);

        let mut host = R11Host::new(specs.clone(), splits.clone(), exported_caps(), JobControlSignals::new(None));
        *host.fences.lock().unwrap() = VecDeque::from([CursorFence::ExportedSnapshot {
            snapshot_id: "snap_500".into(),
            cursor: OpaqueCursor::from_u64(500),
        }]);
        recover_quarantined_table(&spec, &mut host, "public.t2", false, &JobControlSignals::new(None)).unwrap();

        let after_rec = ckpt_store.load().unwrap().unwrap();
        assert_eq!(
            after_rec.state.global_min_cursor,
            Some(OpaqueCursor::from_u64(100)),
            "Repro A1: offline recover-table MUST cap global_min_cursor at sibling t1(100), NEVER 500"
        );
        assert_eq!(
            after_rec.state.table_progress[&t2.canonical_key()].committed_cursor,
            Some(OpaqueCursor::from_u64(500))
        );

        // Next startup opens CDC at 100 and delivers t1 event at LSN 250 (inside (100, 500])!
        let sig = JobControlSignals::new(None);
        let mut run_host = R11Host::new(specs.clone(), splits, exported_caps(), sig.clone());
        *run_host.events.lock().unwrap() = VecDeque::from([
            CdcEvent::Data {
                xid: None,
                table: t1.clone(),
                cursor: OpaqueCursor::from_u64(250),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(1101, 2, &[(1, Some("t1_at_250"))])),
            },
            CdcEvent::Data {
                xid: None,
                table: t2.clone(),
                cursor: OpaqueCursor::from_u64(260),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(1101, 3, &[(21, Some("t2_skip_260"))])),
            },
            CdcEvent::Data {
                xid: None,
                table: t2.clone(),
                cursor: OpaqueCursor::from_u64(600),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(1101, 4, &[(22, Some("t2_at_600"))])),
            },
        ]);
        JobRunner::run(&spec, None, &mut run_host, &sig).unwrap();

        assert_eq!(run_host.seen_resume_cursors.lock().unwrap()[0], Some(OpaqueCursor::from_u64(100)));
        let t1_rows = run_host.sink_rows.lock().unwrap()[&t1].lock().unwrap().clone();
        assert!(t1_rows.contains_key(&1), "t1 event at LSN 250 MUST NOT be lost");
        let t2_rows = run_host.sink_rows.lock().unwrap()[&t2].lock().unwrap().clone();
        assert!(!t2_rows.contains_key(&21), "t2 event at LSN 260 <= 500 MUST be skipped");
        assert!(t2_rows.contains_key(&22), "t2 event at LSN 600 > 500 MUST be applied");
    }

    // --- Repro A2: Offline recover-table with UNSEEDED CdcOnly sibling t1(None) and global_min_cursor == None ---
    {
        let dir = ScopedTempDir::new("r11_p0_1_repro_a2");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1102, ..Default::default() };
        ckpt.state.global_min_cursor = None;
        // t1 is absent from table_progress (unseeded CdcOnly sibling)
        ckpt.state.table_progress.insert(
            t2.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r11_p0_1a2", 1102, "cdc_only", "upsert", "\"public.t1\", \"public.t2\"", 1);
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let splits = BTreeMap::from([(t2.clone(), vec![("s1".into(), vec![(20, Some("t2_snap".into()))])])]);

        let mut host = R11Host::new(specs.clone(), splits, exported_caps(), JobControlSignals::new(None));
        *host.fences.lock().unwrap() = VecDeque::from([CursorFence::ExportedSnapshot {
            snapshot_id: "snap_500".into(),
            cursor: OpaqueCursor::from_u64(500),
        }]);
        recover_quarantined_table(&spec, &mut host, "public.t2", false, &JobControlSignals::new(None)).unwrap();

        let after_rec = ckpt_store.load().unwrap().unwrap();
        assert_eq!(
            after_rec.state.global_min_cursor, None,
            "Repro A2: offline recover-table MUST keep global_min_cursor = None when CdcOnly sibling t1 is unseeded"
        );
        assert_eq!(
            after_rec.state.table_progress[&t2.canonical_key()].committed_cursor,
            Some(OpaqueCursor::from_u64(500))
        );
    }

    // --- Repro B1 & B2: CdcOnly restart with t2 in EnumeratingSplits(500) and global_min_cursor == None ---
    for (label, t1_cursor, expected_resume) in [
        ("seeded_sibling_100", Some(OpaqueCursor::from_u64(100)), Some(OpaqueCursor::from_u64(100))),
        ("unseeded_sibling_none", None, None),
    ] {
        let dir = ScopedTempDir::new(&format!("r11_p0_1_repro_b_{label}"));
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1103, ..Default::default() };
        ckpt.state.global_min_cursor = None;
        if let Some(c1) = t1_cursor.clone() {
            ckpt.state.table_progress.insert(
                t1.canonical_key(),
                TableSyncProgress {
                    phase: SyncPhase::LiveStreaming,
                    split_cursor: None,
                    inflight_splits: Vec::new(),
                    high_fence: None,
                    committed_cursor: Some(c1),
                },
            );
        }
        ckpt.state.table_progress.insert(
            t2.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(500)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r11_p0_1b", 1103, "cdc_only", "upsert", "\"public.t1\", \"public.t2\"", 1);
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let sig = JobControlSignals::new(None);
        let splits = BTreeMap::from([(t2.clone(), vec![("s1".into(), vec![(20, Some("t2_snap".into()))])])]);
        let mut host = R11Host::new(specs.clone(), splits, exported_caps(), sig.clone());
        *host.fences.lock().unwrap() = VecDeque::from([CursorFence::ExportedSnapshot {
            snapshot_id: "snap_500".into(),
            cursor: OpaqueCursor::from_u64(500),
        }]);
        *host.events.lock().unwrap() = VecDeque::from([CdcEvent::Data {
            xid: None,
            table: t1.clone(),
            cursor: OpaqueCursor::from_u64(250),
            batch: ChangelogBatch::from_deltaring(mk_id_name_db(1103, 2, &[(1, Some("t1_at_250"))])),
        }]);

        JobRunner::run(&spec, None, &mut host, &sig).unwrap();
        assert_eq!(
            host.seen_resume_cursors.lock().unwrap()[0],
            expected_resume,
            "Repro B ({label}): open_cdc_stream MUST NOT leapfrog to t2's 500"
        );
        let t1_rows = host.sink_rows.lock().unwrap()[&t1].lock().unwrap().clone();
        assert!(t1_rows.contains_key(&1), "Repro B ({label}): t1 event at LSN 250 MUST NOT be lost");
    }
}

// =========================================================================
// #393 P0 #2: Streaming jobs reject OverwriteTable / OverwritePartition in
// JobSpec::validate() AND VOQ guards non-truncate live CDC flushes
// =========================================================================

#[test]
fn r11_p0_2_streaming_rejects_overwrite_modes_and_voq_guards_non_truncate_cdc() {
    let dir = ScopedTempDir::new("r11_p0_2_overwrite_guard");
    for rm in ["snapshot_then_cdc", "cdc_only"] {
        for wm in ["overwrite_table", "overwrite_partition:2026-01-01"] {
            let yaml = make_job_spec_yaml(&dir, "r11_p0_2_rej", 1120, rm, wm, "\"public.t1\"", 1);
            let err = parse_job_yaml_expanded(&yaml)
                .err()
                .unwrap_or_else(|| panic!("validate MUST reject {rm} + {wm}"));
            assert!(
                matches!(err, ConnectorError::PreflightRejected(_)),
                "expected PreflightRejected for {rm} + {wm}, got {err}"
            );
        }
    }
    // Batch modes MUST still accept overwrite_table and overwrite_partition.
    for rm in ["full_snapshot", "incremental_batch"] {
        for wm in ["overwrite_table", "overwrite_partition:2026-01-01"] {
            let yaml = make_job_spec_yaml(&dir, "r11_p0_2_ok", 1121, rm, wm, "\"public.t1\"", 1);
            parse_job_yaml_expanded(&yaml)
                .unwrap_or_else(|e| panic!("batch {rm} + {wm} MUST remain valid: {e}"));
        }
    }

    // Direct VOQ driver tests: serial (par=1), parallel (par=2), AND routed join!
    for (par, wm) in [
        (1usize, WriteMode::OverwriteTable),
        (2usize, WriteMode::OverwriteTable),
        (1usize, WriteMode::OverwritePartition("p1".into())),
        (2usize, WriteMode::OverwritePartition("p1".into())),
    ] {
        let t1 = TableId::new("public", "ov_live");
        let spec = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);
        let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([
            (1, vec![Some("1".into()), Some("keep_1".into())]),
            (2, vec![Some("2".into()), Some("keep_2".into())]),
        ])));
        let modes = Arc::new(Mutex::new(Vec::new()));
        let sink = Box::new(MockSink::new(
            t1.clone(),
            Arc::clone(&rows),
            Arc::new(Mutex::new(Vec::new())),
            Arc::clone(&modes),
        ));
        let mut driver = MultiTableVoqDriver::new(
            1122,
            exported_caps(),
            VoqConfig::default(),
            Arc::new(MemStateStore::new()),
            MemorySyncCheckpointStore::default(),
        )
        .unwrap()
        .with_table_parallelism(par);
        driver.register_table_sink(spec, sink, wm.clone()).unwrap();

        let mut cdc = ScriptedCdc {
            fences: VecDeque::new(),
            events: VecDeque::from([CdcEvent::Data {
                xid: None,
                table: t1.clone(),
                cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(1122, 1, &[(3, Some("cdc_3"))])),
            }]),
            signals: JobControlSignals::new(None),
            idle_polls: 0,
        };
        let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert!(
            rep.newly_quarantined.contains(&t1),
            "par={par} wm={wm:?}: live CDC flush MUST quarantine table instead of wiping sink"
        );
        assert!(modes.lock().unwrap().is_empty(), "sink.begin_epoch MUST NEVER be called");
        assert_eq!(
            rows.lock().unwrap().keys().copied().collect::<Vec<_>>(),
            vec![1, 2],
            "existing sink rows MUST survive unharmed"
        );
    }

    // Routed join guard: OverwriteTable on routed join live CDC data epoch MUST also quarantine without wiping!
    {
        let left = TableId::new("public", "orders");
        let right = TableId::new("public", "customers");
        let out_tbl = TableId::new("public", "joined_out");
        let l_spec = TableSpec::new(left.clone(), schema_id_name(), vec!["id".into()]);
        let r_spec = TableSpec::new(right.clone(), schema_id_name(), vec!["id".into()]);
        let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
            1,
            vec![Some("1".into()), Some("keep_join".into())],
        )])));
        let modes = Arc::new(Mutex::new(Vec::new()));
        let sink = Box::new(MockSink::new(
            out_tbl,
            Arc::clone(&rows),
            Arc::new(Mutex::new(Vec::new())),
            Arc::clone(&modes),
        ));
        let stage = Box::new(StatefulSpyStage {
            stateful: true,
            ring_epoch: 0,
            seen_rows: Arc::new(AtomicUsize::new(0)),
        });
        let mut driver = MultiTableVoqDriver::new(
            1123,
            exported_caps(),
            VoqConfig::default(),
            Arc::new(MemStateStore::new()),
            MemorySyncCheckpointStore::default(),
        )
        .unwrap();
        driver
            .register_routed_join_tables(l_spec, r_spec, sink, WriteMode::OverwriteTable, stage)
            .unwrap();
        let mut cdc = ScriptedCdc {
            fences: VecDeque::new(),
            events: VecDeque::from([CdcEvent::Data {
                xid: None,
                table: left.clone(),
                cursor: OpaqueCursor::from_u64(10),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(1123, 1, &[(2, Some("x"))])),
            }]),
            signals: JobControlSignals::new(None),
            idle_polls: 0,
        };
        let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert!(rep.newly_quarantined.contains(&left), "routed join MUST reject destructive OverwriteTable");
        assert!(modes.lock().unwrap().is_empty(), "routed join sink MUST NOT be wiped");
        assert_eq!(rows.lock().unwrap().len(), 1);
    }

    // Positive control: explicit CdcEvent::Truncate on normal Upsert table STILL runs OverwriteTable!
    {
        let t1 = TableId::new("public", "trunc_ok");
        let spec = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);
        let rows: TableRowsMap = Arc::new(Mutex::new(BTreeMap::from([(
            1,
            vec![Some("1".into()), Some("old".into())],
        )])));
        let modes = Arc::new(Mutex::new(Vec::new()));
        let sink = Box::new(MockSink::new(
            t1.clone(),
            Arc::clone(&rows),
            Arc::new(Mutex::new(Vec::new())),
            Arc::clone(&modes),
        ));
        let mut driver = MultiTableVoqDriver::new(
            1124,
            exported_caps(),
            VoqConfig::default(),
            Arc::new(MemStateStore::new()),
            MemorySyncCheckpointStore::default(),
        )
        .unwrap();
        driver.register_table_sink(spec, sink, WriteMode::Upsert).unwrap();
        let mut cdc = ScriptedCdc {
            fences: VecDeque::new(),
            events: VecDeque::from([CdcEvent::Truncate {
                xid: None,
                tables: vec![t1.clone()],
                cursor: OpaqueCursor::from_u64(20),
            }]),
            signals: JobControlSignals::new(None),
            idle_polls: 0,
        };
        let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
        assert!(rep.newly_quarantined.is_empty());
        assert_eq!(*modes.lock().unwrap(), vec![WriteMode::OverwriteTable]);
        assert!(rows.lock().unwrap().is_empty(), "explicit Truncate MUST still wipe sink table");
    }
}

// =========================================================================
// #393 P0 #3: Fresh full-snapshot re-runs and offline / --online recover-table
// on stateful transforms reject when prior persisted state exists (cur_table_epoch > 0)
// =========================================================================

#[test]
fn r11_p0_3_stateful_fresh_rescan_and_recover_rejected_when_prior_state_exists() {
    let t1 = TableId::new("public", "trades");
    let specs = BTreeMap::from([(
        t1.clone(),
        TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]),
    )]);
    let splits = BTreeMap::from([(
        t1.clone(),
        vec![("s1".into(), vec![(1, Some("a1".into())), (2, Some("a2".into()))])],
    )]);

    // --- Subcase A: FullSnapshot Run 1 succeeds with real RingTransformStage + CheckpointCoordinator;
    //     Run 2 MUST reject with PreflightRejected without double-counting or deleting Run 1 fingerprint! ---
    {
        let dir = ScopedTempDir::new("r11_p0_3_full_snapshot_rerun");
        let mut yaml = make_job_spec_yaml(&dir, "r11_p0_3a", 1131, "full_snapshot", "overwrite_table", "\"public.trades\"", 1);
        yaml.push_str("reconcile:\n  track_fingerprints: true\n  vnode_buckets: 16\n");
        yaml.push_str("transform:\n  table: public.trades\n  sql: \"SELECT id, name FROM trades\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();

        let mut host = R11Host::new(specs.clone(), splits.clone(), exported_caps(), JobControlSignals::new(None));
        host.use_real_ring_dir = Some(dir.join("ring"));

        // Run 1: commits epoch 1 & persists ring/t1/manifest.json + fingerprints/t1.bin
        JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None)).unwrap();
        let ck1 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
        let ord = ck1.state.table_ordinals[&t1.canonical_key()];
        assert_eq!(ck1.table_epochs[&t1.canonical_key()], 1);
        let fp_path = fingerprint_file_path(dir.path(), ord);
        assert!(fp_path.is_file(), "Run 1 fingerprint file must exist");
        let fp_bytes_before = fs::read(&fp_path).unwrap();

        // Run 2: MUST reject with PreflightRejected BEFORE touching sink or fingerprint!
        host.read_log.lock().unwrap().clear();
        let err = JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None))
            .expect_err("Run 2 fresh full_snapshot on stateful transform MUST fail");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
        assert!(host.read_log.lock().unwrap().is_empty(), "Run 2 MUST NOT read splits");
        assert_eq!(fs::read(&fp_path).unwrap(), fp_bytes_before, "Run 2 rejection MUST preserve Run 1 fingerprint");

        // Direct snapshot_runner entrypoint MUST also reject fresh_full_snapshot_if_completed on cur_table_epoch > 0!
        let mut src = MockBatchSource {
            specs: specs.clone(),
            splits: splits.clone(),
            caps: exported_caps(),
            read_log: Arc::new(Mutex::new(Vec::new())),
            inc_high_water: None,
            seen_since: Arc::new(Mutex::new(Vec::new())),
            since_filter: None,
        };
        let mut sink = MockSink::new(
            t1.clone(),
            Arc::new(Mutex::new(BTreeMap::new())),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        );
        let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut stage = StatefulSpyStage {
            stateful: true,
            ring_epoch: 1,
            seen_rows: Arc::new(AtomicUsize::new(0)),
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: 1131,
            table_ord: ord,
            read_mode: ReadMode::FullSnapshot,
            write_mode: WriteMode::OverwriteTable,
            ..Default::default()
        };
        let direct_err = run_table_snapshot_sync_with_options(
            &mut src,
            &t1,
            &mut sink,
            &mut store,
            None,
            &cfg,
            SnapshotRunOptions {
                transform: Some(&mut stage),
                fresh_full_snapshot_if_completed: true,
                ..Default::default()
            },
        )
        .expect_err("direct snapshot_runner MUST reject stateful fresh full snapshot re-run");
        assert!(matches!(direct_err, ConnectorError::PreflightRejected(_)), "got {direct_err}");
    }

    // --- Subcase B: Offline recover-table on stateful transform with cur_table_epoch > 0
    //     MUST reject even when ExportedSnapshot is available! ---
    {
        let dir = ScopedTempDir::new("r11_p0_3_offline_recover");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1132, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
        ckpt.table_epochs.insert(t1.canonical_key(), 3);
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "sink err".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r11_p0_3b", 1132, "snapshot_then_cdc", "upsert", "\"public.trades\"", 1);
        yaml.push_str("transform:\n  table: public.trades\n  sql: \"SELECT id, name FROM trades\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();

        let mut host = R11Host::new(specs.clone(), splits.clone(), exported_caps(), JobControlSignals::new(None));
        host.enable_stateful_transform = true;
        host.ring_epoch = 3;
        *host.fences.lock().unwrap() = VecDeque::from([CursorFence::ExportedSnapshot {
            snapshot_id: "snap_200".into(),
            cursor: OpaqueCursor::from_u64(200),
        }]);
        let err = recover_quarantined_table(&spec, &mut host, "public.trades", false, &JobControlSignals::new(None))
            .expect_err("offline recover-table on stateful table with prior epoch MUST reject");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
        assert!(host.read_log.lock().unwrap().is_empty());
        let after = ckpt_store.load().unwrap().unwrap();
        assert!(
            matches!(after.state.table_progress[&t1.canonical_key()].phase, SyncPhase::Quarantined { .. }),
            "rejected offline recover-table MUST preserve Quarantined state"
        );
    }

    // --- Subcase C: --online recover-table on stateful transform with cur_table_epoch > 0
    //     MUST reject even with ExportedSnapshot (both via trigger & direct driver API)! ---
    {
        let dir = ScopedTempDir::new("r11_p0_3_online_recover");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1133, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
        ckpt.table_epochs.insert(t1.canonical_key(), 2);
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "err".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r11_p0_3c", 1133, "cdc_only", "upsert", "\"public.trades\"", 1);
        yaml.push_str("transform:\n  table: public.trades\n  sql: \"SELECT id, name FROM trades\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(Some(dir.path().to_path_buf()));
        request_online_table_recovery(dir.path(), "public.trades").unwrap();

        let mut host = R11Host::new(specs.clone(), splits.clone(), exported_caps(), signals.clone());
        host.enable_stateful_transform = true;
        host.ring_epoch = 2;
        *host.fences.lock().unwrap() = VecDeque::from([CursorFence::ExportedSnapshot {
            snapshot_id: "snap_200".into(),
            cursor: OpaqueCursor::from_u64(200),
        }]);
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert!(host.read_log.lock().unwrap().is_empty(), "online recover MUST NOT read splits");
        let status: JobStatus =
            serde_json::from_slice(&fs::read(dir.path().join("status.json")).unwrap()).unwrap();
        assert!(
            status.last_reload_error.as_deref().is_some_and(|e| e.contains("double-counting")),
            "expected double-counting rejection in status.last_reload_error, got {:?}",
            status.last_reload_error
        );
        assert!(status.quarantined_tables.contains(&t1.qualified_name()));

        // Direct driver.prepare_table_for_online_recovery MUST also reject!
        let sink = Box::new(MockSink::new(
            t1.clone(),
            Arc::new(Mutex::new(BTreeMap::new())),
            Arc::new(Mutex::new(Vec::new())),
            Arc::new(Mutex::new(Vec::new())),
        ));
        let mut driver = MultiTableVoqDriver::new(
            1133,
            exported_caps(),
            VoqConfig::default(),
            Arc::new(MemStateStore::new()),
            FsSyncCheckpointStore::new(dir.path()).unwrap(),
        )
        .unwrap();
        driver.register_table_sink(specs[&t1].clone(), sink, WriteMode::Upsert).unwrap();
        let direct_err = driver
            .prepare_table_for_online_recovery(
                specs[&t1].clone(),
                Some(Box::new(StatefulSpyStage {
                    stateful: true,
                    ring_epoch: 2,
                    seen_rows: Arc::new(AtomicUsize::new(0)),
                })),
            )
            .expect_err("prepare_table_for_online_recovery MUST reject stateful table with prior epoch");
        assert!(matches!(direct_err, ConnectorError::PreflightRejected(_)), "got {direct_err}");
    }
}

// =========================================================================
// #393 P1 #4: RingTransformStage::output_table_spec MUST drop partial subsets
// of composite PKs so Upsert / DELETE / overlap guards are never bypassed
// =========================================================================

#[test]
fn r11_p1_4_ring_stage_output_table_spec_drops_partial_composite_pk() {
    let tid = TableId::new("public", "order_items");
    let src_spec = TableSpec::new(
        tid.clone(),
        schema_order_items(),
        vec!["order_id".into(), "item_no".into()],
    );

    // 1. Projection dropping `item_no` (retaining only `order_id` + `qty`) MUST emit empty pk_columns!
    let mut partial_stage = RingTransformStage::new(
        1140,
        1,
        false,
        DeterministicRingRuntime::new(None, Vec::new(), None),
        None,
    )
    .with_schema_probe(Box::new(|_| Ok(schema_order_qty_only())));
    let out_partial = partial_stage.output_table_spec(&src_spec).unwrap();
    assert!(
        out_partial.pk_columns.is_empty(),
        "partial composite PK subset MUST NOT be retained (got {:?})",
        out_partial.pk_columns
    );

    // 2. Projection keeping ALL composite PK columns (`order_id`, `item_no`) MUST retain full PK!
    let mut full_stage = RingTransformStage::new(
        1140,
        1,
        false,
        DeterministicRingRuntime::new(None, Vec::new(), None),
        None,
    )
    .with_schema_probe(Box::new(|_| Ok(schema_order_items())));
    let out_full = full_stage.output_table_spec(&src_spec).unwrap();
    assert_eq!(out_full.pk_columns, vec!["order_id", "item_no"]);

    // 3. With partial PK projection, snapshot_runner's non-exported overlap guard MUST now trigger!
    let mut src = MockBatchSource {
        specs: BTreeMap::from([(tid.clone(), src_spec)]),
        splits: BTreeMap::from([(tid.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
        caps: non_exported_caps(),
        read_log: Arc::new(Mutex::new(Vec::new())),
        inc_high_water: None,
        seen_since: Arc::new(Mutex::new(Vec::new())),
        since_filter: None,
    };
    let mut sink = MockSink::new(
        tid.clone(),
        Arc::new(Mutex::new(BTreeMap::new())),
        Arc::new(Mutex::new(Vec::new())),
        Arc::new(Mutex::new(Vec::new())),
    );
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 1141,
        table_ord: 1,
        read_mode: ReadMode::SnapshotThenCdc,
        write_mode: WriteMode::Upsert,
        low_fence: Some(OpaqueCursor::from_u64(10)),
        ..Default::default()
    };
    let err = run_table_snapshot_sync_with_options(
        &mut src,
        &tid,
        &mut sink,
        &mut ckpt_store,
        None,
        &cfg,
        SnapshotRunOptions { transform: Some(&mut partial_stage), ..Default::default() },
    )
    .expect_err("partial composite PK projection MUST trigger non-exported overlap guard");
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
}

// =========================================================================
// #393 P1 #5: Offline recover-table on IncrementalBatch preserves
// committed_cursor so next incremental run never duplicates rows
// =========================================================================

#[test]
fn r11_p1_5_offline_recover_incremental_batch_preserves_committed_cursor() {
    let dir = ScopedTempDir::new("r11_p1_5_inc_recover");
    let t1 = TableId::new("public", "events");
    let specs = BTreeMap::from([(
        t1.clone(),
        TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]),
    )]);

    let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1150, ..Default::default() };
    ckpt.state.table_progress.insert(
        t1.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "transient".into() },
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    ckpt_store.save(&ckpt).unwrap();

    let yaml = make_job_spec_yaml(&dir, "r11_p1_5", 1150, "incremental_batch", "append", "\"public.events\"", 1);
    let spec = parse_job_yaml_expanded(&yaml).unwrap();

    let app_log: AppendedLog = Arc::new(Mutex::new(Vec::new()));
    let mut host = R11Host::new(
        specs.clone(),
        BTreeMap::from([(
            t1.clone(),
            vec![("s1".into(), vec![(1, Some("e1".into())), (2, Some("e2".into()))])],
        )]),
        non_exported_caps(),
        JobControlSignals::new(None),
    );
    host.inc_high_water = Some(OpaqueCursor::from_u64(2));
    host.sink_appended.lock().unwrap().insert(t1.clone(), Arc::clone(&app_log));

    recover_quarantined_table(&spec, &mut host, "public.events", false, &JobControlSignals::new(None)).unwrap();

    let after_rec = ckpt_store.load().unwrap().unwrap();
    let prog = &after_rec.state.table_progress[&t1.canonical_key()];
    assert_eq!(prog.phase, SyncPhase::LiveStreaming);
    assert_eq!(
        prog.committed_cursor,
        Some(OpaqueCursor::from_u64(2)),
        "IncrementalBatch recover-table MUST preserve inc_high_water in committed_cursor (never overwrite with None!)"
    );

    // Run subsequent IncrementalBatch cycle with row 3 added -> MUST resume from cursor=2 and append ONLY row 3!
    host.splits = BTreeMap::from([(
        t1.clone(),
        vec![(
            "s1".into(),
            vec![(1, Some("e1".into())), (2, Some("e2".into())), (3, Some("e3".into()))],
        )],
    )]);
    host.inc_high_water = Some(OpaqueCursor::from_u64(3));
    host.seen_since.lock().unwrap().clear();
    JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None)).unwrap();

    assert_eq!(
        host.seen_since.lock().unwrap()[0],
        Some(OpaqueCursor::from_u64(2)),
        "next IncrementalBatch run MUST pass recovered cursor=2 as `since`"
    );
    assert_eq!(
        *app_log.lock().unwrap(),
        vec![
            vec![Some("1".into()), Some("e1".into())],
            vec![Some("2".into()), Some("e2".into())],
            vec![Some("3".into()), Some("e3".into())],
        ],
        "rows 1 & 2 MUST NOT be duplicated after IncrementalBatch recover-table"
    );
}

// =========================================================================
// #393 P1 #7: run_job_reconcile & run_shadow_diff reject join_route upfront
// =========================================================================

struct PanicHost;

impl JobConnectorHost for PanicHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        panic!("join_route guard MUST fire before opening batch source");
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        _: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        panic!("join_route guard MUST fire before opening cdc stream");
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        panic!("join_route guard MUST fire before opening table sink");
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        panic!("join_route guard MUST fire before opening sink reader");
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        panic!("join_route guard MUST fire before building transform");
    }
}

#[test]
fn r11_p1_7_reconcile_and_shadow_diff_reject_join_route_upfront() {
    let dir = ScopedTempDir::new("r11_p1_7_join_guards");
    let join_yaml = format!(
        "version: 1\nname: r11_join_guard\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         transform:\n  sql: \"SELECT o.id, c.name FROM orders o JOIN customers c ON o.id = c.id\"\n  join_route:\n    tables: [\"public.orders\", \"public.customers\"]\n    target_table: public.joined_out\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.join("out").to_string_lossy().replace('\\', "/"),
        dir.join("ckpt").to_string_lossy().replace('\\', "/"),
    );
    let plain_yaml = make_job_spec_yaml(&dir, "r11_plain", 1170, "cdc_only", "upsert", "\"public.orders\"", 1);
    let join_spec = parse_job_yaml_expanded(&join_yaml).unwrap();
    let plain_spec = parse_job_yaml_expanded(&plain_yaml).unwrap();

    let mut host = PanicHost;
    for repair in [false, true] {
        let err = run_job_reconcile(
            &join_spec,
            &mut host,
            &ReconcileOptions { repair, ..Default::default() },
        )
        .err()
        .unwrap_or_else(|| panic!("run_job_reconcile(repair={repair}) MUST reject join_route upfront"));
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
    }

    let mut host2 = PanicHost;
    let err_base = run_shadow_diff(&join_spec, &plain_spec, &mut host, &mut host2, &ShadowDiffOptions::default())
        .expect_err("run_shadow_diff MUST reject join_route baseline upfront");
    assert!(matches!(err_base, ConnectorError::PreflightRejected(_)), "got {err_base}");

    let err_cand = run_shadow_diff(&plain_spec, &join_spec, &mut host, &mut host2, &ShadowDiffOptions::default())
        .expect_err("run_shadow_diff MUST reject join_route candidate upfront");
    assert!(matches!(err_cand, ConnectorError::PreflightRejected(_)), "got {err_cand}");
}
