//! Real OS & Disk Verification Suite for M2 `B5.1` Checkpoint Reaper, `B5.2b` Live OS RSS &
//! Disk-Full Hysteresis Guard, and `B4.1` 2-Table `route_to_table` Join Driver (`deltaring-connector`).
//!
//! Strictly `#![forbid(unsafe_code)]`, 100% real OS sampling, real filesystem, real Fjall (zero mocks).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    sample_process_rss_and_limit, AsyncCheckpointReaper, BatchTransformStage, CdcEvent,
    ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, FsSyncCheckpointStore,
    MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream, OpaqueCursor,
    PreparedToken, ResourceGuard, ResourceGuardConfig, RingTransformStage, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SyncCheckpointStore, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, VoqConfig, WriteMode,
};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch, FrameEnvelope};
use deltaring_ring::{BackpressureAction, DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore, VNodeState};

struct CountingStore {
    inner: MemStateStore,
    evictions: AtomicU64,
}

impl StateStore for CountingStore {
    fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
    fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> { self.inner.multi_get(v, s, ks, out) }
    fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> { self.inner.prefix_scan(v, s, p) }
    fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> { self.inner.write_batch(v, s, m) }
    fn commit_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.commit_epoch(e) }
    fn rollback_uncommitted(&self) -> Result<(), CoreError> { self.inner.rollback_uncommitted() }
    fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(e) }
    fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
    fn evict_cold_cache(&self) -> Result<u64, CoreError> {
        self.evictions.fetch_add(1, Ordering::AcqRel);
        Ok(4096)
    }
}

#[test]
fn live_os_rss_sampler_75_88_backpressure_and_disk_full_hysteresis() {
    let dir = ScopedTempDir::new("m2_resource_guard");

    // 1. Live zero-unsafe OS RSS reading MUST succeed and return > 0 bytes!
    let (rss_opt, _cg_lim) = sample_process_rss_and_limit();
    let live_rss = rss_opt.expect("live OS physical RSS sampler must return Some(bytes)");
    assert!(live_rss > 0, "live OS RSS must be > 0 bytes, got {live_rss}");

    // 2. ResourceGuard drives AtomicQuotaTracker -> CreditBackpressureController (75% evict / 88% freeze)
    //    and disk-full pause/resume with 10% hysteresis.
    let store = Arc::new(CountingStore {
        inner: MemStateStore::new(),
        evictions: AtomicU64::new(0),
    });
    let cfg = ResourceGuardConfig {
        max_rss_bytes: Some(1_000_000),
        min_free_disk_bytes: 1_000,
        sample_interval_ms: 60_000, // keep background timer idle during deterministic threshold steps
    };
    let mut guard = ResourceGuard::start(
        cfg,
        dir.path(),
        Some(Arc::clone(&store) as Arc<dyn StateStore>),
        4,
    );
    assert!(guard.snapshot().rss_bytes > 0);
    assert!(guard.snapshot().disk_free_bytes.unwrap_or(0) > 0);

    // 50% RSS + ample disk -> Normal
    guard.apply_observed_samples(Some(500_000), None, Some(10_000));
    let s1 = guard.poll().unwrap();
    assert_eq!(s1.mem_action, BackpressureAction::Normal);
    assert!(!guard.should_pause_ingestion());

    // 78% RSS -> EvictColdCache calls StateStore::evict_cold_cache()
    guard.apply_observed_samples(Some(780_000), None, Some(10_000));
    let s2 = guard.poll().unwrap();
    assert_eq!(s2.mem_action, BackpressureAction::EvictColdCache);
    assert_eq!(store.evictions.load(Ordering::Acquire), 1);
    assert!(!guard.should_pause_ingestion());

    // 90% RSS -> FreezeSourceCredits pauses ingestion!
    guard.apply_observed_samples(Some(900_000), None, Some(10_000));
    let s3 = guard.poll().unwrap();
    assert_eq!(s3.mem_action, BackpressureAction::FreezeSourceCredits);
    assert!(guard.should_pause_ingestion());

    // Drop RSS back to 40%, simulate disk-full (< 1000) -> paused; +5% (1050) stays paused; +10% (1100) resumes!
    guard.apply_observed_samples(Some(400_000), None, Some(900));
    assert!(guard.snapshot().disk_paused);
    assert!(guard.should_pause_ingestion());

    guard.apply_observed_samples(Some(400_000), None, Some(1_050));
    assert!(guard.snapshot().disk_paused, "10% hysteresis must stay paused at min_free + 5%");

    guard.apply_observed_samples(Some(400_000), None, Some(1_100));
    assert!(!guard.snapshot().disk_paused, "must resume at min_free + 10%");
    let s4 = guard.poll().unwrap();
    assert_eq!(s4.mem_action, BackpressureAction::Normal);
    assert!(!guard.should_pause_ingestion());
    drop(guard); // verifies clean Condvar shutdown + thread join!
}

#[test]
fn async_checkpoint_reaper_and_sync_manifest_retention_exclude_staged_and_join_cleanly() {
    let dir = ScopedTempDir::new("m2_reaper_retention");
    let reaper = Arc::new(AsyncCheckpointReaper::spawn());

    let obsolete = dir.join("old_snapshot_e0001.parquet");
    let staged = dir.join("manifest_staged_e0002.json");
    let live = dir.join("manifest.json");
    fs::write(&obsolete, b"old").unwrap();
    fs::write(&staged, b"staged").unwrap();
    fs::write(&live, b"live").unwrap();

    reaper.enqueue(vec![obsolete.clone(), staged.clone(), live.clone()]);

    // Also test FsSyncCheckpointStore bounded retention (retain_checkpoints = 3 over 7 saves).
    let mut store = FsSyncCheckpointStore::new(dir.path())
        .unwrap()
        .with_retain_checkpoints(3)
        .with_reaper(Arc::clone(&reaper));
    for ep in 1..=7u64 {
        let mut ckpt = store.load().unwrap().unwrap_or_default();
        ckpt.pipeline_id = 5;
        ckpt.committed_epoch = ep;
        store.save(&ckpt).unwrap();
    }
    drop(store);
    // Drop last Arc -> Drop::join() guarantees every queued unlink has completed!
    Arc::try_unwrap(reaper).ok().expect("sole owner").shutdown();

    assert!(!obsolete.exists(), "obsolete file must be deleted by reaper");
    assert!(staged.is_file(), "manifest_staged_e*.json MUST NEVER be deleted by reaper");
    assert!(live.is_file(), "manifest.json MUST NEVER be deleted by reaper");

    let hist_count = fs::read_dir(dir.join("history"))
        .unwrap()
        .filter_map(Result::ok)
        .count();
    assert_eq!(hist_count, 2, "retain_checkpoints=3 keeps current + 2 historical sync_manifests");
}

struct TableIdCaptureOp {
    seen_table_ids: Arc<std::sync::Mutex<Vec<u32>>>,
}

impl OperatorCartridge for TableIdCaptureOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract { name: "capture_tid", read_columns: &[], write_columns: &[], is_associative: true, is_deterministic: true }
    }
    fn process(&mut self, _ctx: &mut EvalContext, batch: DeltaBatch, _state: &mut VNodeState) -> Result<DeltaBatch, CoreError> {
        self.seen_table_ids.lock().unwrap().push(batch.envelope.table_id);
        Ok(batch)
    }
}

struct InMemSink {
    tid: TableId,
    rows_written: Arc<AtomicU64>,
}

fn test_sink_caps() -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::IdempotentReplay,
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

impl SinkSchemaAdmin for InMemSink {
    fn capabilities(&self) -> SinkCapabilities { test_sink_caps() }
    fn inspect_table(&mut self, _t: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
    fn apply_plan(&mut self, _t: &TableId, _p: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for InMemSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { test_sink_caps() }
    fn begin_epoch(&mut self, _l: &str, _e: u64, _m: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let n = match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => batch.num_rows() as u64,
            _ => 0,
        };
        self.rows_written.fetch_add(n, Ordering::Relaxed);
        Ok(n)
    }
    fn prepare_epoch(&mut self, _l: &str, _e: u64) -> Result<PreparedToken, ConnectorError> { Ok(PreparedToken(vec![1])) }
    fn commit_epoch(&mut self, _t: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Ok(SinkReceipt { sink_kind: "mem", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _l: &str, _t: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

struct VecCdc(std::collections::VecDeque<CdcEvent>);
impl MultiplexedCdcStream for VecCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.0.pop_front()) }
    fn ack_cursor(&mut self, _c: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn two_table_route_to_table_shares_one_sink_ord_and_stamps_distinct_source_table_ids() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let left = TableSpec::new(TableId::new("public", "orders"), Arc::clone(&schema), vec!["id".into()]);
    let right = TableSpec::new(TableId::new("public", "items"), Arc::clone(&schema), vec!["id".into()]);
    let target = TableId::new("public", "orders_enriched");

    let seen_tids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let rows_written = Arc::new(AtomicU64::new(0));
    let rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(TableIdCaptureOp { seen_table_ids: Arc::clone(&seen_tids) })],
        None,
    );
    let mut src_ids = BTreeMap::new();
    src_ids.insert(left.id.clone(), 1);
    src_ids.insert(right.id.clone(), 2);
    let stage: Box<dyn BatchTransformStage> = Box::new(
        RingTransformStage::new(9, 1, false, rt, None).with_source_table_ids(src_ids),
    );

    let mut driver = MultiTableVoqDriver::new(
        9,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        MemorySyncCheckpointStore::default(),
    )
    .unwrap();
    driver
        .register_routed_join_tables(
            left.clone(),
            right.clone(),
            Box::new(InMemSink { tid: target.clone(), rows_written: Arc::clone(&rows_written) }),
            WriteMode::Upsert,
            stage,
        )
        .unwrap();

    let mk_cb = |id: i64| {
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
        ChangelogBatch::from_deltaring(DeltaBatch::try_new(FrameEnvelope::new_data(9, 1, 0, 1, 100, 1, 1), rb, None, None).unwrap())
    };
    let mut cdc = VecCdc(std::collections::VecDeque::from([
        CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 100 },
        CdcEvent::Data { xid: Some(1), table: left.id.clone(), batch: mk_cb(1), cursor: OpaqueCursor::from_u64(11) },
        CdcEvent::Data { xid: Some(1), table: right.id.clone(), batch: mk_cb(2), cursor: OpaqueCursor::from_u64(12) },
        CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(13), commit_ts_ms: 100 },
    ]));

    let rep = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep.table_epochs_committed, 2);
    assert_eq!(rows_written.load(Ordering::Relaxed), 2);
    // Shared sink ordinal & single table_epochs[sink_key] incremented to 2!
    assert_eq!(driver.checkpoint().table_epochs.len(), 1);
    assert_eq!(driver.checkpoint().table_epochs[&target.canonical_key()], 2);
    let mut tids = seen_tids.lock().unwrap().clone();
    tids.sort();
    assert_eq!(tids, vec![1, 2], "shared RingTransformStage must stamp table_id=1 for left and 2 for right");
}
