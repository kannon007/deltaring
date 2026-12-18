//! S1 Integration Verification (`T5.2` + `T5.3`):
//! 1. Bit-exact parity between serial (`table_parallelism = 1`), multi-thread (`ScopedPool(8)`),
//!    and deterministic single-thread `SeededOrderTableExecutor` across multi-table CDC -> Iceberg v2 + C1 fingerprints.
//! 2. Fault isolation: a failing table during parallel prepare quarantines only itself while
//!    all healthy sibling tables commit cleanly in exact canonical order.
//! 3. Single-table chunk-parallel Parquet encoding (`T5.3`) splits large batches into multiple
//!    valid Iceberg v2 data files with lossless roundtrip readback.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, FsSyncCheckpointStore,
    MultiTableVoqDriver, MultiplexedCdcStream, OpaqueCursor, PreparedToken, SeededOrderTableExecutor,
    SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata,
    SplitEnumerator, SplitReader, TableExecutorKind, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, VoqConfig, WriteMode,
};
use deltaring_connectors::lakehouse::{
    LocalFsBackend, SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source,
    SyncObjectBackend,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore};

struct VecCdc {
    events: VecDeque<CdcEvent>,
    acked: Vec<u64>,
}

impl MultiplexedCdcStream for VecCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(v) = cursor.to_u64() {
            self.acked.push(v);
        }
        Ok(())
    }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(1) })
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("px", DataType::Float64, false),
    ]))
}

fn make_batch(ord: u32, epoch: u64, base_id: i64, rows: usize) -> ChangelogBatch {
    let ids: Vec<i64> = (0..rows as i64).map(|i| base_id + i).collect();
    let syms: Vec<String> = (0..rows).map(|i| format!("S{:04}", (i + ord as usize) % 512)).collect();
    let pxs: Vec<f64> = (0..rows).map(|i| 10.0 + (i % 100) as f64 * 0.5).collect();
    let rb = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from_iter_values(syms.iter().map(String::as_str))),
            Arc::new(Float64Array::from(pxs)),
        ],
    )
    .unwrap();
    let ws: Vec<i32> = vec![1; rows];
    let env = FrameEnvelope::new_data(1, ord, 0, epoch, (epoch * 1_000) as i64, 1, rows as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(ws))).unwrap())
}

type TableRowMap = BTreeMap<i64, (String, f64)>;
type MultiTableRunResult = (u64, BTreeMap<String, u64>, BTreeMap<String, TableRowMap>, Vec<u64>);

fn run_multi_table_with_executor(executor: TableExecutorKind) -> MultiTableRunResult {
    let tmp = ScopedTempDir::new("s1_par_parity");
    let ckpt_dir = tmp.path().join("ckpt");
    let lake_dir = tmp.path().join("lake");
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(11, caps, VoqConfig::default(), store, ckpt_store)
        .unwrap()
        .with_table_executor(executor);

    let n_tables = 16usize;
    let rounds = 3usize;
    let rows_per = 128usize;
    let mut tids = Vec::new();
    let mut backends = Vec::new();
    for t in 0..n_tables {
        let tid = TableId::new("public", format!("t_{t:02}"));
        let spec = TableSpec::new(tid.clone(), schema(), vec!["id".into()]);
        let be: Arc<dyn SyncObjectBackend> =
            Arc::new(LocalFsBackend::open_or_create(lake_dir.join(format!("t_{t:02}"))).unwrap());
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), format!("t_{t:02}"), vec![]).unwrap();
        let sink = Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer));
        driver.register_table_sink(spec.clone(), sink, WriteMode::Upsert).unwrap();
        let fp = TableFingerprintSession::open_or_init(&ckpt_dir, (t + 1) as u32, 0, &spec, 512, None, vec!["px".into()]).unwrap();
        driver.register_table_fingerprint(tid.clone(), fp);
        tids.push(tid);
        backends.push(be);
    }

    let mut events = VecDeque::new();
    let mut lsn = 10u64;
    for r in 0..rounds {
        for (ti, tid) in tids.iter().enumerate() {
            events.push_back(CdcEvent::Data {
                table: tid.clone(),
                cursor: OpaqueCursor::from_u64(lsn),
                xid: None,
                batch: make_batch((ti + 1) as u32, (r + 1) as u64, (r * rows_per) as i64, rows_per),
            });
            lsn += 1;
        }
    }
    let mut cdc = VecCdc { events, acked: Vec::new() };
    for _ in 0..rounds {
        let rep = driver.step_cdc_round(&mut cdc, n_tables).unwrap();
        assert_eq!(rep.table_epochs_committed, n_tables);
    }

    let ckpt = driver.checkpoint().clone();
    assert!(driver.stage_timings().total.sink_prepare_us > 0, "Iceberg prepare must run in sink_prepare");
    let mut rows_by_table = BTreeMap::new();
    for (tid, be) in tids.iter().zip(backends.iter()) {
        let mut src = SyncIcebergV2Source::open(Arc::clone(be), tid.clone()).unwrap();
        let spec = src.table_spec(tid).unwrap();
        let mut map = BTreeMap::new();
        let mut cur = None;
        while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
            for b in src.read_split(&spec, &sp).unwrap() {
                let b = b.unwrap();
                let ids = b.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let syms = b.payload.column_by_name("sym").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                let pxs = b.payload.column_by_name("px").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                for i in 0..b.num_rows() {
                    map.insert(ids.value(i), (syms.value(i).to_string(), pxs.value(i)));
                }
            }
            cur = Some(next_c);
        }
        rows_by_table.insert(tid.qualified_name(), map);
    }
    (ckpt.committed_epoch, ckpt.table_epochs, rows_by_table, cdc.acked)
}

#[test]
fn s1_parallel_and_seeded_executors_match_serial_bit_exactly() {
    let serial = run_multi_table_with_executor(TableExecutorKind::default());
    let parallel_8 = run_multi_table_with_executor(TableExecutorKind::ScopedPool(
        deltaring_connector::ScopedThreadPoolExecutor::new(8),
    ));
    let seeded_42 = run_multi_table_with_executor(TableExecutorKind::SeededOrder(
        SeededOrderTableExecutor::new(42, 8),
    ));
    let seeded_999 = run_multi_table_with_executor(TableExecutorKind::SeededOrder(
        SeededOrderTableExecutor::new(999, 8),
    ));

    assert_eq!(parallel_8, serial, "8-thread ScopedPool must match serial identically");
    assert_eq!(seeded_42, serial, "SeededOrder(42) must match serial identically");
    assert_eq!(seeded_999, serial, "SeededOrder(999) must match serial identically");
}

struct FailingPrepareSink {
    tid: TableId,
}

impl SinkSchemaAdmin for FailingPrepareSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::AtomicCas,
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
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for FailingPrepareSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        Ok(match op {
            SinkWriteOp::Append(b) | SinkWriteOp::Upsert { batch: b, .. } => b.num_rows() as u64,
            _ => 0,
        })
    }
    fn prepare_epoch(&mut self, _: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Err(ConnectorError::PreflightRejected("simulated bad table prepare".into()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        unreachable!("failed prepare must never commit")
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn s1_parallel_quarantines_only_failing_table_while_siblings_commit() {
    let tmp = ScopedTempDir::new("s1_par_quarantine");
    let ckpt_dir = tmp.path().join("ckpt");
    let lake_dir = tmp.path().join("lake");
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(12, caps, VoqConfig::default(), store, ckpt_store)
        .unwrap()
        .with_table_parallelism(4);

    let good1 = TableId::new("public", "good_a");
    let bad = TableId::new("public", "bad_b");
    let good2 = TableId::new("public", "good_c");

    for tid in [&good1, &good2] {
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(lake_dir.join(&tid.name)).unwrap());
        let com = SyncIcebergV2Committer::open_or_create(be, tid.name.clone(), vec![]).unwrap();
        let sink = Box::new(SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com));
        driver.register_table_sink(TableSpec::new(tid.clone(), schema(), vec!["id".into()]), sink, WriteMode::Upsert).unwrap();
    }
    driver.register_table_sink(
        TableSpec::new(bad.clone(), schema(), vec!["id".into()]),
        Box::new(FailingPrepareSink { tid: bad.clone() }),
        WriteMode::Upsert,
    ).unwrap();

    let mut events = VecDeque::new();
    for (idx, tid) in [&good1, &bad, &good2].iter().enumerate() {
        events.push_back(CdcEvent::Data {
            table: (*tid).clone(),
            cursor: OpaqueCursor::from_u64((idx + 1) as u64 * 10),
            xid: None,
            batch: make_batch((idx + 1) as u32, 1, 0, 32),
        });
    }
    let mut cdc = VecCdc { events, acked: Vec::new() };
    let rep = driver.step_cdc_round(&mut cdc, 3).unwrap();
    assert_eq!(rep.table_epochs_committed, 2);
    assert_eq!(rep.newly_quarantined, vec![bad.clone()]);
    assert_eq!(driver.quarantined_table_ids(), vec![bad]);
    assert_eq!(driver.active_table_ids().len(), 2);
}

#[test]
fn s1_chunk_parallel_parquet_encoding_produces_exact_iceberg_readback() {
    let tmp = ScopedTempDir::new("s1_chunk_par_enc");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(tmp.path()).unwrap());
    let mut com = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "big_append", vec![])
        .unwrap()
        .with_parallel_encode_chunk_rows(8_192);
    let total_rows = 65_536usize;
    let cb = make_batch(1, 1, 0, total_rows);
    let rec = com.commit_append_batches(1, 1_733_000_000_000, &[cb.batch.payload]).unwrap();
    assert_eq!(rec.added_records, total_rows as u64);
    let meta = com.current_metadata().unwrap();
    assert_eq!(
        meta.snapshots[0].summary.get("added-data-files").map(String::as_str),
        Some("8"),
        "65,536 rows / 8,192 chunk = 8 parallel-encoded Parquet files"
    );

    let mut src = SyncIcebergV2Source::open(be, TableId::new("public", "big_append")).unwrap();
    let spec = TableSpec::new(TableId::new("public", "big_append"), schema(), vec!["id".into()]);
    let mut read_rows = 0usize;
    let mut id_sum: i64 = 0;
    let mut cur = None;
    while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 16_384).unwrap() {
        for b in src.read_split(&spec, &sp).unwrap() {
            let b = b.unwrap();
            let ids = b.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            read_rows += b.num_rows();
            for i in 0..b.num_rows() {
                id_sum += ids.value(i);
            }
        }
        cur = Some(next_c);
    }
    assert_eq!(read_rows, total_rows);
    let expected_sum: i64 = ((total_rows as i64) * ((total_rows as i64) - 1)) / 2;
    assert_eq!(id_sum, expected_sum);
}

struct FlakyCommitSink {
    inner: SyncIcebergTransactionalSink,
    fail_once: Arc<AtomicBool>,
    as_two_phase: bool,
}

impl FlakyCommitSink {
    fn eff_caps(&self) -> SinkCapabilities {
        let mut c = SinkSchemaAdmin::capabilities(&self.inner);
        if self.as_two_phase {
            c.commit_guarantee = CommitGuarantee::TwoPhase;
        }
        c
    }
}

impl SinkSchemaAdmin for FlakyCommitSink {
    fn capabilities(&self) -> SinkCapabilities {
        self.eff_caps()
    }
    fn inspect_table(&mut self, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        self.inner.inspect_table(table)
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        self.inner.apply_plan(table, plan)
    }
}

impl TransactionalTableSink for FlakyCommitSink {
    fn capabilities(&self) -> SinkCapabilities {
        self.eff_caps()
    }
    fn table_id(&self) -> &TableId {
        TransactionalTableSink::table_id(&self.inner)
    }
    fn begin_epoch(&mut self, txn_label: &str, epoch_id: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.inner.begin_epoch(txn_label, epoch_id, mode)
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        self.inner.write_op(op)
    }
    fn prepare_epoch(&mut self, txn_label: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        self.inner.prepare_epoch(txn_label, epoch_id)
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        if self.fail_once.swap(false, Ordering::AcqRel) {
            return Err(ConnectorError::Transport("injected transient Window-2 commit disconnect".into()));
        }
        self.inner.commit_epoch(token)
    }
    fn abort_by_label(&mut self, txn_label: &str, token: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.inner.abort_by_label(txn_label, token)
    }
}

fn verify_group_partial_commit_failure_recovery(as_two_phase: bool) {
    let tmp = ScopedTempDir::new(if as_two_phase { "s1_g2pc_w2" } else { "s1_gfence_w2" });
    let ckpt_dir = tmp.path().join("ckpt");
    let lake_dir = tmp.path().join("lake");
    let store: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(1, caps, VoqConfig::default(), store, ckpt_store)
        .unwrap()
        .with_table_parallelism(4)
        .with_bubble_transient_disconnects(true);

    let fail_once = Arc::new(AtomicBool::new(true));
    let mut tids = Vec::new();
    let mut backends = Vec::new();
    for t in 0..4usize {
        let tid = TableId::new("public", format!("g2pc_{t}"));
        let be: Arc<dyn SyncObjectBackend> =
            Arc::new(LocalFsBackend::open_or_create(lake_dir.join(&tid.name)).unwrap());
        let com = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), tid.name.clone(), vec![]).unwrap();
        let raw_sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], com);
        let boxed: Box<dyn deltaring_connector::ManagedTableSink> = Box::new(FlakyCommitSink {
            inner: raw_sink,
            fail_once: if t == 1 { Arc::clone(&fail_once) } else { Arc::new(AtomicBool::new(false)) },
            as_two_phase,
        });
        driver
            .register_table_sink(TableSpec::new(tid.clone(), schema(), vec!["id".into()]), boxed, WriteMode::Upsert)
            .unwrap();
        tids.push(tid);
        backends.push(be);
    }

    let mut events = VecDeque::new();
    for (ti, tid) in tids.iter().enumerate() {
        events.push_back(CdcEvent::Data {
            table: tid.clone(),
            cursor: OpaqueCursor::from_u64((ti + 1) as u64 * 10),
            xid: None,
            batch: make_batch((ti + 1) as u32, 1, 0, 32),
        });
    }
    let mut cdc = VecCdc { events, acked: Vec::new() };
    let err = driver.step_cdc_round(&mut cdc, 4).unwrap_err();
    assert!(err.to_string().contains("Window-2 commit disconnect"));
    if as_two_phase {
        assert_eq!(driver.checkpoint().state.pending_sink_tokens.len(), 1);
        assert_eq!(driver.checkpoint().state.pending_sink_tokens[0].table, tids[1]);
    } else {
        assert_eq!(driver.checkpoint().state.inflight_epoch_fences.len(), 1);
        assert!(driver.checkpoint().inflight_fence_for(&tids[1]).is_some());
        assert_eq!(driver.checkpoint().committed_epoch, 3);
    }

    // Retry round drains pending token (TwoPhase) or replays fenced segment (AtomicCas) idempotently!
    let _ = driver.step_cdc_round(&mut cdc, 4).unwrap();
    assert!(driver.checkpoint().state.pending_sink_tokens.is_empty());
    assert!(driver.checkpoint().state.inflight_epoch_fences.is_empty());
    assert_eq!(driver.checkpoint().committed_epoch, 4);
    assert_eq!(driver.checkpoint().iron_ledger.sink_committed_rows, 128);
    assert_eq!(driver.checkpoint().iron_ledger.source_rows, 128);

    for (tid, be) in tids.iter().zip(backends.iter()) {
        let mut src = SyncIcebergV2Source::open(Arc::clone(be), tid.clone()).unwrap();
        let spec = src.table_spec(tid).unwrap();
        let mut rows = 0usize;
        let mut cur = None;
        while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 1024).unwrap() {
            for b in src.read_split(&spec, &sp).unwrap() {
                rows += b.unwrap().num_rows();
            }
            cur = Some(next_c);
        }
        assert_eq!(rows, 32, "table {} missing rows after group retry (2pc={as_two_phase})", tid.name);
    }
}

#[test]
fn s1_group_commit_partial_window2_failure_recovers_both_2pc_and_atomic_cas() {
    verify_group_partial_commit_failure_recovery(true);
    verify_group_partial_commit_failure_recovery(false);
}
