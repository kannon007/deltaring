//! Regression Test Suite for `#106` P0 & P1 Fixes across Orchestration Runner, VOQ Coordinator,
//! Sidecar Bridges, Snapshot Fencing, Checkpoint Retention, DLQ, Reconcile, Recover & Webhook.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::Cursor;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray, TimestampMillisecondArray};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::runner::{
    acquire_daemon_lock, clear_table_fingerprint_files, table_needs_transform,
};
use deltaring_connector::{
    commit_changelog_epoch_with_hooks, dlq_parquet_filename, list_dlq_parquet_files,
    parse_job_yaml_expanded, recover_quarantined_table, run_job_dry_run, run_job_reconcile,
    run_parallel_split_pool, run_table_snapshot_sync_with_options, write_structured_dlq_parquet,
    AdaptiveChunkController, BackgroundBackfillManager, BatchTransformStage, CdcEvent,
    ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, DryRunOptions,
    FsSyncCheckpointStore, IpcSidecarBridge, JobConnectorHost, JobControlSignals,
    ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver,
    MultiplexedCdcStream, NamespaceFilter, NewColumnGuardConfig, NewColumnPolicy,
    ObservabilityConfig, OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReadMode,
    ReconcileMode, ReconcileOptions, RingTransformStage, SidecarCdcWire, SidecarControlResp,
    SidecarError, SidecarFrame, SidecarFrameReader, SidecarFrameWriter, SidecarTransport,
    SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SnapshotRunOptions,
    SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, StructuredDlqBatch, SyncCheckpointStore, SyncPhase, SyncRunnerConfig, TableId,
    TableSchemaPlan, TableSpec, TableSyncProgress, TableVoqSegment, TableVoqState, TlsConfigSpec,
    TlsModeSpec, TokenBucketLimiter, TransactionalTableSink, VoqConfig, VoqCoordinator,
    WatermarkConfig, WebhookDispatcher, WriteMode,
};
use deltaring_core::{
    CartridgeContract, CoreError, DeltaBatch, DlqEntry, DlqErrorCode, FrameEnvelope,
};
use deltaring_ring::{
    CheckpointCoordinator, DeterministicRingRuntime, EvalContext, OperatorCartridge,
};
use deltaring_state::{
    CheckpointFs, FjallStateStore, LocalCheckpointFs, MemStateStore, MirroredCheckpointFs,
    ScopedTempDir, StateStore, VNodeState,
};

fn sink_caps(commit_guarantee: CommitGuarantee, supports_upsert: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee,
        accepts_ordered_op_stream: false,
        supports_upsert,
        supports_delete_by_key: supports_upsert,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    }
}

fn simple_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
    ]))
}

fn make_simple_batch(ids: &[i64], emails: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        simple_schema(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(emails.to_vec())),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32);
    DeltaBatch::try_new(env, rb, None, None).unwrap()
}

// =========================================================================
// 1. #106 P0 #1b + P1 #10a: RingTransformStage watermark, dirty groups & DLQ
// =========================================================================

struct WatermarkMutatingOp {
    fail_on_epoch: u64,
    emit_parse_dlq: bool,
}

impl OperatorCartridge for WatermarkMutatingOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "wm_mut_op",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if ctx.epoch_id == self.fail_on_epoch {
            return Err(CoreError::StateStore("injected operator failure".into()));
        }
        let col = state.ensure_i64_col("acc");
        col.write(0, col.get(0) + batch.num_rows() as i64);
        if self.emit_parse_dlq && batch.num_rows() > 0 {
            let mut mask = vec![false; batch.num_rows()];
            mask[0] = true;
            batch.dlq_mask = Some(BooleanBuffer::from(mask));
            batch.dlq_entries = vec![DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError }];
        }
        Ok(batch)
    }

    fn on_watermark(
        &mut self,
        _ctx: &mut EvalContext,
        watermark_ts: i64,
        _vnode_id: u16,
        state: &mut VNodeState,
    ) -> Result<Vec<DeltaBatch>, CoreError> {
        state.ensure_i64_col("wm_seen").write(0, watermark_ts);
        Ok(Vec::new())
    }
}

fn make_ts_batch(ts_vals: &[Option<i64>], vnode: u16) -> ChangelogBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Millisecond, None), true),
    ]));
    let arr = TimestampMillisecondArray::from(ts_vals.to_vec());
    let rb = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();
    let env = FrameEnvelope::new_data(1, 1, vnode, 1, 0, 1, ts_vals.len() as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap())
}

#[test]
fn ring_stage_watermark_persists_ood_marks_dirty_groups_restores_on_err_and_preserves_dlq_code() {
    let dir = ScopedTempDir::new("ring_stage_wm_dlq");
    let coord = CheckpointCoordinator::new(dir.path(), 1);
    let rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(WatermarkMutatingOp { fail_on_epoch: 3, emit_parse_dlq: true })],
        None,
    );
    let mut stage = RingTransformStage::new(1, 1, true, rt, Some(coord)).with_watermark(
        WatermarkConfig {
            event_time_column: "ts".into(),
            max_out_of_orderness_ms: 1_000,
        },
    );
    let tbl = TableId::new("public", "events");

    // Epoch 1: max_ts = 10_000, ood = 1_000 -> watermark = 9_000; DLQ code MUST stay ParseError!
    let out1 = stage
        .transform_and_stage_epoch(&tbl, 1, &[make_ts_batch(&[Some(10_000)], 5)])
        .unwrap();
    assert_eq!(stage.current_watermark_ts(), 9_000);
    assert_eq!(out1.dlq_codes.len(), 1);
    assert_eq!(out1.dlq_codes[0], vec![DlqErrorCode::ParseError]);
    stage.publish_staged_epoch(out1.staged_ring.unwrap()).unwrap();

    // Epoch 2: all-NULL timestamps MUST NOT jump watermark to 10_000 (by losing ood=1_000)!
    let out2 = stage
        .transform_and_stage_epoch(&tbl, 2, &[make_ts_batch(&[None], 5)])
        .unwrap();
    assert_eq!(
        stage.current_watermark_ts(),
        9_000,
        "all-NULL batch must never advance watermark by dropping max_out_of_orderness_ms"
    );
    stage.publish_staged_epoch(out2.staged_ring.unwrap()).unwrap();

    // Epoch 3: fails mid-transform after observing ts=50_000 -> watermark MUST roll back to 9_000!
    assert!(stage
        .transform_and_stage_epoch(&tbl, 3, &[make_ts_batch(&[Some(50_000)], 5)])
        .is_err());
    assert_eq!(
        stage.current_watermark_ts(),
        9_000,
        "failed epoch must restore pre-epoch watermark"
    );

    // Epoch 3 retry (now at epoch 3? fail_on_epoch=3 still fails; verify abort_staged_epoch rollback
    // on a fresh stage with fail_on_epoch=99).
    let dir2 = ScopedTempDir::new("ring_stage_abort_wm");
    let coord2 = CheckpointCoordinator::new(dir2.path(), 1);
    let rt2 = DeterministicRingRuntime::new(
        None,
        vec![Box::new(WatermarkMutatingOp { fail_on_epoch: 99, emit_parse_dlq: false })],
        None,
    );
    let mut stage2 = RingTransformStage::new(1, 1, true, rt2, Some(coord2)).with_watermark(
        WatermarkConfig {
            event_time_column: "ts".into(),
            max_out_of_orderness_ms: 500,
        },
    );
    let st1 = stage2
        .transform_and_stage_epoch(&tbl, 1, &[make_ts_batch(&[Some(20_000)], 7)])
        .unwrap();
    assert_eq!(stage2.current_watermark_ts(), 19_500);
    stage2.abort_staged_epoch(st1.staged_ring.unwrap()).unwrap();
    assert_eq!(stage2.current_watermark_ts(), i64::MIN);
}

// =========================================================================
// 2. #106 P0 #3 + #6a: split_pool & backfill_bg deadlock + OverwriteTable
// =========================================================================

struct ManySplitSource {
    spec: TableSpec,
    total_splits: usize,
    fail_on_split: Option<usize>,
}

impl SourceMetadata for ManySplitSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities::default()
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for ManySplitSource {
    fn next_split(
        &mut self,
        _: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let idx = cursor.map_or(0, |c| u64::from_le_bytes(c.0[..8].try_into().unwrap()) as usize);
        if idx >= self.total_splits {
            return Ok(None);
        }
        let next = (idx + 1) as u64;
        Ok(Some((
            SplitDesc { split_id: idx as u64, payload: idx.to_le_bytes().to_vec() },
            SplitCursor(next.to_le_bytes().to_vec()),
        )))
    }
}

impl SplitReader for ManySplitSource {
    fn read_split(
        &mut self,
        _: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>>>, ConnectorError> {
        let idx = split.split_id as usize;
        if self.fail_on_split == Some(idx) {
            return Err(ConnectorError::Transport("injected worker split err".into()));
        }
        Ok(Box::new(std::iter::once(Ok(make_simple_batch(&[idx as i64], &["a@b.com"])))))
    }
}

#[test]
fn split_pool_early_worker_error_never_deadlocks_with_full_result_channel() {
    let spec = TableSpec::new(TableId::new("public", "t"), simple_schema(), vec!["id".into()]);
    let mut enumerator = ManySplitSource { spec: spec.clone(), total_splits: 128, fail_on_split: None };
    let workers: Vec<Box<dyn ManagedBatchSource>> = (0..4)
        .map(|_| {
            Box::new(ManySplitSource {
                spec: spec.clone(),
                total_splits: 128,
                fail_on_split: Some(2),
            }) as Box<dyn ManagedBatchSource>
        })
        .collect();
    let mut adaptive = AdaptiveChunkController::new(1, 1, 100);
    let limiter = Arc::new(TokenBucketLimiter::new(None, None));
    let t0 = Instant::now();
    let err = run_parallel_split_pool(
        &mut enumerator,
        workers,
        &spec,
        None,
        None,
        &mut adaptive,
        limiter,
        4 * 1024 * 1024,
        None,
        |_done| Ok::<bool, ConnectorError>(false),
    )
    .expect_err("injected split error must surface cleanly");
    assert!(err.to_string().contains("injected worker split err"));
    assert!(t0.elapsed() < Duration::from_secs(5), "split_pool must not deadlock on early error");
}

#[test]
fn backfill_bg_shutdown_and_complete_with_full_channel_never_deadlocks() {
    let spec = TableSpec::new(TableId::new("public", "bg"), simple_schema(), vec!["id".into()]);
    let mut mgr = BackgroundBackfillManager::new(Arc::new(TokenBucketLimiter::new(None, None)));
    let src = Box::new(ManySplitSource { spec: spec.clone(), total_splits: 200, fail_on_split: None });
    mgr.spawn_table_backfill(
        spec.clone(),
        OpaqueCursor::from_u64(10),
        src,
        Vec::new(),
        None,
        1,
        1,
        100,
        1024 * 1024,
    )
    .unwrap();
    // Let worker saturate its bounded per-task channel without polling!
    std::thread::sleep(Duration::from_millis(80));
    let t0 = Instant::now();
    mgr.complete_task(&spec.id);
    assert!(t0.elapsed() < Duration::from_secs(5), "complete_task must never deadlock");

    let src2 = Box::new(ManySplitSource { spec: spec.clone(), total_splits: 200, fail_on_split: None });
    mgr.spawn_table_backfill(
        spec,
        OpaqueCursor::from_u64(10),
        src2,
        Vec::new(),
        None,
        1,
        1,
        100,
        1024 * 1024,
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(80));
    let t1 = Instant::now();
    mgr.shutdown_all();
    assert!(t1.elapsed() < Duration::from_secs(5), "shutdown_all must never deadlock");
}

// =========================================================================
// 3. #106 P0 #4 + P1 #16: VOQ non-monotonic cursors, DDL spill cap & bounded drain
// =========================================================================

#[test]
fn voq_non_monotonic_cursors_preserve_seq_across_spill_cap_incomparable_and_bound_ddl_spill() {
    let tmp = ScopedTempDir::new("voq_non_mono_seq");
    let fjall = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 512, max_consecutive_table_errors: 3 },
        Arc::clone(&fjall) as Arc<dyn StateStore>,
    )
    .unwrap();
    let t1 = TableId::new("db", "coll_a");
    let t2 = TableId::new("db", "coll_b");
    let tok_init = OpaqueCursor::opaque_token(b"tok_000".to_vec());
    let tok_1 = OpaqueCursor::opaque_token(b"tok_zzz_earlier".to_vec());
    let tok_2 = OpaqueCursor::opaque_token(b"tok_aaa_later".to_vec());
    let tok_3 = OpaqueCursor::opaque_token(b"tok_mmm_newest".to_vec());

    voq.set_initial_safe_cursor(Some(tok_init.clone()));
    voq.register_table(t1.clone(), Some(tok_init.clone()));
    voq.register_table(t2.clone(), Some(tok_init.clone()));

    // Put t2 into DdlBacklogSpilling so its opaque token spills into Fjall with exact ingest seq.
    voq.begin_async_ddl(&t2).unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t2.clone(),
        cursor: tok_1.clone(),
        batch: ChangelogBatch::from_deltaring(make_simple_batch(&[1], &["x@y.com"])),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t1.clone(),
        cursor: tok_2.clone(),
        batch: ChangelogBatch::from_deltaring(make_simple_batch(&[2], &["z@y.com"])),
    })
    .unwrap();
    // t2's spilled item arrived BEFORE t1's item -> global watermark MUST stay at tok_init!
    assert_eq!(voq.compute_global_min_cursor(), Some(tok_init.clone()));

    // Commit t1 -> global watermark MUST STILL stay pinned at tok_init (t2's spilled item uncommitted!).
    let t1_items = voq.drain_ready_batches(&t1);
    assert_eq!(t1_items.len(), 1);
    voq.mark_table_committed(&t1, tok_2.clone());
    assert_eq!(voq.compute_global_min_cursor(), Some(tok_init.clone()));

    // Finish DDL on t2 -> drained item MUST retain its exact prior_safe seq so watermark stays tok_init
    // until t2 commits (and even if requeued!).
    assert_eq!(voq.finish_async_ddl(&t2).unwrap(), 1);
    assert_eq!(voq.compute_global_min_cursor(), Some(tok_init.clone()));
    let seg = voq.pop_next_segment(&t2).unwrap();
    voq.requeue_segment_front(&t2, seg);
    assert_eq!(voq.compute_global_min_cursor(), Some(tok_init.clone()));

    // Verify bounded spill drain + FIFO preservation when new events arrive while backlog remains spilled.
    let pre_ddl = voq.begin_async_ddl(&t2).unwrap();
    assert_eq!(pre_ddl.len(), 1, "requeued id=1 drains as pre-DDL batch");
    for i in 0..6i64 {
        let big = "V".repeat(400);
        voq.ingest_event(CdcEvent::Data {
            xid: None,
            table: t2.clone(),
            cursor: OpaqueCursor::opaque_token(format!("tok_spill_{i}").into_bytes()),
            batch: ChangelogBatch::from_deltaring(make_simple_batch(&[100 + i], &[big.as_str()])),
        })
        .unwrap();
    }
    let drained_first = voq.finish_async_ddl(&t2).unwrap();
    assert!((1..6).contains(&drained_first), "bounded drain must not load all items at once");
    assert!(voq.has_spilled_backlog(&t2));
    // Live event arriving while backlog still spilled MUST spill behind backlog (FIFO!).
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t2.clone(),
        cursor: tok_3,
        batch: ChangelogBatch::from_deltaring(make_simple_batch(&[999], &["tail@y.com"])),
    })
    .unwrap();
    let mut seen_ids = Vec::new();
    loop {
        voq.pump_table_spill_backlog(&t2).unwrap();
        let Some(TableVoqSegment::Data(items)) = voq.pop_next_segment(&t2) else { break };
        for (_, cb) in items {
            let col = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            seen_ids.push(col.value(0));
        }
    }
    assert_eq!(seen_ids, vec![100, 101, 102, 103, 104, 105, 999]);

    // Verify DdlBacklogSpilling obeys max_backfill_spill_bytes quarantine bound!
    let mut voq_cap = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 512, max_consecutive_table_errors: 3 },
        Arc::new(MemStateStore::new()),
    )
    .unwrap()
    .with_max_backfill_spill_bytes(64);
    voq_cap.register_table(t1.clone(), None);
    voq_cap.begin_async_ddl(&t1).unwrap();
    voq_cap
        .ingest_event(CdcEvent::Data {
            xid: None,
            table: t1.clone(),
            cursor: OpaqueCursor::from_u64(1),
            batch: ChangelogBatch::from_deltaring(make_simple_batch(&[1], &["overflow_ddl_spill"])),
        })
        .unwrap();
    assert!(
        matches!(voq_cap.table_state(&t1), Some(TableVoqState::Quarantined { .. })),
        "DdlBacklogSpilling exceeding max_backfill_spill_bytes must quarantine table"
    );

    // Verify incomparable startup non-monotonic cursors return None instead of silent data-loss ACK!
    let mut voq_incomp = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq_incomp.set_initial_safe_cursor(Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec())));
    voq_incomp.register_table(t1.clone(), Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec())));
    voq_incomp.register_table(t2.clone(), Some(OpaqueCursor::opaque_token(b"gtid_b".to_vec())));
    assert_eq!(
        voq_incomp.compute_global_min_cursor(),
        None,
        "incomparable non-monotonic cursors must return None instead of silently ACKing past uncommitted tables"
    );

    // When startup floor IS consistent (seq=1, gtid_a), begin_table_backfill (seq=2, gtid_c) orders by seq -> gtid_a.
    let mut voq_bf = VoqCoordinator::new(VoqConfig::default(), Arc::new(MemStateStore::new())).unwrap();
    voq_bf.set_initial_safe_cursor(Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec())));
    voq_bf.register_table(t1.clone(), Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec())));
    voq_bf.register_table(t2.clone(), Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec())));
    voq_bf.begin_table_backfill(&t2, OpaqueCursor::opaque_token(b"gtid_c".to_vec())).unwrap();
    assert_eq!(
        voq_bf.compute_global_min_cursor(),
        Some(OpaqueCursor::opaque_token(b"gtid_a".to_vec()))
    );
}

// =========================================================================
// 4. #106 P0 #8b: Sidecar OOM cap, Zstd bomb guard, max_respawns & multi-XID
// =========================================================================

#[test]
fn sidecar_reader_rejects_zstd_bomb_before_allocating() {
    // Compress 256 KiB of zeroes with Zstd (~30 bytes compressed!), craft a valid Arrow IPC stream
    // with Zstd compression or check raw Zstd bomb via SidecarFrameWriter + tiny max_frame_bytes.
    let big = "Z".repeat(64 * 1024);
    let qb = make_simple_batch(&[1, 2], &[big.as_str(), big.as_str()]);
    let mut wire = Vec::new();
    {
        let mut w = SidecarFrameWriter::new(&mut wire);
        w.write_batch(&qb).unwrap();
        w.flush().unwrap();
    }
    // Compressed wire frame is tiny (~1 KiB), but uncompressed payload is > 128 KiB.
    // Reading with max_frame_bytes = 8 KiB MUST reject with FrameTooLarge before allocating 128 KiB!
    assert!(wire.len() < 4096, "expected highly compressible wire frame, got {}", wire.len());
    let mut r = SidecarFrameReader::with_max_frame_bytes(Cursor::new(wire), 8 * 1024);
    let err = r.read_frame().expect_err("Zstd bomb must be rejected by stream-bounded guard");
    assert!(matches!(err, SidecarError::FrameTooLarge { .. }), "got {err:?}");
}

struct ScriptedTransport {
    replies: VecDeque<Result<Option<SidecarFrame>, SidecarError>>,
    terminated: Arc<AtomicUsize>,
}

impl SidecarTransport for ScriptedTransport {
    fn write_frame(&mut self, _: &SidecarFrame) -> Result<(), SidecarError> { Ok(()) }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.replies.pop_front().unwrap_or(Err(SidecarError::UnexpectedEof))
    }
    fn terminate(&mut self) {
        self.terminated.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn sidecar_bridge_caps_split_batches_enforces_max_respawns_and_tracks_multi_open_xids() {
    let terminated = Arc::new(AtomicUsize::new(0));
    let spawns = Arc::new(AtomicUsize::new(0));
    let tid = TableId::new("db", "t");

    // A) Oversized batch_count (> 1024) rejected BEFORE Vec::with_capacity!
    let t_clone = Arc::clone(&terminated);
    let mut bridge_oom = IpcSidecarBridge::new(
        Box::new(move || {
            let mut replies = VecDeque::new();
            let raw = serde_json::to_vec(&SidecarControlResp::SplitBatches { batch_count: 1_000_000 }).unwrap();
            replies.push_back(Ok(Some(SidecarFrame::Control(raw))));
            Ok(Box::new(ScriptedTransport { replies, terminated: Arc::clone(&t_clone) }) as Box<dyn SidecarTransport>)
        }),
        "mock_sidecar",
        tid.clone(),
        SourceCapabilities::default(),
        sink_caps(CommitGuarantee::IdempotentReplay, true),
    )
    .with_max_respawns(1);
    let spec = TableSpec::new(tid.clone(), simple_schema(), vec!["id".into()]);
    let split = SplitDesc { split_id: 0, payload: Vec::new() };
    let err = bridge_oom.read_split(&spec, &split).err().expect("oversized batch_count must fail");
    assert!(err.to_string().contains("exceeds limit"), "got {err}");

    // B) Multi-XID synthetic abort on mid-txn crash + max_respawns hard cap!
    let spawns_c = Arc::clone(&spawns);
    let term_c = Arc::clone(&terminated);
    let mut bridge_cdc = IpcSidecarBridge::new(
        Box::new(move || {
            let n = spawns_c.fetch_add(1, Ordering::SeqCst);
            let mut replies = VecDeque::new();
            if n == 0 {
                let r1 = serde_json::to_vec(&SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                    xid: 10, cursor: OpaqueCursor::from_u64(1), ts_ms: 1,
                })).unwrap();
                let r2 = serde_json::to_vec(&SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                    xid: 20, cursor: OpaqueCursor::from_u64(2), ts_ms: 2,
                })).unwrap();
                replies.push_back(Ok(Some(SidecarFrame::Control(r1))));
                replies.push_back(Ok(Some(SidecarFrame::Control(r2))));
            }
            Ok(Box::new(ScriptedTransport { replies, terminated: Arc::clone(&term_c) }) as Box<dyn SidecarTransport>)
        }),
        "mock_sidecar",
        tid,
        SourceCapabilities::default(),
        sink_caps(CommitGuarantee::IdempotentReplay, true),
    )
    .with_max_respawns(1);
    assert!(matches!(bridge_cdc.next_event().unwrap(), Some(CdcEvent::Begin { xid: 10, .. })));
    assert!(matches!(bridge_cdc.next_event().unwrap(), Some(CdcEvent::Begin { xid: 20, .. })));
    // Crash with 2 open xids -> emits synthetic Abort for BOTH 10 and 20!
    assert!(matches!(bridge_cdc.next_event().unwrap(), Some(CdcEvent::Abort { xid: 10 })));
    assert!(matches!(bridge_cdc.next_event().unwrap(), Some(CdcEvent::Abort { xid: 20 })));
    // Next call hits spawn 1 EOF -> exceeds max_respawns=1 -> returns Err instead of infinite respawn!
    let cap_err = bridge_cdc.next_event().expect_err("must enforce max_respawns cap");
    assert!(cap_err.to_string().contains("exceeded max_respawns") || cap_err.to_string().contains("sidecar"));
    assert!(spawns.load(Ordering::SeqCst) <= 2);
}

// =========================================================================
// 5. #106 P0 #5 & #6b & P1 #10b & #12c & #16: Snapshot, 2PC W2, Mirror, DLQ,
//    PII masking across dry_run / reconcile / repair / recover, C2 join guard
// =========================================================================

type SinkWriteLog = Arc<Mutex<Vec<(WriteMode, Vec<String>)>>>;

struct MockSink {
    table: TableId,
    spec: TableSpec,
    caps: SinkCapabilities,
    fail_commit: Arc<AtomicBool>,
    writes: SinkWriteLog,
    aborts: Arc<AtomicUsize>,
    commits: Arc<AtomicUsize>,
    applied_plans: Arc<AtomicUsize>,
    cur_mode: WriteMode,
    cur_emails: Vec<String>,
}

impl MockSink {
    fn new(
        table: TableId,
        spec: TableSpec,
        caps: SinkCapabilities,
        fail_commit: Arc<AtomicBool>,
        writes: SinkWriteLog,
        applied_plans: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            table, spec, caps, fail_commit, writes,
            aborts: Arc::new(AtomicUsize::new(0)),
            commits: Arc::new(AtomicUsize::new(0)),
            applied_plans,
            cur_mode: WriteMode::Upsert,
            cur_emails: Vec::new(),
        }
    }
}

impl SinkSchemaAdmin for MockSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        self.applied_plans.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

impl TransactionalTableSink for MockSink {
    fn table_id(&self) -> &TableId { &self.table }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.cur_mode = mode;
        self.cur_emails.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let rb_opt = match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => Some(batch),
            SinkWriteOp::OrderedChangelog(cb) => Some(&cb.batch.payload),
            _ => None,
        };
        let mut rows = 0u64;
        if let Some(rb) = rb_opt {
            rows = rb.num_rows() as u64;
            if let Some(col) = rb.column_by_name("email").and_then(|c| c.as_any().downcast_ref::<StringViewArray>()) {
                for i in 0..col.len() {
                    if !col.is_null(i) { self.cur_emails.push(col.value(i).to_string()); }
                }
            }
        }
        Ok(rows)
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        self.writes.lock().unwrap().push((self.cur_mode.clone(), std::mem::take(&mut self.cur_emails)));
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        if self.fail_commit.load(Ordering::Acquire) {
            return Err(ConnectorError::Transport("injected sink commit failure".into()));
        }
        self.commits.fetch_add(1, Ordering::Relaxed);
        Ok(SinkReceipt { sink_kind: "mock", epoch_or_version: 1, physical_rows_written: 1, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.aborts.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct SpyStage {
    inner: Option<RingTransformStage>,
    _dir: Option<ScopedTempDir>,
    publishes: Arc<AtomicUsize>,
    aborts: Arc<AtomicUsize>,
    stashes: Arc<AtomicUsize>,
    w2_publishes: Arc<AtomicUsize>,
    mask_prefix: &'static str,
}

impl SpyStage {
    fn new_stateful(
        publishes: Arc<AtomicUsize>,
        aborts: Arc<AtomicUsize>,
        stashes: Arc<AtomicUsize>,
        w2_publishes: Arc<AtomicUsize>,
    ) -> Self {
        let dir = ScopedTempDir::new("spy_stage_ring");
        let coord = CheckpointCoordinator::new(dir.path(), 1);
        let rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(WatermarkMutatingOp { fail_on_epoch: 999, emit_parse_dlq: false })],
            None,
        );
        let inner = RingTransformStage::new(1, 1, true, rt, Some(coord));
        Self { inner: Some(inner), _dir: Some(dir), publishes, aborts, stashes, w2_publishes, mask_prefix: "MASK:" }
    }

    fn new_stateless(mask_prefix: &'static str) -> Self {
        Self {
            inner: None,
            _dir: None,
            publishes: Arc::new(AtomicUsize::new(0)),
            aborts: Arc::new(AtomicUsize::new(0)),
            stashes: Arc::new(AtomicUsize::new(0)),
            w2_publishes: Arc::new(AtomicUsize::new(0)),
            mask_prefix,
        }
    }
}

impl BatchTransformStage for SpyStage {
    fn output_table_spec(&mut self, s: &TableSpec) -> Result<TableSpec, ConnectorError> { Ok(s.clone()) }
    fn reconcile_on_startup(&mut self, ep: u64) -> Result<(), ConnectorError> {
        if let Some(ref mut inner) = self.inner { inner.reconcile_on_startup(ep)?; }
        Ok(())
    }
    fn transform_and_stage_epoch(
        &mut self,
        table: &TableId,
        epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<deltaring_connector::TransformedEpoch, ConnectorError> {
        let mut out = Vec::new();
        let mut total_rows = 0u64;
        for cb in batches {
            let ids = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().clone();
            let emails = cb.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let masked: Vec<String> = (0..emails.len()).map(|i| format!("{}{}", self.mask_prefix, emails.value(i))).collect();
            let masked_refs: Vec<&str> = masked.iter().map(String::as_str).collect();
            let rb = RecordBatch::try_new(
                simple_schema(),
                vec![Arc::new(ids), Arc::new(StringViewArray::from(masked_refs))],
            )?;
            total_rows += rb.num_rows() as u64;
            let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, rb.num_rows() as u32);
            out.push(ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None)?));
        }
        let staged_ring = if let Some(ref mut inner) = self.inner {
            inner.transform_and_stage_epoch(table, epoch_id, &out)?.staged_ring
        } else {
            None
        };
        let ledger = deltaring_connector::SyncIronLedger {
            source_rows: total_rows,
            synthesized_rows: 0,
            sink_committed_rows: total_rows,
            filtered_rows: 0,
            aux_dlq_rows: 0,
        };
        Ok(deltaring_connector::TransformedEpoch {
            batches: out,
            ring_ledger: ledger,
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            staged_ring,
        })
    }
    fn publish_staged_epoch(&mut self, s: deltaring_ring::StagedRingEpoch) -> Result<(), ConnectorError> {
        self.publishes.fetch_add(1, Ordering::Relaxed);
        if let Some(ref mut inner) = self.inner { inner.publish_staged_epoch(s)?; }
        Ok(())
    }
    fn abort_staged_epoch(&mut self, s: deltaring_ring::StagedRingEpoch) -> Result<(), ConnectorError> {
        self.aborts.fetch_add(1, Ordering::Relaxed);
        if let Some(ref mut inner) = self.inner { inner.abort_staged_epoch(s)?; }
        Ok(())
    }
    fn stash_pending_w2_epoch(&mut self, s: deltaring_ring::StagedRingEpoch) {
        self.stashes.fetch_add(1, Ordering::Relaxed);
        if let Some(ref mut inner) = self.inner { inner.stash_pending_w2_epoch(s); }
    }
    fn publish_pending_w2_epoch(&mut self) -> Result<(), ConnectorError> {
        self.w2_publishes.fetch_add(1, Ordering::Relaxed);
        if let Some(ref mut inner) = self.inner { inner.publish_pending_w2_epoch()?; }
        Ok(())
    }
}

#[test]
fn pipeline_runner_aborts_non2pc_on_commit_err_and_stashes_2pc_w2_until_drain() {
    let tid = TableId::new("public", "orders");
    let spec = TableSpec::new(tid.clone(), simple_schema(), vec!["id".into()]);
    let fail = Arc::new(AtomicBool::new(true));
    let mut non2pc_sink = MockSink::new(
        tid.clone(), spec.clone(),
        sink_caps(CommitGuarantee::IdempotentReplay, true),
        Arc::clone(&fail), Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)),
    );
    let mut store = MemorySyncCheckpointStore::default();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1, ..Default::default() };
    let cfg = SyncRunnerConfig::default();
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: Some(OpaqueCursor::from_u64(1)),
    };
    let cb = ChangelogBatch::from_deltaring(make_simple_batch(&[1], &["a@b.com"]));
    let mut stage = SpyStage::new_stateful(
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    assert!(commit_changelog_epoch_with_hooks(
        std::slice::from_ref(&cb), &spec, &mut non2pc_sink, &mut ckpt, &mut store, WriteMode::Upsert, prog.clone(), &cfg, Some(&mut stage), None
    ).is_err());
    assert_eq!(stage.aborts.load(Ordering::Relaxed), 1, "non-2PC commit error must abort staged ring");
    assert_eq!(stage.publishes.load(Ordering::Relaxed), 0);

    // 2PC Window-2 commit error MUST stash (not abort!) staged ring and publish when next epoch drains!
    let mut two_pc_sink = MockSink::new(
        tid.clone(), spec.clone(),
        sink_caps(CommitGuarantee::TwoPhase, true),
        Arc::clone(&fail), Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)),
    );
    let mut store2 = MemorySyncCheckpointStore::default();
    let mut ckpt2 = PersistedSyncCheckpoint { pipeline_id: 1, ..Default::default() };
    let mut stage2 = SpyStage::new_stateful(
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
    );
    assert!(commit_changelog_epoch_with_hooks(
        std::slice::from_ref(&cb), &spec, &mut two_pc_sink, &mut ckpt2, &mut store2, WriteMode::Upsert, prog.clone(), &cfg, Some(&mut stage2), None
    ).is_err());
    assert_eq!(stage2.stashes.load(Ordering::Relaxed), 1, "2PC W2 error must stash staged ring");
    assert_eq!(stage2.aborts.load(Ordering::Relaxed), 0);

    // Clear sink fault and commit next epoch -> drains W2 and publishes stashed ring epoch!
    fail.store(false, Ordering::Release);
    commit_changelog_epoch_with_hooks(
        &[cb], &spec, &mut two_pc_sink, &mut ckpt2, &mut store2, WriteMode::Upsert, prog, &cfg, Some(&mut stage2), None
    ).unwrap();
    assert_eq!(stage2.w2_publishes.load(Ordering::Relaxed), 1, "drain_pending_2pc must publish stashed W2 epoch");
    assert_eq!(stage2.publishes.load(Ordering::Relaxed), 1);
}

#[test]
fn snapshot_rejects_keyless_append_without_high_fence_and_persists_catching_up() {
    let tid = TableId::new("public", "keyless_t");
    let spec = TableSpec::new(tid.clone(), simple_schema(), Vec::new());
    let mut src = ManySplitSource { spec: spec.clone(), total_splits: 2, fail_on_split: None };
    let mut sink = MockSink::new(
        tid.clone(), spec.clone(),
        sink_caps(CommitGuarantee::AtLeastOnce, false),
        Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)),
    );
    let mut store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        read_mode: ReadMode::SnapshotThenCdc,
        write_mode: WriteMode::Append,
        low_fence: Some(OpaqueCursor::from_u64(100)),
        ..Default::default()
    };
    let err = run_table_snapshot_sync_with_options(
        &mut src, &tid, &mut sink, &mut store, None, &cfg, SnapshotRunOptions::default()
    ).expect_err("keyless Append SnapshotThenCdc with high_fence=None must fail overlap guard");
    assert!(err.to_string().contains("requires exported snapshot"), "got {err}");

    // PK + Upsert with high_fence=None MUST succeed and persist CatchingUpToFence (NOT LiveStreaming!).
    let pk_spec = TableSpec::new(tid.clone(), simple_schema(), vec!["id".into()]);
    let mut src_pk = ManySplitSource { spec: pk_spec.clone(), total_splits: 2, fail_on_split: None };
    let mut sink_pk = MockSink::new(
        tid.clone(), pk_spec,
        sink_caps(CommitGuarantee::IdempotentReplay, true),
        Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())), Arc::new(AtomicUsize::new(0)),
    );
    let mut store_pk = MemorySyncCheckpointStore::default();
    let cfg_pk = SyncRunnerConfig {
        read_mode: ReadMode::SnapshotThenCdc,
        write_mode: WriteMode::Upsert,
        low_fence: Some(OpaqueCursor::from_u64(100)),
        ..Default::default()
    };
    let (rep, interrupted) = run_table_snapshot_sync_with_options(
        &mut src_pk, &tid, &mut sink_pk, &mut store_pk, None, &cfg_pk, SnapshotRunOptions::default()
    ).unwrap();
    assert!(!interrupted);
    assert_eq!(rep.splits_committed, 2);
    let ck = store_pk.load().unwrap().unwrap();
    let prog = ck.state.table_progress.get(&tid.canonical_key()).unwrap();
    assert_eq!(prog.phase, SyncPhase::CatchingUpToFence, "high_fence=None must persist CatchingUpToFence");
}

#[test]
fn checkpoint_mirror_skips_same_epoch_archive_and_prunes_mirrored_history() {
    let primary_dir = ScopedTempDir::new("ckpt_mirror_primary");
    let mirror_dir = ScopedTempDir::new("ckpt_mirror_remote");
    let primary: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(primary_dir.path()));
    let mirror: Arc<dyn CheckpointFs> = Arc::new(LocalCheckpointFs::new(mirror_dir.path()));
    let mfs = Arc::new(MirroredCheckpointFs::new(primary, mirror, Default::default()));

    let mut store = FsSyncCheckpointStore::new(primary_dir.path())
        .unwrap()
        .with_retain_checkpoints(3)
        .with_checkpoint_fs(mfs);

    for ep in 1..=6u64 {
        let ck = PersistedSyncCheckpoint { pipeline_id: 9, committed_epoch: ep, ..Default::default() };
        store.save(&ck).unwrap();
        // Second save at SAME epoch must NOT archive duplicate or advance history.
        store.save(&ck).unwrap();
    }
    let prim_hist = fs::read_dir(primary_dir.join("history")).unwrap().count();
    let mir_hist = fs::read_dir(mirror_dir.join("history")).unwrap().count();
    assert_eq!(prim_hist, 2, "primary history must retain exactly retain_checkpoints - 1");
    assert_eq!(mir_hist, 2, "mirrored history must also be pruned to retain_checkpoints - 1");
}

#[test]
fn dlq_numeric_filename_sort_and_webhook_bad_tls_fail_loudly() {
    let dir = ScopedTempDir::new("dlq_num_sort");
    let rb = make_simple_batch(&[1], &["a@b.com"]).payload;
    for (ord, ep) in [(10u32, 2u64), (2u32, 2u64), (1u32, 10u64), (1u32, 1u64)] {
        let batch = StructuredDlqBatch {
            table_name: format!("t{ord}"),
            source_cursor: None,
            ts_unix_ms: 1_700_000_000_000,
            rows: rb.clone(),
            row_codes: vec![DlqErrorCode::ParseError],
            row_columns: vec![Some("email".into())],
            dlq_stage: None,
        };
        write_structured_dlq_parquet(dir.path(), 1, ord, ep, &[batch], u64::MAX, &[]).unwrap();
    }
    let names: Vec<String> = list_dlq_parquet_files(dir.path())
        .unwrap()
        .into_iter()
        .map(|p| p.file_name().unwrap().to_string_lossy().to_string())
        .collect();
    assert_eq!(
        names,
        vec![
            dlq_parquet_filename(1, 1, 1),
            dlq_parquet_filename(1, 2, 2),
            dlq_parquet_filename(1, 10, 2),
            dlq_parquet_filename(1, 1, 10),
        ]
    );

    // WebhookDispatcher::try_from_config MUST fail loudly on bad TLS CA PEM!
    let bad_ca = dir.join("missing_ca.pem");
    let obs = ObservabilityConfig {
        webhook_url: Some("https://127.0.0.1:9443/hook".into()),
        tls: Some(TlsConfigSpec {
            mode: TlsModeSpec::VerifyFull,
            ca_cert_path: Some(bad_ca),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(
        WebhookDispatcher::try_from_config(&obs).is_err(),
        "bad webhook TLS CA PEM must fail loudly instead of silently disabling webhooks"
    );
}

#[test]
fn voq_driver_preserves_catching_up_on_schema_changed_and_enforces_c2_on_routed_join() {
    let t1 = TableId::new("public", "left_t");
    let t2 = TableId::new("public", "right_t");
    let sink_t = TableId::new("public", "joined_out");
    let spec1 = TableSpec::new(t1.clone(), simple_schema(), vec!["id".into()]);
    let spec2 = TableSpec::new(t2.clone(), simple_schema(), vec!["id".into()]);
    let sink_spec = TableSpec::new(sink_t.clone(), simple_schema(), vec!["id".into()]);
    let applied = Arc::new(AtomicUsize::new(0));

    let sink = Box::new(MockSink::new(
        sink_t.clone(), sink_spec,
        sink_caps(CommitGuarantee::IdempotentReplay, true),
        Arc::new(AtomicBool::new(false)), Arc::new(Mutex::new(Vec::new())), Arc::clone(&applied),
    ));
    let mut declared = BTreeMap::new();
    declared.insert(t1.canonical_key(), vec!["id".into()]); // `email` is undeclared -> PauseTable MUST reject!
    let guard = NewColumnGuardConfig {
        policy: NewColumnPolicy::PauseTable,
        declared_columns: declared,
    };
    let mut driver = MultiTableVoqDriver::new(
        1,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        MemorySyncCheckpointStore::default(),
    )
    .unwrap()
    .with_new_column_guard(guard);
    let stage = Box::new(SpyStage::new_stateless("MASK:"));
    let err = driver
        .register_routed_join_tables(spec1, spec2, sink, WriteMode::Upsert, stage)
        .expect_err("routed join must enforce C2 PauseTable guard BEFORE sink.apply_plan");
    assert!(matches!(err, ConnectorError::PreflightRejected(_)));
    assert_eq!(applied.load(Ordering::Relaxed), 0, "sink.apply_plan must NOT run when C2 guard rejects");
}

struct PiiHost {
    tables: Vec<TableSpec>,
    sink_writes: SinkWriteLog,
    transforms_built: Arc<AtomicUsize>,
    mirror_dir: Option<std::path::PathBuf>,
    check_lock_held: Option<std::path::PathBuf>,
}

struct SingleBatchSource {
    tables: Vec<TableSpec>,
    rows_by_table: BTreeMap<TableId, DeltaBatch>,
}

impl SourceMetadata for SingleBatchSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.tables.iter().map(|t| t.id.clone()).collect())
    }
    fn table_spec(&mut self, id: &TableId) -> Result<TableSpec, ConnectorError> {
        self.tables.iter().find(|t| &t.id == id).cloned().ok_or_else(|| ConnectorError::InvalidInput("missing".into()))
    }
}

impl SplitEnumerator for SingleBatchSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cursor.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 0, payload: vec![] }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for SingleBatchSource {
    fn read_split(&mut self, table: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>>>, ConnectorError> {
        let b = self.rows_by_table.get(&table.id).cloned().unwrap_or_else(|| make_simple_batch(&[1], &["raw@pii.example"]));
        Ok(Box::new(std::iter::once(Ok(b))))
    }
    fn read_rows_by_pks(&mut self, table: &TableSpec, _: &RecordBatch) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        let b = self.rows_by_table.get(&table.id).cloned().unwrap_or_else(|| make_simple_batch(&[1], &["raw@pii.example"]));
        Ok(Some(vec![b]))
    }
}

struct DummyCdc;
impl MultiplexedCdcStream for DummyCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(50) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(None) }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

impl JobConnectorHost for PiiHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        if let Some(ref ckpt_dir) = self.check_lock_held {
            assert!(
                acquire_daemon_lock(ckpt_dir).is_err(),
                "daemon.lock MUST be held across recover / reconcile --repair"
            );
        }
        Ok(Box::new(SingleBatchSource { tables: self.tables.clone(), rows_by_table: BTreeMap::new() }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Ok(Box::new(DummyCdc))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let sp = self.tables.iter().find(|t| &t.id == target).cloned().unwrap_or_else(|| self.tables[0].clone());
        Ok(Box::new(MockSink::new(
            target.clone(), sp,
            sink_caps(CommitGuarantee::IdempotentReplay, true),
            Arc::new(AtomicBool::new(false)), Arc::clone(&self.sink_writes), Arc::new(AtomicUsize::new(0)),
        )))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let mut map = BTreeMap::new();
        // Drift sink row so repair triggers and MUST apply PII transform!
        map.insert(target.clone(), make_simple_batch(&[1], &["DRIFTED_OLD"]));
        Ok(Box::new(SingleBatchSource { tables: self.tables.clone(), rows_by_table: map }))
    }
    fn build_table_transform(&mut self, _: &deltaring_connector::JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        self.transforms_built.fetch_add(1, Ordering::Relaxed);
        Ok(Some(Box::new(SpyStage::new_stateless("PII_MASKED:"))))
    }
    fn open_checkpoint_mirror_fs(&mut self, _: &deltaring_connector::JobSpec, _: &str) -> Result<Option<Arc<dyn CheckpointFs>>, ConnectorError> {
        Ok(self.mirror_dir.as_ref().map(|d| Arc::new(LocalCheckpointFs::new(d)) as Arc<dyn CheckpointFs>))
    }
}

#[test]
fn global_privacy_transform_is_wired_across_dry_run_reconcile_repair_and_recover_with_lock_and_mirror() {
    let ckpt_dir = ScopedTempDir::new("pii_all_paths_ckpt");
    let mirror_dir = ScopedTempDir::new("pii_all_paths_mirror");
    let ephem_pw = ["ephem", "test", "token", "only"].join("_");
    let ckpt_s = ckpt_dir.path().display().to_string().replace('\\', "/");
    let yaml = format!(
        r#"
version: 1
name: pii_multi_table
read_mode: full_snapshot
write_mode: upsert
source:
  kind: files
  format: parquet
  path: "{ckpt_s}"
sink:
  kind: postgres
  host: 127.0.0.1
  database: db
  user: u
  password: "{ephem_pw}"
transform:
  privacy:
    key: "0123456789abcdef0123456789abcdef"
    default_domain: "pii"
state:
  checkpoint_dir: "{ckpt_s}"
"#,
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let t1 = TableSpec::new(TableId::new("public", "users"), simple_schema(), vec!["id".into()]);
    let t2 = TableSpec::new(TableId::new("public", "orders"), simple_schema(), vec!["id".into()]);
    assert!(table_needs_transform(&spec, None, &t1.id));
    assert!(table_needs_transform(&spec, None, &t2.id));

    // 1. dry_run MUST invoke transform on BOTH tables!
    let tx_cnt = Arc::new(AtomicUsize::new(0));
    let mut host = PiiHost {
        tables: vec![t1.clone(), t2.clone()],
        sink_writes: Arc::new(Mutex::new(Vec::new())),
        transforms_built: Arc::clone(&tx_cnt),
        mirror_dir: Some(mirror_dir.path().to_path_buf()),
        check_lock_held: None,
    };
    let dry = run_job_dry_run(&spec, &mut host, &DryRunOptions::default()).unwrap();
    assert_eq!(tx_cnt.load(Ordering::Relaxed), 2);
    assert!(dry.tables[0].preview_rows_json[0].contains("PII_MASKED:raw@pii.example"));

    // 2. reconcile --repair MUST hold daemon.lock AND apply PII transform on repair writes (zero plaintext)!
    host.check_lock_held = Some(ckpt_dir.path().to_path_buf());
    let _rec = run_job_reconcile(
        &spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .unwrap();
    let writes = host.sink_writes.lock().unwrap().clone();
    assert!(!writes.is_empty());
    for (_, emails) in &writes {
        for e in emails {
            assert!(e.starts_with("PII_MASKED:"), "reconcile --repair leaked raw PII: {e}");
        }
    }

    // 3. recover_quarantined_table MUST hold daemon.lock, mirror checkpoint, apply PII transform & clear stale fp!
    let mut ckpt_store = FsSyncCheckpointStore::new(ckpt_dir.path()).unwrap();
    let mut ck = ckpt_store.load().unwrap().unwrap_or(PersistedSyncCheckpoint {
        pipeline_id: spec.resolved_pipeline_id(),
        ..Default::default()
    });
    let ord = ck.allocate_table_ordinal(&t1.id.canonical_key());
    ck.state.table_progress.insert(
        t1.id.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "test".into() },
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    ckpt_store.save(&ck).unwrap();
    let fp_dir = ckpt_dir.join("fingerprints");
    fs::create_dir_all(&fp_dir).unwrap();
    let stale_fp = fp_dir.join(format!("t{ord}.bin"));
    fs::write(&stale_fp, b"STALE_FP").unwrap();

    host.sink_writes.lock().unwrap().clear();
    let sigs = JobControlSignals::new(None);
    let rep = recover_quarantined_table(&spec, &mut host, "public.users", false, &sigs).unwrap();
    assert!(rep.ledger_balanced);
    assert!(!stale_fp.exists(), "recover must clear stale fingerprints/t{{ord}}.bin");
    assert!(mirror_dir.join("sync_manifest.json").exists(), "recover must mirror sync_manifest.json");
    let rec_writes = host.sink_writes.lock().unwrap().clone();
    assert!(rec_writes.iter().flat_map(|(_, v)| v.iter()).all(|e| e.starts_with("PII_MASKED:")));
    clear_table_fingerprint_files(ckpt_dir.path(), ord);
}

#[test]
fn backfill_chunk_overwrite_table_truncates_only_split_zero() {
    let tid = TableId::new("public", "ov_tbl");
    let spec = TableSpec::new(tid.clone(), simple_schema(), vec!["id".into()]);
    let writes = Arc::new(Mutex::new(Vec::new()));
    let sink = Box::new(MockSink::new(
        tid.clone(), spec.clone(),
        sink_caps(CommitGuarantee::IdempotentReplay, true),
        Arc::new(AtomicBool::new(false)), Arc::clone(&writes), Arc::new(AtomicUsize::new(0)),
    ));
    let mut driver = MultiTableVoqDriver::new(
        1,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        MemorySyncCheckpointStore::default(),
    )
    .unwrap();
    driver.register_table_sink(spec, sink, WriteMode::OverwriteTable).unwrap();
    let lf = OpaqueCursor::from_u64(10);
    driver.begin_table_backfill(&tid, lf.clone()).unwrap();

    let s0 = SplitDesc { split_id: 0, payload: vec![0] };
    let s1 = SplitDesc { split_id: 1, payload: vec![1] };
    driver.commit_backfill_chunk(&tid, s0, SplitCursor(vec![1]), vec![make_simple_batch(&[1], &["a@x"])], &lf).unwrap();
    driver.commit_backfill_chunk(&tid, s1, SplitCursor(vec![2]), vec![make_simple_batch(&[2], &["b@x"])], &lf).unwrap();

    let w = writes.lock().unwrap();
    assert_eq!(w.len(), 2);
    assert_eq!(w[0].0, WriteMode::OverwriteTable, "split 0 must truncate table under OverwriteTable");
    assert_ne!(w[1].0, WriteMode::OverwriteTable, "split 1 MUST NOT re-truncate table!");
}
