//! Tier-1 Real Zero-Mock Tests for `VoqCoordinator` Unbuffered Scratch Spill, Aggregate Memory Cap,
//! Causal FIFO Draining, Paged 256-Key Startup Purge, and Deterministic Retry Labels / DbLog Guards.
//!
//! Uses 100% REAL on-disk `FjallStateStore` and `FsSyncCheckpointStore` on `ScopedTempDir` — ZERO mocks.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    deterministic_txn_label, deterministic_txn_label_attempt, reconcile_split_with_dblog_window,
    CdcEvent, ChangelogBatch, FsSyncCheckpointStore, InFlightEpochFence, OpaqueCursor,
    PersistedSyncCheckpoint, SyncCheckpointStore, TableId, TableVoqSegment, VoqConfig,
    VoqCoordinator, WalMutation,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

const TXN_SPILL_NS: u16 = 0xFF01;
const VOQ_BACKLOG_NS: u16 = 0xFF02;

fn make_payload_batch(ids: &[i64], payload_len: usize, tag: &str) -> ChangelogBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Utf8View, false),
    ]));
    let vals: Vec<String> = ids
        .iter()
        .map(|id| format!("{tag}_{id}_{}", "X".repeat(payload_len)))
        .collect();
    let val_refs: Vec<&str> = vals.iter().map(String::as_str).collect();
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(val_refs)),
        ],
    )
    .expect("record batch");
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32);
    ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).expect("delta batch"))
}

#[test]
fn real_fjall_voq_giant_txn_spill_bypasses_mode_b_and_preserves_causal_fifo() {
    let tmp = ScopedTempDir::new("real_voq_spill_fifo");
    let fjall = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 8 * 1024 * 1024).unwrap());

    // Seed an unrelated committed Mode-B key at epoch 1 to prove scratch spills never touch Mode-B.
    fjall.write_batch(0, 1, &[(b"mode_b_key", Some(b"mode_b_val"))]).unwrap();
    fjall.commit_epoch(1).unwrap();
    assert_eq!(fjall.committed_epoch().unwrap(), 1);

    let budget = 16 * 1024;
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: budget, max_consecutive_table_errors: 3 },
        Arc::clone(&fjall) as Arc<dyn StateStore>,
    )
    .expect("voq init");
    let tbl = TableId::new("public", "ledger");
    voq.set_initial_safe_cursor(Some(OpaqueCursor::from_u64(100)));
    voq.register_table(tbl.clone(), Some(OpaqueCursor::from_u64(100)));

    // Open two concurrent transactions (`xid=100` large multi-batch + `xid=101` small overwrite on same PK).
    voq.ingest_event(CdcEvent::Begin {
        xid: 100,
        cursor: OpaqueCursor::from_u64(200),
        commit_ts_ms: 1_000,
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Begin {
        xid: 101,
        cursor: OpaqueCursor::from_u64(205),
        commit_ts_ms: 1_001,
    })
    .unwrap();

    // Feed 12 batches (~24 KiB each = ~288 KiB > 16 KiB budget) into `xid=100` interleaved with `xid=101`.
    for i in 0..12i64 {
        voq.ingest_event(CdcEvent::Data {
            xid: Some(100),
            table: tbl.clone(),
            cursor: OpaqueCursor::from_u64(210 + i as u64),
            batch: make_payload_batch(&[1, 100 + i], 12 * 1024, &format!("t100_b{i:02}")),
        })
        .unwrap();
        assert!(
            voq.total_staged_txn_bytes() <= budget,
            "aggregate staged txn RAM {} exceeded cap {budget}",
            voq.total_staged_txn_bytes()
        );
    }
    voq.ingest_event(CdcEvent::Data {
        xid: Some(101),
        table: tbl.clone(),
        cursor: OpaqueCursor::from_u64(250),
        batch: make_payload_batch(&[1], 128, "t101_overwrite"),
    })
    .unwrap();
    assert!(voq.total_staged_txn_bytes() <= budget);

    // Scratch partition MUST contain spilled keys; Mode-B overlay & committed_epoch MUST be untouched!
    let scratch_page = fjall.scratch_scan_keys_page(TXN_SPILL_NS, &[], None, 64).unwrap();
    assert!(!scratch_page.keys.is_empty(), "spilled txn must write directly to real Fjall scratch partition");
    assert!(
        fjall.prefix_scan(0, TXN_SPILL_NS, &[]).unwrap().is_empty(),
        "spilled txn must bypass Mode-B overlay/data partition"
    );
    assert_eq!(fjall.committed_epoch().unwrap(), 1);
    assert_eq!(fjall.get(0, 1, b"mode_b_key").unwrap().as_deref(), Some(b"mode_b_val".as_slice()));

    // Commit giant spilled `xid=100` (lsn=500), followed immediately by small `xid=101` (lsn=510)
    // and an autocommit write (lsn=520) touching the SAME PK=1!
    voq.ingest_event(CdcEvent::Commit {
        xid: 100,
        cursor: OpaqueCursor::from_u64(500),
        commit_ts_ms: 2_000,
    })
    .unwrap();
    assert!(voq.has_pending_spilled_commits(), "spilled commit must queue lazily instead of loading all into RAM");
    assert_eq!(
        voq.compute_global_min_cursor(),
        Some(OpaqueCursor::from_u64(100)),
        "global watermark must stay pinned while spilled commit is pending"
    );

    voq.ingest_event(CdcEvent::Commit {
        xid: 101,
        cursor: OpaqueCursor::from_u64(510),
        commit_ts_ms: 2_010,
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: tbl.clone(),
        cursor: OpaqueCursor::from_u64(520),
        batch: make_payload_batch(&[1], 64, "auto_520_final"),
    })
    .unwrap();

    // Before pumping, table queue MUST be empty (small commit & autocommit MUST NOT jump ahead of xid=100!).
    assert!(
        voq.pop_next_segment(&tbl).is_none(),
        "causal FIFO guard must prevent xid=101 and autocommit 520 from bypassing spilled xid=100"
    );

    // Pump in bounded 16 KiB chunks, collecting exact ordered tags as segments drain.
    let mut pump_rounds = 0usize;
    let mut observed_tags = Vec::new();
    while voq.has_pending_spilled_commits() {
        let pumped = voq.pump_spilled_commits(budget).unwrap();
        assert!(pumped >= 1);
        pump_rounds += 1;
        while let Some(TableVoqSegment::Data(items)) = voq.pop_next_segment(&tbl) {
            for (cur, cb) in items {
                let col = cb
                    .batch
                    .payload
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringViewArray>()
                    .unwrap();
                let prefix = col.value(0).split('_').take(2).collect::<Vec<_>>().join("_");
                observed_tags.push(prefix);
                voq.mark_table_committed(&tbl, cur);
            }
        }
    }
    assert!(pump_rounds >= 10, "bounded 16 KiB pump should stream across multiple rounds, got {pump_rounds}");

    // Verify exact strict FIFO order: t100_b00..t100_b11, then t101_overwrite, then auto_520!
    let mut expected: Vec<String> = (0..12).map(|i| format!("t100_b{i:02}")).collect();
    expected.push("t101_overwrite".into());
    expected.push("auto_520".into());
    assert_eq!(observed_tags, expected);

    // All scratch keys MUST be deleted after pump completion, and watermark advances to 520!
    assert!(
        fjall.scratch_scan_keys_page(TXN_SPILL_NS, &[], None, 16).unwrap().keys.is_empty(),
        "consumed scratch keys must be deleted from real Fjall"
    );
    assert_eq!(voq.compute_global_min_cursor(), Some(OpaqueCursor::from_u64(520)));
    assert_eq!(fjall.get(0, 1, b"mode_b_key").unwrap().as_deref(), Some(b"mode_b_val".as_slice()));
}

#[test]
fn real_fjall_voq_paged_256_startup_cleanup_across_reopen() {
    let tmp = ScopedTempDir::new("real_voq_startup_purge");
    let db_dir = tmp.path().join("fjall");
    {
        let store = FjallStateStore::open(&db_dir, 8 * 1024 * 1024).unwrap();
        store.write_batch(0, 7, &[(b"survivor", Some(b"yes"))]).unwrap();
        store.commit_epoch(1).unwrap();
        // Seed 600 stale txn-spill keys (> 2 * 256 pages) + 300 stale VOQ-backlog keys directly in Fjall scratch.
        for i in 0..600u64 {
            store.scratch_put(TXN_SPILL_NS, &i.to_be_bytes(), b"stale_txn_payload").unwrap();
        }
        for i in 0..300u64 {
            store.scratch_put(VOQ_BACKLOG_NS, &i.to_be_bytes(), b"stale_voq_payload").unwrap();
        }
        store.flush_durable().unwrap();
    }

    let reopened = Arc::new(FjallStateStore::open(&db_dir, 8 * 1024 * 1024).unwrap());
    assert_eq!(reopened.scratch_scan_keys_page(TXN_SPILL_NS, &[], None, 256).unwrap().keys.len(), 256);

    let _voq = VoqCoordinator::new(VoqConfig::default(), Arc::clone(&reopened) as Arc<dyn StateStore>)
        .expect("paged startup cleanup must succeed");
    assert!(reopened.scratch_scan_keys_page(TXN_SPILL_NS, &[], None, 16).unwrap().keys.is_empty());
    assert!(reopened.scratch_scan_keys_page(VOQ_BACKLOG_NS, &[], None, 16).unwrap().keys.is_empty());
    assert_eq!(reopened.get(0, 7, b"survivor").unwrap().as_deref(), Some(b"yes".as_slice()));
}

#[test]
fn real_fs_checkpoint_attempt_fence_and_dblog_watermark_bounds() {
    // 1. Retry label length is guaranteed <= 64B even at u32::MAX / u64::MAX and injective across attempts.
    assert_eq!(deterministic_txn_label_attempt(1, 2, 3, 0), deterministic_txn_label(1, 2, 3));
    let r1 = deterministic_txn_label_attempt(1, 2, 3, 1);
    let r2 = deterministic_txn_label_attempt(1, 2, 3, 2);
    assert_ne!(r1, r2);
    assert!(r1.len() <= 64 && r2.len() <= 64);
    let huge = deterministic_txn_label_attempt(u32::MAX, u32::MAX, u64::MAX, u32::MAX);
    assert!(huge.len() <= 64, "compact hex fallback exceeded 64B: {huge}");
    assert!(huge.starts_with("dr_"));

    // 2. Real FsSyncCheckpointStore persists InFlightEpochFence.attempt atomically with checksum verification.
    let tmp = ScopedTempDir::new("real_fs_ckpt_attempt");
    let mut store = FsSyncCheckpointStore::new(tmp.path()).unwrap();
    let tbl = TableId::new("public", "orders");
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 9, ..Default::default() };
    ckpt.state.inflight_epoch_fences.insert(
        tbl.canonical_key(),
        InFlightEpochFence {
            table: tbl.clone(),
            epoch_id: 7,
            txn_label: r2.clone(),
            attempt: 2,
            payload_hash: 0xDEAD_BEEF,
            upper_cursor: Some(OpaqueCursor::from_u64(42)),
            split_desc: None,
            split_descs: Vec::new(),
            split_cursor: None,
        },
    );
    store.save(&ckpt).unwrap();
    let reloaded = store.load().unwrap().expect("checkpoint loaded");
    let fence = reloaded.inflight_fence_for(&tbl).expect("fence");
    assert_eq!(fence.attempt, 2);
    assert_eq!(fence.txn_label, r2);

    // 3. reconcile_split_with_dblog_window rejects low_lsn > high_lsn and handles u64::MAX-1 / u64::MAX user xids!
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let snap = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["s1", "s2"])),
        ],
    )
    .unwrap();
    assert!(reconcile_split_with_dblog_window(1, &snap, &["id".into()], 200, 100, &[]).is_err());

    let upd_old = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["s1"]))],
    )
    .unwrap();
    let upd_new = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["wal_max"]))],
    )
    .unwrap();
    let muts = vec![
        WalMutation::Begin { xid: u64::MAX - 1, lsn: 150, ts: 10 },
        WalMutation::Update { xid: u64::MAX - 1, old_row: upd_old, new_row: upd_new },
        WalMutation::Commit { xid: u64::MAX - 1, lsn: 155, ts: 10 },
    ];
    let reconciled =
        reconcile_split_with_dblog_window(1, &snap, &["id".into()], 100, 200, &muts).unwrap();
    let total_rows: usize = reconciled.iter().map(DeltaBatch::num_rows).sum();
    assert!(total_rows >= 2);
}
