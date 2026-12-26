//! Comprehensive Deterministic & Adversarial Regression Suite for `deltaring-connector`:
//! 1. `VoqCoordinator`: slow async DDL (`voq_backlog` preserving `row_kinds` & `changed_cols_mask`,
//!    draining pre-DDL v1 batches first), giant txn spill (`cdc_txn_spill`), multi-batch intra-txn
//!    `sub_seq`, `255 -> 256` big-endian cursor monotonicity, `Truncate` purge, and quarantine
//!    purging `StateStore` keys with zero disk leak.
//! 2. `lowering`: out-of-order Z-set update `[+1 new, -1 old]`, `w == 0` phantom-write suppression,
//!    `|w| > 1` multiplicity expansion, intra-epoch duplicate PK deduplication on `WriteMode::Upsert`,
//!    and keyless multiset with exact `sum(|w|)` `LoweringLedger` balance.
//! 3. `VNodeFingerprintTracker`: `StatelessFullImage` + crash-atomic `KeyTracked` (`abort_epoch` /
//!    `commit_epoch` replay idempotency), keyless `KeyTracked` rejection (zero panic), full-row
//!    `observe_keyed_delete` projection, and NULL composite-PK parity with `lowering`.
//! 4. `schema_planner`: PK drop/widen/rename protection, `rename_map` many-to-one / chain /
//!    `KeepNullable` collision rejection, topological `DropColumn -> RenameColumn` ordering under
//!    `Apply`, `normalize_table_spec`, and MongoDB `max_expanded_columns` `_overflow_json` cap.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    cap_dynamic_document_columns, diff_table_schema_with_renames, lower_epoch_batches,
    lower_epoch_batches_with_kinds, normalize_schema_identifiers, normalize_table_spec,
    preflight_validate_pipeline, with_logical_type, CasePolicy, CdcEvent, ChangelogBatch,
    ColumnEvolution, CommitGuarantee, DropColumnPolicy, FingerprintMode, LogicalType, LoweringPath,
    OpaqueCursor, RowKind, SidecarFrameReader, SinkCapabilities, SourceCapabilities, SplitCursor,
    SplitDesc, SplitEnumerator, TableControlEvent, TableId, TableSchemaPlan, TableSpec,
    TableVoqState, VNodeFingerprintTracker, VoqConfig, VoqCoordinator, WriteMode,
    ORDERED_OP_COLUMN, OVERFLOW_JSON_COLUMN, SIDECAR_MAGIC,
};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn sample_sink_caps(ordered_op: bool, partial_upd: bool) -> SinkCapabilities {
    SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: ordered_op,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: partial_upd,
        supports_partition_overwrite: true,
        supports_online_ddl: true,
        case_sensitive_identifiers: false,
    }
}

fn make_qbatch(ids: &[i64], vals: &[&str], weights: Option<Vec<i32>>) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, ids.len() as u32);
    DeltaBatch::try_new(env, rb, None, weights.map(ScalarBuffer::from)).unwrap()
}

#[test]
fn voq_preserves_masks_across_spill_handles_256_cursor_boundary_multi_batch_txn_truncate_and_quarantine_purge() {
    let tmp = ScopedTempDir::new("voq_fjall_adv");
    let store = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 4 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(
        VoqConfig { max_txn_mem_bytes: 32, max_consecutive_table_errors: 2 },
        Arc::clone(&store) as Arc<dyn StateStore>,
    )
    .unwrap();

    let t_fast = TableId::new("public", "orders_fast");
    let t_ddl = TableId::new("public", "users_slow_ddl");
    let t_bad = TableId::new("public", "broken_sink");

    // Cross 255 -> 256 byte boundary! Little-endian would compare 256 < 255 and drop data!
    assert_eq!(
        OpaqueCursor::from_u64(255).compare_monotonic(&OpaqueCursor::from_u64(256)),
        Some(std::cmp::Ordering::Less)
    );
    voq.register_table(t_fast.clone(), Some(OpaqueCursor::from_u64(255)));
    voq.register_table(t_ddl.clone(), Some(OpaqueCursor::from_u64(255)));
    voq.register_table(t_bad.clone(), Some(OpaqueCursor::from_u64(100)));

    // Pre-DDL v1 batch queued in memory BEFORE `begin_async_ddl`: must be returned & drained cleanly!
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_ddl.clone(),
        cursor: OpaqueCursor::from_u64(256),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[1], &["pre_ddl_v1"], None)),
    })
    .unwrap();
    let pre_v1 = voq.begin_async_ddl(&t_ddl).unwrap();
    assert_eq!(pre_v1.len(), 1);
    assert_eq!(voq.table_state(&t_ddl), Some(&TableVoqState::DdlBacklogSpilling));

    // Replayed cursor 255 MUST drop; cursor 256 MUST pass!
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(255),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[999], &["dup"], None)),
    })
    .unwrap();
    assert!(voq.drain_ready_batches(&t_fast).is_empty());

    // Multi-batch spilled transaction (max_txn_mem_bytes=32 forces `cdc_txn_spill`) with non-empty
    // `row_kinds` AND `changed_cols_mask`!
    voq.ingest_event(CdcEvent::Begin {
        xid: 88,
        cursor: OpaqueCursor::from_u64(259),
        commit_ts_ms: 2_000,
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(88),
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(259),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[1], &["b1"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(88),
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(259),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[2], &["b2"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(88),
        table: t_ddl.clone(),
        cursor: OpaqueCursor::from_u64(259),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[10], &["partial_patch"], None))
            .with_row_kinds(ScalarBuffer::from(vec![RowKind::UpdateAfter as u8]))
            .with_changed_cols(vec![true, false]),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Commit {
        xid: 88,
        cursor: OpaqueCursor::from_u64(260),
        commit_ts_ms: 2_000,
    })
    .unwrap();
    assert!(voq.has_pending_spilled_commits());
    while voq.has_pending_spilled_commits() {
        voq.pump_spilled_commits(1024 * 1024).unwrap();
    }

    // Both batches of `t_fast` in the same txn carry distinct `sub_seq` (1 and 2) so committing batch 1
    // does NOT falsely drop batch 2!
    let fast_batches = voq.drain_ready_batches(&t_fast);
    assert_eq!(fast_batches.len(), 2);
    assert_ne!(fast_batches[0].0, fast_batches[1].0);
    voq.mark_table_committed(&t_fast, fast_batches[1].0.clone());

    // Finish DDL on `t_ddl`: spilled `row_kinds` and `changed_cols_mask` MUST survive Fjall roundtrip!
    assert_eq!(voq.finish_async_ddl(&t_ddl).unwrap(), 1);
    let ddl_batches = voq.drain_ready_batches(&t_ddl);
    assert_eq!(ddl_batches.len(), 1);
    assert_eq!(ddl_batches[0].1.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::UpdateAfter as u8]);
    assert_eq!(ddl_batches[0].1.changed_cols_mask.as_deref(), Some(&[true, false][..]));
    voq.mark_table_committed(&t_ddl, ddl_batches[0].0.clone());

    // Put `t_bad` into `DdlBacklogSpilling`, spill a batch into Fjall, then trip quarantine:
    // MUST purge Fjall `VOQ_BACKLOG` key (`0xFF02`) and advance `global_min_cursor`!
    voq.begin_async_ddl(&t_bad).unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_bad.clone(),
        cursor: OpaqueCursor::from_u64(150),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[5], &["bad_spill"], None)),
    })
    .unwrap();
    let bad_voq_key = {
        let mut k = [0u8; 12];
        k[..4].copy_from_slice(&3u32.to_be_bytes());
        k[4..].copy_from_slice(&0u64.to_be_bytes());
        k
    };
    assert!(store.scratch_get(0xFF02, &bad_voq_key).unwrap().is_some());
    assert!(store.get(0, 0xFF02, &bad_voq_key).unwrap().is_none(), "VOQ scratch must bypass Mode-B overlay");
    assert!(!voq.record_table_error(&t_bad, "err 1").unwrap());
    assert!(voq.record_table_error(&t_bad, "err 2 -> quarantine").unwrap());
    assert!(store.scratch_get(0xFF02, &bad_voq_key).unwrap().is_none(), "quarantine must purge spilled Fjall scratch keys");
    assert_eq!(voq.compute_global_min_cursor().unwrap().to_u64(), Some(260));

    // Mid-stream `Truncate` purges pending batches and enqueues `TableControlEvent::Truncated`!
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(270),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[9], &["stale"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Truncate {
        xid: None,
        tables: vec![t_fast.clone()],
        cursor: OpaqueCursor::from_u64(271),
    })
    .unwrap();
    assert!(voq.drain_ready_batches(&t_fast).is_empty());
    assert_eq!(
        voq.drain_control_events(&t_fast),
        vec![TableControlEvent::Truncated { cursor: OpaqueCursor::from_u64(271) }]
    );

    // Adversarial `P1-NEW-1` regression: `Truncate` inside a SPILLED transaction (`max_txn_mem_bytes=32`)!
    // 1. Seed a committed batch on `t_fast`, then run a spilled txn `xid=91` (`Data -> Truncate -> Data`)
    //    and ABORT it: existing committed VOQ batch MUST NOT be wiped prematurely!
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(280),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[77], &["must_survive_abort"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Begin {
        xid: 91,
        cursor: OpaqueCursor::from_u64(281),
        commit_ts_ms: 3_000,
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Truncate {
        xid: Some(91),
        tables: vec![t_fast.clone()],
        cursor: OpaqueCursor::from_u64(281),
    })
    .unwrap();
    // Force `xid=91` to spill from `InMemory` (carrying `Truncate`) to Fjall, then append another `Truncate` while `Spilled`!
    voq.ingest_event(CdcEvent::Data {
        xid: Some(91),
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(281),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[78], &["aborted_spill"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Truncate {
        xid: Some(91),
        tables: vec![t_fast.clone()],
        cursor: OpaqueCursor::from_u64(281),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Abort { xid: 91 }).unwrap();
    assert!(voq.drain_control_events(&t_fast).is_empty(), "aborted spilled Truncate must never fire");
    assert_eq!(voq.drain_ready_batches(&t_fast).len(), 1, "committed VOQ batch must survive aborted spilled Truncate");

    // 2. Spilled txn `xid=92` (`Truncate -> Data -> Data`) that COMMITS: MUST replay `Truncate` first
    //    (wiping pre-commit queue) and keep post-truncate `Data` batches in sequence order!
    voq.ingest_event(CdcEvent::Data {
        xid: None,
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(290),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[80], &["wiped_on_commit"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Begin {
        xid: 92,
        cursor: OpaqueCursor::from_u64(291),
        commit_ts_ms: 4_000,
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Truncate {
        xid: Some(92),
        tables: vec![t_fast.clone()],
        cursor: OpaqueCursor::from_u64(291),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(92),
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(291),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[81], &["after_trunc_1"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Data {
        xid: Some(92),
        table: t_fast.clone(),
        cursor: OpaqueCursor::from_u64(291),
        batch: ChangelogBatch::from_deltaring(make_qbatch(&[82], &["after_trunc_2"], None)),
    })
    .unwrap();
    voq.ingest_event(CdcEvent::Commit {
        xid: 92,
        cursor: OpaqueCursor::from_u64(295),
        commit_ts_ms: 4_000,
    })
    .unwrap();
    assert!(voq.has_pending_spilled_commits());
    while voq.has_pending_spilled_commits() {
        voq.pump_spilled_commits(1024 * 1024).unwrap();
    }
    assert_eq!(
        voq.drain_control_events(&t_fast),
        vec![TableControlEvent::Truncated { cursor: OpaqueCursor::from_u64(295).with_sub_seq(1) }]
    );
    let post_trunc = voq.drain_ready_batches(&t_fast);
    assert_eq!(post_trunc.len(), 2, "only the 2 post-truncate batches in spilled txn 92 should remain");
}

#[test]
fn lowering_handles_out_of_order_zset_updates_zero_weights_multi_weights_and_duplicate_pk_upserts() {
    // 1. Out-of-order Z-set update: `[+1 "new", -1 "old"]` on id=1 MUST emit `Upsert("new")` (NOT cancel!)
    let ooo = make_qbatch(&[1, 1], &["new_val", "old_val"], Some(vec![1, -1]));
    let ooo_out = lower_epoch_batches(
        &[ooo],
        &["id".into()],
        &WriteMode::Upsert,
        sample_sink_caps(false, false),
    )
    .unwrap();
    assert!(ooo_out.ledger.is_balanced());
    assert_eq!(ooo_out.ledger.physical_upsert_rows, 1);
    let ups = ooo_out.upsert_batch.unwrap();
    assert_eq!(ups.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "new_val");

    // 2. Duplicate PKs in `WriteMode::Upsert` WITHOUT `-1` (`[+1 "v1", +1 "v2"]` on id=1) MUST deduplicate
    //    to 1 unique PK row ("v2") so RDBMS `ON CONFLICT DO UPDATE` / `MERGE` never fails!
    let dup_pk = make_qbatch(&[1, 1, 2], &["v1", "v2", "only"], None);
    let dup_out = lower_epoch_batches(
        &[dup_pk],
        &["id".into()],
        &WriteMode::Upsert,
        sample_sink_caps(false, false),
    )
    .unwrap();
    assert_eq!(dup_out.path, Some(LoweringPath::VNodeCompaction));
    assert!(dup_out.ledger.is_balanced());
    assert_eq!(dup_out.ledger.physical_upsert_rows, 2);
    let dup_ups = dup_out.upsert_batch.unwrap();
    assert_eq!(dup_ups.num_rows(), 2);
    assert_eq!(dup_ups.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "v2");

    // 3. `w == 0` suppression & `|w| > 1` expansion in `OrderedOpStream` and `compact_keyless_multiset`!
    let multi = make_qbatch(&[1, 2, 3], &["ghost_zero", "triple", "neg_two"], Some(vec![0, 3, -2]));
    let multi_kinds = [RowKind::Insert as u8, RowKind::Insert as u8, RowKind::Delete as u8];
    let sr_out = lower_epoch_batches_with_kinds(
        &[(&multi, Some(&multi_kinds))],
        &["id".into()],
        &WriteMode::Upsert,
        sample_sink_caps(true, false),
    )
    .unwrap();
    assert!(sr_out.ledger.is_balanced());
    assert_eq!(sr_out.ledger.zero_weight_dropped_rows, 1);
    assert_eq!(sr_out.ledger.ordered_stream_rows, 5); // 3 + 2, zero ghost excluded!
    let ops = sr_out.ordered_op_batches[0]
        .column_by_name(ORDERED_OP_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap();
    assert_eq!(ops.values().as_ref(), &[0, 0, 0, 1, 1]);

    let kl_out = lower_epoch_batches(&[multi], &[], &WriteMode::Upsert, sample_sink_caps(false, false)).unwrap();
    assert!(kl_out.ledger.is_balanced());
    assert_eq!(kl_out.ledger.zero_weight_dropped_rows, 1);
    assert_eq!(kl_out.ledger.physical_append_rows, 3);
    assert_eq!(kl_out.ledger.physical_delete_rows, 2);
}

#[test]
fn vnode_fingerprint_crash_atomic_key_tracked_replay_keyless_guard_and_null_pk_parity() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("val", DataType::Utf8View, true),
    ]));
    let pks = vec!["id".to_string()];

    // Keyless `KeyTracked` MUST return `Err` cleanly (never 0-col RowConverter panic!)
    let empty_store = Arc::new(MemStateStore::new());
    assert!(VNodeFingerprintTracker::new(
        &schema,
        &[],
        16,
        FingerprintMode::KeyTracked { store: empty_store, operator_id: 1 },
    )
    .is_err());

    let mut ref_fp = VNodeFingerprintTracker::new(&schema, &pks, 16, FingerprintMode::StatelessFullImage).unwrap();
    ref_fp.observe_zset_batch(&make_qbatch(&[1, 2, 3], &["a", "b", "c"], Some(vec![1, 1, 1]))).unwrap();
    ref_fp.observe_zset_batch(&make_qbatch(&[2, 2, 3], &["b", "b2", "c"], Some(vec![-1, 1, -1]))).unwrap();

    // `KeyTracked` commits Epoch 1, then crashes MID-Epoch 2 before manifest (`abort_epoch`), then replays Epoch 2!
    let store = Arc::new(MemStateStore::new());
    let mut kt_fp = VNodeFingerprintTracker::new(
        &schema,
        &pks,
        16,
        FingerprintMode::KeyTracked { store, operator_id: 9 },
    )
    .unwrap();
    kt_fp.observe_keyed_upsert(&make_qbatch(&[1, 2, 3], &["a", "b", "c"], None).payload).unwrap();
    let ep1_saved = kt_fp.commit_epoch().unwrap().to_vec();

    // Simulate Epoch 2 work followed by crash BEFORE manifest.json is durable!
    kt_fp.observe_keyed_upsert(&make_qbatch(&[2], &["b2"], None).payload).unwrap();
    // Full-row (non-projected) delete batch passed to `observe_keyed_delete`!
    kt_fp.observe_keyed_delete(&make_qbatch(&[3], &["ignored_payload"], None).payload).unwrap();
    kt_fp.abort_epoch();
    kt_fp.restore_buckets(&ep1_saved).unwrap();

    // Replay Epoch 2 after recovery: MUST match `StatelessFullImage` bit-for-bit!
    kt_fp.observe_keyed_upsert(&make_qbatch(&[2], &["b2"], None).payload).unwrap();
    kt_fp.observe_keyed_delete(&make_qbatch(&[3], &["ignored_payload"], None).payload).unwrap();
    kt_fp.commit_epoch().unwrap();
    assert_eq!(kt_fp.buckets(), ref_fp.buckets());

    // NULL PK rows skipped identically by both `observe_zset_batch` and `lowering`!
    let null_pk_rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![None, Some(10)])),
            Arc::new(StringViewArray::from(vec![Some("bad_null_pk"), Some("clean")])),
        ],
    )
    .unwrap();
    let null_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 2, 2_000, 1, 2),
        null_pk_rb,
        None,
        None,
    )
    .unwrap();
    let mut fp_a = VNodeFingerprintTracker::new(&schema, &pks, 8, FingerprintMode::StatelessFullImage).unwrap();
    let mut fp_b = VNodeFingerprintTracker::new(&schema, &pks, 8, FingerprintMode::StatelessFullImage).unwrap();
    fp_a.observe_zset_batch(&null_qb).unwrap();
    let low = lower_epoch_batches(&[null_qb], &pks, &WriteMode::Upsert, sample_sink_caps(false, false)).unwrap();
    let clean_ups = low.upsert_batch.unwrap();
    assert_eq!(clean_ups.num_rows(), 1);
    fp_b.observe_zset_batch(
        &DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 2_000, 1, 1), clean_ups, None, None).unwrap(),
    )
    .unwrap();
    assert_eq!(fp_a.buckets(), fp_b.buckets());
}

#[test]
fn schema_planner_pk_immutability_rename_collisions_topological_drop_before_rename_and_sidecar_fuzz() {
    let colliding = Schema::new(vec![
        Field::new("ID", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]);
    assert!(normalize_schema_identifiers(&colliding, CasePolicy::Lowercase, false).is_err());

    let raw_spec = TableSpec {
        id: TableId::with_catalog("prod.db", "biz.s", "ord.t"),
        schema: Arc::new(Schema::new(vec![
            Field::new("ORDER_ID", DataType::Int64, false),
            Field::new("DT", DataType::Date32, true),
        ])),
        pk_columns: vec!["ORDER_ID".into()],
        partition_columns: vec!["DT".into()],
        properties: BTreeMap::new(),
    };
    let norm_spec = normalize_table_spec(&raw_spec, CasePolicy::Lowercase, false).unwrap();
    assert_eq!(norm_spec.pk_columns, vec!["order_id"]);
    assert_eq!(norm_spec.partition_columns, vec!["dt"]);
    // `canonical_key` is collision-free even with embedded dots!
    assert_ne!(
        TableId::new("a.b", "c").canonical_key(),
        TableId::new("a", "b.c").canonical_key()
    );

    let s1 = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        with_logical_type(Field::new("name", DataType::Utf8View, true), LogicalType::Varchar(50)),
        Field::new("a", DataType::Utf8View, true),
        Field::new("b", DataType::Utf8View, true),
    ]);

    // 1. Dropping PK column `id` or mutating PK type `Int64 -> Decimal128` MUST fail!
    let dropped_pk = Schema::new(vec![Field::new("name", DataType::Utf8View, true)]);
    assert!(diff_table_schema_with_renames(
        Some(&s1),
        &dropped_pk,
        &["id".into()],
        DropColumnPolicy::Apply,
        &BTreeMap::new(),
    )
    .is_err());
    let mutated_pk = Schema::new(vec![
        Field::new("id", DataType::Decimal128(20, 0), false),
        Field::new("name", DataType::Utf8View, true),
    ]);
    assert!(diff_table_schema_with_renames(
        Some(&s1),
        &mutated_pk,
        &["id".into()],
        DropColumnPolicy::Apply,
        &BTreeMap::new(),
    )
    .is_err());

    // 2. Many-to-one rename `{"a": "x", "b": "x"}` MUST fail!
    let s_many = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("x", DataType::Utf8View, true),
    ]);
    let many_map = BTreeMap::from([("a".into(), "x".into()), ("b".into(), "x".into())]);
    assert!(diff_table_schema_with_renames(
        Some(&s1),
        &s_many,
        &["id".into()],
        DropColumnPolicy::Apply,
        &many_map,
    )
    .is_err());

    // 3. Renaming `a -> b` while dropping old `b`:
    //    - Under `KeepNullable`: MUST fail (retained `b` collides with renamed `b`)!
    //    - Under `Apply`: MUST emit `DropColumn("b")` BEFORE `RenameColumn("a" -> "b")`!
    let s_onto_b = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        with_logical_type(Field::new("name", DataType::Utf8View, true), LogicalType::Varchar(200)),
        Field::new("b", DataType::Utf8View, true),
    ]);
    let a_to_b = BTreeMap::from([("a".into(), "b".into())]);
    assert!(diff_table_schema_with_renames(
        Some(&s1),
        &s_onto_b,
        &["id".into()],
        DropColumnPolicy::KeepNullable,
        &a_to_b,
    )
    .is_err());
    let plan = diff_table_schema_with_renames(
        Some(&s1),
        &s_onto_b,
        &["id".into()],
        DropColumnPolicy::Apply,
        &a_to_b,
    )
    .unwrap();
    assert_eq!(
        plan,
        TableSchemaPlan::Evolve(vec![
            ColumnEvolution::DropColumn { name: "b".into() },
            ColumnEvolution::RenameColumn { from: "a".into(), to: "b".into() },
            ColumnEvolution::WidenLength { name: "name".into(), from: 50, to: 200 },
        ])
    );

    // Preflight + MongoDB column cap + SidecarFrameReader fuzzing
    let spec = TableSpec::new(TableId::new("public", "docs"), Arc::new(s_onto_b), vec!["id".into()]);
    let bad_src = SourceCapabilities { emits_unchanged_large_cols: false, ..Default::default() };
    assert!(preflight_validate_pipeline(
        bad_src,
        sample_sink_caps(false, false),
        &spec,
        &WriteMode::Upsert,
        true,
        true,
    )
    .is_err());

    let discovered: Vec<Field> = (0..10)
        .map(|i| Field::new(format!("dyn_user_{i}"), DataType::Int64, true))
        .collect();
    let (capped_schema, overflowed) = cap_dynamic_document_columns(&[], &discovered, 3);
    assert_eq!(overflowed.len(), 7);
    assert!(capped_schema.field_with_name(OVERFLOW_JSON_COLUMN).is_ok());

    let mut qipc_seed = vec![0u8; 94];
    qipc_seed[0..4].copy_from_slice(&SIDECAR_MAGIC);
    qipc_seed[70..74].copy_from_slice(&0x7FFF_FFFFu32.to_le_bytes());
    let mut reader = SidecarFrameReader::with_max_frame_bytes(Cursor::new(qipc_seed), 64 * 1024);
    assert!(reader.read_frame().is_err());

    struct SkewedEnum(Vec<i64>);
    impl SplitEnumerator for SkewedEnum {
        fn next_split(
            &mut self,
            _spec: &TableSpec,
            cursor: Option<&SplitCursor>,
            target_rows: usize,
        ) -> Result<Option<(SplitDesc, SplitCursor)>, deltaring_connector::ConnectorError> {
            let start_idx = cursor
                .map(|c| usize::from_le_bytes(c.0.as_slice().try_into().unwrap()))
                .unwrap_or(0);
            if start_idx >= self.0.len() {
                return Ok(None);
            }
            let end_idx = (start_idx + target_rows).min(self.0.len());
            let next_cur = SplitCursor(end_idx.to_le_bytes().to_vec());
            let desc = SplitDesc { split_id: start_idx as u64, payload: self.0[end_idx - 1].to_le_bytes().to_vec() };
            Ok(Some((desc, next_cur)))
        }
    }
    let mut en = SkewedEnum(vec![1, 2, 9_000_000_001, 9_000_000_002, 9_000_000_003]);
    let mut cur = None;
    let mut splits = 0;
    while let Some((_desc, next)) = en.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(next);
        splits += 1;
    }
    assert_eq!(splits, 3);
}
