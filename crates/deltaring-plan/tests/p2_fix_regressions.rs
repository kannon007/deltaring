//! P2-FIX regression tests for `deltaring-plan`:
//! 1. `StreamJoinCartridge` mid-batch error atomicity (local Mode-B overlay + deferred Bloom/schema/gen/ctx commit).
//! 2. `StreamJoinCartridge` prefix collision hygiene (rejected batch does NOT poison `state.meta_blobs`).
//! 3. `StreamJoinCartridge` separate-table Right-side DLQ rows preserve all `right_*` payload columns.
//! 4. `StreamJoinCartridge` `Arc::ptr_eq` VNode cache identity check across distinct `VNodeState`s sharing `__sj_gen`.
//! 5. `PkDeduplicateUpsertCartridge` zero `EntityId` / SoA slot leaks on `w == 0` and absent-key `DeleteByKey`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{Array, BinaryViewArray, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::{CoreError, DlqEntry, DlqErrorCode, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::stdlib_sync::{
    PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, StreamJoinCartridge, StreamJoinConfig,
};
use deltaring_ring::{DeterministicRingRuntime, EvalContext, OperatorCartridge};
use deltaring_state::{MemStateStore, StateStore, VNodeState};

fn left_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("cust", DataType::Utf8View, true),
    ]))
}

fn right_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("sku", DataType::Utf8View, true),
    ]))
}

fn make_left_batch(table_id: u32, order_ids: Vec<Option<i64>>, custs: Vec<Option<&str>>) -> DeltaBatch {
    let n = order_ids.len();
    let payload = RecordBatch::try_new(
        left_schema(),
        vec![
            Arc::new(Int64Array::from(order_ids)),
            Arc::new(StringViewArray::from(custs)),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, table_id, 0, 1, 100, 1, n as u32);
    DeltaBatch::try_new(env, payload, None, Some(ScalarBuffer::from(vec![1i32; n]))).unwrap()
}

fn make_right_batch(
    table_id: u32,
    order_ids: Vec<Option<i64>>,
    item_ids: Vec<Option<i64>>,
    skus: Vec<Option<&str>>,
) -> DeltaBatch {
    let n = order_ids.len();
    let payload = RecordBatch::try_new(
        right_schema(),
        vec![
            Arc::new(Int64Array::from(order_ids)),
            Arc::new(Int64Array::from(item_ids)),
            Arc::new(StringViewArray::from(skus)),
        ],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, table_id, 0, 1, 100, 1, n as u32);
    DeltaBatch::try_new(env, payload, None, Some(ScalarBuffer::from(vec![1i32; n]))).unwrap()
}

fn sep_join_config() -> StreamJoinConfig {
    StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["item_id".into(), "sku".into()],
        right_value_types: vec!["Int64".into(), "Utf8View".into()],
        output_prefix: "right_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1024,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    }
}

#[test]
fn stream_join_mid_batch_err_leaves_mode_b_bloom_and_ctx_untouched() {
    struct FailWriteOnceStore {
        inner: MemStateStore,
        fail_write: AtomicBool,
    }
    impl StateStore for FailWriteOnceStore {
        fn get(&self, v: u16, s: u16, k: &[u8]) -> Result<Option<Vec<u8>>, CoreError> { self.inner.get(v, s, k) }
        fn multi_get(&self, v: u16, s: u16, ks: &[&[u8]], out: &mut Vec<Option<Vec<u8>>>) -> Result<(), CoreError> { self.inner.multi_get(v, s, ks, out) }
        fn prefix_scan(&self, v: u16, s: u16, p: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, CoreError> { self.inner.prefix_scan(v, s, p) }
        fn write_batch(&self, v: u16, s: u16, m: &[(&[u8], Option<&[u8]>)]) -> Result<(), CoreError> {
            if self.fail_write.swap(false, Ordering::SeqCst) {
                return Err(CoreError::StateStore("injected write_batch failure".into()));
            }
            self.inner.write_batch(v, s, m)
        }
        fn commit_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.commit_epoch(e) }
        fn rollback_uncommitted(&self) -> Result<(), CoreError> { self.inner.rollback_uncommitted() }
        fn recover_to_epoch(&self, e: u64) -> Result<(), CoreError> { self.inner.recover_to_epoch(e) }
        fn committed_epoch(&self) -> Result<u64, CoreError> { self.inner.committed_epoch() }
        fn evict_cold_cache(&self) -> Result<u64, CoreError> { self.inner.evict_cold_cache() }
    }

    let store = Arc::new(FailWriteOnceStore {
        inner: MemStateStore::new(),
        fail_write: AtomicBool::new(true),
    });
    let mut state = VNodeState::new(0).with_mode_b(Arc::clone(&store) as Arc<dyn StateStore>);
    let mut op = StreamJoinCartridge::new(sep_join_config()).unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    // 2-row Left batch fails at atomic write_batch flush -> zero Mode-B rows, zero Bloom, zero ctx mutation!
    let l_batch = make_left_batch(1, vec![Some(10), Some(20)], vec![Some("Alice"), Some("Bob")]);
    assert!(op.process(&mut ctx, l_batch.clone(), &mut state).is_err());
    assert!(store.prefix_scan(0, 0, b"").unwrap().is_empty());
    assert_eq!(ctx.filtered_rows, 0);
    assert_eq!(ctx.synthesized_rows, 0);
    assert!(state.get_meta_blob("__sj_bloom_l").is_none());

    // Retrying succeeds cleanly and matches Right batch:
    let out_l = op.process(&mut ctx, l_batch, &mut state).unwrap();
    assert_eq!(out_l.num_rows(), 0);
    let r_batch = make_right_batch(2, vec![Some(10), Some(20)], vec![Some(101), Some(201)], vec![Some("SKU1"), Some("SKU2")]);
    let out_r = op.process(&mut ctx, r_batch, &mut state).unwrap();
    assert_eq!(out_r.num_rows(), 2);
}

#[test]
fn stream_join_rejected_collision_batch_does_not_poison_meta_blobs() {
    let mut state = VNodeState::new(0).with_mode_b(Arc::new(MemStateStore::new()));
    let mut op = StreamJoinCartridge::new(sep_join_config()).unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    // Colliding Left batch containing "right_sku" (collides with output_prefix "right_" + "sku"):
    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("right_sku", DataType::Utf8View, true),
    ]));
    let bad_payload = RecordBatch::try_new(
        bad_schema,
        vec![
            Arc::new(Int64Array::from(vec![Some(1)])),
            Arc::new(StringViewArray::from(vec![Some("boom")])),
        ],
    )
    .unwrap();
    let bad_batch = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1),
        bad_payload,
        None,
        Some(ScalarBuffer::from(vec![1i32])),
    )
    .unwrap();
    assert!(matches!(op.process(&mut ctx, bad_batch, &mut state), Err(CoreError::SchemaConflict { .. })));
    assert!(state.get_meta_blob("__sj_left_schema").is_none());

    // Subsequent valid Left batch MUST succeed (meta_blobs was NOT poisoned)!
    let good_l = make_left_batch(1, vec![Some(1)], vec![Some("Alice")]);
    op.process(&mut ctx, good_l, &mut state).unwrap();
    let good_r = make_right_batch(2, vec![Some(1)], vec![Some(101)], vec![Some("SKU1")]);
    let joined = op.process(&mut ctx, good_r, &mut state).unwrap();
    assert_eq!(joined.num_rows(), 1);
}

#[test]
fn stream_join_separate_table_right_dlq_rows_preserve_right_payload_columns() {
    let mut state = VNodeState::new(0).with_mode_b(Arc::new(MemStateStore::new()));
    let mut op = StreamJoinCartridge::new(sep_join_config()).unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    // Seed Left schema first so separate-table Left+Right schema is active:
    let l_batch = make_left_batch(1, vec![Some(1)], vec![Some("Alice")]);
    op.process(&mut ctx, l_batch, &mut state).unwrap();

    // Right batch with NULL join key -> routed to DLQ, MUST retain right_item_id=777 and right_sku="BROKEN_SKU"!
    let r_dlq = make_right_batch(2, vec![None], vec![Some(777)], vec![Some("BROKEN_SKU")]);
    let out = op.process(&mut ctx, r_dlq, &mut state).unwrap();
    assert_eq!(out.dlq_count(), 1);
    let (_, _, dlq_batch) = out.split_for_egress_with_weights().unwrap();
    let dlq = dlq_batch.expect("dlq batch");
    assert_eq!(dlq.num_rows(), 1);
    let r_item = dlq.column_by_name("right_item_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    let r_sku = dlq.column_by_name("right_sku").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(r_item.value(0), 777);
    assert_eq!(r_sku.value(0), "BROKEN_SKU");
}

#[test]
fn stream_join_vnode_cache_verifies_meta_blob_ptr_identity_across_distinct_states_with_equal_gen() {
    let mut state_a = VNodeState::new(0).with_mode_b(Arc::new(MemStateStore::new()));
    let mut state_b = VNodeState::new(0).with_mode_b(Arc::new(MemStateStore::new()));
    let mut op = StreamJoinCartridge::new(sep_join_config()).unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };

    // State A receives Left key 100 -> __sj_gen == 2, l_bloom contains 100.
    op.process(&mut ctx, make_left_batch(1, vec![Some(100)], vec![Some("A")]), &mut state_a).unwrap();
    // State B receives Left key 200 -> ALSO __sj_gen == 2, l_bloom contains 200 (NOT 100).
    op.process(&mut ctx, make_left_batch(1, vec![Some(200)], vec![Some("B")]), &mut state_b).unwrap();
    assert_eq!(state_a.get_scalar_i64("__sj_gen"), state_b.get_scalar_i64("__sj_gen"));

    // Now probe State A with Right key 100! Cache currently holds State B's entry with the same
    // (vnode=0, slot=0) and same __sj_gen. Arc::ptr_eq MUST detect mismatch and reload State A's Bloom!
    let matched_a = op
        .process(&mut ctx, make_right_batch(2, vec![Some(100)], vec![Some(1)], vec![Some("S1")]), &mut state_a)
        .unwrap();
    assert_eq!(matched_a.num_rows(), 1, "State A must NOT miss join due to State B Bloom false-hit");
}

#[test]
fn pk_dedup_allocates_zero_entities_on_zero_weight_and_absent_delete_by_key() {
    let mut state = VNodeState::new(0);
    let mut op = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
        key_columns: vec!["id".into()],
        value_columns: vec!["v".into()],
        weight_column: None,
        order_by_column: None,
        order_desc: true,
        state_ttl: None,
    })
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let payload = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        ],
    )
    .unwrap();
    let batch = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 4),
        payload,
        None,
        Some(ScalarBuffer::from(vec![0i32, -1, 0, -1])),
    )
    .unwrap();
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let out = op.process(&mut ctx, batch, &mut state).unwrap();
    assert_eq!(out.num_rows(), 0);
    assert_eq!(ctx.filtered_rows, 4);
    assert_eq!(state.index.active_entities(), 0);
    assert_eq!(state.index.high_water_mark(), 0, "must allocate ZERO EntityIds on w==0 / absent w<0");
}

#[test]
fn stream_join_two_table_conflicting_payload_types_right_dlq_symmetric_null_left() {
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("payload", DataType::Int64, true),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, true),
        Field::new("item_id", DataType::Int64, true),
        Field::new("payload", DataType::BinaryView, true),
    ]));
    let cfg = StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["item_id".into(), "payload".into()],
        right_value_types: vec!["Int64".into(), "BinaryView".into()],
        output_prefix: "right_".into(),
        right_table_id: Some(2),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 1024,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    };

    // Sub-case A: Right-side DLQ arrives BEFORE any Left batch -> key-only nullable left schema,
    // no duplicate unprefixed BinaryView payload, right_payload preserved, zero CastError:
    let mut state_a = VNodeState::new(0).with_mode_b(Arc::new(MemStateStore::new()));
    let mut op_a = StreamJoinCartridge::new(cfg.clone()).unwrap();
    let mut ctx_a = EvalContext { epoch_id: 1, watermark_ts: 100, filtered_rows: 0, synthesized_rows: 0 };
    let r_before_left = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 2, 0, 1, 100, 1, 1),
        RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(Int64Array::from(vec![Some(501)])),
                Arc::new(BinaryViewArray::from(vec![Some(b"\xDE\xAD\xBE\xEF".as_slice())])),
            ],
        )
        .unwrap(),
        None,
        Some(ScalarBuffer::from(vec![1i32])),
    )
    .unwrap();
    let out_a = op_a.process(&mut ctx_a, r_before_left, &mut state_a).unwrap();
    assert_eq!(out_a.dlq_count(), 1);
    let schema_a = out_a.payload.schema();
    let col_names_a: Vec<&str> = schema_a.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(col_names_a, vec!["order_id", "right_item_id", "right_payload"]);
    let (_, _, dlq_a) = out_a.split_for_egress_with_weights().unwrap();
    let dlq_a = dlq_a.expect("dlq batch A");
    assert!(dlq_a.column_by_name("order_id").unwrap().is_null(0));
    assert_eq!(
        dlq_a.column_by_name("right_item_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        501
    );
    assert_eq!(
        dlq_a.column_by_name("right_payload").unwrap().as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0),
        b"\xDE\xAD\xBE\xEF"
    );

    // Sub-case B: Left seeded first (payload: Int64), then mixed Right batch (match + NULL key DLQ + pre-marked DLQ)
    // inside DeterministicRingRuntime -> NULL left cols, preserved right_payload (BinaryView), balanced Iron Ledger:
    let mut rt = DeterministicRingRuntime::new(
        None,
        vec![Box::new(StreamJoinCartridge::new(cfg).unwrap())],
        None,
    )
    .with_mode_b(Arc::new(MemStateStore::new()));

    let l_frame = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1),
        RecordBatch::try_new(
            Arc::clone(&left_schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(10)])),
                Arc::new(Int64Array::from(vec![Some(4200)])),
            ],
        )
        .unwrap(),
        None,
        Some(ScalarBuffer::from(vec![1i32])),
    )
    .unwrap();
    rt.step_frame(l_frame).unwrap();

    let mut r_mixed = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 2, 0, 1, 100, 1, 3),
        RecordBatch::try_new(
            Arc::clone(&right_schema),
            vec![
                Arc::new(Int64Array::from(vec![Some(10), None, Some(10)])),
                Arc::new(Int64Array::from(vec![Some(101), Some(102), Some(103)])),
                Arc::new(BinaryViewArray::from(vec![
                    Some(b"ok-bin".as_slice()),
                    Some(b"null-key-bin".as_slice()),
                    Some(b"pre-dlq-bin".as_slice()),
                ])),
            ],
        )
        .unwrap(),
        Some(BooleanBuffer::from(vec![false, false, true])),
        Some(ScalarBuffer::from(vec![1i32, 1, 1])),
    )
    .unwrap();
    r_mixed.dlq_entries.push(DlqEntry { row_offset: 2, code: DlqErrorCode::MalformedPayload });
    rt.step_frame(r_mixed).unwrap();

    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 100, 1),
        Arc::clone(&left_schema),
    );
    rt.step_frame(barrier).unwrap();
    rt.sealed_ledgers()[0].verify().unwrap();
    assert_eq!(rt.sealed_ledgers()[0].source_rows, 4);
    assert_eq!(rt.sealed_ledgers()[0].sink_committed_rows, 1);
    assert_eq!(rt.sealed_ledgers()[0].aux_dlq_rows, 2);

    let committed = &rt.committed_batches()[0];
    assert_eq!(committed.num_rows(), 1);
    assert_eq!(committed.column_by_name("payload").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 4200);
    assert_eq!(committed.column_by_name("right_payload").unwrap().as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), b"ok-bin");

    let dlq = &rt.aux_dlq_batches()[0];
    assert_eq!(dlq.num_rows(), 2);
    assert!(dlq.column_by_name("order_id").unwrap().is_null(0));
    assert!(dlq.column_by_name("order_id").unwrap().is_null(1));
    assert!(dlq.column_by_name("payload").unwrap().is_null(0));
    assert!(dlq.column_by_name("payload").unwrap().is_null(1));
    assert_eq!(dlq.column_by_name("payload").unwrap().data_type(), &DataType::Int64);
    let r_ids = dlq.column_by_name("right_item_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
    let r_bins = dlq.column_by_name("right_payload").unwrap().as_any().downcast_ref::<BinaryViewArray>().unwrap();
    assert_eq!((r_ids.value(0), r_ids.value(1)), (102, 103));
    assert_eq!(r_bins.value(0), b"null-key-bin");
    assert_eq!(r_bins.value(1), b"pre-dlq-bin");
}
