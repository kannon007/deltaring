//! Round-1 Architectural Fix Regression Suite (`U1-kernel-invariants` — `deltaring-ring`):
//! - `K-P0-1`: `validate_operator_fingerprints` rejects shifted `slot_id` when inserting/removing
//!   stateless operators upstream of a stateful operator (fail-closed, zero manifest mutation).
//! - `K-P1-5`: `DeterministicRingRuntime::try_new` enforces `MAX_PIPELINE_SLOTS` (`64`), allowing
//!   64 operators cleanly and failing closed on 65 operators without panicking.
//! - `K-P1-6`: `CausalVwapCartridge` pre-mutation quotient finiteness guard on BOTH `eval_vwap_unique`
//!   and `eval_vwap_cow` (holding a frozen CoW snapshot) isolates quotient `Inf` to DLQ without
//!   corrupting state while preserving valid full Z-set retractions (`next_v == 0.0`) with zero DLQ.

#![forbid(unsafe_code)]

use std::fs;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::{
    CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind,
};
use deltaring_ring::{
    CausalVwapCartridge, CheckpointCoordinator, DeterministicRingRuntime, EvalContext,
    MinVolumeFilterCartridge, OperatorCartridge, OperatorStateSchema,
};
use deltaring_state::{ScopedTempDir, VNodeState, MAX_PIPELINE_SLOTS};

struct DummyStatefulOp;

impl OperatorCartridge for DummyStatefulOp {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "dummy_stateful",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(OperatorStateSchema {
            slot_id: 0,
            operator_kind: "dummy_stateful".into(),
            key_columns: vec!["id".into()],
            state_columns: vec!["acc:I64".into()],
            config_compat_hash: 0x1234_5678,
        })
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let eid = state.index.resolve_bytes(b"k0");
        let cur = state.ensure_i64_col("acc").get(eid);
        state.ensure_i64_col("acc").write(eid, cur + batch.num_rows() as i64);
        Ok(batch)
    }
}

struct DummyStatelessFilter;

impl OperatorCartridge for DummyStatelessFilter {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "dummy_stateless_filter",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        Ok(batch)
    }
}

#[test]
fn k_p0_1_checkpoint_preflight_rejects_shifted_stateful_slot_id_both_directions() {
    let dir = ScopedTempDir::new("k_p0_1_slot_shift");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
        ],
    )
    .unwrap();

    // Checkpoint [StatefulOp(slot 0)] at epoch 1:
    let mut rt_v1 = DeterministicRingRuntime::try_new(
        None,
        vec![Box::new(DummyStatefulOp)],
        None,
    )
    .unwrap();
    rt_v1
        .step_frame(
            DeltaBatch::try_new(FrameEnvelope::new_data(11, 1, 0, 1, 100, 1, 2), rb.clone(), None, None)
                .unwrap(),
        )
        .unwrap();
    rt_v1
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 11, 1, 0, 1, 100, 1),
            Arc::clone(&schema),
        ))
        .unwrap();

    let mut coord = CheckpointCoordinator::new(dir.path(), 11);
    coord.commit_epoch(&mut rt_v1, 1, vec![]).expect("commit e1");
    let manifest_before = fs::read(dir.join("manifest.json")).expect("manifest");

    // Restart with [Filter(slot 0), StatefulOp(slot 1)] -> MUST fail closed with SchemaConflict!
    let mut rt_shifted = DeterministicRingRuntime::try_new(
        None,
        vec![
            Box::new(MinVolumeFilterCartridge { min_volume: 1.0 }),
            Box::new(DummyStatefulOp),
        ],
        None,
    )
    .unwrap();
    let mut coord2 = CheckpointCoordinator::new(dir.path(), 11);
    let preflight_err = coord2
        .preflight_upgrade_compat(&rt_shifted)
        .expect_err("inserting stateless operator upstream of stateful operator must fail preflight");
    assert!(matches!(preflight_err, CoreError::SchemaConflict { .. }));

    let recover_err = coord2
        .recover_and_catch_up(&mut rt_shifted, |_, _| Ok(vec![]))
        .expect_err("recover_and_catch_up must fail closed on shifted slot_id");
    assert!(matches!(recover_err, CoreError::SchemaConflict { .. }));
    assert_eq!(
        manifest_before,
        fs::read(dir.join("manifest.json")).expect("manifest after")
    );

    // Reverse direction: checkpoint [Filter(slot 0), StatefulOp(slot 1)], restart with [StatefulOp(slot 0)].
    let dir2 = ScopedTempDir::new("k_p0_1_slot_shift_rev");
    let mut rt_two = DeterministicRingRuntime::try_new(
        None,
        vec![
            Box::new(DummyStatelessFilter),
            Box::new(DummyStatefulOp),
        ],
        None,
    )
    .unwrap();
    rt_two
        .step_frame(
            DeltaBatch::try_new(FrameEnvelope::new_data(12, 1, 0, 1, 100, 1, 2), rb, None, None)
                .unwrap(),
        )
        .unwrap();
    rt_two
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 12, 1, 0, 1, 100, 1),
            Arc::clone(&schema),
        ))
        .unwrap();
    let mut coord_rev = CheckpointCoordinator::new(dir2.path(), 12);
    coord_rev.commit_epoch(&mut rt_two, 1, vec![]).expect("commit e1");

    let rt_removed_filter = DeterministicRingRuntime::try_new(
        None,
        vec![Box::new(DummyStatefulOp)],
        None,
    )
    .unwrap();
    let err_rev = CheckpointCoordinator::new(dir2.path(), 12)
        .preflight_upgrade_compat(&rt_removed_filter)
        .expect_err("removing stateless operator upstream of stateful operator must fail preflight");
    assert!(matches!(err_rev, CoreError::SchemaConflict { .. }));
}

#[test]
fn k_p1_5_runtime_try_new_enforces_max_pipeline_slots_without_panic() {
    assert_eq!(MAX_PIPELINE_SLOTS, 64);

    // Exactly 64 operators succeeds and executes through slot 63 cleanly (zero slot_mut panic!).
    let ops_64: Vec<Box<dyn OperatorCartridge>> = (0..MAX_PIPELINE_SLOTS)
        .map(|_| Box::new(DummyStatefulOp) as Box<dyn OperatorCartridge>)
        .collect();
    let mut rt_64 = DeterministicRingRuntime::try_new(None, ops_64, None)
        .expect("64 operators must fit MAX_PIPELINE_SLOTS");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1]))],
    )
    .unwrap();
    rt_64
        .step_frame(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1), rb, None, None)
                .unwrap(),
        )
        .expect("64-slot pipeline must execute without slot overflow");
    assert_eq!(rt_64.state_shards.shard(0).unwrap().slot_count(), 64);

    // 65 operators fails closed with CoreError::SchemaConflict (zero panic!).
    let ops_65: Vec<Box<dyn OperatorCartridge>> = (0..=MAX_PIPELINE_SLOTS)
        .map(|_| Box::new(DummyStatelessFilter) as Box<dyn OperatorCartridge>)
        .collect();
    let err = match DeterministicRingRuntime::try_new(None, ops_65, None) {
        Ok(_) => panic!("65 operators must fail closed"),
        Err(e) => e,
    };
    assert!(matches!(err, CoreError::SchemaConflict { .. }));
}

fn make_vwap_batch(syms: &[&str], prices: &[f64], vols: &[f64], weights: &[i32]) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));
    let rb = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from(syms.to_vec())),
            Arc::new(Float64Array::from(prices.to_vec())),
            Arc::new(Float64Array::from(vols.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, syms.len() as u32),
        rb,
        None,
        Some(ScalarBuffer::from(weights.to_vec())),
    )
    .unwrap()
}

fn verify_vwap_guard_path(force_cow: bool) {
    let mut op = CausalVwapCartridge::new();
    let mut state = VNodeState::new(0);
    let mut ctx = EvalContext {
        epoch_id: 1,
        watermark_ts: 100,
        filtered_rows: 0,
        synthesized_rows: 0,
    };

    // 1. Valid full Z-set retraction: [+1 (10.0, 2.0), -1 (10.0, 2.0)] -> 0.0 with ZERO DLQ!
    let b_seed = make_vwap_batch(&["RET"], &[10.0], &[2.0], &[1]);
    let _ = op.process(&mut ctx, b_seed, &mut state).unwrap();
    let _frozen_ret = force_cow.then(|| state.freeze_vnode());
    let b_retract = make_vwap_batch(&["RET"], &[10.0], &[2.0], &[-1]);
    let out_ret = op.process(&mut ctx, b_retract, &mut state).unwrap();
    assert_eq!(out_ret.dlq_count(), 0, "valid full retraction must produce ZERO DLQ (force_cow={force_cow})");
    let vwap_ret = out_ret
        .payload
        .column_by_name("vwap_factor")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(vwap_ret.value(0), 0.0);
    let ret_eid = state.index.lookup_bytes(b"RET").unwrap();
    assert_eq!(state.get_f64_col("sum_pv").unwrap().get(ret_eid), 0.0);
    assert_eq!(state.get_f64_col("sum_v").unwrap().get(ret_eid), 0.0);
    drop(_frozen_ret);

    // 2. Quotient overflow (`next_pv = 1e305` finite, `next_v = 1e-11` finite > 1e-12, `next_pv / next_v = +Inf`):
    //    MUST isolate to DLQ with CastOrNumericOverflow WITHOUT mutating prior state!
    let b_init = make_vwap_batch(&["OVF"], &[1e305], &[1.0], &[1]);
    let out_init = op.process(&mut ctx, b_init, &mut state).unwrap();
    assert_eq!(out_init.dlq_count(), 0);
    let ovf_eid = state.index.lookup_bytes(b"OVF").unwrap();
    assert_eq!(state.get_f64_col("sum_pv").unwrap().get(ovf_eid), 1e305);
    assert_eq!(state.get_f64_col("sum_v").unwrap().get(ovf_eid), 1.0);

    // Hold FrozenVNodeSnapshot when force_cow=true so Arc::strong_count > 1 routes into eval_vwap_cow!
    let _frozen_ovf = force_cow.then(|| state.freeze_vnode());
    let b_ovf = make_vwap_batch(&["OVF"], &[0.0], &[1.0 - 1e-11], &[-1]);
    let out_ovf = op.process(&mut ctx, b_ovf, &mut state).unwrap();
    assert_eq!(
        out_ovf.dlq_count(),
        1,
        "quotient Inf overflow must isolate row to DLQ (force_cow={force_cow})"
    );
    assert_eq!(out_ovf.dlq_entries.len(), 1);
    assert_eq!(out_ovf.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
    // State MUST remain unmutated at (1e305, 1.0)!
    assert_eq!(
        state.get_f64_col("sum_pv").unwrap().get(ovf_eid),
        1e305,
        "sum_pv must not be mutated on quotient overflow (force_cow={force_cow})"
    );
    assert_eq!(
        state.get_f64_col("sum_v").unwrap().get(ovf_eid),
        1.0,
        "sum_v must not be mutated on quotient overflow (force_cow={force_cow})"
    );
    drop(_frozen_ovf);

    // Subsequent valid row MUST compute exact finite VWAP using unpoisoned state!
    let b_next = make_vwap_batch(&["OVF"], &[1e305], &[1.0], &[1]);
    let out_next = op.process(&mut ctx, b_next, &mut state).unwrap();
    assert_eq!(out_next.dlq_count(), 0);
    let vwap_next = out_next
        .payload
        .column_by_name("vwap_factor")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(vwap_next.value(0), 1e305);
}

#[test]
fn k_p1_6_causal_vwap_pre_mutation_quotient_guard_on_unique_and_cow_paths() {
    verify_vwap_guard_path(false);
    verify_vwap_guard_path(true);

    // Verify full DeterministicRingRuntime Iron Ledger conservation on quotient overflow + valid retraction:
    let mut rt = DeterministicRingRuntime::try_new(
        None,
        vec![Box::new(CausalVwapCartridge::new())],
        Some("vwap_factor".into()),
    )
    .unwrap();
    let batch = make_vwap_batch(
        &["RET", "RET", "OVF", "OVF"],
        &[10.0, 10.0, 1e305, 0.0],
        &[2.0, 2.0, 1.0, 1.0 - 1e-11],
        &[1, -1, 1, -1],
    );
    let schema = batch.payload.schema();
    rt.step_frame(batch).unwrap();
    rt.step_frame(DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 100, 1),
        schema,
    ))
    .unwrap();
    let ledger = rt.sealed_ledgers()[0];
    assert!(ledger.is_balanced(), "Iron Ledger must balance: {ledger:?}");
    assert_eq!(ledger.source_rows, 4);
    assert_eq!(ledger.sink_committed_rows, 3);
    assert_eq!(ledger.aux_dlq_rows, 1);
}
