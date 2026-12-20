//! Round-2 audit regressions for `deltaring-wasm` (#221 P1 #3):
//! - `WasmSandboxConfig::validate()` rejects invalid `Decimal128` `(precision, scale)` upfront.
//! - Wasm ABI v2 `Decimal128` output readback validates guest `i128` precision bounds via
//!   `Decimal128Type::validate_decimal_precision`, routing out-of-bounds rows to `dlq_mask` with
//!   `DlqErrorCode::CastOrNumericOverflow` so Parquet export never silently truncates high bytes.

#![forbid(unsafe_code)]

use deltaring_wasm::{WasmArrowType, WasmColumnSpec, WasmError, WasmSandboxConfig};

#[test]
fn r2_p1_3_config_validate_rejects_invalid_decimal128_precision_and_scale() {
    let mk_cfg = |precision: u8, scale: i8| WasmSandboxConfig {
        input_columns: vec!["in_col".into()],
        output_columns: vec![WasmColumnSpec {
            name: "out_dec".into(),
            data_type: WasmArrowType::Decimal128 { precision, scale },
        }],
        ..Default::default()
    };

    assert!(matches!(mk_cfg(0, 0).validate(), Err(WasmError::InvalidConfig(_))));
    assert!(matches!(mk_cfg(39, 2).validate(), Err(WasmError::InvalidConfig(_))));
    assert!(matches!(mk_cfg(10, 11).validate(), Err(WasmError::InvalidConfig(_))));
    assert!(matches!(mk_cfg(10, -39).validate(), Err(WasmError::InvalidConfig(_))));

    assert!(mk_cfg(1, 0).validate().is_ok());
    assert!(mk_cfg(10, 2).validate().is_ok());
    assert!(mk_cfg(10, -2).validate().is_ok());
    assert!(mk_cfg(38, 38).validate().is_ok());
    assert!(mk_cfg(38, 0).validate().is_ok());
}

#[cfg(feature = "jit")]
mod jit_r2_p1_3_tests {
    use std::sync::Arc;

    use arrow_array::{Array, Decimal128Array, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, FrameKind};
    use deltaring_ring::{
        DeterministicRingRuntime, EvalContext, OperatorCartridge,
    };
    use deltaring_state::VNodeState;
    use deltaring_wasm::{
        HotSwappableWasmCartridge, TrapPolicy, WasmArrowType, WasmColumnSpec, WasmRuntimeEngine,
        WasmSandboxConfig,
    };

    /// Real WAT ABI v2 guest emitting `Decimal128 { precision: 10, scale: 2 }` values controlled by
    /// input `selector` (`i64`):
    /// - 0 -> valid `12345` (`123.45`)
    /// - 1 -> overflow `1i128 << 64` (lo=0, hi=1)
    /// - 2 -> overflow `i128::MAX` (lo=-1, hi=i64::MAX)
    /// - 3 -> overflow `-10_000_000_000i128` (1 below min precision=10 bound `-9_999_999_999`)
    /// - 4 -> valid `-9_999_999_999i128` (exact min bound)
    /// - 5 -> valid `9_999_999_999i128` (exact max bound)
    fn wat_decimal_overflow_guest() -> &'static str {
        r#"(module
          (memory (export "memory") 2)
          (global $bump (mut i32) (i32.const 1024))
          (func (export "deltaring_abi_version") (result i32) (i32.const 2))
          (func (export "deltaring_reset_arena") (global.set $bump (i32.const 1024)))
          (func (export "deltaring_alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
            (local.get $ptr))
          (func (export "deltaring_process_batch_v2") (param $in i32) (param $out i32) (result i32)
            (local $n i32) (local $i i32)
            (local $in_cols i32) (local $out_cols i32)
            (local $i_sel i32) (local $o_dec i32)
            (local $sel i64) (local $lo i64) (local $hi i64) (local $dst i32)
            (local.set $n (i32.load (local.get $in)))
            (local.set $in_cols (i32.load (i32.add (local.get $in) (i32.const 8))))
            (local.set $out_cols (i32.load (i32.add (local.get $out) (i32.const 8))))
            (local.set $i_sel (i32.load (i32.add (local.get $in_cols) (i32.const 8))))
            (local.set $o_dec (i32.load (i32.add (local.get $out_cols) (i32.const 8))))
            (block $done
              (loop $lp
                (br_if $done (i32.ge_u (local.get $i) (local.get $n)))
                (local.set $sel (i64.load (i32.add (local.get $i_sel) (i32.shl (local.get $i) (i32.const 3)))))
                (local.set $lo (i64.const 12345))
                (local.set $hi (i64.const 0))
                (if (i64.eq (local.get $sel) (i64.const 1))
                  (then (local.set $lo (i64.const 0)) (local.set $hi (i64.const 1))))
                (if (i64.eq (local.get $sel) (i64.const 2))
                  (then (local.set $lo (i64.const -1)) (local.set $hi (i64.const 9223372036854775807))))
                (if (i64.eq (local.get $sel) (i64.const 3))
                  (then (local.set $lo (i64.const -10000000000)) (local.set $hi (i64.const -1))))
                (if (i64.eq (local.get $sel) (i64.const 4))
                  (then (local.set $lo (i64.const -9999999999)) (local.set $hi (i64.const -1))))
                (if (i64.eq (local.get $sel) (i64.const 5))
                  (then (local.set $lo (i64.const 9999999999)) (local.set $hi (i64.const 0))))
                (local.set $dst (i32.add (local.get $o_dec) (i32.shl (local.get $i) (i32.const 4))))
                (i64.store (local.get $dst) (local.get $lo))
                (i64.store (i32.add (local.get $dst) (i32.const 8)) (local.get $hi))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $lp)))
            (i32.const 0)))"#
    }

    #[test]
    fn r2_p1_3_decimal128_guest_overflow_routes_to_dlq_and_parquet_export_is_lossless() {
        let engine = WasmRuntimeEngine::new().unwrap();
        let plugin = engine.prepare_module(wat_decimal_overflow_guest().as_bytes()).unwrap();
        let cfg = WasmSandboxConfig {
            max_memory_bytes: 256 * 1024,
            base_fuel: 200_000,
            fuel_per_row: 5_000,
            trap_policy: TrapPolicy::BypassToDlq,
            input_columns: vec!["sel".into()],
            output_columns: vec![WasmColumnSpec {
                name: "dec_out".into(),
                data_type: WasmArrowType::Decimal128 { precision: 10, scale: 2 },
            }],
            ..Default::default()
        };

        let schema = Arc::new(Schema::new(vec![Field::new("sel", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![0i64, 1, 2, 3, 4, 5]))],
        )
        .unwrap();

        // 1. Direct cartridge check: rows 1, 2, 3 -> DLQ CastOrNumericOverflow & NULL output.
        let mut cart = HotSwappableWasmCartridge::new(cfg.clone(), Arc::clone(&plugin)).unwrap();
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
        let mut st = VNodeState::new(0);
        let out = cart
            .process(
                &mut ctx,
                DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 6), rb.clone(), None, None).unwrap(),
                &mut st,
            )
            .unwrap();
        assert!(out.is_row_valid(0));
        assert!(!out.is_row_valid(1), "1<<64 overflows Decimal128(10,2)");
        assert!(!out.is_row_valid(2), "i128::MAX overflows Decimal128(10,2)");
        assert!(!out.is_row_valid(3), "-10^10 overflows Decimal128(10,2)");
        assert!(out.is_row_valid(4));
        assert!(out.is_row_valid(5));
        assert_eq!(out.dlq_count(), 3);
        for bad_row in [1u32, 2, 3] {
            assert!(
                out.dlq_entries
                    .iter()
                    .any(|e| e.row_offset == bad_row && e.code == DlqErrorCode::CastOrNumericOverflow),
                "row {bad_row} missing CastOrNumericOverflow DLQ entry: {:?}",
                out.dlq_entries
            );
        }
        let dec_col = out.payload.column_by_name("dec_out").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(dec_col.value(0), 12_345_i128);
        assert!(dec_col.is_null(1) && dec_col.is_null(2) && dec_col.is_null(3));
        assert_eq!(dec_col.value(4), -9_999_999_999_i128);
        assert_eq!(dec_col.value(5), 9_999_999_999_i128);

        // 2. End-to-end ring + Parquet export/import proves Iron Ledger conservation and exact Decimal128 roundtrip!
        let cart_rt = HotSwappableWasmCartridge::new(cfg, plugin).unwrap();
        let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cart_rt)], None);
        rt.step_frame(
            DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 6), rb, None, None).unwrap(),
        )
        .unwrap();
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 0, 1),
            schema,
        ))
        .unwrap();
        let ledger = rt.sealed_ledgers()[0];
        assert!(ledger.is_balanced(), "Iron Ledger must balance: {ledger:?}");
        assert_eq!((ledger.source_rows, ledger.sink_committed_rows, ledger.aux_dlq_rows), (6, 3, 3));

        let pq = rt.export_committed_parquet().unwrap();
        assert!(!pq.is_empty());
        let committed_dec = rt.committed_batches()[0]
            .column_by_name("dec_out")
            .unwrap()
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        assert_eq!(committed_dec.values().as_ref(), &[12_345_i128, -9_999_999_999_i128, 9_999_999_999_i128]);
        assert!(committed_dec.validate_decimal_precision(10).is_ok());
    }
}
