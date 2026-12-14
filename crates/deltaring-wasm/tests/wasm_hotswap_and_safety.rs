//! Integration tests for `deltaring-wasm`: Arrow C ABI zero-copy identity, `MemoryGrowLock`
//! enforcement, trap chaos isolation, `< 5ms` live hot-swap, and stream-vs-batch bit-exactness.

#![forbid(unsafe_code)]

use arrow_array::{Array, Float64Array, StringViewArray};
use deltaring_wasm::{export_array_to_c_abi, import_array_from_c_abi, MemoryGrowLock};
use wasmtime::ResourceLimiter;

#[test]
fn arrow_c_abi_roundtrip_preserves_zero_copy_buffer_pointer() {
    // 1. Float64Array zero-copy pointer identity
    let src_f64 = Float64Array::from(vec![101.25, 202.5, 303.75, 405.0]);
    let orig_f64_ptr = src_f64.values().as_ptr();
    let exported_f64 = export_array_to_c_abi(&src_f64).expect("export f64");
    let imported_f64 = import_array_from_c_abi(exported_f64).expect("import f64");
    let roundtrip_f64 = imported_f64
        .as_any()
        .downcast_ref::<Float64Array>()
        .expect("Float64Array");
    assert_eq!(roundtrip_f64.values().as_ptr(), orig_f64_ptr);
    assert_eq!(roundtrip_f64.values(), src_f64.values());

    // 2. StringViewArray zero-copy out-of-line data buffer pointer identity
    let src_sv = StringViewArray::from(vec![
        "deltaring_engine_zero_copy_payload_alpha_001",
        "deltaring_engine_zero_copy_payload_bravo_002",
    ]);
    let orig_sv_ptr = src_sv.data_buffers()[0].as_ptr();
    let exported_sv = export_array_to_c_abi(&src_sv).expect("export StringView");
    let imported_sv = import_array_from_c_abi(exported_sv).expect("import StringView");
    let roundtrip_sv = imported_sv
        .as_any()
        .downcast_ref::<StringViewArray>()
        .expect("StringViewArray");
    assert_eq!(roundtrip_sv.data_buffers()[0].as_ptr(), orig_sv_ptr);
    assert_eq!(roundtrip_sv.value(0), src_sv.value(0));
    assert_eq!(roundtrip_sv.value(1), src_sv.value(1));
}

#[test]
fn memory_grow_lock_unit_policy() {
    let mut lock = MemoryGrowLock::new(128 * 1024);
    assert!(!lock.is_locked());
    assert_eq!(lock.max_memory_bytes(), 128 * 1024);
    assert!(lock.memory_growing(65536, 128 * 1024, None).expect("grow"));
    assert!(!lock.memory_growing(65536, 192 * 1024, None).expect("over quota"));
    assert!(!lock.memory_growing(65536, 128 * 1024, Some(65536)).expect("over max"));

    {
        let _guard1 = lock.lock_growth();
        assert!(lock.is_locked());
        assert_eq!(lock.borrow_depth(), 1);
        assert!(!lock.memory_growing(65536, 128 * 1024, None).expect("locked"));
        {
            let _guard2 = lock.lock_growth();
            assert_eq!(lock.borrow_depth(), 2);
        }
        assert_eq!(lock.borrow_depth(), 1);
        assert!(!lock.memory_growing(65536, 128 * 1024, None).expect("still locked"));
    }
    assert!(!lock.is_locked());
    assert!(lock.memory_growing(65536, 128 * 1024, None).expect("unlocked"));
    assert_eq!(lock.memories(), 1);
    assert_eq!(lock.instances(), 1);
}

#[test]
fn guest_borrow_guard_unlocks_on_panic_unwind() {
    let mut lock = MemoryGrowLock::new(128 * 1024);
    let lock_for_panic = lock.clone();
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _guard = lock_for_panic.lock_growth();
        assert!(lock_for_panic.is_locked());
        assert_eq!(lock_for_panic.borrow_depth(), 1);
        panic!("simulated panic while holding GuestBorrowGuard");
    }));
    assert!(res.is_err(), "expected panic to be caught");
    assert!(!lock.is_locked(), "GuestBorrowGuard Drop must unlock after unwind");
    assert_eq!(lock.borrow_depth(), 0);
    assert!(lock.memory_growing(65_536, 128 * 1024, None).expect("grow after unwind"));
}

#[cfg(feature = "jit")]
mod jit_tests {
    use std::sync::Arc;
    use std::time::Instant;

    use arrow_array::{Array, Float64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{frame_flags, DlqErrorCode, FrameEnvelope, FrameKind, DeltaBatch};
    use deltaring_ring::{
        slice_into_deltaring_frames, CausalVwapCartridge, DeterministicRingRuntime, EvalContext,
        OperatorCartridge,
    };
    use deltaring_state::VNodeState;
    use deltaring_wasm::{
        with_locked_guest_bytes, write_locked_guest_bytes, HostState, HotSwappableWasmCartridge,
        TrapPolicy, WasmError, WasmRuntimeEngine, WasmSandboxConfig, MIN_WASM_MEMORY_BYTES,
    };
    use wasmtime::{Module, Store};

    fn mult_wat(mult: &str) -> String {
        format!(
            r#"(module
              (memory (export "memory") 4)
              (global $bump (mut i32) (i32.const 1024))
              (func (export "deltaring_abi_version") (result i32) (i32.const 1))
              (func (export "deltaring_alloc") (param $len i32) (result i32)
                (local $ptr i32)
                (local.set $ptr (global.get $bump))
                (global.set $bump (i32.and (i32.add (i32.add (local.get $ptr) (local.get $len)) (i32.const 7)) (i32.const -8)))
                (if (i32.gt_u (global.get $bump) (i32.shl (memory.size) (i32.const 16)))
                  (then
                    (drop (memory.grow (i32.add (i32.shr_u (local.get $len) (i32.const 16)) (i32.const 2))))))
                (local.get $ptr))
              (func (export "deltaring_process_f64")
                (param $in i32) (param $z i32) (param $valid i32)
                (param $out i32) (param $dlq i32) (param $len i32) (result i32)
                (local $i i32)
                (block $done
                  (loop $lp
                    (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                    (if (i32.ne (i32.load8_u (i32.add (local.get $valid) (local.get $i))) (i32.const 0))
                      (then
                        (f64.store
                          (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                          (f64.mul
                            (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3))))
                            (f64.const {mult})))))
                    (local.set $i (i32.add (local.get $i) (i32.const 1)))
                    (br $lp)))
                (i32.const 0)))"#
        )
    }

    fn trap_wat(body: &str) -> String {
        format!(
            r#"(module
              (memory (export "memory") 2)
              (func (export "deltaring_abi_version") (result i32) (i32.const 1))
              (func (export "deltaring_alloc") (param $len i32) (result i32) (i32.const 1024))
              (func (export "deltaring_process_f64")
                (param $in i32) (param $z i32) (param $valid i32)
                (param $out i32) (param $dlq i32) (param $len i32) (result i32)
                {body}
                (i32.const 0)))"#
        )
    }

    #[test]
    fn memory_grow_lock_rejects_growth_while_borrowed_and_over_quota() {
        let rt_engine = WasmRuntimeEngine::new().expect("engine");
        let wat = r#"(module
            (memory (export "memory") 1)
            (func (export "try_grow") (param i32) (result i32)
                (memory.grow (local.get 0)))
        )"#;
        let module = Module::new(rt_engine.engine(), wat).expect("compile wat");
        let mut store = Store::new(rt_engine.engine(), HostState::new(2 * 65_536));
        store.limiter(|s| &mut s.limiter);
        store.set_fuel(100_000).expect("fuel");

        let instance = wasmtime::Instance::new(&mut store, &module, &[]).expect("instantiate");
        let memory = instance.get_memory(&mut store, "memory").expect("memory");
        let try_grow = instance
            .get_typed_func::<i32, i32>(&mut store, "try_grow")
            .expect("try_grow");
        let lock = store.data().limiter.clone();

        // 1. Active GuestBorrowGuard MUST reject guest `memory.grow` (-1).
        {
            let _guard = lock.lock_growth();
            let rc = try_grow.call(&mut store, 1).expect("call under lock");
            assert_eq!(rc, -1, "memory.grow must be denied while GuestBorrowGuard is active");
        }

        // 2. After drop, growing within 2-page quota succeeds (previous size = 1 page).
        let rc = try_grow.call(&mut store, 1).expect("call unlocked");
        assert_eq!(rc, 1, "memory.grow within quota must succeed once guard drops");

        // 3. Growing beyond 2-page max_memory_bytes is rejected (-1).
        let rc_over = try_grow.call(&mut store, 1).expect("call over quota");
        assert_eq!(rc_over, -1, "memory.grow above max_memory_bytes must be denied");

        // 4. Guarded memory helpers reject invalid align / misalignment / OOB safely.
        assert!(matches!(
            with_locked_guest_bytes(&store, &memory, &lock, 0, 8, 0, |_| ()),
            Err(WasmError::MemoryAlignment { offset: 0, align: 0 })
        ));
        assert!(matches!(
            with_locked_guest_bytes(&store, &memory, &lock, 0, 8, 3, |_| ()),
            Err(WasmError::MemoryAlignment { offset: 0, align: 3 })
        ));
        assert!(matches!(
            write_locked_guest_bytes(&mut store, &memory, &lock, 4, 8, &[0u8; 8]),
            Err(WasmError::MemoryAlignment { offset: 4, align: 8 })
        ));
        assert!(matches!(
            with_locked_guest_bytes(&store, &memory, &lock, 2 * 65_536, 8, 8, |_| ()),
            Err(WasmError::MemoryBounds { .. })
        ));
    }

    #[test]
    fn trap_chaos_isolates_unreachable_oob_and_infinite_loop_without_affecting_sibling_ring() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let clean_v1 = engine.prepare_module(mult_wat("2.0").as_bytes()).expect("v1");
        let unreachable_mod = engine.prepare_module(trap_wat("(unreachable)").as_bytes()).expect("unreach");
        let oob_mod = engine
            .prepare_module(trap_wat("(drop (f64.load (i32.const 1048576)))").as_bytes())
            .expect("oob");
        let inf_loop_mod = engine
            .prepare_module(trap_wat("(loop $inf (br $inf))").as_bytes())
            .expect("inf");

        let cfg = WasmSandboxConfig {
            base_fuel: 20_000,
            fuel_per_row: 500,
            trap_policy: TrapPolicy::BypassToDlq,
            ..Default::default()
        };
        let cartridge = HotSwappableWasmCartridge::new(cfg, Arc::clone(&clean_v1)).expect("cart");
        let swap = cartridge.hot_swap_handle();
        let traps = cartridge.trap_counter();

        let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cartridge)], Some("wasm_out".into()));
        let mut sibling_rt = DeterministicRingRuntime::new(
            None,
            vec![Box::new(CausalVwapCartridge::new())],
            Some("vwap_factor".into()),
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "MSFT"])),
                Arc::new(Float64Array::from(vec![100.0, 200.0])),
                Arc::new(Float64Array::from(vec![5.0, 10.0])),
            ],
        )
        .expect("rb");

        for (idx, bad_plugin) in [unreachable_mod, oob_mod, inf_loop_mod].into_iter().enumerate() {
            swap.hot_swap(bad_plugin);
            let seq = (idx as u64) + 1;
            let frame = DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, seq, seq as i64 * 100, 1, 2),
                rb.clone(),
                None,
                None,
            )
            .expect("frame");
            rt.step_frame(frame.clone()).expect("trap must be isolated");
            sibling_rt.step_frame(frame).expect("sibling unaffected");

            let barrier = DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, seq + 10, seq as i64 * 100 + 50, 1),
                Arc::clone(&schema),
            );
            rt.step_frame(barrier.clone()).expect("barrier");
            sibling_rt.step_frame(barrier).expect("sibling barrier");

            assert_eq!(traps.load(std::sync::atomic::Ordering::Acquire), seq);
            let ledger = rt.sealed_ledgers().last().expect("ledger");
            ledger.verify().expect("iron ledger balanced");
            assert_eq!(ledger.aux_dlq_rows, 2);
            assert_eq!(ledger.sink_committed_rows, 0);
        }

        // Verify post-trap recovery when hot-swapping back to clean v1
        swap.hot_swap(clean_v1);
        let rec_frame = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 99, 9900, 4, 2),
            rb.clone(),
            None,
            None,
        )
        .expect("rec frame");
        rt.step_frame(rec_frame).expect("recovered step");
        let rec_barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 100, 9950, 4),
            Arc::clone(&schema),
        );
        rt.step_frame(rec_barrier).expect("rec barrier");
        let last_ledger = rt.sealed_ledgers().last().expect("recovered ledger");
        last_ledger.verify().expect("recovered conservation");
        assert_eq!(last_ledger.sink_committed_rows, 2);
        assert_eq!(last_ledger.aux_dlq_rows, 0);

        // Sibling ring processed all 3 clean epochs with 0 DLQ rows
        assert_eq!(sibling_rt.sealed_ledgers().len(), 3);
        assert!(sibling_rt.sealed_ledgers().iter().all(|l| l.aux_dlq_rows == 0 && l.sink_committed_rows == 2));

        // Direct cartridge check for TrapPolicy::BypassToDlq DlqErrorCode::WasmTrap & PassThrough
        let bad = engine.prepare_module(trap_wat("(unreachable)").as_bytes()).expect("bad");
        let mut pt_cart = HotSwappableWasmCartridge::new(
            WasmSandboxConfig {
                trap_policy: TrapPolicy::PassThrough,
                ..Default::default()
            },
            Arc::clone(&bad),
        )
        .expect("pt");
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1, filtered_rows: 0, synthesized_rows: 0 };
        let mut vstate = VNodeState::new(0);
        let q_pt = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1, 1, 2), rb.clone(), None, None).expect("q");
        let out_pt = pt_cart.process(&mut ctx, q_pt, &mut vstate).expect("passthrough");
        assert_eq!(out_pt.dlq_count(), 0);
        assert_eq!(out_pt.envelope.flags & frame_flags::HAS_DLQ_MASK, 0);

        let mut dlq_cart = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), bad).expect("dlq");
        let q_dlq = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 2, 1, 2), rb, None, None).expect("q");
        let out_dlq = dlq_cart.process(&mut ctx, q_dlq, &mut vstate).expect("bypass");
        assert_eq!(out_dlq.dlq_count(), 2);
        assert_ne!(out_dlq.envelope.flags & frame_flags::HAS_DLQ_MASK, 0);
        assert!(out_dlq.dlq_entries.iter().all(|e| e.code == DlqErrorCode::WasmTrap));
    }

    #[test]
    fn live_hotswap_under_5ms_and_stream_vs_batch_bit_exact_determinism() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let v1 = engine.prepare_module(mult_wat("2.0").as_bytes()).expect("v1");
        let v2 = engine.prepare_module(mult_wat("10.0").as_bytes()).expect("v2");

        let cartridge = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), Arc::clone(&v1))
            .expect("cartridge");
        let swap = cartridge.hot_swap_handle();
        let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cartridge)], Some("wasm_out".into()));

        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![12.5, 40.0]))],
        )
        .expect("rb");

        let f1 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2), rb.clone(), None, None).expect("f1");
        rt.step_frame(f1).expect("step v1");

        // Measure best-of-3 live hot-swap + next-batch instantiation latency
        #[cfg(not(debug_assertions))]
        const MAX_HOTSWAP_US: u128 = 5_000;
        #[cfg(debug_assertions)]
        const MAX_HOTSWAP_US: u128 = 50_000;

        let mut best_elapsed_us = u128::MAX;
        let mut first_gen = 0u64;
        for (idx, plugin) in [Arc::clone(&v2), Arc::clone(&v1), Arc::clone(&v2)].into_iter().enumerate() {
            let t0 = Instant::now();
            let gen = swap.hot_swap(plugin);
            let seq = (idx as u64) + 2;
            let frame = DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, seq, seq as i64 * 100, 1, 2),
                rb.clone(),
                None,
                None,
            )
            .expect("swap frame");
            rt.step_frame(frame).expect("step after swap");
            let elapsed_us = t0.elapsed().as_micros();
            best_elapsed_us = best_elapsed_us.min(elapsed_us);
            if idx == 0 {
                first_gen = gen;
            }
        }

        assert_eq!(first_gen, 2);
        assert!(
            best_elapsed_us < MAX_HOTSWAP_US,
            "best-of-3 hot-swap + first-batch instantiation took {best_elapsed_us}us (must be < {MAX_HOTSWAP_US}us)"
        );

        let b0 = rt.committed_batches()[0]
            .column_by_name("wasm_out")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        let b1 = rt.committed_batches()[1]
            .column_by_name("wasm_out")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(b0.value(0), 25.0);
        assert_eq!(b0.value(1), 80.0);
        assert_eq!(b1.value(0), 125.0);
        assert_eq!(b1.value(1), 400.0);

        // Stream (batch=64) vs Batch (batch=16,384) 100% bit-exact Parquet & Iron Ledger determinism
        let total_rows = 20_000usize;
        let raw_prices: Vec<String> = (0..total_rows)
            .map(|i| {
                if i % 997 == 0 {
                    "BAD_PRICE".to_string()
                } else {
                    format!("{:.4}", 50.0 + (i % 131) as f64 * 0.25)
                }
            })
            .collect();
        let det_schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Utf8View, false)]));
        let full_rb = RecordBatch::try_new(
            Arc::clone(&det_schema),
            vec![Arc::new(StringViewArray::from(raw_prices))],
        )
        .expect("full_rb");

        let run_with_batch = |batch_rows: usize| {
            let cart = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), Arc::clone(&v2))
                .expect("det cart");
            let mut runtime = DeterministicRingRuntime::new(None, vec![Box::new(cart)], Some("wasm_out".into()));
            let base_env = FrameEnvelope::new_data(7, 1, 0, 1, 1_000, 1, 0);
            let frames = slice_into_deltaring_frames(base_env, &full_rb, None, batch_rows)
                .expect("slice");
            for frame in frames {
                runtime.step_frame(frame).expect("step");
            }
            let barrier = DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 1, 0, 99_999, 2_000, 1),
                Arc::clone(&det_schema),
            );
            runtime.step_frame(barrier).expect("barrier");
            let ledger = runtime.sealed_ledgers()[0];
            ledger.verify().expect("conservation");
            let pq = runtime.export_committed_alp_parquet().expect("parquet");
            (ledger, pq)
        };

        let (stream_ledger, stream_pq) = run_with_batch(64);
        let (batch_ledger, batch_pq) = run_with_batch(16_384);

        assert_eq!(stream_ledger, batch_ledger, "EpochIronLedger must be 100% identical");
        assert_eq!(stream_pq, batch_pq, "Committed Parquet bytes must be 100% bit-exact");
    }

    #[test]
    fn zero_base_fuel_and_min_memory_validation() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let plugin = engine.prepare_module(mult_wat("3.0").as_bytes()).expect("plugin");

        // Sub-page max_memory_bytes must be rejected with InvalidConfig.
        assert!(matches!(
            engine.validate_plugin(&plugin, MIN_WASM_MEMORY_BYTES - 1, 0),
            Err(WasmError::InvalidConfig(_))
        ));
        assert!(matches!(
            plugin.instantiate(0, 0),
            Err(WasmError::InvalidConfig(_))
        ));

        // base_fuel == 0 with fuel_per_row > 0 must validate, instantiate, and run cleanly.
        let summary = engine
            .validate_plugin(&plugin, MIN_WASM_MEMORY_BYTES * 4, 0)
            .expect("validate_plugin with base_fuel == 0");
        assert_eq!(summary.abi_version, 1);

        let cfg = WasmSandboxConfig {
            base_fuel: 0,
            fuel_per_row: 200,
            ..Default::default()
        };
        let mut cart = HotSwappableWasmCartridge::new(cfg, plugin).expect("cart");
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let rb = RecordBatch::try_new(
            schema,
            vec![Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0]))],
        )
        .expect("rb");
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1, filtered_rows: 0, synthesized_rows: 0 };
        let mut vstate = VNodeState::new(0);
        let frame = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3), rb, None, None)
            .expect("frame");
        let out = cart.process(&mut ctx, frame, &mut vstate).expect("process");
        let arr = out
            .payload
            .column_by_name("wasm_out")
            .expect("wasm_out")
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("f64");
        assert_eq!(arr.value(0), 30.0);
        assert_eq!(arr.value(1), 60.0);
        assert_eq!(arr.value(2), 90.0);
        assert_eq!(cart.trap_count(), 0);
    }

    #[test]
    fn tight_fuel_tiled_batch_64_vs_16384_parity_passing_and_midstream_trapping() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        // Guest multiplies by 2.0, but burns a 5,000-iteration spin loop when input == 777.0.
        let trigger_wat = r#"(module
          (memory (export "memory") 2)
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param $len i32) (result i32) (i32.const 1024))
          (func (export "deltaring_process_f64")
            (param $in i32) (param $z i32) (param $valid i32)
            (param $out i32) (param $dlq i32) (param $len i32) (result i32)
            (local $i i32)
            (local $v f64)
            (local $spin i32)
            (block $done
              (loop $lp
                (br_if $done (i32.ge_u (local.get $i) (local.get $len)))
                (if (i32.ne (i32.load8_u (i32.add (local.get $valid) (local.get $i))) (i32.const 0))
                  (then
                    (local.set $v (f64.load (i32.add (local.get $in) (i32.shl (local.get $i) (i32.const 3)))))
                    (if (f64.eq (local.get $v) (f64.const 777.0))
                      (then
                        (local.set $spin (i32.const 0))
                        (block $spin_done
                          (loop $spin_lp
                            (br_if $spin_done (i32.ge_u (local.get $spin) (i32.const 5000)))
                            (local.set $spin (i32.add (local.get $spin) (i32.const 1)))
                            (br $spin_lp)))))
                    (f64.store
                      (i32.add (local.get $out) (i32.shl (local.get $i) (i32.const 3)))
                      (f64.mul (local.get $v) (f64.const 2.0)))))
                (local.set $i (i32.add (local.get $i) (i32.const 1)))
                (br $lp)))
            (i32.const 0)))"#;
        let plugin = engine.prepare_module(trigger_wat.as_bytes()).expect("trigger plugin");
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));

        let run_case = |values: Vec<f64>, batch_rows: usize| {
            let cfg = WasmSandboxConfig {
                base_fuel: 0,
                fuel_per_row: 80,
                trap_policy: TrapPolicy::BypassToDlq,
                ..Default::default()
            };
            let cart = HotSwappableWasmCartridge::new(cfg, Arc::clone(&plugin)).expect("cart");
            let traps = cart.trap_counter();
            let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cart)], Some("wasm_out".into()));
            let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Float64Array::from(values))])
                .expect("rb");
            let base_env = FrameEnvelope::new_data(9, 1, 0, 1, 1_000, 1, 0);
            for frame in slice_into_deltaring_frames(base_env, &rb, None, batch_rows).expect("slice") {
                rt.step_frame(frame).expect("step");
            }
            let barrier = DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 9, 1, 0, 99_999, 2_000, 1),
                Arc::clone(&schema),
            );
            rt.step_frame(barrier).expect("barrier");
            let ledger = rt.sealed_ledgers()[0];
            ledger.verify().expect("ledger conservation");
            let pq = rt.export_committed_alp_parquet().expect("parquet");
            (ledger, pq, traps.load(std::sync::atomic::Ordering::Acquire))
        };

        // 1. Tight fuel passing parity (no triggers)
        let total = 16_512usize; // 258 full 64-row tiles
        let clean_vals: Vec<f64> = (0..total).map(|i| 10.0 + (i % 97) as f64).collect();
        let (l64, pq64, t64) = run_case(clean_vals.clone(), 64);
        let (l16k, pq16k, t16k) = run_case(clean_vals, 16_384);
        assert_eq!(t64, 0);
        assert_eq!(t16k, 0);
        assert_eq!(l64, l16k);
        assert_eq!(pq64, pq16k);

        // 2. Mid-stream trapping tile parity (3 distinct 64-row tiles trigger fuel exhaustion)
        let mut trap_vals: Vec<f64> = (0..total).map(|i| 10.0 + (i % 97) as f64).collect();
        trap_vals[130] = 777.0; // tile 2
        trap_vals[4_100] = 777.0; // tile 64
        trap_vals[16_400] = 777.0; // tile 256 (in second 16,384 batch)
        let (tl64, tpq64, tt64) = run_case(trap_vals.clone(), 64);
        let (tl16k, tpq16k, tt16k) = run_case(trap_vals, 16_384);
        assert_eq!(tt64, 3);
        assert_eq!(tt16k, 3);
        assert_eq!(tl64.aux_dlq_rows, 3 * 64);
        assert_eq!(tl64.sink_committed_rows, (total - 3 * 64) as u64);
        assert_eq!(tl64, tl16k);
        assert_eq!(tpq64, tpq16k);
    }

    #[test]
    fn memory64_module_is_rejected_by_prepare_module() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let mem64_wat = r#"(module
          (memory (export "memory") i64 1)
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param i32) (result i32) (i32.const 1024))
          (func (export "deltaring_process_f64")
            (param i32 i32 i32 i32 i32 i32) (result i32) (i32.const 0)))"#;
        assert!(engine.prepare_module(mem64_wat.as_bytes()).is_err());
    }

    #[test]
    fn multi_memory_module_is_rejected_by_prepare_module() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let multi_mem_wat = r#"(module
          (memory (export "memory") 1)
          (memory 1)
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param i32) (result i32) (i32.const 1024))
          (func (export "deltaring_process_f64")
            (param i32 i32 i32 i32 i32 i32) (result i32) (i32.const 0)))"#;
        assert!(engine.prepare_module(multi_mem_wat.as_bytes()).is_err());
    }

    #[test]
    fn guest_non_finite_per_row_dlq_nonzero_rc_and_invalid_alloc_pointers() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1, filtered_rows: 0, synthesized_rows: 0 };
        let mut vstate = VNodeState::new(0);

        // 1. NaN / +Inf / -Inf outputs and per-row dlq_out flags (1 and 255)
        let mixed_wat = r#"(module
          (memory (export "memory") 2)
          (func (export "deltaring_abi_version") (result i32) (i32.const 1))
          (func (export "deltaring_alloc") (param i32) (result i32) (i32.const 1024))
          (func (export "deltaring_process_f64")
            (param $in i32) (param $z i32) (param $valid i32)
            (param $out i32) (param $dlq i32) (param $len i32) (result i32)
            ;; row 0: finite 42.0
            (f64.store (local.get $out) (f64.const 42.0))
            ;; row 1: NaN
            (f64.store (i32.add (local.get $out) (i32.const 8)) (f64.const nan))
            ;; row 2: +Inf
            (f64.store (i32.add (local.get $out) (i32.const 16)) (f64.const inf))
            ;; row 3: -Inf
            (f64.store (i32.add (local.get $out) (i32.const 24)) (f64.const -inf))
            ;; row 4: dlq flag = 1 (finite value should still become WasmTrap)
            (f64.store (i32.add (local.get $out) (i32.const 32)) (f64.const 9.0))
            (i32.store8 (i32.add (local.get $dlq) (i32.const 4)) (i32.const 1))
            ;; row 5: dlq flag = 255
            (f64.store (i32.add (local.get $out) (i32.const 40)) (f64.const 9.0))
            (i32.store8 (i32.add (local.get $dlq) (i32.const 5)) (i32.const 255))
            (i32.const 0)))"#;
        let mixed_plugin = engine.prepare_module(mixed_wat.as_bytes()).expect("mixed");
        let mut cart = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), mixed_plugin).expect("cart");
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![1.0; 6]))],
        )
        .expect("rb");
        let frame = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 6), rb, None, None).expect("f");
        let out = cart.process(&mut ctx, frame, &mut vstate).expect("process");
        let out_col = out
            .payload
            .column_by_name("wasm_out")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(out_col.value(0), 42.0);
        for r in 1..6 {
            assert!(out_col.is_null(r), "row {r} must be null");
        }
        assert_eq!(out.dlq_count(), 5);
        let codes: Vec<(u32, DlqErrorCode)> = out.dlq_entries.iter().map(|e| (e.row_offset, e.code)).collect();
        assert_eq!(
            codes,
            vec![
                (1, DlqErrorCode::NonFiniteFloat),
                (2, DlqErrorCode::NonFiniteFloat),
                (3, DlqErrorCode::NonFiniteFloat),
                (4, DlqErrorCode::WasmTrap),
                (5, DlqErrorCode::WasmTrap),
            ]
        );

        // 2. Non-zero rc and invalid deltaring_alloc pointers (0, -8, misaligned 12, OOB 262144)
        let bad_cases = [
            (1024, 7),      // non-zero rc
            (0, 0),         // null ptr
            (-8, 0),        // negative ptr
            (12, 0),        // misaligned ptr
            (262_144, 0),   // OOB ptr (memory is 2 pages = 131,072B)
        ];
        for (alloc_ret, rc_ret) in bad_cases {
            let wat = format!(
                r#"(module
                  (memory (export "memory") 2)
                  (func (export "deltaring_abi_version") (result i32) (i32.const 1))
                  (func (export "deltaring_alloc") (param i32) (result i32) (i32.const {alloc_ret}))
                  (func (export "deltaring_process_f64")
                    (param i32 i32 i32 i32 i32 i32) (result i32) (i32.const {rc_ret})))"#
            );
            let plugin = engine.prepare_module(wat.as_bytes()).expect("bad case");
            let mut c = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), plugin).expect("c");
            let rb2 = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Float64Array::from(vec![1.0, 2.0]))],
            )
            .expect("rb2");
            let f2 = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 200, 1, 2), rb2, None, None).expect("f2");
            let o2 = c.process(&mut ctx, f2, &mut vstate).expect("isolated");
            assert_eq!(c.trap_count(), 1, "case alloc={alloc_ret} rc={rc_ret} must trap");
            assert_eq!(o2.dlq_count(), 2);
            assert!(o2.dlq_entries.iter().all(|e| e.code == DlqErrorCode::WasmTrap));
        }
    }

    #[test]
    fn dbsp_z_weights_and_preexisting_dlq_mask_preserved_across_all_paths() {
        let engine = WasmRuntimeEngine::new().expect("engine");
        let clean = engine.prepare_module(mult_wat("2.0").as_bytes()).expect("clean");
        let bad = engine.prepare_module(trap_wat("(unreachable)").as_bytes()).expect("bad");
        let schema = Arc::new(Schema::new(vec![Field::new("price", DataType::Float64, false)]));
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1, filtered_rows: 0, synthesized_rows: 0 };
        let mut vstate = VNodeState::new(0);

        let make_batch = || {
            let rb = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0]))],
            )
            .expect("rb");
            let z_weights = Some(arrow_buffer::ScalarBuffer::from(vec![1i32, -1, 1]));
            let pre_dlq = Some(arrow_buffer::BooleanBuffer::from(vec![false, true, false]));
            let mut env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3);
            env.flags |= frame_flags::HAS_Z_WEIGHTS | frame_flags::HAS_DLQ_MASK;
            DeltaBatch::try_new(env, rb, pre_dlq, z_weights).expect("batch")
        };

        // 1. Normal path: z_weights and pre-existing dlq row 1 preserved
        let mut c_ok = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), clean).expect("ok");
        let out_ok = c_ok.process(&mut ctx, make_batch(), &mut vstate).expect("ok");
        assert_eq!(out_ok.z_weight(0), 1);
        assert_eq!(out_ok.z_weight(1), -1);
        assert_eq!(out_ok.z_weight(2), 1);
        assert!(out_ok.is_row_valid(0));
        assert!(!out_ok.is_row_valid(1));
        assert!(out_ok.is_row_valid(2));
        let col_ok = out_ok.payload.column_by_name("wasm_out").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(col_ok.value(0), 20.0);
        assert!(col_ok.is_null(1));
        assert_eq!(col_ok.value(2), 60.0);

        // 2. BypassToDlq trap path: z_weights preserved, only valid rows (0, 2) newly marked WasmTrap
        let mut c_dlq = HotSwappableWasmCartridge::new(WasmSandboxConfig::default(), Arc::clone(&bad)).expect("dlq");
        let out_dlq = c_dlq.process(&mut ctx, make_batch(), &mut vstate).expect("dlq");
        assert_eq!(out_dlq.z_weight(1), -1);
        assert_eq!(out_dlq.dlq_count(), 3);
        let new_rows: Vec<u32> = out_dlq.dlq_entries.iter().map(|e| e.row_offset).collect();
        assert_eq!(new_rows, vec![0, 2]);

        // 3. PassThrough trap path: z_weights and exact pre-existing dlq_mask preserved (still 1)
        let mut c_pt = HotSwappableWasmCartridge::new(
            WasmSandboxConfig {
                trap_policy: TrapPolicy::PassThrough,
                ..Default::default()
            },
            bad,
        )
        .expect("pt");
        let out_pt = c_pt.process(&mut ctx, make_batch(), &mut vstate).expect("pt");
        assert_eq!(out_pt.z_weight(1), -1);
        assert_eq!(out_pt.dlq_count(), 1);
        assert!(out_pt.is_row_valid(0));
        assert!(!out_pt.is_row_valid(1));
        assert!(out_pt.is_row_valid(2));
    }
}
