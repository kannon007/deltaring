use std::sync::Arc;

use arrow_array::{Float64Array, RecordBatch, StringViewArray};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use deltaring_gateway::{
    AsyncBatchConfig, CachedResponse, DegradePolicy, DeterministicCacheEnrichCartridge,
    InputHash128, L0DeterministicCache, OutputColumnType, SessionBudgetGuard,
};
use deltaring_core::{deterministic_hash64, DlqErrorCode, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{DeterministicRingRuntime, OperatorCartridge};

fn base_config(policy: DegradePolicy) -> AsyncBatchConfig {
    AsyncBatchConfig {
        input_columns: vec!["symbol".to_string()],
        output_column: "score".to_string(),
        output_type: OutputColumnType::Float64,
        max_in_flight_batches: 2,
        batch_timeout_ms: 200,
        max_session_calls: 100,
        max_session_items: 1_000,
        degrade_policy: policy,
    }
}

fn make_symbol_batch(symbols: &[&str], nullable: bool) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "symbol",
        DataType::Utf8View,
        nullable,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(StringViewArray::from(symbols.to_vec()))])
        .expect("symbol batch")
}

fn canonical_symbol_hash(symbol: &str) -> InputHash128 {
    let mut domain_buf = Vec::new();
    domain_buf.extend_from_slice(&1u32.to_le_bytes());
    domain_buf.extend_from_slice(&("symbol".len() as u32).to_le_bytes());
    domain_buf.extend_from_slice(b"symbol");
    let dt_tag = format!("{:?}", DataType::Utf8View);
    domain_buf.extend_from_slice(&(dt_tag.len() as u32).to_le_bytes());
    domain_buf.extend_from_slice(dt_tag.as_bytes());

    let mut domain_lo_buf = Vec::with_capacity(domain_buf.len() + 4);
    domain_lo_buf.extend_from_slice(b"LOv1");
    domain_lo_buf.extend_from_slice(&domain_buf);
    let hi = deterministic_hash64(&domain_buf);
    let lo = deterministic_hash64(&domain_lo_buf);

    let converter = RowConverter::new(vec![SortField::new(DataType::Utf8View)]).unwrap();
    let arr: arrow_array::ArrayRef = Arc::new(StringViewArray::from(vec![symbol]));
    let rows = converter.convert_columns(&[arr]).unwrap();
    let mut scratch = Vec::new();
    InputHash128::from_domain_and_row(hi, lo, rows.row(0).as_ref(), &mut scratch)
}

#[test]
fn l0_cache_fifo_tombstone_compaction_oversize_overwrite_and_checksum_codec() {
    // 1. Bounded FIFO eviction (max_entries = 3).
    let cache = L0DeterministicCache::new(3, 4096);
    let k1 = InputHash128 { hi: 1, lo: 11 };
    let k2 = InputHash128 { hi: 2, lo: 22 };
    let k3 = InputHash128 { hi: 3, lo: 33 };
    let k4 = InputHash128 { hi: 4, lo: 44 };

    cache.insert(k1, CachedResponse::Float64(1.25));
    cache.insert(k2, CachedResponse::Int64(-42));
    cache.insert(k3, CachedResponse::Utf8("alpha".to_string()));
    cache.insert(k4, CachedResponse::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF]));
    assert!(cache.get(k1).is_none(), "oldest FIFO entry k1 must be evicted");
    assert_eq!(cache.get(k2), Some(CachedResponse::Int64(-42)));
    assert_eq!(cache.get(k3), Some(CachedResponse::Utf8("alpha".to_string())));
    assert_eq!(
        cache.get(k4),
        Some(CachedResponse::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF]))
    );
    assert_eq!(cache.stats().evictions, 1);

    // 2. Repeated overwrite tombstone compaction + lossless binary roundtrip.
    let compact_cache = L0DeterministicCache::new(16, 4096);
    for i in 0..120i64 {
        compact_cache.insert(k1, CachedResponse::Int64(i));
    }
    compact_cache.insert(k2, CachedResponse::Null);
    compact_cache.insert(k3, CachedResponse::Float64(std::f64::consts::PI));
    assert_eq!(compact_cache.len(), 3);

    let wire = compact_cache.to_bytes();
    let restored = L0DeterministicCache::from_bytes(&wire).expect("valid snapshot");
    assert_eq!(restored.len(), 3);
    assert_eq!(restored.get(k1), Some(CachedResponse::Int64(119)));
    assert_eq!(restored.get(k2), Some(CachedResponse::Null));
    assert_eq!(
        restored.get(k3),
        Some(CachedResponse::Float64(std::f64::consts::PI))
    );

    // 3. Oversize overwrite MUST remove previous entry cleanly (no stale ghost value).
    let tight = L0DeterministicCache::new(4, 48);
    tight.insert(k1, CachedResponse::Float64(9.5)); // 24 + 8 = 32B <= 48B
    assert_eq!(tight.get(k1), Some(CachedResponse::Float64(9.5)));
    tight.insert(k1, CachedResponse::Binary(vec![7u8; 64])); // 24 + 64 = 88B > 48B
    assert!(tight.get(k1).is_none(), "oversize overwrite must evict prior value");
    assert_eq!(tight.stats().entries, 0);
    assert_eq!(tight.stats().used_bytes, 0);
    assert_eq!(tight.stats().evictions, 1);

    // 4. Checksum-first corruption & OOM-safe decoder rejection.
    let mut bad_crc = wire.clone();
    bad_crc[10] ^= 0xFF;
    assert!(L0DeterministicCache::from_bytes(&bad_crc).is_err());

    let mut bad_magic = wire.clone();
    bad_magic[0] = b'X';
    assert!(L0DeterministicCache::from_bytes(&bad_magic).is_err());

    let mut inflated = Vec::new();
    inflated.extend_from_slice(b"DAL0");
    inflated.extend_from_slice(&1u32.to_le_bytes());
    inflated.extend_from_slice(&u64::MAX.to_le_bytes());
    inflated.extend_from_slice(&u64::MAX.to_le_bytes());
    inflated.extend_from_slice(&1_000_000u64.to_le_bytes()); // claims 1M entries in 0B payload
    let crc = deterministic_hash64(&inflated);
    inflated.extend_from_slice(&crc.to_le_bytes());
    assert!(L0DeterministicCache::from_bytes(&inflated).is_err());

    // 5. Nullability-free InputHash128 domain equality (nullable=false vs nullable=true).
    let replay_cache = Arc::new(L0DeterministicCache::new(16, 4096));
    replay_cache.insert(canonical_symbol_hash("AAPL"), CachedResponse::Float64(42.5));
    let mut cfg = base_config(DegradePolicy::NullFallback);
    cfg.output_type = OutputColumnType::Float64;
    let b_non_null = make_symbol_batch(&["AAPL"], false);
    let b_nullable = make_symbol_batch(&["AAPL"], true);
    let mut cart = DeterministicCacheEnrichCartridge::try_new(cfg, Arc::clone(&replay_cache))
        .expect("valid cartridge");
    let mut ctx = deltaring_ring::EvalContext {
        epoch_id: 1,
        watermark_ts: 100,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let mut state = deltaring_state::VNodeState::default();
    let f1 =
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1), b_non_null, None, None)
            .unwrap();
    let f2 =
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 100, 1, 1), b_nullable, None, None)
            .unwrap();
    let o1 = cart.process(&mut ctx, f1, &mut state).unwrap();
    let o2 = cart.process(&mut ctx, f2, &mut state).unwrap();
    assert_eq!(replay_cache.stats().hits, 2);
    assert_eq!(replay_cache.stats().misses, 0);
    let s1 = o1
        .payload
        .column_by_name("score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    let s2 = o2
        .payload
        .column_by_name("score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(s1.value(0), 42.5);
    assert_eq!(s2.value(0), 42.5);
}

#[test]
fn session_budget_guard_atomic_ceiling_and_item_precheck() {
    let guard = SessionBudgetGuard::new(3, 5);
    assert!(guard.try_reserve(0), "zero items must not consume budget");
    assert_eq!(guard.snapshot().used_calls, 0);

    // Oversized request rejected by item pre-check without bumping used_calls.
    assert!(!guard.try_reserve(6));
    assert_eq!(guard.snapshot().used_calls, 0);
    assert_eq!(guard.snapshot().used_items, 0);
    assert_eq!(guard.snapshot().rejected_batches, 1);

    assert!(guard.try_reserve(2));
    assert!(guard.try_reserve(2));
    // Asking for 2 more exceeds max_items (5); must fail and preserve the 3rd call slot.
    assert!(!guard.try_reserve(2));
    assert_eq!(guard.snapshot().used_calls, 2);
    assert_eq!(guard.snapshot().used_items, 4);

    // Remaining 1 item & 1 call slot still succeeds.
    assert!(guard.try_reserve(1));
    assert!(guard.is_exhausted());
    assert!(!guard.try_reserve(1));

    let snap = guard.snapshot();
    assert_eq!(snap.used_calls, 3);
    assert_eq!(snap.used_items, 5);
    assert_eq!(snap.rejected_batches, 3);
}

#[test]
fn replay_cartridge_preserves_dlq_skips_retractions_and_validates_config() {
    // Config validation rejects empty, blank, colliding output_column, and zero guards.
    let mut bad = base_config(DegradePolicy::MarkDlq);
    bad.input_columns.clear();
    assert!(bad.validate().is_err());

    let mut bad = base_config(DegradePolicy::MarkDlq);
    bad.output_column = "symbol".to_string(); // collides with input_columns
    assert!(bad.validate().is_err());

    let mut bad = base_config(DegradePolicy::MarkDlq);
    bad.max_in_flight_batches = 0;
    assert!(bad.validate().is_err());

    let mut bad = base_config(DegradePolicy::MarkDlq);
    bad.batch_timeout_ms = 0;
    assert!(bad.validate().is_err());

    // Replay cartridge inside DeterministicRingRuntime preserves pre-existing DLQ, commits
    // cached retractions, and marks both uncached retraction misses and valid +1 misses with
    // ExternalCalloutDegraded.
    let cache = Arc::new(L0DeterministicCache::new(64, 8192));
    cache.insert(canonical_symbol_hash("RET_HIT"), CachedResponse::Float64(7.25));
    let cfg = base_config(DegradePolicy::MarkDlq);
    let cart = DeterministicCacheEnrichCartridge::try_new(cfg.clone(), Arc::clone(&cache))
        .expect("valid cartridge");
    assert_eq!(cart.contract().name, "deterministic_cache_enrich");
    assert!(cart.contract().is_deterministic);

    // 4 rows: row 0 = pre-existing DLQ, row 1 = cached -1 hit, row 2 = uncached -1 miss, row 3 = valid +1 miss.
    let payload = make_symbol_batch(&["BAD", "RET_HIT", "RET_MISS", "MISS"], false);
    let dlq_mask = BooleanBuffer::from(vec![true, false, false, false]);
    let weights = ScalarBuffer::from(vec![1i32, -1, -1, 1]);
    let qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 4),
        payload,
        Some(dlq_mask),
        Some(weights),
    )
    .expect("qbatch");

    let mut rt = DeterministicRingRuntime::new(None, vec![Box::new(cart)], None);
    rt.step_frame(qb).expect("data frame");
    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 2, 100, 1),
        Arc::new(Schema::empty()),
    );
    rt.step_frame(barrier).expect("barrier");

    assert_eq!(rt.sealed_ledgers().len(), 1);
    let ledger = rt.sealed_ledgers()[0];
    ledger.verify().expect("iron ledger balanced");
    assert_eq!(ledger.source_rows, 4);
    assert_eq!(ledger.sink_committed_rows, 1, "only cached retraction row 1 commits");
    assert_eq!(
        ledger.aux_dlq_rows, 3,
        "row 0 pre-existing DLQ + row 2 uncached retraction miss + row 3 +1 miss"
    );
    // Verify row 2 was explicitly marked with ExternalCalloutDegraded via direct cartridge call.
    let mut direct = DeterministicCacheEnrichCartridge::try_new(cfg, cache).unwrap();
    let payload2 = make_symbol_batch(&["BAD", "MISS"], false);
    let qb2 = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 3, 200, 1, 2),
        payload2,
        Some(BooleanBuffer::from(vec![true, false])),
        None,
    )
    .unwrap();
    let mut ctx = deltaring_ring::EvalContext {
        epoch_id: 1,
        watermark_ts: 200,
        filtered_rows: 0,
        synthesized_rows: 0,
    };
    let mut state = deltaring_state::VNodeState::default();
    let out = direct.process(&mut ctx, qb2, &mut state).unwrap();
    assert_eq!(out.dlq_entries.len(), 1, "pre-existing dirty row 0 must not be duplicated");
    assert_eq!(out.dlq_entries[0].row_offset, 1);
    assert_eq!(out.dlq_entries[0].code, DlqErrorCode::ExternalCalloutDegraded);
}

#[cfg(feature = "async-callout")]
mod async_tests {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use arrow_array::{Array, Float64Array};
    use deltaring_gateway::{AsyncBatchOperator, AsyncBatchProvider, BoxFuture};
    use deltaring_ring::{create_spsc_ring, slice_into_deltaring_frames};

    use super::*;

    struct DeterministicScoreProvider {
        calls: AtomicU64,
        items: AtomicU64,
        active: AtomicUsize,
        peak_active: AtomicUsize,
        delay_ms: u64,
        fail_err: bool,
        wrong_len: bool,
    }

    impl DeterministicScoreProvider {
        fn new(delay_ms: u64) -> Self {
            Self {
                calls: AtomicU64::new(0),
                items: AtomicU64::new(0),
                active: AtomicUsize::new(0),
                peak_active: AtomicUsize::new(0),
                delay_ms,
                fail_err: false,
                wrong_len: false,
            }
        }
    }

    impl AsyncBatchProvider for DeterministicScoreProvider {
        fn call_batch(
            &self,
            keys: Vec<Vec<u8>>,
        ) -> BoxFuture<'_, Result<Vec<CachedResponse>, String>> {
            Box::pin(async move {
                let cur = self.active.fetch_add(1, Ordering::AcqRel) + 1;
                self.peak_active.fetch_max(cur, Ordering::AcqRel);
                self.calls.fetch_add(1, Ordering::Relaxed);
                self.items.fetch_add(keys.len() as u64, Ordering::Relaxed);

                if self.delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
                }
                self.active.fetch_sub(1, Ordering::AcqRel);

                if self.fail_err {
                    return Err("upstream 503".to_string());
                }
                if self.wrong_len {
                    return Ok(vec![CachedResponse::Float64(0.0); keys.len().saturating_sub(1)]);
                }

                let out = keys
                    .into_iter()
                    .map(|k| {
                        let h = deterministic_hash64(&k);
                        CachedResponse::Float64(((h % 10_000) as f64) / 100.0)
                    })
                    .collect();
                Ok(out)
            })
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dedup_intra_batch_cross_batch_retraction_parity_and_control_passthrough() {
        let provider = Arc::new(DeterministicScoreProvider::new(0));
        let cache = Arc::new(L0DeterministicCache::new(128, 65_536));
        let op = AsyncBatchOperator::try_new(
            base_config(DegradePolicy::MarkDlq),
            Arc::clone(&provider),
            Arc::clone(&cache),
        )
        .expect("operator");

        // Control frames pass through untouched with 0 API calls.
        let wm_ctrl = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 1, 1, 0, 1, 500, 1),
            Arc::new(Schema::empty()),
        );
        let out_ctrl = op.enrich_batch(wm_ctrl).await.unwrap();
        assert_eq!(out_ctrl.envelope.kind, FrameKind::WatermarkHeartbeat);
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);

        // 0-row Data frame attaches 0-row nullable output column with 0 API calls.
        let empty_payload = make_symbol_batch(&[], false);
        let empty_qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 500, 1, 0),
            empty_payload,
            None,
            None,
        )
        .unwrap();
        let out_empty = op.enrich_batch(empty_qb).await.unwrap();
        assert_eq!(out_empty.num_rows(), 0);
        assert!(out_empty.payload.schema().field_with_name("score").unwrap().is_nullable());
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);

        // Batch 1: AAPL (+1), AAPL (+1 dup), AAPL (-1 same-batch retraction), BAD (dlq=1), MSFT (-1 unseen).
        let payload = make_symbol_batch(&["AAPL", "AAPL", "AAPL", "BAD", "MSFT"], false);
        let dlq = BooleanBuffer::from(vec![false, false, false, true, false]);
        let weights = ScalarBuffer::from(vec![1i32, 1, -1, 1, -1]);
        let qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 3, 500, 1, 5),
            payload,
            Some(dlq),
            Some(weights),
        )
        .unwrap();
        let enriched = op.enrich_batch(qb).await.unwrap();

        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.items.load(Ordering::Relaxed), 1, "only 1 unique valid +1 key AAPL");
        let scores = enriched
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(!scores.is_null(0));
        assert_eq!(scores.value(0), scores.value(1));
        assert_eq!(
            scores.value(0),
            scores.value(2),
            "Stage 3 deferred retraction lookup must resolve same-batch -1 AAPL from cache"
        );
        assert!(scores.is_null(3), "dlq=1 row emits NULL");
        assert!(scores.is_null(4), "unseen retraction MSFT emits NULL and degrades to DLQ");
        assert_eq!(
            enriched.dlq_count(),
            2,
            "row 3 pre-existing DLQ + row 4 unseen retraction miss"
        );
        assert_eq!(enriched.dlq_entries.len(), 1);
        assert_eq!(enriched.dlq_entries[0].row_offset, 4);
        assert_eq!(
            enriched.dlq_entries[0].code,
            DlqErrorCode::ExternalCalloutDegraded
        );

        // Batch 2 (nullable=true schema): AAPL must hit cache with 0 provider calls!
        let qb2 = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 4, 600, 1, 1),
            make_symbol_batch(&["AAPL"], true),
            None,
            None,
        )
        .unwrap();
        let enriched2 = op.enrich_batch(qb2).await.unwrap();
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1, "cross-batch + nullable=true cache hit");
        let scores2 = enriched2
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(scores2.value(0), scores.value(0));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_flood_enforces_max_in_flight_and_post_permit_cache_recheck() {
        let provider = Arc::new(DeterministicScoreProvider::new(15));
        let cache = Arc::new(L0DeterministicCache::new(1024, 1 << 20));
        let mut cfg = base_config(DegradePolicy::MarkDlq);
        cfg.max_in_flight_batches = 2;
        cfg.batch_timeout_ms = 2_000;
        let op = Arc::new(AsyncBatchOperator::try_new(cfg, Arc::clone(&provider), cache).unwrap());

        // 16 concurrent batches with distinct keys -> peak active calls MUST stay <= 2.
        let mut handles = Vec::new();
        for i in 0..16usize {
            let op_cl = Arc::clone(&op);
            handles.push(tokio::spawn(async move {
                let sym = format!("SYM_{i:02}");
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i as u64, 100, 1, 1),
                    make_symbol_batch(&[sym.as_str()], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        for h in handles {
            let res = h.await.unwrap();
            assert_eq!(res.dlq_count(), 0);
        }
        assert!(
            provider.peak_active.load(Ordering::Acquire) <= 2,
            "observed peak concurrency {} exceeded max_in_flight_batches=2",
            provider.peak_active.load(Ordering::Acquire)
        );

        // Post-permit cache re-check: 8 concurrent batches requesting the SAME key with
        // max_in_flight_batches = 1 must bill at most 1 item!
        let p2 = Arc::new(DeterministicScoreProvider::new(20));
        let c2 = Arc::new(L0DeterministicCache::new(128, 65_536));
        let mut cfg2 = base_config(DegradePolicy::MarkDlq);
        cfg2.max_in_flight_batches = 1;
        cfg2.batch_timeout_ms = 2_000;
        let op2 = Arc::new(AsyncBatchOperator::try_new(cfg2, Arc::clone(&p2), c2).unwrap());
        let mut h2 = Vec::new();
        for i in 0..8usize {
            let op_cl = Arc::clone(&op2);
            h2.push(tokio::spawn(async move {
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i as u64, 100, 1, 1),
                    make_symbol_batch(&["SHARED_KEY"], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        for h in h2 {
            assert_eq!(h.await.unwrap().dlq_count(), 0);
        }
        assert_eq!(p2.calls.load(Ordering::Relaxed), 1, "post-permit cache recheck prevents double-billing");
        assert_eq!(p2.items.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timeout_provider_error_and_len_mismatch_degrade_with_iron_ledger() {
        // 1. Timeout degradation (batch_timeout_ms = 20 vs 150ms slow provider).
        let slow_provider = Arc::new(DeterministicScoreProvider::new(150));
        let mut cfg_to = base_config(DegradePolicy::MarkDlq);
        cfg_to.batch_timeout_ms = 20;
        let op_to = AsyncBatchOperator::try_new(
            cfg_to,
            slow_provider,
            Arc::new(L0DeterministicCache::new(32, 4096)),
        )
        .unwrap();

        let qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2),
            make_symbol_batch(&["SLOW_A", "SLOW_B"], false),
            None,
            None,
        )
        .unwrap();
        let out_to = op_to.enrich_batch(qb).await.expect("timeout degrades, never aborts");
        assert_eq!(out_to.dlq_count(), 2);
        assert!(out_to
            .dlq_entries
            .iter()
            .all(|e| e.code == DlqErrorCode::ExternalCalloutDegraded));
        assert_eq!(op_to.metrics().timeout_batches, 1);

        // 2. Provider error degradation -> verify balanced Iron Ledger in DeterministicRingRuntime.
        let mut err_p = DeterministicScoreProvider::new(0);
        err_p.fail_err = true;
        let op_err = AsyncBatchOperator::try_new(
            base_config(DegradePolicy::MarkDlq),
            Arc::new(err_p),
            Arc::new(L0DeterministicCache::new(32, 4096)),
        )
        .unwrap();
        let qb_err = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 100, 1, 2),
            make_symbol_batch(&["ERR_A", "ERR_B"], false),
            None,
            None,
        )
        .unwrap();
        let out_err = op_err.enrich_batch(qb_err).await.unwrap();
        assert_eq!(op_err.metrics().provider_error_batches, 1);
        assert_eq!(out_err.dlq_count(), 2);

        let mut rt = DeterministicRingRuntime::new(None, vec![], None);
        rt.step_frame(out_to).unwrap();
        rt.step_frame(out_err).unwrap();
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 3, 100, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();
        rt.sealed_ledgers()[0].verify().unwrap();
        assert_eq!(rt.sealed_ledgers()[0].source_rows, 4);
        assert_eq!(rt.sealed_ledgers()[0].aux_dlq_rows, 4);

        // 3. Length mismatch with NullFallback -> 0 DLQ rows, all NULL outputs.
        let mut bad_len_p = DeterministicScoreProvider::new(0);
        bad_len_p.wrong_len = true;
        let op_null = AsyncBatchOperator::try_new(
            base_config(DegradePolicy::NullFallback),
            Arc::new(bad_len_p),
            Arc::new(L0DeterministicCache::new(32, 4096)),
        )
        .unwrap();
        let qb_len = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 4, 100, 1, 2),
            make_symbol_batch(&["LEN_A", "LEN_B"], false),
            None,
            None,
        )
        .unwrap();
        let out_null = op_null.enrich_batch(qb_len).await.unwrap();
        assert_eq!(out_null.dlq_count(), 0);
        let arr = out_null
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(arr.null_count(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn hard_session_quota_ceiling_under_10x_overload() {
        let provider = Arc::new(DeterministicScoreProvider::new(2));
        let mut cfg = base_config(DegradePolicy::MarkDlq);
        cfg.max_in_flight_batches = 4;
        cfg.max_session_calls = 3;
        cfg.max_session_items = 5;
        let op = Arc::new(
            AsyncBatchOperator::try_new(
                cfg,
                Arc::clone(&provider),
                Arc::new(L0DeterministicCache::new(1024, 1 << 20)),
            )
            .unwrap(),
        );

        let mut handles = Vec::new();
        for i in 0..30usize {
            let op_cl = Arc::clone(&op);
            handles.push(tokio::spawn(async move {
                let s1 = format!("K_{i}_A");
                let s2 = format!("K_{i}_B");
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i as u64, 100, 1, 2),
                    make_symbol_batch(&[s1.as_str(), s2.as_str()], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }

        let mut rt = DeterministicRingRuntime::new(None, vec![], None);
        for h in handles {
            rt.step_frame(h.await.unwrap()).unwrap();
        }
        rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 99, 100, 1),
            Arc::new(Schema::empty()),
        ))
        .unwrap();

        assert!(provider.calls.load(Ordering::Relaxed) <= 3);
        assert!(provider.items.load(Ordering::Relaxed) <= 5);
        let snap = op.budget().snapshot();
        assert!(snap.used_calls <= 3);
        assert!(snap.used_items <= 5);
        assert!(op.metrics().quota_denied_batches > 0);
        rt.sealed_ledgers()[0].verify().unwrap();
        assert_eq!(rt.sealed_ledgers()[0].source_rows, 60);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn e2e_live_recording_to_offline_replay_bit_exact_parquet_and_ledger() {
        // Build 256 deterministic rows with repeated symbols, retractions (-1), and 16 distinct keys.
        let total_rows = 256usize;
        let symbols: Vec<String> = (0..total_rows).map(|i| format!("TICK_{:02}", i % 16)).collect();
        let sym_refs: Vec<&str> = symbols.iter().map(String::as_str).collect();
        let weights: Vec<i32> = (0..total_rows)
            .map(|i| if i >= 32 && i % 7 == 0 { -1 } else { 1 })
            .collect();
        let full_payload = make_symbol_batch(&sym_refs, false);
        let base_env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, total_rows as u32);

        let cfg = base_config(DegradePolicy::MarkDlq);
        let provider = Arc::new(DeterministicScoreProvider::new(0));
        let live_cache = Arc::new(L0DeterministicCache::new(1024, 1 << 20));
        let op = Arc::new(
            AsyncBatchOperator::try_new(cfg.clone(), Arc::clone(&provider), Arc::clone(&live_cache))
                .unwrap(),
        );

        // Live path: slice at batch=64, push via SPSC ring with tight capacity=4 (backpressure!).
        let live_frames = slice_into_deltaring_frames(base_env, &full_payload, Some(&weights), 64)
            .expect("live frames");
        let (mut ring_tx, mut ring_rx) = create_spsc_ring(4);
        let op_prod = Arc::clone(&op);
        let producer_task = tokio::spawn(async move {
            for frame in live_frames {
                op_prod.enrich_and_push(frame, &mut ring_tx).await.unwrap();
            }
            let barrier = DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 999, 1_000, 1),
                Arc::new(Schema::empty()),
            );
            op_prod.enrich_and_push(barrier, &mut ring_tx).await.unwrap();
        });

        let mut live_rt = DeterministicRingRuntime::new(None, vec![], Some("score".to_string()));
        while live_rt.sealed_ledgers().is_empty() {
            let drained = live_rt.drain_spsc(&mut ring_rx).unwrap();
            if drained == 0 {
                tokio::task::yield_now().await;
            }
        }
        producer_task.await.unwrap();
        assert_eq!(provider.items.load(Ordering::Relaxed), 16, "only 16 unique keys ever billed");

        // Serialize L0 cache -> restore into a completely fresh cache for offline replay.
        let snapshot_bytes = live_cache.to_bytes();
        let restored_cache = Arc::new(L0DeterministicCache::from_bytes(&snapshot_bytes).unwrap());

        let run_replay = |chunk_rows: usize| {
            let cart = DeterministicCacheEnrichCartridge::try_new(
                cfg.clone(),
                Arc::clone(&restored_cache),
            )
            .unwrap();
            let mut rt = DeterministicRingRuntime::new(
                None,
                vec![Box::new(cart)],
                Some("score".to_string()),
            );
            let frames =
                slice_into_deltaring_frames(base_env, &full_payload, Some(&weights), chunk_rows)
                    .unwrap();
            for frame in frames {
                rt.step_frame(frame).unwrap();
            }
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 999, 1_000, 1),
                Arc::new(Schema::empty()),
            ))
            .unwrap();
            rt
        };

        let replay_64 = run_replay(64);
        let replay_16k = run_replay(16_384);

        let live_pq = live_rt.export_committed_parquet().unwrap();
        let pq_64 = replay_64.export_committed_parquet().unwrap();
        let pq_16k = replay_16k.export_committed_parquet().unwrap();

        assert_eq!(live_pq, pq_64, "Live vs Replay(batch=64) must be 100% byte-for-bit equal");
        assert_eq!(pq_64, pq_16k, "Replay(batch=64) vs Replay(batch=16,384) must be 100% byte-for-bit equal");
        assert_eq!(live_rt.sealed_ledgers(), replay_64.sealed_ledgers());
        assert_eq!(replay_64.sealed_ledgers(), replay_16k.sealed_ledgers());
        live_rt.sealed_ledgers()[0].verify().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_flight_coalesces_concurrent_same_key_under_multi_in_flight() {
        let provider = Arc::new(DeterministicScoreProvider::new(40));
        let cache = Arc::new(L0DeterministicCache::new(128, 65_536));
        let mut cfg = base_config(DegradePolicy::MarkDlq);
        cfg.max_in_flight_batches = 4;
        cfg.batch_timeout_ms = 2_000;
        let op = Arc::new(AsyncBatchOperator::try_new(cfg, Arc::clone(&provider), cache).unwrap());

        let mut handles = Vec::new();
        for i in 0..8usize {
            let op_cl = Arc::clone(&op);
            handles.push(tokio::spawn(async move {
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i as u64, 100, 1, 1),
                    make_symbol_batch(&["BTC"], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }

        let mut expected_score = None;
        for h in handles {
            let out = h.await.unwrap();
            assert_eq!(out.dlq_count(), 0);
            let scores = out
                .payload
                .column_by_name("score")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap();
            assert!(!scores.is_null(0));
            let v = scores.value(0);
            match expected_score {
                None => expected_score = Some(v),
                Some(exp) => assert_eq!(v, exp),
            }
        }
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(provider.items.load(Ordering::Relaxed), 1);
        assert_eq!(op.metrics().provider_calls, 1);
        assert_eq!(op.metrics().billed_items, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_flight_coalesces_under_max_session_calls_1_and_quota_denial_parity() {
        // 1. max_session_calls == 1 with 2 concurrent tasks requesting "ETH": task 2 coalesces
        //    onto task 1's single-flight leader and succeeds with 0 quota rejections.
        let provider = Arc::new(DeterministicScoreProvider::new(50));
        let mut cfg = base_config(DegradePolicy::MarkDlq);
        cfg.max_in_flight_batches = 4;
        cfg.max_session_calls = 1;
        cfg.max_session_items = 10;
        cfg.batch_timeout_ms = 2_000;
        let op = Arc::new(
            AsyncBatchOperator::try_new(
                cfg,
                Arc::clone(&provider),
                Arc::new(L0DeterministicCache::new(64, 16_384)),
            )
            .unwrap(),
        );

        let mut pair = Vec::new();
        for i in 0..2u64 {
            let op_cl = Arc::clone(&op);
            pair.push(tokio::spawn(async move {
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i, 100, 1, 1),
                    make_symbol_batch(&["ETH"], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        let r0 = pair.remove(0).await.unwrap();
        let r1 = pair.remove(0).await.unwrap();
        assert_eq!(r0.dlq_count(), 0);
        assert_eq!(r1.dlq_count(), 0);
        let s0 = r0
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0);
        let s1 = r1
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0);
        assert_eq!(s0, s1);
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(op.budget().snapshot().rejected_batches, 0);
        assert_eq!(op.metrics().quota_denied_batches, 0);

        // 2. Under distinct-key quota overflow, budget.rejected_batches == metrics.quota_denied_batches.
        let mut overflow = Vec::new();
        for i in 0..10usize {
            let op_cl = Arc::clone(&op);
            overflow.push(tokio::spawn(async move {
                let sym = format!("OVER_{i}");
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, 100 + i as u64, 100, 1, 1),
                    make_symbol_batch(&[sym.as_str()], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        for h in overflow {
            let out = h.await.unwrap();
            assert_eq!(out.dlq_count(), 1);
        }
        assert_eq!(op.budget().snapshot().rejected_batches, 10);
        assert_eq!(
            op.budget().snapshot().rejected_batches,
            op.metrics().quota_denied_batches
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn causal_retraction_before_insert_fifo_eviction_immunity_and_evicted_dlq() {
        let cfg = base_config(DegradePolicy::MarkDlq);
        let base_env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 128);

        // 1. 128-row stream with (-1, "X") at row 10, (+1, "X") at row 70, (-1, "X") at row 100.
        //    Live(batch=64) MUST match Live(batch=16,384) bit-for-bit (row 10 causally degrades
        //    in BOTH, while rows 70 & 100 commit identically).
        let mut syms: Vec<&str> = vec!["FILL"; 128];
        let mut weights: Vec<i32> = vec![1; 128];
        syms[10] = "X";
        weights[10] = -1;
        syms[70] = "X";
        weights[70] = 1;
        syms[100] = "X";
        weights[100] = -1;
        let payload = make_symbol_batch(&syms, false);

        let run_live = |chunk_rows: usize| {
            let cfg_cl = cfg.clone();
            let payload_cl = payload.clone();
            let weights_cl = weights.clone();
            async move {
                let provider = Arc::new(DeterministicScoreProvider::new(0));
                let cache = Arc::new(L0DeterministicCache::new(128, 65_536));
                let op = AsyncBatchOperator::try_new(cfg_cl, provider, Arc::clone(&cache)).unwrap();
                let mut rt = DeterministicRingRuntime::new(None, vec![], Some("score".to_string()));
                let frames =
                    slice_into_deltaring_frames(base_env, &payload_cl, Some(&weights_cl), chunk_rows)
                        .unwrap();
                for f in frames {
                    let enriched = op.enrich_batch(f).await.unwrap();
                    rt.step_frame(enriched).unwrap();
                }
                rt.step_frame(DeltaBatch::new_control(
                    FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 999, 1_000, 1),
                    Arc::new(Schema::empty()),
                ))
                .unwrap();
                (rt, cache)
            }
        };

        let (live_64, live_cache_64) = run_live(64).await;
        let (live_16k, _) = run_live(16_384).await;
        assert_eq!(
            live_64.export_committed_parquet().unwrap(),
            live_16k.export_committed_parquet().unwrap(),
            "Live(batch=64) and Live(batch=16,384) must be 100% bit-exact for -1 before +1"
        );
        assert_eq!(live_64.sealed_ledgers(), live_16k.sealed_ledgers());
        assert_eq!(live_64.sealed_ledgers()[0].aux_dlq_rows, 1);

        let run_replay = |cache: &Arc<L0DeterministicCache>,
                          pay: &RecordBatch,
                          w: &[i32],
                          chunk_rows: usize| {
            let cart = DeterministicCacheEnrichCartridge::try_new(cfg.clone(), Arc::clone(cache))
                .unwrap();
            let mut rt =
                DeterministicRingRuntime::new(None, vec![Box::new(cart)], Some("score".to_string()));
            let frames = slice_into_deltaring_frames(base_env, pay, Some(w), chunk_rows).unwrap();
            for f in frames {
                rt.step_frame(f).unwrap();
            }
            rt.step_frame(DeltaBatch::new_control(
                FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 999, 1_000, 1),
                Arc::new(Schema::empty()),
            ))
            .unwrap();
            rt
        };

        let rep_64 = run_replay(&live_cache_64, &payload, &weights, 64);
        let rep_16k = run_replay(&live_cache_64, &payload, &weights, 16_384);
        assert_eq!(
            rep_64.export_committed_parquet().unwrap(),
            rep_16k.export_committed_parquet().unwrap()
        );
        assert_eq!(rep_64.sealed_ledgers(), rep_16k.sealed_ledgers());

        // 2. 4-way bit-exactness across 64-row boundary with causal (+1 -> -1) and unseen (-1).
        let mut syms4: Vec<&str> = vec!["FILL"; 128];
        let mut weights4: Vec<i32> = vec![1; 128];
        syms4[10] = "A";
        weights4[10] = 1;
        syms4[20] = "NEVER_SEEN";
        weights4[20] = -1;
        syms4[70] = "A";
        weights4[70] = -1;
        syms4[100] = "NEVER_SEEN";
        weights4[100] = -1;
        let pay4 = make_symbol_batch(&syms4, false);

        let run_live4 = |chunk_rows: usize| {
            let cfg_cl = cfg.clone();
            let pay_cl = pay4.clone();
            let w_cl = weights4.clone();
            async move {
                let provider = Arc::new(DeterministicScoreProvider::new(0));
                let cache = Arc::new(L0DeterministicCache::new(128, 65_536));
                let op = AsyncBatchOperator::try_new(cfg_cl, provider, Arc::clone(&cache)).unwrap();
                let mut rt = DeterministicRingRuntime::new(None, vec![], Some("score".to_string()));
                for f in slice_into_deltaring_frames(base_env, &pay_cl, Some(&w_cl), chunk_rows)
                    .unwrap()
                {
                    rt.step_frame(op.enrich_batch(f).await.unwrap()).unwrap();
                }
                rt.step_frame(DeltaBatch::new_control(
                    FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 999, 1_000, 1),
                    Arc::new(Schema::empty()),
                ))
                .unwrap();
                (rt, cache)
            }
        };

        let (l4_64, c4) = run_live4(64).await;
        let (l4_16k, _) = run_live4(16_384).await;
        let r4_64 = run_replay(&c4, &pay4, &weights4, 64);
        let r4_16k = run_replay(&c4, &pay4, &weights4, 16_384);
        let pq_l64 = l4_64.export_committed_parquet().unwrap();
        assert_eq!(pq_l64, l4_16k.export_committed_parquet().unwrap());
        assert_eq!(pq_l64, r4_64.export_committed_parquet().unwrap());
        assert_eq!(pq_l64, r4_16k.export_committed_parquet().unwrap());
        assert_eq!(l4_64.sealed_ledgers(), l4_16k.sealed_ledgers());
        assert_eq!(l4_64.sealed_ledgers(), r4_64.sealed_ledgers());
        assert_eq!(l4_64.sealed_ledgers(), r4_16k.sealed_ledgers());
        assert_eq!(l4_64.sealed_ledgers()[0].aux_dlq_rows, 2);

        // 3. Stage 1 FIFO-eviction immunity for pre-cached (-1, "HOT") + evicted retraction DLQ.
        let tiny_cache = Arc::new(L0DeterministicCache::new(2, 4096));
        tiny_cache.insert(canonical_symbol_hash("HOT"), CachedResponse::Float64(99.5));
        let op_tiny = AsyncBatchOperator::try_new(
            cfg.clone(),
            Arc::new(DeterministicScoreProvider::new(0)),
            Arc::clone(&tiny_cache),
        )
        .unwrap();

        // Same batch: row 0 is pre-cached (-1, "HOT"); rows 1..=3 are (+1) misses that FIFO-evict "HOT".
        let qb_evict = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 10, 2_000, 1, 4),
            make_symbol_batch(&["HOT", "EV1", "EV2", "EV3"], false),
            None,
            Some(ScalarBuffer::from(vec![-1i32, 1, 1, 1])),
        )
        .unwrap();
        let out_evict = op_tiny.enrich_batch(qb_evict).await.unwrap();
        assert_eq!(out_evict.dlq_count(), 0, "pre-cached -1 resolved in Stage 1 before FIFO eviction");
        let scores = out_evict
            .payload
            .column_by_name("score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(scores.value(0), 99.5);

        // Next batch: "HOT" is now evicted, so (-1, "HOT") MUST route to ExternalCalloutDegraded.
        let qb_after = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 11, 2_000, 1, 1),
            make_symbol_batch(&["HOT"], false),
            None,
            Some(ScalarBuffer::from(vec![-1i32])),
        )
        .unwrap();
        let out_after = op_tiny.enrich_batch(qb_after).await.unwrap();
        assert_eq!(out_after.dlq_count(), 1);
        assert_eq!(out_after.dlq_entries.len(), 1);
        assert_eq!(
            out_after.dlq_entries[0].code,
            DlqErrorCode::ExternalCalloutDegraded
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ascending_dlq_entries_on_grouped_misses_and_type_mismatch_metrics() {
        // 1. Interleaved grouped misses must produce strictly ascending dlq_entries.
        let mut err_p = DeterministicScoreProvider::new(0);
        err_p.fail_err = true;
        let op_err = AsyncBatchOperator::try_new(
            base_config(DegradePolicy::MarkDlq),
            Arc::new(err_p),
            Arc::new(L0DeterministicCache::new(64, 8192)),
        )
        .unwrap();

        let qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 5),
            make_symbol_batch(&["K_A", "K_B", "K_A", "K_C", "K_B"], false),
            None,
            None,
        )
        .unwrap();
        let out = op_err.enrich_batch(qb).await.unwrap();
        let offsets: Vec<u32> = out.dlq_entries.iter().map(|e| e.row_offset).collect();
        assert_eq!(offsets, vec![0, 1, 2, 3, 4]);
        assert!(out
            .dlq_entries
            .iter()
            .all(|e| e.code == DlqErrorCode::ExternalCalloutDegraded));
        assert_eq!(op_err.metrics().degraded_rows, 5);

        // 2. Type-mismatched cache hit increments metrics.degraded_rows and marks DLQ.
        let bad_cache = Arc::new(L0DeterministicCache::new(64, 8192));
        bad_cache.insert(
            canonical_symbol_hash("MISMATCH"),
            CachedResponse::Utf8("not_a_float".to_string()),
        );
        let op_mm = AsyncBatchOperator::try_new(
            base_config(DegradePolicy::MarkDlq),
            Arc::new(DeterministicScoreProvider::new(0)),
            bad_cache,
        )
        .unwrap();

        let qb_mm = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 100, 1, 1),
            make_symbol_batch(&["MISMATCH"], false),
            None,
            None,
        )
        .unwrap();
        let out_mm = op_mm.enrich_batch(qb_mm).await.unwrap();
        assert_eq!(out_mm.dlq_count(), 1);
        assert_eq!(out_mm.dlq_entries.len(), 1);
        assert_eq!(out_mm.dlq_entries[0].row_offset, 0);
        assert_eq!(
            out_mm.dlq_entries[0].code,
            DlqErrorCode::ExternalCalloutDegraded
        );
        assert_eq!(op_mm.metrics().degraded_rows, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_flight_direct_broadcast_timeout_oversize_and_replay_control_passthrough() {
        // 1. Leader timeout with 8 concurrent batches for the SAME key -> 1 provider call, all 8 degrade in 1 round!
        let slow_provider = Arc::new(DeterministicScoreProvider::new(150));
        let mut cfg_to = base_config(DegradePolicy::MarkDlq);
        cfg_to.max_in_flight_batches = 4;
        cfg_to.batch_timeout_ms = 30;
        let op_to = Arc::new(
            AsyncBatchOperator::try_new(
                cfg_to,
                Arc::clone(&slow_provider),
                Arc::new(L0DeterministicCache::new(64, 4096)),
            )
            .unwrap(),
        );
        let mut handles_to = Vec::new();
        for i in 0..8u64 {
            let op_cl = Arc::clone(&op_to);
            handles_to.push(tokio::spawn(async move {
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i, 100, 1, 1),
                    make_symbol_batch(&["TIMEOUT_KEY"], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        for h in handles_to {
            let out = h.await.unwrap();
            assert_eq!(out.dlq_count(), 1);
            assert_eq!(out.dlq_entries[0].code, DlqErrorCode::ExternalCalloutDegraded);
        }
        assert_eq!(
            slow_provider.calls.load(Ordering::Relaxed),
            1,
            "8 concurrent batches must coalesce onto 1 leader call even on timeout"
        );

        // 2. Oversize response for L0 cache (max_bytes = 8 < 32B Float64 entry):
        //    8 concurrent batches MUST still coalesce onto 1 provider call and ALL receive the valid value!
        let provider_ov = Arc::new(DeterministicScoreProvider::new(40));
        let mut cfg_ov = base_config(DegradePolicy::MarkDlq);
        cfg_ov.max_in_flight_batches = 4;
        cfg_ov.batch_timeout_ms = 2_000;
        let tiny_cache = Arc::new(L0DeterministicCache::new(64, 8));
        let op_ov = Arc::new(
            AsyncBatchOperator::try_new(cfg_ov, Arc::clone(&provider_ov), Arc::clone(&tiny_cache))
                .unwrap(),
        );
        let mut handles_ov = Vec::new();
        for i in 0..8u64 {
            let op_cl = Arc::clone(&op_ov);
            handles_ov.push(tokio::spawn(async move {
                let qb = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1, 1, 0, i, 100, 1, 1),
                    make_symbol_batch(&["OVERSIZE_KEY"], false),
                    None,
                    None,
                )
                .unwrap();
                op_cl.enrich_batch(qb).await.unwrap()
            }));
        }
        let mut expected = None;
        for h in handles_ov {
            let out = h.await.unwrap();
            assert_eq!(out.dlq_count(), 0);
            let v = out
                .payload
                .column_by_name("score")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(0);
            match expected {
                None => expected = Some(v),
                Some(exp) => assert_eq!(v, exp),
            }
        }
        assert_eq!(tiny_cache.len(), 0, "entry exceeded max_bytes=8 so L0 cache remained empty");
        assert_eq!(
            provider_ov.calls.load(Ordering::Relaxed),
            1,
            "direct broadcast must coalesce all 8 batches onto 1 call even when L0 cache rejects oversize entry"
        );

        // 3. DeterministicCacheEnrichCartridge passes control frames through untouched.
        let mut cart = DeterministicCacheEnrichCartridge::try_new(
            base_config(DegradePolicy::MarkDlq),
            Arc::new(L0DeterministicCache::new(16, 4096)),
        )
        .unwrap();
        let mut ctx = deltaring_ring::EvalContext {
            epoch_id: 1,
            watermark_ts: 100,
            filtered_rows: 0,
            synthesized_rows: 0,
        };
        let mut state = deltaring_state::VNodeState::default();
        let ctrl = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 1, 1, 0, 1, 100, 1),
            Arc::new(Schema::empty()),
        );
        let out_ctrl = cart.process(&mut ctx, ctrl, &mut state).unwrap();
        assert_eq!(out_ctrl.envelope.kind, FrameKind::WatermarkHeartbeat);
        assert_eq!(out_ctrl.payload.num_columns(), 0);
    }
}
