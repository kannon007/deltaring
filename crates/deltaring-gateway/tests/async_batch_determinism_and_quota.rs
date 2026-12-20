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

#[test]
fn sync_executor_intra_batch_fifo_eviction_never_drops_paid_pass1_or_pass2_responses() {
    use deltaring_gateway::{SyncBatchCalloutExecutor, SyncBatchCalloutProvider};
    use serde_json::{Map, Value};

    struct ScoreProvider;
    impl SyncBatchCalloutProvider for ScoreProvider {
        fn call_json_batch(
            &self,
            _columns: &[String],
            items: &[Map<String, Value>],
            _output_type: OutputColumnType,
        ) -> Result<Vec<Option<CachedResponse>>, String> {
            Ok(items
                .iter()
                .map(|m| {
                    let sym = m.get("symbol").and_then(Value::as_str).unwrap_or("");
                    let num: f64 = sym.strip_prefix("SYM_").and_then(|s| s.parse().ok()).unwrap_or(0.0);
                    Some(CachedResponse::Float64(num * 10.0))
                })
                .collect())
        }
    }

    // Tiny L0 cache: max_entries = 2 << 12 unique keys in a single batch!
    let cache = Arc::new(L0DeterministicCache::new(2, 4096));
    // Pre-populate 2 Pass-1 hits: one for a +1 row ("PRE_PLUS") and one for a -1 retraction ("PRE_RET").
    cache.insert(canonical_symbol_hash("PRE_PLUS"), CachedResponse::Float64(777.0));
    cache.insert(canonical_symbol_hash("PRE_RET"), CachedResponse::Float64(888.0));

    let cfg = base_config(DegradePolicy::MarkDlq);
    let exec = SyncBatchCalloutExecutor::try_new(cfg, 4, Arc::new(ScoreProvider), Arc::clone(&cache))
        .expect("executor");

    let syms = vec![
        "PRE_PLUS", "PRE_RET",
        "SYM_1", "SYM_2", "SYM_3", "SYM_4", "SYM_5",
        "SYM_6", "SYM_7", "SYM_8", "SYM_9", "SYM_10",
    ];
    let weights = vec![1i32, -1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1];
    let payload = make_symbol_batch(&syms, false);
    let batch = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, syms.len() as u32),
        payload,
        None,
        Some(ScalarBuffer::from(weights)),
    )
    .unwrap();

    let out = exec.enrich_batch(batch).unwrap();
    // ZERO paid responses dropped to DLQ despite cache.max_entries == 2 evicting 10 entries mid-batch!
    assert!(out.dlq_mask.is_none(), "intra-batch FIFO eviction must NEVER drop paid responses to DLQ");
    assert!(out.dlq_entries.is_empty());
    assert_eq!(exec.metrics().degraded_rows, 0);
    assert_eq!(exec.metrics().billed_items, 10, "PRE_PLUS & PRE_RET must not be re-billed");
    assert!(cache.stats().evictions >= 10, "FIFO eviction should have occurred inside L0 cache");

    let scores = out
        .payload
        .column_by_name("score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(scores.value(0), 777.0);
    assert_eq!(scores.value(1), 888.0);
    for i in 1..=10usize {
        assert_eq!(scores.value(i + 1), (i as f64) * 10.0);
    }
}

