use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use deltaring_connector::{
    ChunkPlanner, DbLogConfig, DbLogCursor, DbLogError, DbLogWatermarkMachine, WalMutation,
    WatermarkBound,
};
use deltaring_core::{DlqErrorCode, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{slice_into_deltaring_frames, DeterministicRingRuntime};

type PkTuple = (i64, String);

fn orders_schema(pk_nullable: bool) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Int64, pk_nullable),
        Field::new("order_id", DataType::Utf8View, pk_nullable),
        Field::new("amount", DataType::Float64, false),
    ]))
}

fn default_config() -> DbLogConfig {
    DbLogConfig {
        pipeline_id: 7,
        table_id: 42,
        vnode_id: 3,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: vec!["tenant_id".to_string(), "order_id".to_string()],
        min_chunk_rows: 64,
        max_chunk_rows: 1024,
        initial_chunk_rows: 256,
        target_chunk_bytes: 32 * 1024,
        target_chunk_delta_ts: 500,
    }
}

fn make_rows(rows: &[(i64, &str, f64)]) -> RecordBatch {
    let tenants: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let orders: Vec<&str> = rows.iter().map(|r| r.1).collect();
    let amounts: Vec<f64> = rows.iter().map(|r| r.2).collect();
    RecordBatch::try_new(
        orders_schema(false),
        vec![
            Arc::new(Int64Array::from(tenants)),
            Arc::new(StringViewArray::from(orders)),
            Arc::new(Float64Array::from(amounts)),
        ],
    )
    .expect("valid batch")
}

fn make_nullable_rows(rows: &[(Option<i64>, Option<&str>, f64)]) -> RecordBatch {
    let tenants: Vec<Option<i64>> = rows.iter().map(|r| r.0).collect();
    let orders: Vec<Option<&str>> = rows.iter().map(|r| r.1).collect();
    let amounts: Vec<f64> = rows.iter().map(|r| r.2).collect();
    RecordBatch::try_new(
        orders_schema(true),
        vec![
            Arc::new(Int64Array::from(tenants)),
            Arc::new(StringViewArray::from(orders)),
            Arc::new(Float64Array::from(amounts)),
        ],
    )
    .expect("valid nullable batch")
}

fn encode_pk(planner: &ChunkPlanner, tenant: i64, order: &str) -> Vec<u8> {
    let b = make_rows(&[(tenant, order, 0.0)]);
    planner
        .encode_batch_pks(&b)
        .expect("encode")
        .pop()
        .flatten()
        .expect("non-null pk")
}

fn snapshot_range(
    live: &BTreeMap<PkTuple, f64>,
    planner: &ChunkPlanner,
    lower_excl: Option<&[u8]>,
    upper_incl: Option<&[u8]>,
) -> RecordBatch {
    let mut selected = Vec::new();
    for ((tenant, order), &amount) in live {
        let enc = encode_pk(planner, *tenant, order);
        if lower_excl.is_some_and(|lo| enc.as_slice() <= lo) {
            continue;
        }
        if upper_incl.is_some_and(|hi| enc.as_slice() > hi) {
            continue;
        }
        selected.push((*tenant, order.as_str(), amount));
    }
    if selected.is_empty() {
        RecordBatch::new_empty(orders_schema(false))
    } else {
        make_rows(&selected)
    }
}

/// Materializes a stream of emitted `DeltaBatch`es into exact full-tuple Z-set multiplicities
/// and verifies 100% equality with `live` (zero duplicates, zero lost rows, zero phantom `-1`).
fn assert_zset_matches_live(emitted: &[DeltaBatch], live: &BTreeMap<PkTuple, f64>) {
    let mut zset: BTreeMap<(i64, String, i64), i64> = BTreeMap::new();
    for qb in emitted {
        let tenants = qb
            .payload
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("tenant_id");
        let orders = qb
            .payload
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("order_id");
        let amounts = qb
            .payload
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("amount");

        for r in 0..qb.num_rows() {
            if !qb.is_row_valid(r) {
                continue;
            }
            let key = (
                tenants.value(r),
                orders.value(r).to_string(),
                (amounts.value(r) * 100.0).round() as i64,
            );
            let w = i64::from(qb.z_weight(r));
            let entry = zset.entry(key).or_insert(0);
            *entry += w;
        }
    }

    zset.retain(|_, mult| *mult != 0);
    let mut materialized: BTreeMap<PkTuple, f64> = BTreeMap::new();
    for ((tenant, order, scaled_amt), mult) in zset {
        assert_eq!(
            mult, 1,
            "Z-set multiplicity violation for ({tenant}, {order}): expected +1, got {mult}"
        );
        let prev = materialized.insert((tenant, order), scaled_amt as f64 / 100.0);
        assert!(prev.is_none(), "duplicate live PK materialized");
    }

    assert_eq!(materialized.len(), live.len(), "live row count mismatch");
    for (pk, &expected_amt) in live {
        let actual_amt = materialized
            .get(pk)
            .copied()
            .unwrap_or_else(|| panic!("missing PK {pk:?} in materialized output"));
        assert!(
            (actual_amt - expected_amt).abs() < 1e-6,
            "amount mismatch for {pk:?}: expected {expected_amt}, got {actual_amt}"
        );
    }
}

struct ChaosDriver {
    live: BTreeMap<PkTuple, f64>,
    emitted: Vec<DeltaBatch>,
    xid: u64,
    lsn: u64,
    ts: i64,
}

impl ChaosDriver {
    fn new(initial_tenants: i64, orders_per_tenant: i64) -> Self {
        let mut live = BTreeMap::new();
        for t in 1..=initial_tenants {
            for o in 0..orders_per_tenant {
                let oid = format!("ord-{o:04}");
                let amt = ((t * 1000 + o) as f64) * 0.25;
                live.insert((t, oid), amt);
            }
        }
        Self {
            live,
            emitted: Vec::new(),
            xid: 1,
            lsn: 100,
            ts: 1_000,
        }
    }

    fn next_xid(&mut self) -> u64 {
        let x = self.xid;
        self.xid += 1;
        x
    }

    fn next_lsn_ts(&mut self) -> (u64, i64) {
        self.lsn += 10;
        self.ts += 5;
        (self.lsn, self.ts)
    }

    fn commit_insert(&mut self, m: &mut DbLogWatermarkMachine, pk: PkTuple, amt: f64) {
        assert!(self.live.insert(pk.clone(), amt).is_none());
        let xid = self.next_xid();
        let (lsn, ts) = self.next_lsn_ts();
        m.on_wal_mutation(WalMutation::Begin { xid, lsn, ts }).unwrap();
        m.on_wal_mutation(WalMutation::Insert {
            xid,
            row: make_rows(&[(pk.0, &pk.1, amt)]),
        })
        .unwrap();
        self.emitted
            .extend(m.on_wal_mutation(WalMutation::Commit { xid, lsn, ts }).unwrap());
    }

    fn commit_update(&mut self, m: &mut DbLogWatermarkMachine, old_pk: PkTuple, new_pk: PkTuple, new_amt: f64) {
        let old_amt = self.live.remove(&old_pk).expect("old_pk must exist");
        assert!(self.live.insert(new_pk.clone(), new_amt).is_none());
        let xid = self.next_xid();
        let (lsn, ts) = self.next_lsn_ts();
        m.on_wal_mutation(WalMutation::Begin { xid, lsn, ts }).unwrap();
        m.on_wal_mutation(WalMutation::Update {
            xid,
            old_row: make_rows(&[(old_pk.0, &old_pk.1, old_amt)]),
            new_row: make_rows(&[(new_pk.0, &new_pk.1, new_amt)]),
        })
        .unwrap();
        self.emitted
            .extend(m.on_wal_mutation(WalMutation::Commit { xid, lsn, ts }).unwrap());
    }

    fn commit_delete(&mut self, m: &mut DbLogWatermarkMachine, pk: PkTuple) {
        let old_amt = self.live.remove(&pk).expect("pk must exist");
        let xid = self.next_xid();
        let (lsn, ts) = self.next_lsn_ts();
        m.on_wal_mutation(WalMutation::Begin { xid, lsn, ts }).unwrap();
        m.on_wal_mutation(WalMutation::Delete {
            xid,
            old_row: make_rows(&[(pk.0, &pk.1, old_amt)]),
        })
        .unwrap();
        self.emitted
            .extend(m.on_wal_mutation(WalMutation::Commit { xid, lsn, ts }).unwrap());
    }
}

fn run_chaos_workload() -> (DbLogWatermarkMachine, ChaosDriver) {
    let mut machine = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    let mut drv = ChaosDriver::new(10, 250); // 2,500 initial keys

    // Pre-backfill WAL mutations to future keys (must be suppressed cleanly)
    drv.commit_update(&mut machine, (1, "ord-0010".into()), (1, "ord-0010".into()), 999.5);
    drv.commit_delete(&mut machine, (1, "ord-0011".into()));
    drv.commit_insert(&mut machine, (1, "ord-0011b".into()), 42.25);

    // 10 chunks: tenant 1..=10, final chunk is tenant 10 (unbounded above)
    for tenant in 1..=10i64 {
        let is_final = tenant == 10;
        let upper = if is_final {
            None
        } else {
            Some(encode_pk(machine.planner(), tenant, "ord-9999"))
        };
        let spec = machine.plan_next_chunk(upper.clone(), is_final);
        let chunk_id = spec.chunk_id;
        machine.register_chunk(spec.clone()).unwrap();

        // Aborted transaction containing a Watermark + bogus mutations (must NEVER take effect)
        let abort_xid = drv.next_xid();
        let (lsn_a, ts_a) = drv.next_lsn_ts();
        machine
            .on_wal_mutation(WalMutation::Begin { xid: abort_xid, lsn: lsn_a, ts: ts_a })
            .unwrap();
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: Some(abort_xid),
                lsn: lsn_a,
                chunk_id,
                bound: WatermarkBound::Low,
            })
            .unwrap();
        machine
            .on_wal_mutation(WalMutation::Insert {
                xid: abort_xid,
                row: make_rows(&[(tenant, "ord-ABORTED", 12345.0)]),
            })
            .unwrap();
        let aborted_out = machine
            .on_wal_mutation(WalMutation::Abort { xid: abort_xid })
            .unwrap();
        assert!(aborted_out.is_empty());

        // Transactional Low Watermark interleaved with pre-LW and post-LW data ops
        let lw_xid = drv.next_xid();
        let (lsn_lw, ts_lw) = drv.next_lsn_ts();
        machine
            .on_wal_mutation(WalMutation::Begin { xid: lw_xid, lsn: lsn_lw, ts: ts_lw })
            .unwrap();
        if tenant > 1 {
            // Pre-LW op in completed zone (emitted BEFORE LW opens)
            let prev_key = (tenant - 1, "ord-0005".to_string());
            let old_amt = drv.live[&prev_key];
            let new_amt = old_amt + 11.5;
            drv.live.insert(prev_key.clone(), new_amt);
            machine
                .on_wal_mutation(WalMutation::Update {
                    xid: lw_xid,
                    old_row: make_rows(&[(prev_key.0, &prev_key.1, old_amt)]),
                    new_row: make_rows(&[(prev_key.0, &prev_key.1, new_amt)]),
                })
                .unwrap();
        }
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: Some(lw_xid),
                lsn: lsn_lw,
                chunk_id,
                bound: WatermarkBound::Low,
            })
            .unwrap();
        // Post-LW op in active window inside the SAME txn (must override snapshot!)
        let post_lw_key = (tenant, "ord-0001".to_string());
        let old_a = drv.live[&post_lw_key];
        let new_a = old_a + 77.75;
        drv.live.insert(post_lw_key.clone(), new_a);
        machine
            .on_wal_mutation(WalMutation::Update {
                xid: lw_xid,
                old_row: make_rows(&[(post_lw_key.0, &post_lw_key.1, old_a)]),
                new_row: make_rows(&[(post_lw_key.0, &post_lw_key.1, new_a)]),
            })
            .unwrap();
        let out_lw = machine
            .on_wal_mutation(WalMutation::Commit { xid: lw_xid, lsn: lsn_lw, ts: ts_lw })
            .unwrap();
        drv.emitted.extend(out_lw);

        // Take snapshot of live table inside [LW, HW]
        let snap = snapshot_range(
            &drv.live,
            machine.planner(),
            spec.lower_pk_exclusive.as_deref(),
            spec.upper_pk_inclusive.as_deref(),
        );
        machine
            .supply_chunk_snapshot(chunk_id, snap, upper, is_final)
            .unwrap();

        // Intra-window [LW, HW] chaos: multi-updates, deletes, inserts, cross-chunk PK moves!
        drv.commit_update(
            &mut machine,
            (tenant, "ord-0020".into()),
            (tenant, "ord-0020".into()),
            500.25,
        );
        drv.commit_update(
            &mut machine,
            (tenant, "ord-0020".into()),
            (tenant, "ord-0020".into()),
            612.75,
        );
        drv.commit_delete(&mut machine, (tenant, "ord-0021".into()));
        drv.commit_insert(&mut machine, (tenant, "ord-0021-new".into()), 88.5);

        if tenant > 1 && tenant < 10 {
            // pk_done -> pk_future
            drv.commit_update(
                &mut machine,
                (tenant - 1, "ord-0030".into()),
                (tenant + 1, "ord-0030-moved".into()),
                333.5,
            );
            // pk_future -> pk_done
            drv.commit_update(
                &mut machine,
                (tenant + 1, "ord-0031".into()),
                (tenant - 1, "ord-0031-back".into()),
                444.25,
            );
            // pk_done -> pk_window
            drv.commit_update(
                &mut machine,
                (tenant - 1, "ord-0032".into()),
                (tenant, "ord-0032-inwin".into()),
                555.0,
            );
            // pk_window -> pk_done
            drv.commit_update(
                &mut machine,
                (tenant, "ord-0033".into()),
                (tenant - 1, "ord-0033-outwin".into()),
                666.75,
            );
        }

        // High Watermark
        let hw_xid = drv.next_xid();
        let (lsn_hw, ts_hw) = drv.next_lsn_ts();
        machine
            .on_wal_mutation(WalMutation::Begin { xid: hw_xid, lsn: lsn_hw, ts: ts_hw })
            .unwrap();
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: Some(hw_xid),
                lsn: lsn_hw,
                chunk_id,
                bound: WatermarkBound::High,
            })
            .unwrap();
        let out_hw = machine
            .on_wal_mutation(WalMutation::Commit { xid: hw_xid, lsn: lsn_hw, ts: ts_hw })
            .unwrap();
        drv.emitted.extend(out_hw);
    }

    // Post-backfill realtime tail mutations (including tenant 11 beyond initial range)
    assert!(machine.cursor().backfill_complete);
    drv.commit_insert(&mut machine, (11, "ord-tail-1".into()), 101.25);
    drv.commit_update(
        &mut machine,
        (11, "ord-tail-1".into()),
        (2, "ord-tail-moved".into()),
        202.5,
    );
    drv.commit_delete(&mut machine, (10, "ord-0249".into()));

    (machine, drv)
}

#[test]
fn chaos_2500_keys_interleaving_matches_live_table_exact() {
    let (machine, drv) = run_chaos_workload();
    assert_zset_matches_live(&drv.emitted, &drv.live);
    assert!(machine.metrics().suppressed_future_pk_events > 0);
    assert!(machine.metrics().window_overrides_applied > 0);
    assert!(machine.metrics().aborted_txns >= 10);
    assert_eq!(machine.metrics().chunks_completed, 10);
    assert_eq!(machine.metrics().dlq_null_pk_rows, 0);
}

#[test]
fn stream_batch_64_vs_16384_bit_exact_determinism() {
    let (_machine, drv) = run_chaos_workload();
    assert!(!drv.emitted.is_empty());

    // Concatenate all clean emitted frames in exact emission order into one unified stream
    let schema = drv.emitted[0].payload.schema();
    let payloads: Vec<RecordBatch> = drv.emitted.iter().map(|b| b.payload.clone()).collect();
    let unified_payload = concat_batches(&schema, &payloads).expect("concat stream");
    let mut unified_weights = Vec::with_capacity(unified_payload.num_rows());
    for b in &drv.emitted {
        for r in 0..b.num_rows() {
            unified_weights.push(b.z_weight(r));
        }
    }

    let run_with_batch_size = |batch_rows: usize| {
        let mut rt = DeterministicRingRuntime::new(None, vec![], Some("amount".to_string()));
        let base_env = FrameEnvelope::new_data(7, 42, 3, 1, 50_000, 1, unified_payload.num_rows() as u32);
        let frames = slice_into_deltaring_frames(
            base_env,
            &unified_payload,
            Some(&unified_weights),
            batch_rows,
        )
        .expect("slice");
        for f in frames {
            rt.step_frame(f).expect("step data");
        }
        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 42, 3, 1, 50_000, 1),
            Arc::clone(&schema),
        );
        rt.step_frame(barrier).expect("epoch barrier");
        let parquet = rt.export_committed_parquet().expect("parquet");
        (rt.sealed_ledgers().to_vec(), parquet)
    };

    let (ledgers_64, parquet_64) = run_with_batch_size(64);
    let (ledgers_16k, parquet_16k) = run_with_batch_size(16_384);

    assert_eq!(ledgers_64.len(), 1);
    assert_eq!(ledgers_64, ledgers_16k);
    ledgers_64[0].verify().expect("iron ledger verified");
    assert_eq!(parquet_64, parquet_16k, "Parquet output must be byte-for-byte identical");
}

#[test]
fn mid_backfill_cursor_json_restore_and_lsn_replay_dedup() {
    let mut machine = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    let mut drv = ChaosDriver::new(6, 50); // 300 keys across 6 chunks

    let mut replay_log: Vec<WalMutation> = Vec::new();

    // Run chunks 0..3, verifying mid-chunk checkpoint rejection
    for tenant in 1..=3i64 {
        let upper = Some(encode_pk(machine.planner(), tenant, "ord-9999"));
        let spec = machine.plan_next_chunk(upper.clone(), false);
        let cid = spec.chunk_id;
        machine.register_chunk(spec.clone()).unwrap();

        // Mid-chunk checkpoint MUST be rejected!
        assert!(matches!(machine.checkpoint_cursor(), Err(DbLogError::ChunkState(_))));

        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: 0,
                chunk_id: cid,
                bound: WatermarkBound::Low,
            })
            .unwrap();
        let snap = snapshot_range(
            &drv.live,
            machine.planner(),
            spec.lower_pk_exclusive.as_deref(),
            spec.upper_pk_inclusive.as_deref(),
        );
        machine.supply_chunk_snapshot(cid, snap, upper, false).unwrap();

        // Record a committed mutation inside the chunk for later LSN replay test
        let pk = (tenant, "ord-0010".to_string());
        let old_amt = drv.live[&pk];
        let new_amt = old_amt + 50.0;
        drv.live.insert(pk.clone(), new_amt);
        let xid = drv.next_xid();
        let (lsn, ts) = drv.next_lsn_ts();
        let ops = vec![
            WalMutation::Begin { xid, lsn, ts },
            WalMutation::Update {
                xid,
                old_row: make_rows(&[(pk.0, &pk.1, old_amt)]),
                new_row: make_rows(&[(pk.0, &pk.1, new_amt)]),
            },
            WalMutation::Commit { xid, lsn, ts },
        ];
        for op in ops {
            replay_log.push(op.clone());
            drv.emitted.extend(machine.on_wal_mutation(op).unwrap());
        }

        let hw_out = machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: 0,
                chunk_id: cid,
                bound: WatermarkBound::High,
            })
            .unwrap();
        drv.emitted.extend(hw_out);
    }

    // Crash & JSON serialize cursor at clean chunk boundary
    let saved_cursor = machine.checkpoint_cursor().expect("clean chunk boundary");
    let json = serde_json::to_string(&saved_cursor).expect("serialize cursor");
    let restored_cursor: DbLogCursor = serde_json::from_str(&json).expect("deserialize cursor");
    assert_eq!(saved_cursor, restored_cursor);

    let mut resumed =
        DbLogWatermarkMachine::from_cursor(default_config(), orders_schema(false), restored_cursor)
            .expect("restore");

    // Replay already-confirmed WAL commits -> must be skipped with 0 emitted rows!
    for op in replay_log {
        let out = resumed.on_wal_mutation(op).unwrap();
        assert!(out.is_empty(), "replayed LSN commit must not emit duplicates");
    }
    assert_eq!(resumed.metrics().replayed_lsn_commits_skipped, 3);

    // Finish remaining chunks 4..=6
    for tenant in 4..=6i64 {
        let is_final = tenant == 6;
        let upper = if is_final {
            None
        } else {
            Some(encode_pk(resumed.planner(), tenant, "ord-9999"))
        };
        let spec = resumed.plan_next_chunk(upper.clone(), is_final);
        let cid = spec.chunk_id;
        resumed.register_chunk(spec.clone()).unwrap();
        resumed
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: 0,
                chunk_id: cid,
                bound: WatermarkBound::Low,
            })
            .unwrap();
        let snap = snapshot_range(
            &drv.live,
            resumed.planner(),
            spec.lower_pk_exclusive.as_deref(),
            spec.upper_pk_inclusive.as_deref(),
        );
        resumed
            .supply_chunk_snapshot(cid, snap, upper, is_final)
            .unwrap();
        drv.commit_update(&mut resumed, (tenant, "ord-0002".into()), (tenant, "ord-0002".into()), 777.0);
        drv.emitted.extend(
            resumed
                .on_wal_mutation(WalMutation::Watermark {
                    xid: None,
                    lsn: 0,
                    chunk_id: cid,
                    bound: WatermarkBound::High,
                })
                .unwrap(),
        );
    }

    assert!(resumed.cursor().backfill_complete);
    assert_zset_matches_live(&drv.emitted, &drv.live);
}

#[test]
fn null_pk_dlq_isolation_and_iron_ledger_conservation() {
    // Table schema declares PK columns NON-NULLABLE, yet dirty NULL-PK rows arrive!
    let mut machine = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    let mut raw_batches = Vec::new();

    // Chunk 0 (final) containing 1 valid row and 1 NULL-PK snapshot row
    let spec = machine.plan_next_chunk(None, true);
    machine.register_chunk(spec).unwrap();
    machine
        .on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 0,
            chunk_id: 0,
            bound: WatermarkBound::Low,
        })
        .unwrap();
    let snap = make_nullable_rows(&[
        (Some(1), Some("ok-1"), 10.0),
        (None, Some("bad-snap-pk"), 99.0),
    ]);
    machine
        .supply_chunk_snapshot(0, snap, None, true)
        .unwrap();
    raw_batches.extend(
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: 0,
                chunk_id: 0,
                bound: WatermarkBound::High,
            })
            .unwrap(),
    );

    // Realtime txn exercising NULL-PK Insert, Delete, and all 3 NULL-PK Update arms
    machine
        .on_wal_mutation(WalMutation::Begin { xid: 10, lsn: 500, ts: 2000 })
        .unwrap();
    machine
        .on_wal_mutation(WalMutation::Insert {
            xid: 10,
            row: make_nullable_rows(&[(Some(2), None, 20.0), (Some(2), Some("ok-2"), 30.0)]),
        })
        .unwrap();
    machine
        .on_wal_mutation(WalMutation::Delete {
            xid: 10,
            old_row: make_nullable_rows(&[(None, Some("del-null"), 5.0)]),
        })
        .unwrap();
    // (Some, None), (None, Some), (None, None)
    machine
        .on_wal_mutation(WalMutation::Update {
            xid: 10,
            old_row: make_nullable_rows(&[
                (Some(1), Some("ok-1"), 10.0),
                (None, Some("old-null"), 11.0),
                (None, None, 12.0),
            ]),
            new_row: make_nullable_rows(&[
                (Some(1), None, 15.0),
                (Some(3), Some("ok-3"), 25.0),
                (None, None, 35.0),
            ]),
        })
        .unwrap();
    raw_batches.extend(
        machine
            .on_wal_mutation(WalMutation::Commit { xid: 10, lsn: 500, ts: 2000 })
            .unwrap(),
    );

    // Expected NULL-PK DLQ rows: 1 (snap) + 1 (insert) + 1 (delete) + 1 (Some->None) + 1 (None->Some) + 2 (None->None) = 7
    assert_eq!(machine.metrics().dlq_null_pk_rows, 7);

    // Verify every DlqEntry carries ConstraintViolation and feed raw batches into DeterministicRingRuntime
    let mut rt = DeterministicRingRuntime::new(None, vec![], Some("amount".to_string()));
    let mut total_entries = 0usize;
    for qb in raw_batches {
        for entry in &qb.dlq_entries {
            assert_eq!(entry.code, DlqErrorCode::ConstraintViolation);
            total_entries += 1;
        }
        rt.step_frame(qb).expect("ring accepts nullable-promoted DLQ batch");
    }
    assert_eq!(total_entries, 7);

    let barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 42, 3, 1, 2000, 1),
        orders_schema(true),
    );
    rt.step_frame(barrier).expect("iron ledger barrier");
    assert_eq!(rt.sealed_ledgers().len(), 1);
    rt.sealed_ledgers()[0].verify().expect("iron ledger conserved");
    let dlq_rows: usize = rt.aux_dlq_batches().iter().map(|b| b.num_rows()).sum();
    assert_eq!(dlq_rows, 7);
}

#[test]
fn chunk_state_guards_reject_invalid_transitions() {
    // 1. Cursor table_id mismatch
    let bad_cursor = DbLogCursor::initial(999, 64);
    assert!(matches!(
        DbLogWatermarkMachine::from_cursor(default_config(), orders_schema(false), bad_cursor),
        Err(DbLogError::CursorTableMismatch { expected: 42, actual: 999 })
    ));

    // 2. Missing snapshot at High Watermark
    let mut m = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    m.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 0,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    assert!(matches!(
        m.on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 0,
            chunk_id: 0,
            bound: WatermarkBound::High,
        }),
        Err(DbLogError::ChunkState(_))
    ));

    // 3. Empty non-final chunk without explicit upper_pk_inclusive
    let mut m2 = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    m2.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 0,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    m2.supply_chunk_snapshot(0, RecordBatch::new_empty(orders_schema(false)), None, false)
        .unwrap();
    assert!(matches!(
        m2.on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 0,
            chunk_id: 0,
            bound: WatermarkBound::High,
        }),
        Err(DbLogError::ChunkState(_))
    ));

    // 4. Out-of-range snapshot PK (> upper_pk_inclusive)
    let mut m3 = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    let upper0 = encode_pk(m3.planner(), 1, "ord-0010");
    let spec0 = m3.plan_next_chunk(Some(upper0.clone()), false);
    m3.register_chunk(spec0).unwrap();
    m3.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 0,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    m3.supply_chunk_snapshot(0, make_rows(&[(2, "ord-0001", 10.0)]), Some(upper0), false)
        .unwrap();
    assert!(matches!(
        m3.on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 0,
            chunk_id: 0,
            bound: WatermarkBound::High,
        }),
        Err(DbLogError::ChunkState(_))
    ));

    // 5. Non-monotonic upper_pk_inclusive & snapshot PK <= completed_upper_pk
    let mut m4 = DbLogWatermarkMachine::new(default_config(), orders_schema(false)).unwrap();
    let upper_a = encode_pk(m4.planner(), 5, "ord-0001");
    let spec_a = m4.plan_next_chunk(Some(upper_a.clone()), false);
    m4.register_chunk(spec_a).unwrap();
    m4.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 0,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    m4.supply_chunk_snapshot(0, make_rows(&[(5, "ord-0001", 10.0)]), Some(upper_a.clone()), false)
        .unwrap();
    m4.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 0,
        bound: WatermarkBound::High,
    })
    .unwrap();

    // Registering chunk 1 with upper <= upper_a must fail
    let bad_spec = m4.plan_next_chunk(Some(upper_a), false);
    assert!(matches!(m4.register_chunk(bad_spec), Err(DbLogError::ChunkState(_))));

    // Snapshot for chunk 1 containing PK <= completed_upper_pk must fail at HW
    let upper_b = encode_pk(m4.planner(), 8, "ord-0001");
    let spec_b = m4.plan_next_chunk(Some(upper_b.clone()), false);
    m4.register_chunk(spec_b).unwrap();
    m4.on_wal_mutation(WalMutation::Watermark {
        xid: None,
        lsn: 0,
        chunk_id: 1,
        bound: WatermarkBound::Low,
    })
    .unwrap();
    m4.supply_chunk_snapshot(1, make_rows(&[(4, "ord-0001", 10.0)]), Some(upper_b), false)
        .unwrap();
    assert!(matches!(
        m4.on_wal_mutation(WalMutation::Watermark {
            xid: None,
            lsn: 0,
            chunk_id: 1,
            bound: WatermarkBound::High,
        }),
        Err(DbLogError::ChunkState(_))
    ));
}
