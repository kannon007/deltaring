//! Stage-2 N x M Connector Engine Microbenchmarks (`deltaring-connectors`).
//!
//! Measures single-core `--release` throughput and latency across:
//! 1. `LoweringPath::ZeroComputeSplice` (`1,000,000` Arrow `StringView` + `Int64` + `Float64` rows)
//! 2. `LoweringPath::OrderedOpStream` (`1,000,000` zero-HashMap StarRocks/Doris `__op` rows)
//! 3. `LoweringPath::VNodeCompaction` (`500,000` Z-set `+1/-1` algebraic updates across keys)
//! 4. `VNodeFingerprintTracker` (`1,000,000` rows into `32,768` VNode buckets + `diff_drifted_vnodes`)
//! 5. `VoqCoordinator` (`200` multiplexed tables + single-table Fjall `voq_backlog` spill & replay)
//! 6. `SyncIcebergTransactionalSink` + `SyncIcebergV2Source` (`196,608` rows write + Equality Delete + MoR scan)

#![forbid(unsafe_code)]

use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    lower_epoch_batches, lower_epoch_batches_with_kinds, CdcEvent, ChangelogBatch, CommitGuarantee,
    FingerprintMode, LoweringPath, OpaqueCursor, RowKind, SinkCapabilities, SinkSchemaAdmin,
    SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId, TableSchemaPlan,
    TransactionalTableSink, VNodeFingerprintTracker, VoqConfig, VoqCoordinator, WriteMode,
};
use deltaring_connectors::{
    LocalFsBackend, SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

const BASE_CAPS: SinkCapabilities = SinkCapabilities {
    commit_guarantee: CommitGuarantee::AtomicCas,
    accepts_ordered_op_stream: false,
    supports_upsert: false,
    supports_delete_by_key: false,
    supports_exact_keyless_delete: false,
    supports_partial_column_update: false,
    supports_partition_overwrite: false,
    supports_online_ddl: true,
    case_sensitive_identifiers: false,
};

fn make_chunks(total_rows: usize, chunk_rows: usize, with_zset_pm1: bool) -> (Arc<Schema>, Vec<DeltaBatch>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let mut out = Vec::with_capacity(total_rows / chunk_rows);
    let mut next_id = 0i64;
    let regions = ["APAC-SG", "US-EAST-NY-LONGER-VIEW-STRING", "EU-CENTRAL-FRA"];
    for seq in 0..(total_rows / chunk_rows) {
        let mut ids = Vec::with_capacity(chunk_rows);
        let mut regs = Vec::with_capacity(chunk_rows);
        let mut amts = Vec::with_capacity(chunk_rows);
        let mut weights = if with_zset_pm1 { Vec::with_capacity(chunk_rows) } else { Vec::new() };
        for r in 0..chunk_rows {
            if with_zset_pm1 && r % 4 == 1 {
                ids.push(next_id - 1);
                regs.push(regions[(r - 1) % regions.len()]);
                amts.push(((next_id - 1) as f64) * 1.25);
                weights.push(-1i32);
            } else {
                ids.push(next_id);
                regs.push(regions[r % regions.len()]);
                amts.push((next_id as f64) * 1.25);
                if with_zset_pm1 {
                    weights.push(1i32);
                }
                next_id += 1;
            }
        }
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringViewArray::from(regs)),
                Arc::new(Float64Array::from(amts)),
            ],
        )
        .unwrap();
        let z = if with_zset_pm1 { Some(ScalarBuffer::from(weights)) } else { None };
        out.push(
            DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, seq as u64 + 1, 1_000 + seq as i64, 1, chunk_rows as u32),
                rb,
                None,
                z,
            )
            .unwrap(),
        );
    }
    (schema, out)
}

fn main() {
    let pk = vec!["id".to_string()];

    // 1. Path A: ZeroComputeSplice (999,424 rows)
    let (schema, append_1m) = make_chunks(1_000_000, 16_384, false);
    let append_rows: usize = append_1m.iter().map(|b| b.payload.num_rows()).sum();
    let t0 = Instant::now();
    let out_a = lower_epoch_batches(&append_1m, &pk, &WriteMode::Append, BASE_CAPS).unwrap();
    let dt_a = t0.elapsed();
    assert_eq!(out_a.path, Some(LoweringPath::ZeroComputeSplice));
    assert!(out_a.ledger.is_balanced());
    println!(
        "BENCH_PATH_A_ZERO_SPLICE: rows={} elapsed_ms={:.3} throughput_mrows_s={:.2}",
        append_rows,
        dt_a.as_secs_f64() * 1_000.0,
        (append_rows as f64 / 1_000_000.0) / dt_a.as_secs_f64()
    );

    // 2. Path B: OrderedOpStream zero-HashMap `__op` (999,424 causally ordered CDC `+1/-1` rows)
    let (_, zset_1m) = make_chunks(1_000_000, 16_384, true);
    let zset_rows: usize = zset_1m.iter().map(|b| b.payload.num_rows()).sum();
    let zset_1m_kinds: Vec<Vec<u8>> = zset_1m
        .iter()
        .map(|b| {
            (0..b.num_rows())
                .map(|r| if b.z_weight(r) < 0 { RowKind::Delete as u8 } else { RowKind::Insert as u8 })
                .collect()
        })
        .collect();
    let zset_1m_pairs: Vec<(&DeltaBatch, Option<&[u8]>)> = zset_1m
        .iter()
        .zip(zset_1m_kinds.iter())
        .map(|(b, ks)| (b, Some(ks.as_slice())))
        .collect();
    let sr_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: true,
        supports_upsert: true,
        supports_delete_by_key: true,
        ..BASE_CAPS
    };
    let t1 = Instant::now();
    let out_b = lower_epoch_batches_with_kinds(&zset_1m_pairs, &pk, &WriteMode::Upsert, sr_caps).unwrap();
    let dt_b = t1.elapsed();
    assert_eq!(out_b.path, Some(LoweringPath::OrderedOpStream));
    assert!(out_b.ledger.is_balanced());
    println!(
        "BENCH_PATH_B_ORDERED_OP: rows={} elapsed_ms={:.3} throughput_mrows_s={:.2}",
        zset_rows,
        dt_b.as_secs_f64() * 1_000.0,
        (zset_rows as f64 / 1_000_000.0) / dt_b.as_secs_f64()
    );

    // 3. Path C: VNodeCompaction algebraic Z-set folding (500,000 Z-set `+1/-1` rows)
    let (_, zset_500k) = make_chunks(500_000, 10_000, true);
    let comp_rows: usize = zset_500k.iter().map(|b| b.payload.num_rows()).sum();
    let rdbms_caps = SinkCapabilities {
        supports_upsert: true,
        supports_delete_by_key: true,
        ..BASE_CAPS
    };
    let t2 = Instant::now();
    let out_c = lower_epoch_batches(&zset_500k, &pk, &WriteMode::Upsert, rdbms_caps).unwrap();
    let dt_c = t2.elapsed();
    assert_eq!(out_c.path, Some(LoweringPath::VNodeCompaction));
    assert!(out_c.ledger.is_balanced());
    println!(
        "BENCH_PATH_C_VNODE_COMPACT: rows={} cancelled={} elapsed_ms={:.2} throughput_mrows_s={:.2}",
        comp_rows,
        out_c.ledger.cancelled_rows,
        dt_c.as_secs_f64() * 1_000.0,
        (comp_rows as f64 / 1_000_000.0) / dt_c.as_secs_f64()
    );

    // 4. 32,768-VNode Fingerprint (999,424 rows + 32,768-bucket diff)
    let mut fp_a = VNodeFingerprintTracker::new(&schema, &pk, 32_768, FingerprintMode::StatelessFullImage).unwrap();
    let mut fp_b = VNodeFingerprintTracker::new(&schema, &pk, 32_768, FingerprintMode::StatelessFullImage).unwrap();
    let t3 = Instant::now();
    for qb in &append_1m {
        fp_a.observe_zset_batch(qb).unwrap();
    }
    let dt_fp = t3.elapsed();
    for qb in &append_1m {
        fp_b.observe_zset_batch(qb).unwrap();
    }
    let t_diff = Instant::now();
    let drifted = fp_a.diff_drifted_vnodes(&fp_b).unwrap();
    let dt_diff = t_diff.elapsed();
    assert!(drifted.is_empty());
    println!(
        "BENCH_FINGERPRINT_32768: rows={} elapsed_ms={:.2} throughput_mrows_s={:.2} diff_32768_us={:.2}",
        append_rows,
        dt_fp.as_secs_f64() * 1_000.0,
        (append_rows as f64 / 1_000_000.0) / dt_fp.as_secs_f64(),
        dt_diff.as_secs_f64() * 1_000_000.0
    );

    // 5. VoqCoordinator: 200 tables multiplexed routing (200,000 rows) + 1 slow-DDL table Fjall spill/replay
    let tmp = ScopedTempDir::new("connector_stage2_bench");
    let fjall = Arc::new(FjallStateStore::open(tmp.join("fjall"), 16 * 1024 * 1024).unwrap());
    let mut voq = VoqCoordinator::new(VoqConfig::default(), fjall as Arc<dyn StateStore>).unwrap();
    let tables: Vec<TableId> = (0..200).map(|i| TableId::new("prod", format!("tbl_{i:03}"))).collect();
    for t in &tables {
        voq.register_table(t.clone(), None);
    }
    voq.begin_async_ddl(&tables[0]).unwrap();
    let sample_rb = append_1m[0].payload.slice(0, 1_000);
    let sample_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, 1_000),
        sample_rb,
        None,
        None,
    )
    .unwrap();
    let t4 = Instant::now();
    for (seq, t) in tables.iter().enumerate() {
        voq.ingest_event(CdcEvent::Data {
            xid: None,
            table: t.clone(),
            cursor: OpaqueCursor::from_u64(seq as u64 + 1),
            batch: ChangelogBatch::from_deltaring(sample_qb.clone()),
        })
        .unwrap();
    }
    for t in &tables[1..] {
        let drained = voq.drain_ready_batches(t);
        assert_eq!(drained.len(), 1);
    }
    let replayed = voq.finish_async_ddl(&tables[0]).unwrap();
    assert_eq!(replayed, 1);
    let dt_voq = t4.elapsed();
    println!(
        "BENCH_VOQ_200_TABLES: total_rows=200000 active_tables=199 spilled_ddl_tables=1 elapsed_ms={:.2} throughput_mrows_s={:.2}",
        dt_voq.as_secs_f64() * 1_000.0,
        0.2 / dt_voq.as_secs_f64()
    );

    // 6. Iceberg v2 Write (196,608 rows) + Equality Delete (1,000 keys) + SyncIcebergV2Source MoR Scan
    let ice_dir = tmp.join("iceberg_bench");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&ice_dir).unwrap());
    let committer = SyncIcebergV2Committer::open_or_create(ice_be, "bench_tbl", Vec::new()).unwrap();
    let tbl_id = TableId::new("lake", "bench_tbl");
    let mut ice_sink = SyncIcebergTransactionalSink::new(tbl_id.clone(), pk.clone(), committer);
    ice_sink
        .apply_plan(
            &tbl_id,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&schema),
                pk_columns: pk.clone(),
            },
        )
        .unwrap();
    let ice_chunks = &append_1m[..12];
    let ice_rows: usize = ice_chunks.iter().map(|c| c.payload.num_rows()).sum();
    let t5 = Instant::now();
    ice_sink.begin_epoch("ice_e1", 1, WriteMode::Append).unwrap();
    for qb in ice_chunks {
        ice_sink.write_op(SinkWriteOp::Append(&qb.payload)).unwrap();
    }
    let tok1 = ice_sink.prepare_epoch("ice_e1", 1).unwrap();
    ice_sink.commit_epoch(&tok1).unwrap();
    let dt_ice_write = t5.elapsed();

    let del_ids: Vec<i64> = (0..1_000).collect();
    let del_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(del_ids))],
    )
    .unwrap();
    let t_del = Instant::now();
    ice_sink.begin_epoch("ice_e2", 2, WriteMode::Upsert).unwrap();
    ice_sink.write_op(SinkWriteOp::DeleteByKey(&del_rb)).unwrap();
    let tok2 = ice_sink.prepare_epoch("ice_e2", 2).unwrap();
    ice_sink.commit_epoch(&tok2).unwrap();
    let dt_ice_del = t_del.elapsed();

    let t_scan = Instant::now();
    let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), tbl_id.clone()).unwrap().with_pk_columns(pk);
    let spec = src.table_spec(&tbl_id).unwrap();
    let mut cur = None;
    let mut scanned = 0usize;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 32_768).unwrap() {
        cur = Some(nc);
        for qb in src.read_split(&spec, &sp).unwrap() {
            scanned += qb.unwrap().payload.num_rows();
        }
    }
    let dt_ice_scan = t_scan.elapsed();
    assert_eq!(scanned, ice_rows - 1_000);
    println!(
        "BENCH_ICEBERG_V2_MOR: write_rows={} write_ms={:.2} write_mrows_s={:.2} eq_delete_1k_ms={:.2} mor_scan_rows={} mor_scan_ms={:.2} mor_scan_mrows_s={:.2}",
        ice_rows,
        dt_ice_write.as_secs_f64() * 1_000.0,
        (ice_rows as f64 / 1_000_000.0) / dt_ice_write.as_secs_f64(),
        dt_ice_del.as_secs_f64() * 1_000.0,
        scanned,
        dt_ice_scan.as_secs_f64() * 1_000.0,
        (scanned as f64 / 1_000_000.0) / dt_ice_scan.as_secs_f64()
    );
}
