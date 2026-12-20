//! DeltaRing v0.3 Wire-Speed End-to-End Deterministic Simulation & Parity Tests (`P4-b`).
//!
//! Covers:
//! 1. `IcebergStreamWriter` + `commit_initial_load_files_atomic` + bounds-pruned Equality Delete
//!    compaction + CAS retry & orphan GC vs Golden Oracle `BTreeMap`.
//! 2. Interleaved multi-txn WAL stream (committed short txns, aborted dirty txns, DDL/Truncate
//!    boundaries, `TupleField::Binary` + `TupleField::UnchangedToast`) vs single-txn text baseline.
//! 3. `PgCopyBinaryDecoder` vs `PgCopyTextDecoder` (random fragmented chunks, NULLs, DLQ) through
//!    `ClickHouseStreamIngester::encode_batches_into_buf` -> `arrow_ipc::reader::StreamReader`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use arrow_array::{
    Array, Float64Array, Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{SourceMetadata, SplitEnumerator, SplitReader, TableId};
use deltaring_connectors::lakehouse::iceberg_compact::{
    compact_iceberg_table, IcebergCompactionConfig,
};
use deltaring_connectors::lakehouse::iceberg_stream_writer::{
    commit_initial_load_files_atomic, IcebergStreamWriter, IcebergStreamWriterConfig,
};
use deltaring_connectors::lakehouse::{
    IcebergEqualityCommitRequest, ObjectMetaInfo, SyncIcebergV2Committer, SyncIcebergV2Source,
    SyncObjectBackend,
};
use deltaring_connectors::LakehouseError;
use deltaring_ring::ParquetFloatEncoding;

use crate::dst::sim_fs::SimObjectBackend;
use crate::dst::sim_rng::SimRng;

#[derive(Debug)]
struct SpySimBackend {
    inner: SimObjectBackend,
    reads: Mutex<Vec<String>>,
    inject_cas_once: Mutex<Option<String>>,
}

impl SpySimBackend {
    fn new(name: &str) -> Self {
        Self {
            inner: SimObjectBackend::new(name),
            reads: Mutex::new(Vec::new()),
            inject_cas_once: Mutex::new(None),
        }
    }

    fn clear_reads(&self) {
        self.reads.lock().unwrap().clear();
    }

    fn read_paths(&self) -> Vec<String> {
        self.reads.lock().unwrap().clone()
    }

    fn arm_cas_conflict_once(&self, target_rel: &str) {
        *self.inject_cas_once.lock().unwrap() = Some(target_rel.to_string());
    }
}

impl SyncObjectBackend for SpySimBackend {
    fn root_uri(&self) -> &str { self.inner.root_uri() }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
        self.reads.lock().unwrap().push(rel.to_string());
        self.inner.get(rel)
    }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
    fn put_if_absent(
        &self,
        rel: &str,
        bytes: &[u8],
        expected_version: u64,
        next_version: u64,
    ) -> Result<(), LakehouseError> {
        let mut guard = self.inject_cas_once.lock().unwrap();
        if guard.as_deref() == Some(rel) {
            *guard = None;
            return Err(LakehouseError::OptimisticLockConflict { expected_version, next_version });
        }
        drop(guard);
        self.inner.put_if_absent(rel, bytes, expected_version, next_version)
    }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
}

fn iceberg_test_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
    ]))
}

fn make_iceberg_batch(rows: &[(i64, String, f64)]) -> RecordBatch {
    let ids: Vec<i64> = rows.iter().map(|r| r.0).collect();
    let tags: Vec<&str> = rows.iter().map(|r| r.1.as_str()).collect();
    let scores: Vec<f64> = rows.iter().map(|r| r.2).collect();
    RecordBatch::try_new(
        iceberg_test_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(tags)),
            Arc::new(Float64Array::from(scores)),
        ],
    )
    .unwrap()
}

fn key_only_i64_batch(ids: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).unwrap()
}

fn read_str_col(col: &dyn Array, row: usize) -> String {
    if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
        a.value(row).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
        a.value(row).to_string()
    } else {
        panic!("expected StringViewArray or StringArray, got {:?}", col.data_type());
    }
}

/// Scenario 1: Streaming multi-file Iceberg initial load + non-empty guard + bounds-pruned
/// Equality Delete compaction + CAS retry & orphan GC verified bit-exact against Golden Oracle.
pub fn verify_iceberg_stream_and_concurrent_compact_cas_gc(seed: u64) {
    let mut rng = SimRng::new(seed);
    let spy = Arc::new(SpySimBackend::new(&format!("v03_iceberg_{seed:016x}")));
    let backend: Arc<dyn SyncObjectBackend> = spy.clone();
    let mut oracle: BTreeMap<i64, (String, u64)> = BTreeMap::new();

    // 1. Stream 4 batches (600 rows) through IcebergStreamWriter forcing multiple Parquet rolls.
    let cfg = IcebergStreamWriterConfig {
        row_group_rows: 100,
        target_file_bytes: 512,
        float_encoding: ParquetFloatEncoding::ByteStreamSplit,
    };
    let mut writer = IcebergStreamWriter::new(
        Arc::clone(&backend),
        iceberg_test_schema(),
        "data",
        "init",
        cfg,
    )
    .unwrap();
    for bi in 0..4i64 {
        let mut rows = Vec::with_capacity(150);
        for off in 0..150i64 {
            let id = bi * 150 + off + 1;
            let tag = format!("{:016x}_{:016x}_{id:04}", rng.next_u64(), rng.next_u64());
            let score = (id as f64) * 0.5 + 0.125;
            oracle.insert(id, (tag.clone(), score.to_bits()));
            rows.push((id, tag, score));
        }
        writer.push_batch(&make_iceberg_batch(&rows)).unwrap();
    }
    let init_files = writer.finish().unwrap();
    assert!(
        init_files.len() >= 2,
        "expected >= 2 rolled Parquet files, got {} (first_size={})",
        init_files.len(),
        init_files.first().map_or(0, |f| f.file_size_in_bytes)
    );

    // Atomic single-snapshot commit to empty table.
    let mut committer = SyncIcebergV2Committer::open_or_create(
        Arc::clone(&backend),
        "v03_orders",
        Vec::new(),
    )
    .unwrap();
    let test_schema = iceberg_test_schema();
    let receipt = commit_initial_load_files_atomic(
        &mut committer,
        init_files.clone(),
        Some(&test_schema),
        1,
        true,
    )
    .unwrap();
    assert_eq!(receipt.metadata_version, 1);
    assert_eq!(receipt.added_records, 600);
    assert_eq!(committer.current_metadata().unwrap().snapshots.len(), 1);

    // 2. Reject second require_empty_table=true commit on non-empty table.
    let err = commit_initial_load_files_atomic(
        &mut committer,
        init_files,
        Some(&test_schema),
        2,
        true,
    )
    .unwrap_err();
    assert!(
        matches!(err, LakehouseError::InvalidInput(ref m) if m.contains("non-empty")),
        "expected non-empty guard error, got {err:?}"
    );

    // 3. Disjoint Equality Delete file (ids 9000..=9020 outside data bounds 1..=200).
    let eq_cols = vec!["id".to_string()];
    let before_e2: HashSet<String> = backend.list_prefix("data").unwrap().into_iter().map(|m| m.key).collect();
    let disjoint_del = key_only_i64_batch((9_000..=9_020).collect());
    committer
        .commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: 2,
            committed_at_ms: 1_700_000_001_000,
            equality_columns: &eq_cols,
            upsert_batches: &[],
            delete_key_batches: &[disjoint_del],
        })
        .unwrap();
    let after_e2: Vec<String> = backend
        .list_prefix("data")
        .unwrap()
        .into_iter()
        .map(|m| m.key)
        .filter(|k| !before_e2.contains(k))
        .collect();
    assert_eq!(after_e2.len(), 1);
    let disjoint_del_rel = after_e2[0].clone();

    // 4. Two rounds of overlapping upserts + deletes (disjoint delete vs upsert key sets per epoch).
    for round in 0..2u64 {
        let mut del_set = HashSet::new();
        let mut upsert_map: BTreeMap<i64, (String, f64)> = BTreeMap::new();
        for _ in 0..18 {
            let k = (rng.next_u64() % 200 + 1) as i64;
            if oracle.remove(&k).is_some() {
                del_set.insert(k);
            }
        }
        for _ in 0..12 {
            let k = (rng.next_u64() % 200 + 1) as i64;
            if del_set.contains(&k) {
                continue;
            }
            let tag = format!("upd_r{round}_{k:04}");
            let score = (k as f64) * 1.25 - (round as f64) * 0.5;
            oracle.insert(k, (tag.clone(), score.to_bits()));
            upsert_map.insert(k, (tag, score));
        }
        let new_base = 601 + (round as i64) * 15;
        for id in new_base..new_base + 15 {
            let tag = format!("ins_r{round}_{id:04}");
            let score = (id as f64) * 0.75;
            oracle.insert(id, (tag.clone(), score.to_bits()));
            upsert_map.insert(id, (tag, score));
        }
        let mut del_ids: Vec<i64> = del_set.into_iter().collect();
        del_ids.sort_unstable();
        let upsert_rows: Vec<(i64, String, f64)> =
            upsert_map.into_iter().map(|(k, (t, s))| (k, t, s)).collect();
        let del_batch = key_only_i64_batch(del_ids);
        let up_batch = make_iceberg_batch(&upsert_rows);
        committer
            .commit_equality_epoch(&IcebergEqualityCommitRequest {
                epoch_id: 3 + round,
                committed_at_ms: 1_700_000_002_000 + (round as i64) * 1_000,
                equality_columns: &eq_cols,
                upsert_batches: &[up_batch],
                delete_key_batches: &[del_batch],
            })
            .unwrap();
    }

    // Plant a synthetic crash orphan file and arm one CAS conflict on the compaction commit.
    let orphan_rel = "data/crash_orphan_stale.parquet";
    backend.put(orphan_rel, b"stale_orphan_bytes").unwrap();
    let expected_meta_rel = format!("metadata/v{}.metadata.json", committer.current_version() + 1);
    spy.arm_cas_conflict_once(&expected_meta_rel);
    spy.clear_reads();

    let compact_cfg = IcebergCompactionConfig {
        min_input_files: 1,
        keep_snapshots: 1,
        gc_orphans: true,
        orphan_min_age_ms: 1_000,
        max_cas_retries: 3,
        committed_at_ms: Some(1_700_000_010_000),
        ..Default::default()
    };
    let report = compact_iceberg_table(&backend, "v03_orders", &compact_cfg).unwrap();
    assert_eq!(report.partitions_compacted, 1);
    assert_eq!(report.cas_retries, 1, "expected exactly 1 CAS retry after injected conflict");
    assert_eq!(report.output_rows, oracle.len() as u64);
    assert!(report.input_delete_files_dropped >= 3);
    assert!(report.expired_snapshots >= 2);
    assert!(report.deleted_orphan_files >= 1);
    assert!(backend.head(orphan_rel).unwrap().is_none(), "stale orphan file must be GC'd");

    // Bounds pruning proof: disjoint delete file was NEVER fetched from storage during compaction.
    let reads = spy.read_paths();
    assert!(
        !reads.iter().any(|p| p == &disjoint_del_rel),
        "disjoint delete file {disjoint_del_rel} must be pruned by Iceberg bounds"
    );

    // Read back compacted table and verify bit-exact match with Golden Oracle.
    let tid = TableId::new("default", "v03_orders");
    let mut src = SyncIcebergV2Source::open(Arc::clone(&backend), tid.clone()).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut cursor = None;
    let mut actual: BTreeMap<i64, (String, u64)> = BTreeMap::new();
    while let Some((split, next_cur)) = src.next_split(&spec, cursor.as_ref(), 100_000).unwrap() {
        for item in src.read_split(&spec, &split).unwrap() {
            let db = item.unwrap();
            let ids = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let scores = db.payload.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..db.payload.num_rows() {
                let id = ids.value(r);
                let prev = actual.insert(id, (read_str_col(db.payload.column(1).as_ref(), r), scores.value(r).to_bits()));
                assert!(prev.is_none(), "duplicate primary key {id} after compaction");
            }
        }
        cursor = Some(next_cur);
    }
    assert_eq!(actual, oracle, "compacted Iceberg table diverged from Golden Oracle");
}

#[cfg(feature = "postgres")]
pub fn verify_cdc_cross_txn_micro_batch_abort_and_binary_parity(seed: u64) {
    use arrow_array::BinaryViewArray;
    use arrow_select::concat::concat_batches;
    use deltaring_connectors::dblog::{DbLogConfig, DbLogCursor, DbLogWatermarkMachine};
    use deltaring_connectors::pg_wal::{
        decode_pgoutput_v2, encode_pgoutput_v2, encode_xlog_data, OldTuple, PgColumn,
        PgOutputMessage, PgRelation, PgWalDbLogBridge, TupleField, XLogData,
    };
    use deltaring_core::{DeltaBatch, FrameKind};

    let mut rng = SimRng::new(seed);
    let make_rel = |extra_col: bool| {
        let mut cols = vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "score".into(), type_oid: 701, atttypmod: -1 },
            PgColumn { flags: 0, name: "raw".into(), type_oid: 17, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ];
        if extra_col {
            cols.push(PgColumn { flags: 0, name: "ver".into(), type_oid: 23, atttypmod: -1 });
        }
        PgRelation { rel_id: 42, namespace: "public".into(), name: "docs".into(), replica_identity: b'd', columns: cols }
    };
    let rel_v1 = make_rel(false);
    let rel_v2 = make_rel(true);
    let schema_v1 = rel_v1.to_arrow_schema().unwrap();
    let cfg = || DbLogConfig {
        pipeline_id: 7, table_id: 1, vnode_id: 0, epoch_id: 1, schema_ver: 1,
        pk_columns: vec!["id".into()], initial_chunk_rows: 128, min_chunk_rows: 16,
        max_chunk_rows: 1024, target_chunk_bytes: 1024 * 1024, target_chunk_delta_ts: 1_000_000,
    };
    let make_bridge = || {
        let mut cur = DbLogCursor::initial(1, 128);
        cur.backfill_complete = true;
        PgWalDbLogBridge::new(DbLogWatermarkMachine::from_cursor(cfg(), Arc::clone(&schema_v1), cur).unwrap())
            .with_target_table("public", "docs")
    };
    let mut bin_bridge = make_bridge();
    let mut txt_bridge = make_bridge();

    // Verify pgoutput v2 interleaved streaming wire round-trip (StreamStart/Stop/Abort/Commit).
    let wire_s1 = encode_pgoutput_v2(&PgOutputMessage::StreamStart { xid: 500, first_segment: true }, None);
    let wire_ins = encode_pgoutput_v2(
        &PgOutputMessage::Insert { rel_id: 42, tuple: vec![TupleField::Binary(&1i64.to_be_bytes()), TupleField::UnchangedToast] },
        Some(500),
    );
    let wire_abort = encode_pgoutput_v2(&PgOutputMessage::StreamAbort { xid: 501, subxid: 501 }, None);
    assert!(matches!(decode_pgoutput_v2(&wire_s1, false).unwrap(), (None, PgOutputMessage::StreamStart { xid: 500, first_segment: true })));
    assert!(matches!(decode_pgoutput_v2(&wire_ins, true).unwrap(), (Some(500), PgOutputMessage::Insert { rel_id: 42, .. })));
    assert!(matches!(decode_pgoutput_v2(&wire_abort, false).unwrap(), (None, PgOutputMessage::StreamAbort { xid: 501, subxid: 501 })));

    let wrap_w = |lsn: u64, ts: i64, msg: &PgOutputMessage<'_>| -> Vec<u8> {
        let p = encode_pgoutput_v2(msg, None);
        encode_xlog_data(&XLogData { wal_start: lsn, wal_end: lsn, server_ts_us: ts, payload: &p })
    };

    bin_bridge.on_copy_data(&wrap_w(10, 1_000, &PgOutputMessage::Relation(rel_v1.clone()))).unwrap();
    txt_bridge.on_copy_data(&wrap_w(10, 1_000, &PgOutputMessage::Relation(rel_v1))).unwrap();

    let (mut bin_batches, mut txt_batches) = (Vec::<DeltaBatch>::new(), Vec::<DeltaBatch>::new());
    let mut lsn = 100u64;
    let mut xid = 10u32;

    // Interleaved committed short txns + aborted dirty txns + Binary & UnchangedToast + Truncate + DDL.
    for i in 0..8i64 {
        let id = i + 1;
        let score = (id as f64) * 1.5 - 0.25;
        let raw_bytes = vec![(id as u8).wrapping_mul(17), 0xbe, 0xef, (rng.next_u64() & 0xff) as u8];
        let raw_hex = format!("\\x{}", raw_bytes.iter().map(|b| format!("{b:02x}")).collect::<String>());
        let big_body = format!("TOAST_{id:03}_{}", "A".repeat(600));
        let score_s = format!("{score}");
        let id_s = id.to_string();

        // Inject an aborted dirty transaction before every even committed txn (binary path only).
        if i % 2 == 0 {
            let dirty_xid = xid; xid += 1; lsn += 10;
            bin_bridge.on_copy_data(&wrap_w(lsn, 2_000, &PgOutputMessage::Begin { final_lsn: lsn + 20, commit_ts_us: 2_000, xid: dirty_xid })).unwrap();
            let bad_id = (9_000 + id).to_be_bytes();
            let bad_score = 999.0f64.to_be_bytes();
            let out = bin_bridge.on_copy_data(&wrap_w(lsn + 5, 2_000, &PgOutputMessage::Insert {
                rel_id: 42,
                tuple: vec![TupleField::Binary(&bad_id), TupleField::Binary(&bad_score), TupleField::Binary(&[0xde, 0xad]), TupleField::Binary(b"DIRTY_ABORTED")],
            })).unwrap();
            assert!(out.frames.is_empty(), "uncommitted dirty txn must never emit frames");
            bin_bridge.on_abort(u64::from(dirty_xid)).unwrap();
        }

        // Committed txn: Insert (Binary vs Text) + Update with UnchangedToast on Binary path.
        let cxid = xid; xid += 1; lsn += 30;
        let id_bin = id.to_be_bytes();
        let score_bin = score.to_be_bytes();
        let upd_score = score + 10.0;
        let upd_score_bin = upd_score.to_be_bytes();
        let upd_score_s = format!("{upd_score}");

        for (bridge, is_bin) in [(&mut bin_bridge, true), (&mut txt_bridge, false)] {
            bridge.on_copy_data(&wrap_w(lsn, 3_000 + i * 10, &PgOutputMessage::Begin { final_lsn: lsn + 25, commit_ts_us: 3_000 + i * 10, xid: cxid })).unwrap();
            let ins_tuple = if is_bin {
                vec![TupleField::Binary(&id_bin), TupleField::Binary(&score_bin), TupleField::Binary(&raw_bytes), TupleField::Binary(big_body.as_bytes())]
            } else {
                vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(score_s.as_bytes()), TupleField::Text(raw_hex.as_bytes()), TupleField::Text(big_body.as_bytes())]
            };
            bridge.on_copy_data(&wrap_w(lsn + 5, 3_000 + i * 10, &PgOutputMessage::Insert { rel_id: 42, tuple: ins_tuple })).unwrap();
            let upd_tuple = if is_bin {
                vec![TupleField::Binary(&id_bin), TupleField::Binary(&upd_score_bin), TupleField::Binary(&raw_bytes), TupleField::UnchangedToast]
            } else {
                vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(upd_score_s.as_bytes()), TupleField::Text(raw_hex.as_bytes()), TupleField::Text(big_body.as_bytes())]
            };
            bridge.on_copy_data(&wrap_w(lsn + 10, 3_000 + i * 10, &PgOutputMessage::Update { rel_id: 42, old_tuple: None, new_tuple: upd_tuple })).unwrap();
            let committed = bridge.on_copy_data(&wrap_w(lsn + 25, 3_000 + i * 10, &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn + 20, end_lsn: lsn + 25, commit_ts_us: 3_000 + i * 10 })).unwrap();
            let target = if is_bin { &mut bin_batches } else { &mut txt_batches };
            target.extend(committed.frames.into_iter().filter(|f| f.envelope.kind == FrameKind::Data));
        }

        // Truncate boundary at midpoint.
        if i == 3 {
            let txid = xid; xid += 1; lsn += 40;
            for bridge in [&mut bin_bridge, &mut txt_bridge] {
                bridge.on_copy_data(&wrap_w(lsn, 4_000, &PgOutputMessage::Begin { final_lsn: lsn + 20, commit_ts_us: 4_000, xid: txid })).unwrap();
                bridge.on_copy_data(&wrap_w(lsn + 5, 4_000, &PgOutputMessage::Truncate { options: 0, rel_ids: vec![42] })).unwrap();
                bridge.on_copy_data(&wrap_w(lsn + 20, 4_000, &PgOutputMessage::Commit { flags: 0, commit_lsn: lsn + 15, end_lsn: lsn + 20, commit_ts_us: 4_000 })).unwrap();
            }
            assert_eq!(bin_bridge.truncate_count(), 1);
            assert_eq!(txt_bridge.truncate_count(), 1);
        }
    }

    // DDL SchemaEvolution boundary: add column `ver: Int32` and commit one post-DDL txn.
    lsn += 40;
    let bin_ddl = bin_bridge.on_copy_data(&wrap_w(lsn, 5_000, &PgOutputMessage::Relation(rel_v2.clone()))).unwrap();
    let txt_ddl = txt_bridge.on_copy_data(&wrap_w(lsn, 5_000, &PgOutputMessage::Relation(rel_v2))).unwrap();
    assert_eq!(bin_ddl.frames[0].envelope.kind, FrameKind::SchemaEvolution);
    assert_eq!(txt_ddl.frames[0].envelope.kind, FrameKind::SchemaEvolution);

    // Coalesce committed v1 micro-batches and verify bit-exact parity + zero leaked dirty rows.
    let s1 = bin_batches[0].payload.schema();
    let bin_merged = concat_batches(&s1, &bin_batches.iter().map(|b| b.payload.clone()).collect::<Vec<_>>()).unwrap();
    let txt_merged = concat_batches(&s1, &txt_batches.iter().map(|b| b.payload.clone()).collect::<Vec<_>>()).unwrap();
    assert_eq!(bin_merged.num_rows(), 16);
    assert_eq!(bin_merged.num_rows(), txt_merged.num_rows());
    let b_ids = bin_merged.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let t_ids = txt_merged.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let b_sc = bin_merged.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    let t_sc = txt_merged.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    let b_raw = bin_merged.column(2).as_any().downcast_ref::<BinaryViewArray>().unwrap();
    let t_raw = txt_merged.column(2).as_any().downcast_ref::<BinaryViewArray>().unwrap();
    let b_body = bin_merged.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
    let t_body = txt_merged.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
    for r in 0..bin_merged.num_rows() {
        assert!(b_ids.value(r) < 9_000, "leaked aborted dirty row at {r}");
        assert_eq!(b_ids.value(r), t_ids.value(r));
        assert_eq!(b_sc.value(r).to_bits(), t_sc.value(r).to_bits());
        assert_eq!(b_raw.value(r), t_raw.value(r));
        assert_eq!(b_body.value(r), t_body.value(r));
    }
    let _ = OldTuple::Full(Vec::new()); // keep OldTuple exercised
}

#[cfg(all(feature = "postgres", feature = "olap"))]
fn encode_pg_numeric_cents(cents: i128) -> (Vec<u8>, String) {
    let neg = cents < 0;
    let abs = cents.unsigned_abs();
    let int_part = abs / 100;
    let frac_part = abs % 100;
    let txt = format!("{}{int_part}.{frac_part:02}", if neg { "-" } else { "" });
    let mut digits = Vec::<u16>::new();
    let mut tmp = int_part;
    let mut int_digs = Vec::<u16>::new();
    while tmp > 0 {
        int_digs.push((tmp % 10_000) as u16);
        tmp /= 10_000;
    }
    int_digs.reverse();
    let weight: i16 = if int_digs.is_empty() { -1 } else { (int_digs.len() as i16) - 1 };
    digits.extend_from_slice(&int_digs);
    if frac_part > 0 {
        digits.push((frac_part * 100) as u16);
    }
    let sign: u16 = if neg { 0x4000 } else { 0x0000 };
    let mut bin = Vec::with_capacity(8 + digits.len() * 2);
    bin.extend_from_slice(&(digits.len() as u16).to_be_bytes());
    bin.extend_from_slice(&weight.to_be_bytes());
    bin.extend_from_slice(&sign.to_be_bytes());
    bin.extend_from_slice(&2u16.to_be_bytes());
    for d in digits {
        bin.extend_from_slice(&d.to_be_bytes());
    }
    (bin, txt)
}

#[cfg(all(feature = "postgres", feature = "olap"))]
fn push_pgcopy_field(buf: &mut Vec<u8>, val: Option<&[u8]>) {
    match val {
        None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
        Some(v) => {
            buf.extend_from_slice(&(v.len() as i32).to_be_bytes());
            buf.extend_from_slice(v);
        }
    }
}

/// Scenario 3: `PgCopyBinaryDecoder` vs `PgCopyTextDecoder` (random fragmented chunks, NULLs, DLQ)
/// piped through `ClickHouseStreamIngester::encode_batches_into_buf` -> `arrow_ipc::reader::StreamReader`.
#[cfg(all(feature = "postgres", feature = "olap"))]
pub fn verify_pg_copy_binary_vs_text_and_clickhouse_stream_parity(seed: u64) {
    use std::io::Cursor;

    use arrow_array::{BooleanArray, Date32Array, Decimal128Array, TimestampMicrosecondArray};
    use arrow_ipc::reader::StreamReader;
    use deltaring_connectors::clickhouse::stream_ingest::{
        batch_needs_clickhouse_view_cast, ClickHouseStreamIngester,
    };
    use deltaring_connectors::pg_wal::pg_copy_binary::{PgCopyBinaryDecoder, PgCopyTextDecoder};
    use deltaring_connectors::pg_wal::pg_col_to_arrow_field;

    let mut rng = SimRng::new(seed);
    let typmod_10_2 = ((10i32 << 16) | 2) + 4;
    let schema = Arc::new(Schema::new(vec![
        pg_col_to_arrow_field("id", 20, -1, true),
        pg_col_to_arrow_field("score", 701, -1, true),
        pg_col_to_arrow_field("active", 16, -1, true),
        pg_col_to_arrow_field("dt", 1082, -1, true),
        pg_col_to_arrow_field("ts", 1114, -1, true),
        pg_col_to_arrow_field("amount", 1700, typmod_10_2, true),
        pg_col_to_arrow_field("note", 25, -1, true),
    ]));

    let mut bin_wire = Vec::new();
    bin_wire.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    bin_wire.extend_from_slice(&0u32.to_be_bytes());
    bin_wire.extend_from_slice(&0u32.to_be_bytes());
    let mut txt_wire = Vec::new();

    // 20 rows: normal + NULLs + 2 dirty DLQ rows (NaN float, NaN decimal).
    let total_rows = 20usize;
    for r in 0..total_rows {
        bin_wire.extend_from_slice(&7i16.to_be_bytes());
        if r == 5 {
            // All-NULL row
            for _ in 0..7 { push_pgcopy_field(&mut bin_wire, None); }
            txt_wire.extend_from_slice(b"\\N\t\\N\t\\N\t\\N\t\\N\t\\N\t\\N\n");
            continue;
        }
        if r == 11 {
            // Dirty DLQ row 1: NaN float64
            push_pgcopy_field(&mut bin_wire, Some(&11i64.to_be_bytes()));
            push_pgcopy_field(&mut bin_wire, Some(&f64::NAN.to_bits().to_be_bytes()));
            for _ in 0..5 { push_pgcopy_field(&mut bin_wire, None); }
            txt_wire.extend_from_slice(b"11\tNaN\t\\N\t\\N\t\\N\t\\N\t\\N\n");
            continue;
        }
        if r == 17 {
            // Dirty DLQ row 2: NaN numeric (sign = 0xC000)
            push_pgcopy_field(&mut bin_wire, Some(&17i64.to_be_bytes()));
            for _ in 0..4 { push_pgcopy_field(&mut bin_wire, None); }
            let nan_num = [0u8, 0, 0, 0, 0xC0, 0x00, 0, 0];
            push_pgcopy_field(&mut bin_wire, Some(&nan_num));
            push_pgcopy_field(&mut bin_wire, None);
            txt_wire.extend_from_slice(b"17\t\\N\t\\N\t\\N\t\\N\tNaN\t\\N\n");
            continue;
        }

        let id = (r as i64) * 1_000_000 - 5_000_000;
        let score = if r == 2 { -0.0f64 } else { (r as f64) * 0.25 - 1.5 };
        let active = (r % 2) == 0;
        let pg_day = (r as i32) - 5; // relative to 2000-01-01
        let (date_str, ts_str, pg_ts_us) = if pg_day >= 0 {
            let day_of_jan = 1 + pg_day;
            (format!("2000-01-{day_of_jan:02}"), format!("2000-01-{day_of_jan:02} 00:00:05.123456"), i64::from(pg_day) * 86_400_000_000 + 5_123_456)
        } else {
            let day_of_dec = 32 + pg_day;
            (format!("1999-12-{day_of_dec:02}"), format!("1999-12-{day_of_dec:02} 00:00:05.123456"), i64::from(pg_day) * 86_400_000_000 + 5_123_456)
        };
        let cents = ((r as i128) - 8) * 12_345 + 67;
        let (num_bin, num_txt) = encode_pg_numeric_cents(cents);
        let note = format!("row_{r}_量子");

        push_pgcopy_field(&mut bin_wire, Some(&id.to_be_bytes()));
        push_pgcopy_field(&mut bin_wire, Some(&score.to_bits().to_be_bytes()));
        push_pgcopy_field(&mut bin_wire, Some(&[u8::from(active)]));
        push_pgcopy_field(&mut bin_wire, Some(&pg_day.to_be_bytes()));
        push_pgcopy_field(&mut bin_wire, Some(&pg_ts_us.to_be_bytes()));
        push_pgcopy_field(&mut bin_wire, Some(&num_bin));
        if r % 4 == 0 {
            push_pgcopy_field(&mut bin_wire, None);
        } else {
            push_pgcopy_field(&mut bin_wire, Some(note.as_bytes()));
        }

        let score_txt = if r == 2 { "-0.0".to_string() } else { format!("{score}") };
        let note_txt = if r % 4 == 0 { "\\N".to_string() } else { note };
        let line = format!("{id}\t{score_txt}\t{}\t{date_str}\t{ts_str}\t{num_txt}\t{note_txt}\n", if active { "t" } else { "f" });
        txt_wire.extend_from_slice(line.as_bytes());
    }
    bin_wire.extend_from_slice(&(-1i16).to_be_bytes());
    txt_wire.extend_from_slice(b"\\.\n");

    // Feed both streams in random fragmented chunks (1..=19 bytes).
    let mut bin_dec = PgCopyBinaryDecoder::new(Arc::clone(&schema), 7, false);
    let mut txt_dec = PgCopyTextDecoder::new(Arc::clone(&schema), 7, false);
    let (mut bin_out, mut txt_out) = (Vec::new(), Vec::new());

    let mut off = 0usize;
    while off < bin_wire.len() {
        let step = ((rng.next_u64() as usize % 19) + 1).min(bin_wire.len() - off);
        bin_dec.feed_chunk(&bin_wire[off..off + step], &mut bin_out).unwrap();
        off += step;
    }
    bin_dec.finish(&mut bin_out).unwrap();

    off = 0;
    while off < txt_wire.len() {
        let step = ((rng.next_u64() as usize % 19) + 1).min(txt_wire.len() - off);
        txt_dec.feed_chunk(&txt_wire[off..off + step], &mut txt_out).unwrap();
        off += step;
    }
    txt_dec.finish(&mut txt_out).unwrap();

    assert_eq!(bin_out.len(), txt_out.len());
    let mut total_dlq = 0usize;
    for (b, t) in bin_out.iter().zip(txt_out.iter()) {
        assert!(!batch_needs_clickhouse_view_cast(&b.payload), "use_string_view=false must bypass view cast");
        assert!(!batch_needs_clickhouse_view_cast(&t.payload), "use_string_view=false must bypass view cast");
        assert_eq!(b.payload.num_rows(), t.payload.num_rows());
        assert_eq!(b.dlq_count(), t.dlq_count());
        total_dlq += b.dlq_count();
        for r in 0..b.payload.num_rows() {
            assert_eq!(b.is_row_valid(r), t.is_row_valid(r), "DLQ mask mismatch at row {r}");
        }
    }
    assert_eq!(total_dlq, 2, "expected exactly 2 DLQ dirty rows");

    // Encode both through ClickHouseStreamIngester -> ArrowStream -> StreamReader round-trip.
    let bin_rbs: Vec<RecordBatch> = bin_out.iter().map(|b| b.payload.clone()).collect();
    let txt_rbs: Vec<RecordBatch> = txt_out.iter().map(|b| b.payload.clone()).collect();
    let mut ing_bin = ClickHouseStreamIngester::default();
    let mut ing_txt = ClickHouseStreamIngester::default();
    let (s_bin, n_bin) = ing_bin.encode_batches_into_buf(&bin_rbs).unwrap();
    let (s_txt, n_txt) = ing_txt.encode_batches_into_buf(&txt_rbs).unwrap();
    assert_eq!(s_bin.fields().len(), s_txt.fields().len());
    assert_eq!(n_bin, total_rows);
    assert_eq!(n_txt, total_rows);

    let dec_bin: Vec<RecordBatch> = StreamReader::try_new(Cursor::new(ing_bin.ipc_buf()), None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    let dec_txt: Vec<RecordBatch> = StreamReader::try_new(Cursor::new(ing_txt.ipc_buf()), None)
        .unwrap()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(dec_bin.len(), dec_txt.len());

    for (b, t) in dec_bin.iter().zip(dec_txt.iter()) {
        assert_eq!(b.num_rows(), t.num_rows());
        for c in 0..b.num_columns() {
            assert_eq!(b.column(c).null_count(), t.column(c).null_count());
        }
        let (bi, ti) = (b.column(0).as_any().downcast_ref::<Int64Array>().unwrap(), t.column(0).as_any().downcast_ref::<Int64Array>().unwrap());
        let (bf, tf) = (b.column(1).as_any().downcast_ref::<Float64Array>().unwrap(), t.column(1).as_any().downcast_ref::<Float64Array>().unwrap());
        let (bb, tb) = (b.column(2).as_any().downcast_ref::<BooleanArray>().unwrap(), t.column(2).as_any().downcast_ref::<BooleanArray>().unwrap());
        let (bd, td) = (b.column(3).as_any().downcast_ref::<Date32Array>().unwrap(), t.column(3).as_any().downcast_ref::<Date32Array>().unwrap());
        let (bt, tt) = (b.column(4).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap(), t.column(4).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap());
        let (bm, tm) = (b.column(5).as_any().downcast_ref::<Decimal128Array>().unwrap(), t.column(5).as_any().downcast_ref::<Decimal128Array>().unwrap());
        let (bs, ts) = (b.column(6).as_any().downcast_ref::<StringArray>().unwrap(), t.column(6).as_any().downcast_ref::<StringArray>().unwrap());
        for r in 0..b.num_rows() {
            assert_eq!(bi.is_null(r), ti.is_null(r));
            if !bi.is_null(r) { assert_eq!(bi.value(r), ti.value(r)); }
            assert_eq!(bf.is_null(r), tf.is_null(r));
            if !bf.is_null(r) { assert_eq!(bf.value(r).to_bits(), tf.value(r).to_bits()); }
            assert_eq!(bb.is_null(r), tb.is_null(r));
            if !bb.is_null(r) { assert_eq!(bb.value(r), tb.value(r)); }
            assert_eq!(bd.is_null(r), td.is_null(r));
            if !bd.is_null(r) { assert_eq!(bd.value(r), td.value(r)); }
            assert_eq!(bt.is_null(r), tt.is_null(r));
            if !bt.is_null(r) { assert_eq!(bt.value(r), tt.value(r)); }
            assert_eq!(bm.is_null(r), tm.is_null(r));
            if !bm.is_null(r) { assert_eq!(bm.value(r), tm.value(r)); }
            assert_eq!(bs.is_null(r), ts.is_null(r));
            if !bs.is_null(r) { assert_eq!(bs.value(r), ts.value(r)); }
        }
    }
}
