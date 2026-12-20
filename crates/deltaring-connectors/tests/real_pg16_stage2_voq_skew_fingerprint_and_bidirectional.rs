//! Real PostgreSQL 16 + Fjall + Iceberg v2 Stage-2 Differentiation & Stress E2E Suite:
//! 1. **101-Table VOQ Non-Blocking Async DDL (`单表慢 DDL 不卡其余百表`)**:
//!    Creates 101 live tables in PostgreSQL 16 (`tbl_000`..`tbl_100`), streams real `pgoutput`
//!    logical replication mutations across all 101 tables into `VoqCoordinator`: puts `tbl_000` into
//!    `begin_async_ddl` (`Fjall` `voq_backlog`), verifies the remaining 100 tables drain & commit
//!    into PostgreSQL 16 with zero stall, executes live `ALTER TABLE` on target `tbl_000`, and
//!    calls `finish_async_ddl` to catch up 100% losslessly.
//! 2. **Skewed Large-Table Lazy Cursor Split (`大表倾斜游标分片`) + Equality Delete + Bidirectional Sync**:
//!    Inserts 15,000 heavily skewed composite keys (`(1..=5000)` dense + `10^12` empty key-space gap +
//!    `(10^12+1 ..= 10^12+10000)`) into PostgreSQL 16, enumerates splits lazily via `PgCatalogSplitAdapter`
//!    (`target_rows = 2500` -> exact 6 balanced splits, zero empty gap splits!), writes to Iceberg v2,
//!    applies live `Upsert + DeleteByKey` via Equality Delete (`content = 2`), and syncs
//!    `SyncIcebergV2Source -> PgTransactionalSink` (`Prepared2Pc` real `PREPARE TRANSACTION` + `COMMIT PREPARED`!).
//! 3. **`VNode` mod `2^64` Homomorphic Fingerprint Tamper Detection (`VNode 同态指纹秒级抓篡改`)**:
//!    Verifies 64-VNode rolling fingerprints match bit-for-bit between source stream and target PG 16
//!    despite different batch sizes, then tampers 1 single row out of 14,999 rows directly in target PG 16
//!    and pinpoints the exact 1 corrupted VNode bucket in milliseconds.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_pg16_stage2_voq_skew_fingerprint_and_bidirectional -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    align_sink_table_schema, with_logical_type, CdcEvent, ChangelogBatch, DbLogConfig, DbLogCursor,
    DbLogWatermarkMachine, DropColumnPolicy, FingerprintMode, LogicalType, OpaqueCursor,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata, SplitEnumerator, SplitReader,
    SyncRunnerConfig, TableId, TableSchemaPlan, TableSpec, TableVoqState, TransactionalTableSink,
    VNodeFingerprintTracker, VoqConfig, VoqCoordinator, WriteMode,
};
use deltaring_connectors::{
    discover_database_tables, LocalFsBackend, MultiTableWalMultiplexer, PgCatalogSplitAdapter,
    PgCommitMode, PgQueryClient, PgReplicationClient, PgReplicationClientConfig,
    PgTransactionalSink, PgWalDbLogBridge, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
    SyncIcebergV2Source, TableRegistration,
};
use deltaring_core::{FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, CreditBackpressureController, MemoryQuotaMonitor,
    IDLE_SOURCE_LEASE_MS,
};
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

const PG_IMAGE: &str = "postgres:16-alpine";

struct EphemeralPg16 {
    container_id: String,
    host_port: u16,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=384m",
                "-p", "127.0.0.1::5432",
                PG_IMAGE,
                "-c", "wal_level=logical",
                "-c", "max_replication_slots=8",
                "-c", "max_wal_senders=8",
                "-c", "max_prepared_transactions=32",
                "-c", "timezone=UTC",
                "-c", "datestyle=ISO, MDY",
            ])
            .output()
            .expect("failed to execute `docker run`");
        assert!(out.status.success(), "docker run failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_host_port();
        guard.wait_ready(Duration::from_secs(30));
        guard
    }

    fn resolve_host_port(&self) -> u16 {
        let out = Command::new("docker").args(["port", &self.container_id, "5432/tcp"]).output().unwrap();
        assert!(out.status.success());
        let text = String::from_utf8_lossy(&out.stdout);
        text.lines().next().unwrap().trim().rsplit(':').next().unwrap().parse().unwrap()
    }

    fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if Command::new("docker")
                .args(["exec", &self.container_id, "pg_isready", "-U", "postgres"])
                .output()
                .is_ok_and(|o| o.status.success())
            {
                let probe = Command::new("docker")
                    .args(["exec", &self.container_id, "psql", "-U", "postgres", "-d", "postgres", "-tAc", "SELECT 1"])
                    .output()
                    .unwrap();
                if probe.status.success() && String::from_utf8_lossy(&probe.stdout).trim() == "1" {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(200));
        }
        panic!("ephemeral PG 16 did not become ready");
    }

    fn psql(&self, sql: &str) -> String {
        let mut child = Command::new("docker")
            .args([
                "exec", "-i", &self.container_id,
                "psql", "-X", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-At",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("psql spawn");
        child.stdin.as_mut().unwrap().write_all(sql.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "psql failed: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn cfg(&self) -> PgReplicationClientConfig {
        PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "postgres")
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine)"]
fn real_pg16_101_table_voq_async_ddl_15k_skewed_splits_iceberg_eq_delete_2pc_pg_sink_and_vnode_tamper() {
    let pg = EphemeralPg16::start();
    let tmp = ScopedTempDir::new("real_pg16_stage2");
    let fjall = Arc::new(FjallStateStore::open(tmp.path().join("fjall"), 16 * 1024 * 1024).unwrap());

    // =========================================================================
    // PART 1: 101-Table Live WAL -> VOQ Single-Table Async DDL Isolation
    // =========================================================================
    pg.psql("CREATE SCHEMA src_voq; CREATE SCHEMA dst_voq;");
    let mut ddl_batch = String::new();
    for i in 0..101 {
        ddl_batch.push_str(&format!(
            "CREATE TABLE src_voq.tbl_{i:03} (id BIGINT PRIMARY KEY, val TEXT NOT NULL); \
             CREATE TABLE dst_voq.tbl_{i:03} (id BIGINT PRIMARY KEY, val TEXT NOT NULL);"
        ));
    }
    ddl_batch.push_str("CREATE PUBLICATION pub_stage2 FOR TABLES IN SCHEMA src_voq;");
    ddl_batch.push_str("SELECT pg_create_logical_replication_slot('slot_stage2_voq', 'pgoutput');");
    pg.psql(&ddl_batch);

    let cfg = pg.cfg();
    let mut q_disc = PgQueryClient::connect(&cfg).unwrap();
    let discovered = discover_database_tables(&mut q_disc, Some(&["src_voq"])).unwrap();
    assert_eq!(discovered.len(), 101);

    let quota = Arc::new(AtomicQuotaTracker::new(256 * 1024 * 1024));
    let bp = CreditBackpressureController::new(
        Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
        Some(Arc::clone(&fjall) as Arc<dyn StateStore>),
        16,
    );
    let (ring_tx, mut ring_rx) = create_spsc_ring(4096);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);
    let mut voq = VoqCoordinator::new(VoqConfig::default(), Arc::clone(&fjall) as Arc<dyn StateStore>).unwrap();

    for (idx, t) in discovered.iter().enumerate() {
        let table_id = (idx + 1) as u32;
        let db_cfg = DbLogConfig {
            pipeline_id: 1,
            table_id,
            vnode_id: 0,
            schema_ver: 1,
            epoch_id: 1,
            pk_columns: vec!["id".into()],
            min_chunk_rows: 1,
            max_chunk_rows: 1024,
            initial_chunk_rows: 64,
            target_chunk_bytes: 65_536,
            target_chunk_delta_ts: 1_000,
        };
        let mut cursor = DbLogCursor::initial(table_id, 64);
        cursor.backfill_complete = true;
        let dblog = DbLogWatermarkMachine::from_cursor(db_cfg, t.to_arrow_schema(), cursor).unwrap();
        mux.register_table(
            TableRegistration {
                table_id,
                namespace: t.namespace.clone(),
                name: t.name.clone(),
                rel_id: Some(t.rel_oid),
                bridge: PgWalDbLogBridge::new(dblog),
            },
            1_000,
        )
        .unwrap();
        voq.register_table(TableId::new("src_voq", &t.name), None);
    }

    let mut rep = PgReplicationClient::connect(&cfg).unwrap();
    let _sys = rep.identify_system().unwrap();
    rep.start_logical_replication("slot_stage2_voq", 0, &["pub_stage2"]).unwrap();

    // Put ONLY `src_voq.tbl_000` into `DdlBacklogSpilling` (simulating a slow 30-minute target ALTER TABLE),
    // then fire a single multi-table transaction inserting 2 rows into ALL 101 tables (`202` rows total)!
    let t0 = TableId::new("src_voq", "tbl_000");
    assert!(voq.begin_async_ddl(&t0).unwrap().is_empty());
    assert_eq!(voq.table_state(&t0), Some(&TableVoqState::DdlBacklogSpilling));

    let mut ins_101 = String::from("BEGIN;");
    for i in 0..101 {
        ins_101.push_str(&format!(
            "INSERT INTO src_voq.tbl_{i:03} VALUES (1, 'r1_{i:03}'), (2, 'r2_{i:03}');"
        ));
    }
    ins_101.push_str("COMMIT;");
    pg.psql(&ins_101);

    let t_voq_wal = Instant::now();
    let mut routed_rows = 0usize;
    let mut cur_seq = 1_000u64;
    let deadline = Instant::now() + Duration::from_secs(10);
    while routed_rows < 202 && Instant::now() < deadline {
        if let Some(frame) = rep.read_copy_data(Duration::from_millis(200)).unwrap() {
            mux.on_copy_data(&frame, 1_000).unwrap();
            while let Some(qb) = ring_rx.try_pop() {
                if qb.envelope.kind == FrameKind::Data && qb.payload.num_rows() > 0 {
                    let tbl_num = qb.envelope.table_id;
                    let n = qb.payload.num_rows();
                    let t_id = TableId::new("src_voq", format!("tbl_{:03}", tbl_num - 1));
                    cur_seq += 1;
                    voq.ingest_event(CdcEvent::Data {
                        xid: None,
                        table: t_id,
                        cursor: OpaqueCursor::from_u64(cur_seq),
                        batch: ChangelogBatch::from_deltaring(qb),
                    })
                    .unwrap();
                    routed_rows += n;
                }
            }
        }
    }
    let voq_wal_ms = t_voq_wal.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(routed_rows, 202, "all 202 rows across 101 tables must decode from single replication stream");

    // Verify `tbl_000` is safely buffered in Fjall (0 ready in memory), while ALL OTHER 100 tables
    // (`tbl_001..tbl_100`) drain & commit into `dst_voq.tbl_*` immediately via `PgTransactionalSink`!
    let t_voq_sink = Instant::now();
    assert!(voq.drain_ready_batches(&t0).is_empty());
    let mut sink_conn = PgQueryClient::connect(&cfg).unwrap();
    for i in 1..101 {
        let src_t = TableId::new("src_voq", format!("tbl_{i:03}"));
        let dst_t = TableId::new("dst_voq", format!("tbl_{i:03}"));
        let ready = voq.drain_ready_batches(&src_t);
        assert!(!ready.is_empty());
        let last_cur = ready.last().unwrap().0.clone();
        let mut pg_sink = PgTransactionalSink::new(&mut sink_conn, dst_t.clone(), vec!["id".into()]);
        let batches: Vec<RecordBatch> = ready.iter().map(|(_, cb)| cb.batch.payload.clone()).collect();
        let cfg_align = SyncRunnerConfig { write_mode: WriteMode::Upsert, drop_policy: DropColumnPolicy::KeepNullable, ..Default::default() };
        let spec_t = TableSpec::new(dst_t, batches[0].schema(), vec!["id".into()]);
        align_sink_table_schema(SourceCapabilities::default(), &spec_t, &mut pg_sink, &cfg_align).unwrap();
        let lbl = format!("voq_{i:03}_e1");
        pg_sink.begin_epoch(&lbl, 1, WriteMode::Upsert).unwrap();
        for b in &batches {
            if b.num_rows() > 0 { pg_sink.write_op(SinkWriteOp::Upsert { batch: b, changed_cols_mask: None }).unwrap(); }
        }
        let tok = pg_sink.prepare_epoch(&lbl, 1).unwrap();
        pg_sink.commit_epoch(&tok).unwrap();
        voq.mark_table_committed(&src_t, last_cur);
    }
    assert_eq!(pg.psql("SELECT count(*) FROM dst_voq.tbl_050"), "2");
    assert_eq!(pg.psql("SELECT count(*) FROM dst_voq.tbl_100"), "2");
    assert_eq!(pg.psql("SELECT count(*) FROM dst_voq.tbl_000"), "0");

    // Finish target DDL on `dst_voq.tbl_000` (`ADD COLUMN extra TEXT`) and replay spilled Fjall backlog!
    pg.psql("ALTER TABLE dst_voq.tbl_000 ADD COLUMN extra TEXT");
    let replayed = voq.finish_async_ddl(&t0).unwrap();
    assert!(replayed >= 1);
    let t0_ready = voq.drain_ready_batches(&t0);
    assert_eq!(t0_ready.len(), replayed);
    {
        let batches: Vec<RecordBatch> = t0_ready.iter().map(|(_, cb)| cb.batch.payload.clone()).collect();
        let dst0 = TableId::new("dst_voq", "tbl_000");
        let mut pg_sink = PgTransactionalSink::new(&mut sink_conn, dst0.clone(), vec!["id".into()]);
        let cfg_align = SyncRunnerConfig { write_mode: WriteMode::Upsert, drop_policy: DropColumnPolicy::KeepNullable, ..Default::default() };
        let spec0 = TableSpec::new(dst0, batches[0].schema(), vec!["id".into()]);
        align_sink_table_schema(SourceCapabilities::default(), &spec0, &mut pg_sink, &cfg_align).unwrap();
        pg_sink.begin_epoch("voq_000_e1", 1, WriteMode::Upsert).unwrap();
        for b in &batches {
            if b.num_rows() > 0 { pg_sink.write_op(SinkWriteOp::Upsert { batch: b, changed_cols_mask: None }).unwrap(); }
        }
        let tok = pg_sink.prepare_epoch("voq_000_e1", 1).unwrap();
        pg_sink.commit_epoch(&tok).unwrap();
    }
    assert_eq!(pg.psql("SELECT count(*) FROM dst_voq.tbl_000"), "2");
    let voq_sink_ms = t_voq_sink.elapsed().as_secs_f64() * 1_000.0;
    drop(rep);

    // =========================================================================
    // PART 2 & 3: 15,000-Row Skewed Composite-PK Split -> Iceberg Equality Delete
    //             -> Iceberg Source -> PG 2PC Sink + VNode Tamper Detection
    // =========================================================================
    pg.psql(
        "CREATE SCHEMA skew_test; \
         CREATE TABLE skew_test.orders_src ( \
             region_id BIGINT NOT NULL, \
             order_id BIGINT NOT NULL, \
             note TEXT NOT NULL, \
             PRIMARY KEY (region_id, order_id) \
         ); \
         INSERT INTO skew_test.orders_src \
             SELECT 1, g, 'dense_' || g FROM generate_series(1, 5000) g; \
         INSERT INTO skew_test.orders_src \
             SELECT 999999, 1000000000000 + g, 'skew_' || g FROM generate_series(1, 10000) g;",
    );

    let src_tbl = TableId::new("skew_test", "orders_src");
    let mut split_client = PgQueryClient::connect(&cfg).unwrap();
    let mut adapter = PgCatalogSplitAdapter::new(&mut split_client, 2, false);
    let spec = adapter.table_spec(&src_tbl).unwrap();
    assert_eq!(spec.pk_columns, vec!["region_id", "order_id"]);

    let ice_dir = tmp.path().join("skew_iceberg");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&ice_dir).unwrap());
    let ice_committer = SyncIcebergV2Committer::open_or_create(ice_be, "orders_ice", Vec::new()).unwrap();
    let mut ice_sink = SyncIcebergTransactionalSink::new(src_tbl.clone(), spec.pk_columns.clone(), ice_committer);
    ice_sink.set_commit_timestamp_ms(1_700_000_100_000);
    ice_sink
        .apply_plan(
            &src_tbl,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&spec.schema),
                pk_columns: spec.pk_columns.clone(),
            },
        )
        .unwrap();

    let mut src_fp = VNodeFingerprintTracker::new(
        &spec.schema,
        &spec.pk_columns,
        64,
        FingerprintMode::StatelessFullImage,
    )
    .unwrap();

    let t_skew_ice = Instant::now();
    let mut split_cur = None;
    let mut split_sizes = Vec::new();
    ice_sink.begin_epoch("deltaring_p2_t1_e1", 1, WriteMode::Append).unwrap();
    while let Some((split_desc, next_c)) = adapter.next_split(&spec, split_cur.as_ref(), 2_500).unwrap() {
        split_cur = Some(next_c);
        let mut rows_in_split = 0usize;
        for qb_res in adapter.read_split(&spec, &split_desc).unwrap() {
            let qb = qb_res.unwrap();
            rows_in_split += qb.payload.num_rows();
            src_fp.observe_zset_batch(&qb).unwrap();
            ice_sink.write_op(SinkWriteOp::Append(&qb.payload)).unwrap();
        }
        split_sizes.push(rows_in_split);
    }
    let tok_e1 = ice_sink.prepare_epoch("deltaring_p2_t1_e1", 1).unwrap();
    ice_sink.commit_epoch(&tok_e1).unwrap();
    let skew_ice_ms = t_skew_ice.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(split_sizes, vec![2_500, 2_500, 2_500, 2_500, 2_500, 2_500]);

    // Apply Epoch 2 mutations (`Upsert (1, 10): "dense_10" -> "UPDATED_10"` AND `Delete (1, 20)`)
    let zset_schema = Arc::new(Schema::new(vec![
        Field::new("region_id", DataType::Int64, true),
        Field::new("order_id", DataType::Int64, true),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let delta_rb = RecordBatch::try_new(
        Arc::clone(&zset_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 1])),
            Arc::new(Int64Array::from(vec![10, 10, 20])),
            Arc::new(StringViewArray::from(vec!["dense_10", "UPDATED_10", "dense_20"])),
        ],
    )
    .unwrap();
    let delta_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(2, 1, 0, 2, 2_000, 1, 3),
        delta_rb,
        None,
        Some(arrow_buffer::ScalarBuffer::from(vec![-1, 1, -1])),
    )
    .unwrap();
    src_fp.observe_zset_batch(&delta_qb).unwrap();

    let ups_rb = RecordBatch::try_new(
        Arc::clone(&zset_schema),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(StringViewArray::from(vec!["UPDATED_10"])),
        ],
    )
    .unwrap();
    let del_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("region_id", DataType::Int64, true),
            Field::new("order_id", DataType::Int64, true),
        ])),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Int64Array::from(vec![20]))],
    )
    .unwrap();
    ice_sink.set_commit_timestamp_ms(1_700_000_200_000);
    ice_sink.begin_epoch("deltaring_p2_t1_e2", 2, WriteMode::Upsert).unwrap();
    ice_sink.write_op(SinkWriteOp::Upsert { batch: &ups_rb, changed_cols_mask: None }).unwrap();
    ice_sink.write_op(SinkWriteOp::DeleteByKey(&del_rb)).unwrap();
    let tok_e2 = ice_sink.prepare_epoch("deltaring_p2_t1_e2", 2).unwrap();
    ice_sink.commit_epoch(&tok_e2).unwrap();

    // External Official Apache PyIceberg Metadata/Avro-Manifest Parser + DuckDB Parquet Interop Check!
    // (PyIceberg validates our v3 metadata JSON, Avro ManifestList, Delete Manifest `ManifestContent.DELETES`,
    // `DataFileContent.EQUALITY_DELETES`, `equality_ids == [1, 2]`, and sequence numbers!)
    let py_check = r#"
import pathlib, sys
import duckdb
from pyiceberg.manifest import DataFileContent, ManifestContent
from pyiceberg.table import StaticTable

meta_path = pathlib.Path(sys.argv[1]) / "metadata" / "v3.metadata.json"
st = StaticTable.from_metadata(
    meta_path.as_uri(),
    properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
)
snap = st.current_snapshot()
assert snap is not None and snap.sequence_number == 2
manifests = snap.manifests(st.io)
data_mfs = [m for m in manifests if m.content == ManifestContent.DATA]
del_mfs = [m for m in manifests if m.content == ManifestContent.DELETES]
assert len(data_mfs) == 2 and len(del_mfs) == 1, f"unexpected manifests: {manifests}"

del_entries = del_mfs[0].fetch_manifest_entry(st.io)
assert len(del_entries) == 1
df_del = del_entries[0].data_file
assert df_del.content == DataFileContent.EQUALITY_DELETES
assert list(df_del.equality_ids) == [1, 2], f"unexpected equality_ids: {df_del.equality_ids}"
assert df_del.record_count == 2

# Cross-verify exact Merge-on-Read result via DuckDB over the PyIceberg-resolved Parquet files!
e1_file = data_mfs[0].fetch_manifest_entry(st.io)[0].data_file.file_path.replace("file:///", "")
e2_file = data_mfs[1].fetch_manifest_entry(st.io)[0].data_file.file_path.replace("file:///", "")
eq_file = df_del.file_path.replace("file:///", "")

con = duckdb.connect(":memory:")
total = con.execute(
    """
    WITH merged AS (
        SELECT d.region_id, d.order_id, d.note
        FROM read_parquet(?) d
        WHERE NOT EXISTS (
            SELECT 1 FROM read_parquet(?) k
            WHERE k.region_id = d.region_id AND k.order_id = d.order_id
        )
        UNION ALL
        SELECT region_id, order_id, note FROM read_parquet(?)
    )
    SELECT count(*),
           max(CASE WHEN region_id = 1 AND order_id = 10 THEN note END),
           sum(CASE WHEN region_id = 1 AND order_id = 20 THEN 1 ELSE 0 END)
    FROM merged
    """,
    [e1_file, eq_file, e2_file],
).fetchone()
assert total == (14999, "UPDATED_10", 0), f"DuckDB MoR mismatch: {total}"
print("PYICEBERG_EQUALITY_DELETE_INTEROP=OK")
"#;
    let py_out = Command::new("uv")
        .args([
            "run",
            "--with", "duckdb", "--with", "pyarrow", "--with", "pyiceberg", "--with", "fsspec",
            "python", "-c", py_check,
            ice_dir.to_str().unwrap(),
        ])
        .output()
        .expect("uv pyiceberg equality-delete check");
    let py_stdout = String::from_utf8_lossy(&py_out.stdout);
    let py_stderr = String::from_utf8_lossy(&py_out.stderr);
    assert!(
        py_out.status.success() && py_stdout.contains("PYICEBERG_EQUALITY_DELETE_INTEROP=OK"),
        "PyIceberg Equality Delete verification failed:\nSTDOUT:\n{py_stdout}\nSTDERR:\n{py_stderr}"
    );

    // Sync `SyncIcebergV2Source -> PgTransactionalSink` (`PgCommitMode::Prepared2Pc` real `PREPARE TRANSACTION`!)
    let dst_tbl = TableId::new("skew_test", "orders_dst");
    let mut ice_src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), src_tbl.clone())
        .unwrap()
        .with_pk_columns(spec.pk_columns.clone());
    let ice_spec = ice_src.table_spec(&src_tbl).unwrap();

    let mut dst_conn = PgQueryClient::connect(&cfg).unwrap();
    let mut pg_2pc_sink = PgTransactionalSink::new(&mut dst_conn, dst_tbl.clone(), spec.pk_columns.clone())
        .with_commit_mode(PgCommitMode::Prepared2Pc);
    pg_2pc_sink
        .apply_plan(
            &dst_tbl,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&ice_spec.schema),
                pk_columns: spec.pk_columns.clone(),
            },
        )
        .unwrap();

    let t_ice2pg = Instant::now();
    pg_2pc_sink.begin_epoch("deltaring_p2_ice2pg_e1", 1, WriteMode::Upsert).unwrap();
    let mut ice_cur = None;
    let mut synced_rows = 0u64;
    while let Some((sp, nc)) = ice_src.next_split(&ice_spec, ice_cur.as_ref(), 4_000).unwrap() {
        ice_cur = Some(nc);
        for qb_res in ice_src.read_split(&ice_spec, &sp).unwrap() {
            let qb = qb_res.unwrap();
            synced_rows += pg_2pc_sink
                .write_op(SinkWriteOp::Upsert { batch: &qb.payload, changed_cols_mask: None })
                .unwrap();
        }
    }
    let pg_tok = pg_2pc_sink.prepare_epoch("deltaring_p2_ice2pg_e1", 1).unwrap();
    assert_eq!(pg.psql("SELECT count(*) FROM skew_test.orders_dst"), "0");
    let pg_rec = pg_2pc_sink.commit_epoch(&pg_tok).unwrap();
    let ice2pg_ms = t_ice2pg.elapsed().as_secs_f64() * 1_000.0;
    assert_eq!(synced_rows, 14_999);
    assert_eq!(pg_rec.physical_rows_written, 14_999);
    assert_eq!(pg.psql("SELECT count(*) FROM skew_test.orders_dst"), "14999");
    assert_eq!(
        pg.psql("SELECT note FROM skew_test.orders_dst WHERE region_id = 1 AND order_id = 10"),
        "UPDATED_10"
    );
    assert_eq!(
        pg.psql("SELECT count(*) FROM skew_test.orders_dst WHERE region_id = 1 AND order_id = 20"),
        "0"
    );

    let compute_pg_fp = |port: u16| -> VNodeFingerprintTracker {
        let mut c = PgQueryClient::connect(&PgReplicationClientConfig::new(
            "127.0.0.1",
            port,
            "postgres",
            "postgres",
        ))
        .unwrap();
        let mut ad = PgCatalogSplitAdapter::new(&mut c, 3, false);
        let sp_spec = ad.table_spec(&dst_tbl).unwrap();
        let mut fp = VNodeFingerprintTracker::new(
            &sp_spec.schema,
            &sp_spec.pk_columns,
            64,
            FingerprintMode::StatelessFullImage,
        )
        .unwrap();
        let mut cur = None;
        while let Some((sp, nc)) = ad.next_split(&sp_spec, cur.as_ref(), 1_111).unwrap() {
            cur = Some(nc);
            for qb_res in ad.read_split(&sp_spec, &sp).unwrap() {
                fp.observe_zset_batch(&qb_res.unwrap()).unwrap();
            }
        }
        fp
    };

    let dst_fp_clean = compute_pg_fp(pg.host_port);
    assert_eq!(src_fp.diff_drifted_vnodes(&dst_fp_clean).unwrap(), Vec::<u16>::new());

    // Tamper 1 single column of 1 single row out of 14,999 rows in target PostgreSQL 16:
    // `diff_drifted_vnodes` MUST pinpoint the EXACT 1 corrupted VNode bucket!
    pg.psql("UPDATE skew_test.orders_dst SET note = 'TAMPERED_BY_HAND' WHERE region_id = 999999 AND order_id = 1000000004321");
    let t_start = Instant::now();
    let dst_fp_tampered = compute_pg_fp(pg.host_port);
    let drifted = src_fp.diff_drifted_vnodes(&dst_fp_tampered).unwrap();
    assert_eq!(drifted.len(), 1, "single-row tamper must isolate to exactly 1 of 64 VNode buckets");
    let tamper_ms = t_start.elapsed().as_secs_f64() * 1_000.0;

    // =========================================================================
    // PART 4: 100,000-Row Multi-Type `COPY BINARY` (`Append` + `Upsert` + `DeleteByKey`)
    // =========================================================================
    let bulk_tbl = TableId::new("skew_test", "bulk_copy_bin");
    let bulk_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        with_logical_type(Field::new("trace_uuid", DataType::Utf8View, false), LogicalType::Uuid),
        Field::new("amount", DataType::Decimal128(18, 4), false),
        Field::new("event_ts", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(Arc::from("UTC"))), false),
        with_logical_type(Field::new("payload", DataType::Utf8View, false), LogicalType::Json),
        Field::new("raw_bytes", DataType::BinaryView, true),
        Field::new("label", DataType::Utf8View, false),
    ]));
    let n_bulk = 100_000usize;
    let ids: Vec<i64> = (0..n_bulk as i64).collect();
    let uuids: Vec<String> = (0..n_bulk).map(|i| format!("550e8400-e29b-41d4-a716-{i:012x}")).collect();
    let amts: Vec<i128> = (0..n_bulk as i128).map(|i| if i % 3 == 0 { -1_234_567_895 } else { i * 10_000 + 2_500 }).collect();
    let tss: Vec<i64> = (0..n_bulk as i64).map(|i| 1_700_000_000_000_000 + i * 1_000).collect();
    let jsons: Vec<String> = (0..n_bulk).map(|i| format!("{{\"v\":{i}}}")).collect();
    let bins: Vec<Option<&[u8]>> = (0..n_bulk).map(|i| if i % 5 == 0 { None } else { Some(b"\xde\xad\xbe\xef".as_slice()) }).collect();
    let labels: Vec<String> = (0..n_bulk).map(|i| format!("init_{i}")).collect();

    let bulk_rb = RecordBatch::try_new(
        Arc::clone(&bulk_schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from(uuids)),
            Arc::new(arrow_array::Decimal128Array::from(amts).with_precision_and_scale(18, 4).unwrap()),
            Arc::new(arrow_array::TimestampMicrosecondArray::from(tss).with_timezone("UTC")),
            Arc::new(StringViewArray::from(jsons)),
            Arc::new(arrow_array::BinaryViewArray::from(bins)),
            Arc::new(StringViewArray::from(labels)),
        ],
    )
    .unwrap();

    let mut bulk_conn = PgQueryClient::connect(&cfg).unwrap();
    let mut bulk_sink = PgTransactionalSink::new(&mut bulk_conn, bulk_tbl.clone(), vec!["id".into()])
        .with_commit_mode(PgCommitMode::Prepared2Pc);
    bulk_sink
        .apply_plan(
            &bulk_tbl,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&bulk_schema),
                pk_columns: vec!["id".into()],
            },
        )
        .unwrap();

    // 4a. Direct `COPY BINARY` Append of 100,000 rich multi-type rows under `Prepared2Pc`
    let t_app = Instant::now();
    bulk_sink.begin_epoch("deltaring_bulk_e1", 1, WriteMode::Append).unwrap();
    bulk_sink.write_op(SinkWriteOp::Append(&bulk_rb)).unwrap();
    let tok_b1 = bulk_sink.prepare_epoch("deltaring_bulk_e1", 1).unwrap();
    bulk_sink.commit_epoch(&tok_b1).unwrap();
    let bulk_append_ms = t_app.elapsed().as_secs_f64() * 1_000.0;

    // 4b. Staged `UNLOGGED` `COPY BINARY` Upsert of 50,000 rows + DeleteByKey of 10,000 rows under `Prepared2Pc`
    let ups_50k = bulk_rb.slice(0, 50_000);
    let del_10k = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from((90_000..100_000i64).collect::<Vec<_>>()))],
    )
    .unwrap();
    let t_ups = Instant::now();
    bulk_sink.begin_epoch("deltaring_bulk_e2", 2, WriteMode::Upsert).unwrap();
    bulk_sink.write_op(SinkWriteOp::Upsert { batch: &ups_50k, changed_cols_mask: None }).unwrap();
    bulk_sink.write_op(SinkWriteOp::DeleteByKey(&del_10k)).unwrap();
    let tok_b2 = bulk_sink.prepare_epoch("deltaring_bulk_e2", 2).unwrap();
    bulk_sink.commit_epoch(&tok_b2).unwrap();
    let bulk_upsert_del_ms = t_ups.elapsed().as_secs_f64() * 1_000.0;

    assert_eq!(pg.psql("SELECT count(*) FROM skew_test.bulk_copy_bin"), "90000");
    assert_eq!(
        pg.psql("SELECT trace_uuid::text, amount::text, payload->>'v', encode(raw_bytes, 'hex') FROM skew_test.bulk_copy_bin WHERE id = 3"),
        "550e8400-e29b-41d4-a716-000000000003|-123456.7895|3|deadbeef"
    );

    // =========================================================================
    // PART 5: Adversarial Regressions on Real PG 16 (P0-1, P0-2, P0-3, P1-1)
    // =========================================================================
    // 5a. P0-2: Partial-column `Upsert` (`changed_cols_mask`) onto a table with `NOT NULL` unchanged
    //     column (`must_keep TEXT NOT NULL`, no default) + `def_tag TEXT NOT NULL DEFAULT 'AUTO_DEF'`!
    pg.psql(
        "CREATE TABLE skew_test.partial_nn ( \
             id BIGINT PRIMARY KEY, \
             status TEXT NOT NULL, \
             must_keep TEXT NOT NULL, \
             def_tag TEXT NOT NULL DEFAULT 'AUTO_DEF' \
         ); \
         INSERT INTO skew_test.partial_nn (id, status, must_keep, def_tag) \
             SELECT g, 'INIT', 'TOAST_' || g, 'ORIG_' || g FROM generate_series(1, 80) g;",
    );
    let p_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("status", DataType::Utf8View, false),
        Field::new("must_keep", DataType::Utf8View, true),
        Field::new("def_tag", DataType::Utf8View, true),
    ]));
    // Update all 80 rows via `COPY BINARY` (`>= 64` rows) with `must_keep` & `def_tag` = NULL (`mask = [true, true, false, false]`)
    let p_rb_80 = RecordBatch::try_new(
        Arc::clone(&p_schema),
        vec![
            Arc::new(Int64Array::from((1..=80i64).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(vec!["COPY_UPD"; 80])),
            Arc::new(StringViewArray::from(vec![None::<&str>; 80])),
            Arc::new(StringViewArray::from(vec![None::<&str>; 80])),
        ],
    )
    .unwrap();
    // And update 2 rows via `< 64`-row text CTE SQL path (`id = 1, 2`)
    let p_rb_2 = RecordBatch::try_new(
        Arc::clone(&p_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["SQL_UPD_1", "SQL_UPD_2"])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None])),
        ],
    )
    .unwrap();
    {
        let mut p_sink = PgTransactionalSink::new(&mut bulk_conn, TableId::new("skew_test", "partial_nn"), vec!["id".into()]);
        p_sink.begin_epoch("deltaring_p02_e1", 1, WriteMode::Upsert).unwrap();
        p_sink.write_op(SinkWriteOp::Upsert { batch: &p_rb_80, changed_cols_mask: Some(&[true, true, false, false]) }).unwrap();
        p_sink.write_op(SinkWriteOp::Upsert { batch: &p_rb_2, changed_cols_mask: Some(&[true, true, false, false]) }).unwrap();
        let tok_p = p_sink.prepare_epoch("deltaring_p02_e1", 1).unwrap();
        p_sink.commit_epoch(&tok_p).unwrap();
    }
    assert_eq!(
        pg.psql("SELECT status, must_keep, def_tag FROM skew_test.partial_nn WHERE id = 1"),
        "SQL_UPD_1|TOAST_1|ORIG_1"
    );
    assert_eq!(
        pg.psql("SELECT status, must_keep, def_tag FROM skew_test.partial_nn WHERE id = 50"),
        "COPY_UPD|TOAST_50|ORIG_50"
    );

    // 5b. P0-3: Source `deltaring:pg_oid="114"` (JSON) + `deltaring:pg_oid="26"` (OID) + canonical
    //     `FixedSizeBinary(16) + LogicalType::Uuid` + `BinaryView + LogicalType::Json` through
    //     `CreateTable -> DirectCopy Append -> StagedMerge Upsert -> DeleteByKey`!
    let mut f_src_json = with_logical_type(Field::new("j_src114", DataType::Utf8View, false), LogicalType::Json);
    let mut m114 = f_src_json.metadata().clone();
    m114.insert("deltaring:pg_oid", "114");
    f_src_json = f_src_json.with_metadata(m114);

    let mut m26 = std::collections::HashMap::new();
    m26.insert("deltaring:pg_oid".into(), "26".into());
    let f_src_oid = Field::new("oid_src26", DataType::Int64, false).with_metadata(m26);
    let f_bin_uuid = with_logical_type(Field::new("bin_uuid", DataType::FixedSizeBinary(16), false), LogicalType::Uuid);
    let f_bin_json = with_logical_type(Field::new("bin_json", DataType::BinaryView, false), LogicalType::Json);

    let p03_schema = Arc::new(Schema::new(vec![f_src_oid, f_src_json, f_bin_uuid, f_bin_json]));
    let p03_n = 70usize;
    let p03_rb = RecordBatch::try_new(
        Arc::clone(&p03_schema),
        vec![
            Arc::new(Int64Array::from((1..=p03_n as i64).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(vec!["{\"a\":1}"; p03_n])),
            Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter((0..p03_n).map(|i| {
                let mut u = [0u8; 16];
                u[15] = i as u8;
                u
            })).unwrap()),
            Arc::new(arrow_array::BinaryViewArray::from(vec![b"{\"b\":2}".as_slice(); p03_n])),
        ],
    )
    .unwrap();
    let p03_tbl = TableId::new("skew_test", "p03_types");
    {
        let mut s03 = PgTransactionalSink::new(&mut bulk_conn, p03_tbl.clone(), vec!["oid_src26".into()]);
        s03.apply_plan(&p03_tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&p03_schema), pk_columns: vec!["oid_src26".into()] }).unwrap();
        s03.begin_epoch("deltaring_p03_e1", 1, WriteMode::Append).unwrap();
        s03.write_op(SinkWriteOp::Append(&p03_rb)).unwrap();
        let t1 = s03.prepare_epoch("deltaring_p03_e1", 1).unwrap();
        s03.commit_epoch(&t1).unwrap();

        s03.begin_epoch("deltaring_p03_e2", 2, WriteMode::Upsert).unwrap();
        s03.write_op(SinkWriteOp::Upsert { batch: &p03_rb, changed_cols_mask: None }).unwrap();
        let del_70 = RecordBatch::try_new(
            Arc::new(Schema::new(vec![p03_schema.field(0).clone()])),
            vec![Arc::new(Int64Array::from((65..=70i64).collect::<Vec<_>>()))],
        )
        .unwrap();
        s03.write_op(SinkWriteOp::DeleteByKey(&del_70)).unwrap();
        let t2 = s03.prepare_epoch("deltaring_p03_e2", 2).unwrap();
        s03.commit_epoch(&t2).unwrap();
    }
    assert_eq!(pg.psql("SELECT count(*) FROM skew_test.p03_types"), "64");

    // 5c. P1-1: Partitioned PG 16 table (`PARTITION BY RANGE`) with a `NOT NULL` column dropped upstream
    //     under `DropColumnPolicy::KeepNullable` -> MUST reflect `attnotnull`, emit `DROP NOT NULL`, and COPY!
    pg.psql(
        "CREATE TABLE skew_test.part_orders ( \
             id BIGINT PRIMARY KEY, \
             dropped_nn TEXT NOT NULL \
         ) PARTITION BY RANGE (id); \
         CREATE TABLE skew_test.part_orders_p1 PARTITION OF skew_test.part_orders FOR VALUES FROM (0) TO (1000);",
    );
    let evolved_part_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let part_rb = RecordBatch::try_new(
        Arc::clone(&evolved_part_schema),
        vec![Arc::new(Int64Array::from((1..=80i64).collect::<Vec<_>>()))],
    )
    .unwrap();
    {
        let part_tbl = TableId::new("skew_test", "part_orders");
        let mut part_sink = PgTransactionalSink::new(&mut bulk_conn, part_tbl.clone(), vec!["id".into()]);
        let cfg_align = SyncRunnerConfig { write_mode: WriteMode::Upsert, drop_policy: DropColumnPolicy::KeepNullable, ..Default::default() };
        let part_spec = TableSpec::new(part_tbl, Arc::clone(&evolved_part_schema), vec!["id".into()]);
        let (_, schema_changed) = align_sink_table_schema(SourceCapabilities::default(), &part_spec, &mut part_sink, &cfg_align).unwrap();
        assert!(schema_changed, "partitioned table dropped NOT NULL column must trigger DROP NOT NULL evolution");
        part_sink.begin_epoch("part_orders_e1", 1, WriteMode::Upsert).unwrap();
        part_sink.write_op(SinkWriteOp::Upsert { batch: &part_rb, changed_cols_mask: None }).unwrap();
        let tok = part_sink.prepare_epoch("part_orders_e1", 1).unwrap();
        let rec = part_sink.commit_epoch(&tok).unwrap();
        assert_eq!(rec.physical_rows_written, 80);
    }
    assert_eq!(pg.psql("SELECT count(*) FROM skew_test.part_orders WHERE dropped_nn IS NULL"), "80");

    println!(
        "STAGE2_REAL_PG16_PASS=OK | voq_101_wal={voq_wal_ms:.2}ms | voq_101_pg_sink_and_ddl_replay={voq_sink_ms:.2}ms | skew_15k_split_to_iceberg={skew_ice_ms:.2}ms | iceberg_mor_to_pg_2pc_14999={ice2pg_ms:.2}ms | vnode_64_tamper_audit={tamper_ms:.2}ms (bucket={drifted:?}) | bulk_100k_7col_append={bulk_append_ms:.2}ms ({:.0} rows/s) | bulk_60k_upsert_and_del_2pc={bulk_upsert_del_ms:.2}ms ({:.0} ops/s)",
        100_000.0 / (bulk_append_ms / 1_000.0),
        60_000.0 / (bulk_upsert_del_ms / 1_000.0),
    );
}
