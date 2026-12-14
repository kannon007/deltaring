//! Real PostgreSQL 16 Docker Logical Replication (`pgoutput` v1) Integration Tests.
//!
//! All tests are marked `#[ignore]` so normal `cargo test` stays offline and zero-cost.
//! Every container runs strictly on in-memory `--tmpfs` (zero persistent Docker volumes),
//! binds only `127.0.0.1::<ephemeral_port>`, carries label `deltaring.ephemeral=true`,
//! and is forcefully destroyed (`docker rm -f -v`) in RAII `Drop` regardless of pass/fail/panic.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_pg16_logical_replication -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaDataReader;
use deltaring_connectors::pg_wal::{
    format_pg_lsn, parse_pg_lsn, IngestOutcome, MultiTableWalMultiplexer, PgReplicationClient,
    PgReplicationClientConfig, PgWalDbLogBridge, TableRegistration, DBLOG_WATERMARK_PREFIX,
};
use deltaring_connectors::{DbLogConfig, DbLogCursor, DbLogWatermarkMachine};
use deltaring_core::{FrameEnvelope, FrameKind};
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, CreditBackpressureController, DeterministicRingRuntime,
    SchemaEvolutionAligner, IDLE_SOURCE_LEASE_MS,
};
use deltaring_state::MemStateStore;

const PG_IMAGE: &str = "postgres:16-alpine";

/// Ephemeral in-memory PostgreSQL 16 Docker container with guaranteed `Drop` teardown.
struct EphemeralPg16 {
    container_id: String,
    host_port: u16,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "-e",
                "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs",
                "/var/lib/postgresql/data:rw,size=128m",
                "-p",
                "127.0.0.1::5432",
                PG_IMAGE,
                "-c",
                "wal_level=logical",
                "-c",
                "max_replication_slots=6",
                "-c",
                "max_wal_senders=6",
            ])
            .output()
            .expect("failed to execute `docker run`; ensure Docker Desktop is running");
        assert!(
            out.status.success(),
            "docker run postgres:16-alpine failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty(), "empty container id from docker run");

        let guard = Self { container_id, host_port: 0 };
        let host_port = guard.resolve_host_port();
        let ready_guard = Self { container_id: guard.container_id.clone(), host_port };
        std::mem::forget(guard);
        ready_guard.wait_ready(Duration::from_secs(25));
        ready_guard
    }

    fn resolve_host_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "5432/tcp"])
            .output()
            .expect("docker port");
        assert!(
            out.status.success(),
            "docker port failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8_lossy(&out.stdout);
        let first_line = text.lines().next().expect("empty docker port output").trim();
        let (_, port_s) = first_line
            .rsplit_once(':')
            .unwrap_or_else(|| panic!("unexpected docker port line '{first_line}'"));
        port_s.parse::<u16>().expect("valid host port")
    }

    fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let status = Command::new("docker")
                .args(["exec", &self.container_id, "pg_isready", "-U", "postgres"])
                .output()
                .expect("docker exec pg_isready");
            if status.status.success() {
                // Verify real SQL queries also succeed (post-initdb restart finishes cleanly).
                let probe = Command::new("docker")
                    .args([
                        "exec",
                        &self.container_id,
                        "psql",
                        "-U",
                        "postgres",
                        "-d",
                        "postgres",
                        "-tAc",
                        "SELECT 1",
                    ])
                    .output()
                    .expect("psql probe");
                if probe.status.success() && String::from_utf8_lossy(&probe.stdout).trim() == "1" {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("ephemeral postgres:16-alpine container {} did not become ready", self.container_id);
    }

    fn psql(&self, sql: &str) -> String {
        let out = Command::new("docker")
            .args([
                "exec",
                &self.container_id,
                "psql",
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-tAc",
                sql,
            ])
            .output()
            .expect("docker exec psql");
        assert!(
            out.status.success(),
            "psql failed for SQL `{sql}`:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn repl_config(&self) -> PgReplicationClientConfig {
        PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "postgres")
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.container_id])
            .output();
    }
}

fn build_pseudo_random_toast_string(len: usize) -> String {
    // High-entropy ASCII payload (> 8 KiB) forces real PostgreSQL 16 external TOAST storage so
    // subsequent UPDATEs touching other columns emit genuine `TupleField::UnchangedToast` ('u').
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        out.push(ALPHABET[(state as usize) % ALPHABET.len()] as char);
    }
    out
}

fn trades_schema_v1() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("price", DataType::Float64, true),
        Field::new("note", DataType::Utf8View, true),
        Field::new("blob", DataType::BinaryView, true),
    ]))
}

#[test]
#[ignore = "requires local Docker daemon with postgres:16-alpine"]
fn real_pg16_dblog_backfill_toast_ddl_alp_parquet_and_confirmed_flush_lsn() {
    let pg = EphemeralPg16::start();
    let toast_note_1 = build_pseudo_random_toast_string(14_000);

    pg.psql(&format!(
        "CREATE TABLE public.trades (
            id BIGINT PRIMARY KEY,
            price DOUBLE PRECISION,
            note TEXT,
            blob BYTEA
        );
        ALTER TABLE public.trades ALTER COLUMN note SET STORAGE EXTERNAL;
        ALTER TABLE public.trades REPLICA IDENTITY FULL;
        INSERT INTO public.trades VALUES
            (1, 10.5, '{toast_note_1}', E'\\\\x0102'),
            (2, 20.25, 'init_row_2', E'\\\\x0304');
        CREATE PUBLICATION pub_trades FOR TABLE public.trades;"
    ));
    pg.psql("SELECT pg_create_logical_replication_slot('slot_trades', 'pgoutput');");

    let mut client = PgReplicationClient::connect(&pg.repl_config()).expect("connect repl");
    let sys = client.identify_system().expect("IDENTIFY_SYSTEM");
    assert!(!sys.system_id.is_empty());
    assert!(sys.timeline >= 1);
    assert!(sys.xlogpos > 0);

    client
        .start_logical_replication("slot_trades", 0, &["pub_trades"])
        .expect("START_REPLICATION");

    let cfg = DbLogConfig {
        pipeline_id: 101,
        table_id: 1,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: vec!["id".into()],
        min_chunk_rows: 1,
        max_chunk_rows: 1000,
        initial_chunk_rows: 100,
        target_chunk_bytes: 1024 * 1024,
        target_chunk_delta_ts: 1_000_000,
    };
    let schema_v1 = trades_schema_v1();
    let dblog = DbLogWatermarkMachine::new(cfg, Arc::clone(&schema_v1)).expect("dblog");
    let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table("public", "trades");
    let mut runtime = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(Arc::clone(&schema_v1), 1).expect("aligner")),
        Vec::new(),
        Some("price".into()),
    );

    // 1. Register chunk 0 and emit real non-transactional DBLog LOW watermark on PostgreSQL 16.
    let spec = bridge.dblog().plan_next_chunk(None, true);
    bridge.dblog_mut().register_chunk(spec).expect("register chunk 0");
    pg.psql(&format!(
        "SELECT pg_logical_emit_message(false, '{DBLOG_WATERMARK_PREFIX}', 'LOW:0');"
    ));

    // Read real snapshot from live PostgreSQL 16 and feed chunk 0 snapshot into DBLog.
    let snap_rows = pg.psql(
        "SELECT id || '|' || price || '|' || length(note) || '|' || encode(blob, 'hex')
         FROM public.trades ORDER BY id;",
    );
    assert_eq!(snap_rows.lines().count(), 2);
    let snap_batch = RecordBatch::try_new(
        Arc::clone(&schema_v1),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), Some(2)])),
            Arc::new(Float64Array::from(vec![Some(10.5), Some(20.25)])),
            Arc::new(StringViewArray::from(vec![Some(toast_note_1.as_str()), Some("init_row_2")])),
            Arc::new(BinaryViewArray::from(vec![
                Some(&[0x01u8, 0x02][..]),
                Some(&[0x03u8, 0x04][..]),
            ])),
        ],
    )
    .expect("snap batch");
    bridge
        .dblog_mut()
        .supply_chunk_snapshot(0, snap_batch, None, true)
        .expect("supply chunk 0");

    // 2. Intra-window real mutations on PostgreSQL 16:
    //    - UPDATE id=1 touching ONLY price (leaves 14KB EXTERNAL TOAST `note` untouched -> real 'u'!)
    //    - INSERT id=3 with bytea \xdeadbeef
    //    - DELETE id=2
    //    - Transactional HIGH watermark
    pg.psql(&format!(
        "BEGIN;
         UPDATE public.trades SET price = 25.5 WHERE id = 1;
         INSERT INTO public.trades VALUES (3, 30.125, 'new_row_3', E'\\\\xdeadbeef');
         DELETE FROM public.trades WHERE id = 2;
         SELECT pg_logical_emit_message(true, '{DBLOG_WATERMARK_PREFIX}', 'HIGH:0');
         COMMIT;"
    ));

    // 3. Real online DDL evolution (`ALTER TABLE ADD COLUMN`) + post-DDL insert.
    pg.psql("ALTER TABLE public.trades ADD COLUMN discount DOUBLE PRECISION;");
    pg.psql("INSERT INTO public.trades VALUES (4, 40.5, 'after_ddl_4', E'\\\\xcafe', 0.25);");

    // 4. Stream real CopyData frames from PostgreSQL 16 into PgWalDbLogBridge -> DeterministicRingRuntime.
    let mut saw_schema_evolution = false;
    let mut saw_post_ddl_id4 = false;
    let mut received_frames = 0usize;
    let deadline = Instant::now() + Duration::from_secs(15);

    while Instant::now() < deadline && !saw_post_ddl_id4 {
        let Some(raw) = client.read_copy_data(Duration::from_millis(500)).expect("read_copy_data") else {
            continue;
        };
        let step = bridge.on_copy_data(&raw).expect("bridge.on_copy_data");
        if let Some(reply) = step.status_reply {
            client.send_standby_status_update(&reply).expect("keepalive status reply");
        }
        for frame in step.frames {
            received_frames += 1;
            if frame.envelope.kind == FrameKind::SchemaEvolution {
                saw_schema_evolution = true;
            }
            if frame.envelope.kind == FrameKind::Data {
                if let Some(id_col) = frame.payload.column_by_name("id") {
                    let ids = id_col.as_any().downcast_ref::<Int64Array>().expect("id i64");
                    if (0..ids.len()).any(|i| !ids.is_null(i) && ids.value(i) == 4) {
                        saw_post_ddl_id4 = true;
                    }
                }
            }
            runtime.step_frame(frame).expect("ring step_frame");
        }
    }

    assert!(received_frames > 0, "expected real frames streamed from PostgreSQL 16");
    assert!(bridge.dblog().cursor().backfill_complete, "DBLog chunk 0 must close on real HIGH watermark");
    assert!(saw_schema_evolution, "real ALTER TABLE ADD COLUMN must emit SchemaEvolution");
    assert!(saw_post_ddl_id4, "must receive post-DDL id=4 row from real PostgreSQL 16");

    // 5. Seal EpochBarrier, verify Iron Ledger & ALP Parquet roundtrip values.
    let evolved_schema = Arc::clone(bridge.dblog().table_schema());
    let barrier = deltaring_core::DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 101, 1, 0, 1, 1_000_000, 2),
        evolved_schema,
    );
    runtime.step_frame(barrier).expect("epoch barrier");
    assert_eq!(runtime.sealed_ledgers().len(), 1);
    runtime.sealed_ledgers()[0].verify().expect("Four Iron Ledgers must balance");

    let alp_bytes = runtime.export_committed_alp_parquet().expect("export ALP Parquet");
    assert!(!alp_bytes.is_empty());
    let pq_meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&alp_bytes))
        .expect("pq meta");
    let price_col = pq_meta
        .row_group(0)
        .columns()
        .iter()
        .find(|c| c.column_descr().name() == "price")
        .expect("price column");
    assert!(price_col.encodings().any(|e| e == Encoding::ALP), "price must use Encoding::ALP");

    // Verify reconstructed net rows from committed Parquet match live PostgreSQL 16 state.
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(alp_bytes))
        .expect("reader builder")
        .build()
        .expect("reader");
    let mut final_rows: BTreeMap<i64, (f64, String, Vec<u8>, Option<f64>)> = BTreeMap::new();
    for batch_res in reader {
        let rb = batch_res.expect("read batch");
        let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let prices = rb.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let notes = rb.column_by_name("note").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let blobs = rb.column_by_name("blob").unwrap().as_any().downcast_ref::<BinaryViewArray>().unwrap();
        let discounts = rb.column_by_name("discount").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for i in 0..rb.num_rows() {
            let id = ids.value(i);
            let disc = if discounts.is_null(i) { None } else { Some(discounts.value(i)) };
            final_rows.insert(
                id,
                (prices.value(i), notes.value(i).to_string(), blobs.value(i).to_vec(), disc),
            );
        }
    }
    // id=1 updated price to 25.5 while preserving full 14KB TOAST note; id=2 deleted during window;
    // id=3 inserted with \xdeadbeef; id=4 inserted after ALTER TABLE ADD COLUMN discount=0.25.
    assert!(!final_rows.contains_key(&2), "deleted id=2 must be cancelled out of window emission");
    let r1 = final_rows.get(&1).expect("id=1");
    assert_eq!(r1.0, 25.5);
    assert_eq!(r1.1, toast_note_1, "real PG16 external TOAST unchanged column must be preserved");
    assert_eq!(r1.2, vec![0x01, 0x02]);
    assert_eq!(r1.3, None);

    let r3 = final_rows.get(&3).expect("id=3");
    assert_eq!(r3.0, 30.125);
    assert_eq!(r3.1, "new_row_3");
    assert_eq!(r3.2, vec![0xde, 0xad, 0xbe, 0xef]);
    assert_eq!(r3.3, None);

    let r4 = final_rows.get(&4).expect("id=4");
    assert_eq!(r4.0, 40.5);
    assert_eq!(r4.1, "after_ddl_4");
    assert_eq!(r4.2, vec![0xca, 0xfe]);
    assert_eq!(r4.3, Some(0.25));

    // 6. Confirm durable epoch and push StandbyStatusUpdate ('r') back to real PostgreSQL 16;
    //    verify pg_replication_slots.confirmed_flush_lsn advances on the live server!
    bridge.confirm_epoch_durable(u64::MAX);
    let durable_lsn = bridge.durable_flush_lsn();
    assert!(durable_lsn > 0, "durable_flush_lsn must advance after EpochBarrier");
    let status_frame = bridge.encode_status_update(true);
    client
        .send_standby_status_update(&status_frame)
        .expect("send StandbyStatusUpdate to PG16");
    // Wait briefly for PG16 to acknowledge keepalive reply and persist confirmed_flush_lsn.
    let _ = client.read_copy_data(Duration::from_millis(400));

    let pg_confirmed_str = pg.psql(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = 'slot_trades';",
    );
    let pg_confirmed_lsn = parse_pg_lsn(&pg_confirmed_str).expect("parse confirmed_flush_lsn");
    assert!(
        pg_confirmed_lsn >= durable_lsn,
        "PostgreSQL 16 confirmed_flush_lsn {} ({pg_confirmed_lsn}) must be >= durable_flush_lsn {} ({durable_lsn})",
        pg_confirmed_str,
        format_pg_lsn(durable_lsn)
    );

    client.close().expect("close replication client");
}

#[test]
#[ignore = "requires local Docker daemon with postgres:16-alpine"]
fn real_pg16_multiplex_multi_table_replica_identity_default_and_retraction() {
    let pg = EphemeralPg16::start();
    pg.psql(
        "CREATE TABLE public.orders (
            id BIGINT PRIMARY KEY,
            symbol TEXT,
            qty INTEGER,
            active BOOLEAN
        );
        CREATE TABLE public.metrics (
            id BIGINT PRIMARY KEY,
            val DOUBLE PRECISION
        );
        CREATE PUBLICATION pub_multi FOR TABLE public.orders, public.metrics;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_multi', 'pgoutput');");

    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("symbol", DataType::Utf8View, true),
        Field::new("qty", DataType::Int32, true),
        Field::new("active", DataType::Boolean, true),
    ]));
    let metrics_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("val", DataType::Float64, true),
    ]));

    let make_bridge = |table_id: u32, name: &str, schema: SchemaRef| {
        let cfg = DbLogConfig {
            pipeline_id: 200,
            table_id,
            vnode_id: 0,
            schema_ver: 1,
            epoch_id: 1,
            pk_columns: vec!["id".into()],
            min_chunk_rows: 1,
            max_chunk_rows: 1000,
            initial_chunk_rows: 100,
            target_chunk_bytes: 1024 * 1024,
            target_chunk_delta_ts: 1_000_000,
        };
        let mut cur = DbLogCursor::initial(table_id, 100);
        cur.backfill_complete = true;
        let dblog = DbLogWatermarkMachine::from_cursor(cfg, schema, cur).expect("dblog");
        PgWalDbLogBridge::new(dblog).with_target_table("public", name)
    };

    let (ring_tx, mut ring_rx) = create_spsc_ring(64);
    let tracker = Arc::new(AtomicQuotaTracker::new(64 * 1024 * 1024));
    let store = Arc::new(MemStateStore::new());
    let bp = CreditBackpressureController::new(tracker, Some(store), 64);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);
    mux.register_table(
        TableRegistration {
            table_id: 10,
            namespace: "public".into(),
            name: "orders".into(),
            rel_id: None,
            bridge: make_bridge(10, "orders", Arc::clone(&orders_schema)),
        },
        0,
    )
    .expect("reg orders");
    mux.register_table(
        TableRegistration {
            table_id: 20,
            namespace: "public".into(),
            name: "metrics".into(),
            rel_id: None,
            bridge: make_bridge(20, "metrics", Arc::clone(&metrics_schema)),
        },
        0,
    )
    .expect("reg metrics");

    let mut client = PgReplicationClient::connect(&pg.repl_config()).expect("connect repl");
    client
        .start_logical_replication("slot_multi", 0, &["pub_multi"])
        .expect("START_REPLICATION");

    // Multi-table atomic transaction with INSERT, PK-changing UPDATE (emits real 'K' old key tuple!),
    // and key-only DELETE under REPLICA IDENTITY DEFAULT.
    pg.psql(
        "INSERT INTO public.orders VALUES (1, 'BTC', 5, true), (2, 'ETH', 10, false);
         INSERT INTO public.metrics VALUES (100, 1.5), (200, 2.5);",
    );
    pg.psql(
        "UPDATE public.orders SET id = 11, qty = 7 WHERE id = 1;
         DELETE FROM public.orders WHERE id = 2;
         UPDATE public.metrics SET val = 9.75 WHERE id = 100;",
    );

    let mut order_events: Vec<(i64, i32)> = Vec::new();
    let mut metric_events: Vec<(i64, f64, i32)> = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut now_ms = 10u64;

    while Instant::now() < deadline && (order_events.len() < 5 || metric_events.len() < 3) {
        let Some(raw) = client.read_copy_data(Duration::from_millis(400)).expect("read") else {
            continue;
        };
        now_ms += 10;
        let outcome = mux.on_copy_data(&raw, now_ms).expect("mux.on_copy_data");
        if let IngestOutcome::Keepalive { status_reply: Some(reply), .. } = outcome {
            client.send_standby_status_update(&reply).expect("status reply");
        }
        while let Some(frame) = ring_rx.try_pop() {
            mux.backpressure_mut().release_credit();
            if frame.envelope.kind != FrameKind::Data {
                continue;
            }
            match frame.envelope.table_id {
                10 => {
                    let ids = frame.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                    let _qtys = frame.payload.column_by_name("qty").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
                    let _act = frame.payload.column_by_name("active").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
                    for i in 0..frame.num_rows() {
                        order_events.push((ids.value(i), frame.z_weight(i)));
                    }
                }
                20 => {
                    let ids = frame.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                    let vals = frame.payload.column_by_name("val").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                    for i in 0..frame.num_rows() {
                        metric_events.push((ids.value(i), vals.value(i), frame.z_weight(i)));
                    }
                }
                other => panic!("unexpected table_id {other}"),
            }
        }
    }

    // orders: +1(id=1), +1(id=2), -1(old pk id=1 from PK update), +1(new pk id=11), -1(delete id=2)
    assert!(order_events.contains(&(1, 1)), "expected insert id=1, got {order_events:?}");
    assert!(order_events.contains(&(2, 1)), "expected insert id=2, got {order_events:?}");
    assert!(order_events.contains(&(1, -1)), "expected PK-change retraction id=1, got {order_events:?}");
    assert!(order_events.contains(&(11, 1)), "expected PK-change new row id=11, got {order_events:?}");
    assert!(order_events.contains(&(2, -1)), "expected key-only delete id=2, got {order_events:?}");

    // metrics: +1(100, 1.5), +1(200, 2.5), +1(100, 9.75 upsert under REPLICA IDENTITY DEFAULT)
    assert!(metric_events.contains(&(100, 1.5, 1)));
    assert!(metric_events.contains(&(200, 2.5, 1)));
    assert!(metric_events.contains(&(100, 9.75, 1)));

    client.close().expect("close");
}

#[test]
#[ignore = "requires local Docker daemon with postgres:16-alpine"]
fn real_pg16_disconnect_reconnect_resumes_from_confirmed_lsn_zero_dup_zero_loss() {
    let pg = EphemeralPg16::start();
    pg.psql(
        "CREATE TABLE public.ticks (id BIGINT PRIMARY KEY, px DOUBLE PRECISION);
         CREATE PUBLICATION pub_ticks FOR TABLE public.ticks;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_ticks', 'pgoutput');");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("px", DataType::Float64, true),
    ]));
    let make_bridge = |confirmed_lsn: u64| {
        let cfg = DbLogConfig {
            pipeline_id: 300,
            table_id: 3,
            vnode_id: 0,
            schema_ver: 1,
            epoch_id: 1,
            pk_columns: vec!["id".into()],
            min_chunk_rows: 1,
            max_chunk_rows: 1000,
            initial_chunk_rows: 100,
            target_chunk_bytes: 1024 * 1024,
            target_chunk_delta_ts: 1_000_000,
        };
        let mut cur = DbLogCursor::initial(3, 100);
        cur.backfill_complete = true;
        cur.confirmed_lsn = confirmed_lsn;
        let dblog = DbLogWatermarkMachine::from_cursor(cfg, Arc::clone(&schema), cur).expect("dblog");
        PgWalDbLogBridge::new(dblog).with_target_table("public", "ticks")
    };

    // Phase 1: stream ids 1..=2, acknowledge confirmed_flush_lsn, then disconnect.
    let mut bridge1 = make_bridge(0);
    let mut client1 = PgReplicationClient::connect(&pg.repl_config()).expect("connect 1");
    client1
        .start_logical_replication("slot_ticks", 0, &["pub_ticks"])
        .expect("start 1");

    pg.psql("INSERT INTO public.ticks VALUES (1, 100.0), (2, 200.0);");

    let mut phase1_ids = Vec::new();
    let d1 = Instant::now() + Duration::from_secs(10);
    while Instant::now() < d1 && phase1_ids.len() < 2 {
        let Some(raw) = client1.read_copy_data(Duration::from_millis(300)).expect("read 1") else {
            continue;
        };
        let step = bridge1.on_copy_data(&raw).expect("step 1");
        for f in step.frames {
            if f.envelope.kind == FrameKind::Data {
                let ids = f.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..ids.len() {
                    phase1_ids.push(ids.value(i));
                }
            }
        }
    }
    assert_eq!(phase1_ids, vec![1, 2]);

    bridge1.confirm_epoch_durable(u64::MAX);
    let saved_lsn = bridge1.durable_flush_lsn();
    assert!(saved_lsn > 0);
    client1
        .send_standby_status_update(&bridge1.encode_status_update(true))
        .expect("ack 1");
    let _ = client1.read_copy_data(Duration::from_millis(300));
    client1.close().expect("close 1");

    // Phase 2: write new rows while disconnected, then reconnect from `saved_lsn`.
    pg.psql("INSERT INTO public.ticks VALUES (3, 300.0), (4, 400.0);");

    let mut bridge2 = make_bridge(saved_lsn);
    let mut client2 = PgReplicationClient::connect(&pg.repl_config()).expect("connect 2");
    client2
        .start_logical_replication("slot_ticks", saved_lsn, &["pub_ticks"])
        .expect("start 2");

    let mut phase2_ids = Vec::new();
    let d2 = Instant::now() + Duration::from_secs(10);
    while Instant::now() < d2 && phase2_ids.len() < 2 {
        let Some(raw) = client2.read_copy_data(Duration::from_millis(300)).expect("read 2") else {
            continue;
        };
        let step = bridge2.on_copy_data(&raw).expect("step 2");
        if let Some(reply) = step.status_reply {
            client2.send_standby_status_update(&reply).expect("keepalive reply 2");
        }
        for f in step.frames {
            if f.envelope.kind == FrameKind::Data {
                let ids = f.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..ids.len() {
                    phase2_ids.push(ids.value(i));
                }
            }
        }
    }
    assert_eq!(
        phase2_ids,
        vec![3, 4],
        "reconnect from confirmed_flush_lsn must deliver exact post-disconnect rows with zero duplicates and zero loss"
    );
    client2.close().expect("close 2");
}
