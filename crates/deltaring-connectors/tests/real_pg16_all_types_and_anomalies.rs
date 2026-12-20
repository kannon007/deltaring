//! Real PostgreSQL 16 All 12 Type Categories (58 Columns + Custom Types) & Anomalies E2E Test.
//!
//! Spawns an ephemeral in-memory `postgres:16-alpine` container (`--rm --tmpfs`), creates custom
//! `ENUM`, `DOMAIN`, and `COMPOSITE` types plus a 58-column table spanning all 12 PostgreSQL type
//! categories, exercises real logical replication (`pgoutput` v1) across:
//! - Rich normal rows (`-0.0`, `OID > i32::MAX`, 60-digit unbounded `NUMERIC` + `'NaN'`,
//!   bounded `NUMERIC(18,4)`, BC/pre-1970/leap `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMPTZ`,
//!   UTF-8 Chinese/Emoji, `""`, empty `BYTEA`, 14KB EXTERNAL TOAST `'u'` preservation on UPDATE,
//!   all-NULL row, DELETE retraction)
//! - `ROLLBACK` transaction (zero rows emitted)
//! - Row-level 1-bit `ParseError` DLQ anomalies (`NUMERIC(18,4) 'NaN'`, `DATE 'infinity'`,
//!   `TIMESTAMPTZ '-infinity'`, `TIME '24:00:00'`, `FLOAT8 'NaN'/'Infinity'`, `FLOAT4 '-Infinity'`)
//! - `TRUNCATE TABLE` + post-TRUNCATE `INSERT` (`truncate_count >= 1`)
//! - Composite PK `REPLICA IDENTITY FULL` key-mutating `UPDATE` (`-1/+1` retraction)
//! - `SyncIcebergV2Committer` commit + external **PyIceberg + PyArrow + DuckDB** readback via `uv`
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_pg16_all_types_and_anomalies -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, StringViewArray, Time64MicrosecondArray,
    TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use deltaring_connectors::pg_wal::{
    days_from_civil, discover_database_tables, PgQueryClient, PgReplicationClient,
    PgReplicationClientConfig, PgWalDbLogBridge, US_PER_DAY,
};
use deltaring_connectors::{
    DbLogConfig, DbLogCursor, DbLogWatermarkMachine, IcebergCommitRequest, LocalFsBackend,
    SyncIcebergV2Committer,
};
use deltaring_core::{FrameEnvelope, FrameKind};
use deltaring_ring::{DeterministicRingRuntime, SchemaEvolutionAligner};
use deltaring_state::ScopedTempDir;

const PG_IMAGE: &str = "postgres:16-alpine";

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
                "/var/lib/postgresql/data:rw,size=256m",
                "-p",
                "127.0.0.1::5432",
                PG_IMAGE,
                "-c",
                "wal_level=logical",
                "-c",
                "max_replication_slots=6",
                "-c",
                "max_wal_senders=6",
                "-c",
                "timezone=UTC",
                "-c",
                "datestyle=ISO, MDY",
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

        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_host_port();
        guard.wait_ready(Duration::from_secs(30));
        guard
    }

    fn resolve_host_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "5432/tcp"])
            .output()
            .expect("docker port");
        assert!(out.status.success(), "docker port failed: {}", String::from_utf8_lossy(&out.stderr));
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
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                &self.container_id,
                "psql",
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-tA",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn docker exec -i psql");
        {
            let mut stdin = child.stdin.take().expect("psql stdin");
            stdin.write_all(sql.as_bytes()).expect("write sql to psql stdin");
            stdin.write_all(b"\n").expect("write newline to psql stdin");
        }
        let out = child.wait_with_output().expect("wait docker exec -i psql");
        assert!(
            out.status.success(),
            "psql failed for SQL:\nstdout={}\nstderr={}",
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
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn high_entropy_ascii(len: usize, seed: u64) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut s = seed;
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        out.push(ALPHABET[(s as usize) % ALPHABET.len()] as char);
    }
    out
}

fn high_entropy_bytes(len: usize, seed: u64) -> Vec<u8> {
    let mut s = seed;
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        out.push((s & 0xFF) as u8);
    }
    out
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

fn make_ready_bridge(
    pipeline_id: u32,
    table_id: u32,
    ns: &str,
    name: &str,
    schema: arrow_schema::SchemaRef,
    pk_columns: Vec<String>,
) -> PgWalDbLogBridge {
    let cfg = DbLogConfig {
        pipeline_id,
        table_id,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns,
        min_chunk_rows: 1,
        max_chunk_rows: 4096,
        initial_chunk_rows: 256,
        target_chunk_bytes: 2 * 1024 * 1024,
        target_chunk_delta_ts: 1_000_000,
    };
    let mut cur = DbLogCursor::initial(table_id, 256);
    cur.backfill_complete = true;
    let dblog = DbLogWatermarkMachine::from_cursor(cfg, schema, cur).expect("dblog");
    PgWalDbLogBridge::new(dblog).with_target_table(ns, name)
}

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine) and uv for PyIceberg/PyArrow/DuckDB"]
fn real_pg16_all_58_types_custom_types_anomalies_truncate_comp_pk_and_external_iceberg_v2() {
    let pg = EphemeralPg16::start();
    let toast_text = high_entropy_ascii(14_000, 0x9E37_79B9_7F4A_7C15);
    let toast_bin = high_entropy_bytes(14_000, 0xD1B5_4A32_D192_ED03);
    let toast_bin_hex = bytes_to_hex(&toast_bin);
    let big_60_digit = "123456789012345678901234567890123456789012345678901234567890.12345";

    // 1. Create custom types, 58-column all_types table, and composite PK table.
    pg.psql(
        "CREATE TYPE order_mood AS ENUM ('calm', 'bullish', 'panic');
         CREATE DOMAIN pos_score AS INTEGER CHECK (VALUE >= 0);
         CREATE TYPE geo_tag AS (region TEXT, code INT);

         CREATE TABLE public.all_types (
             id BIGINT PRIMARY KEY,
             c_bool BOOLEAN,
             c_i2 SMALLINT,
             c_i4 INTEGER,
             c_i8 BIGINT,
             c_oid OID,
             c_f4 REAL,
             c_f8 DOUBLE PRECISION,
             c_num_fixed NUMERIC(18,4),
             c_num_unbounded NUMERIC,
             c_money MONEY,
             c_date DATE,
             c_time TIME,
             c_timetz TIMETZ,
             c_ts TIMESTAMP,
             c_tstz TIMESTAMPTZ,
             c_interval INTERVAL,
             c_text TEXT,
             c_varchar VARCHAR(64),
             c_char CHAR(6),
             c_name NAME,
             c_xml XML,
             c_uuid UUID,
             c_bytea BYTEA,
             c_json JSON,
             c_jsonb JSONB,
             c_inet INET,
             c_cidr CIDR,
             c_mac MACADDR,
             c_mac8 MACADDR8,
             c_bit BIT(8),
             c_varbit BIT VARYING(16),
             c_point POINT,
             c_line LINE,
             c_lseg LSEG,
             c_box BOX,
             c_path PATH,
             c_polygon POLYGON,
             c_circle CIRCLE,
             c_tsv TSVECTOR,
             c_tsq TSQUERY,
             c_lsn PG_LSN,
             c_i4range INT4RANGE,
             c_i8range INT8RANGE,
             c_numrange NUMRANGE,
             c_daterange DATERANGE,
             c_tsrange TSRANGE,
             c_tstzrange TSTZRANGE,
             c_i4multi INT4MULTIRANGE,
             c_arr_i4 INT4[],
             c_arr_text TEXT[],
             c_arr_2d INT4[][],
             c_arr_num NUMERIC(10,2)[],
             c_arr_tstz TIMESTAMPTZ[],
             c_enum order_mood,
             c_domain pos_score,
             c_comp geo_tag,
             c_arr_enum order_mood[]
         );
         ALTER TABLE public.all_types ALTER COLUMN c_text SET STORAGE EXTERNAL;
         ALTER TABLE public.all_types ALTER COLUMN c_bytea SET STORAGE EXTERNAL;

         CREATE TABLE public.comp_pk (
             tenant TEXT NOT NULL,
             seq BIGINT NOT NULL,
             val TEXT,
             PRIMARY KEY (tenant, seq)
         );
         ALTER TABLE public.comp_pk REPLICA IDENTITY FULL;

         CREATE PUBLICATION pub_all_types FOR TABLE public.all_types, public.comp_pk;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_all_types', 'pgoutput');");

    // 2. Discover exact schemas via pure Safe Rust PgQueryClient + pg_catalog.
    let mut qclient = PgQueryClient::connect(&pg.repl_config()).expect("PgQueryClient connect");
    let discovered = discover_database_tables(&mut qclient, Some(&["public"])).expect("discover");
    let all_tbl = discovered.iter().find(|t| t.name == "all_types").expect("all_types discovered");
    let comp_tbl = discovered.iter().find(|t| t.name == "comp_pk").expect("comp_pk discovered");
    assert_eq!(all_tbl.columns.len(), 58, "expected 58 columns covering all 12 PG categories");
    assert_eq!(comp_tbl.pk_columns, vec!["tenant", "seq"]);

    let all_schema = all_tbl.to_arrow_schema();
    assert_eq!(all_schema.field_with_name("c_i2").unwrap().data_type(), &DataType::Int16);
    assert_eq!(all_schema.field_with_name("c_oid").unwrap().data_type(), &DataType::Int64);
    assert_eq!(all_schema.field_with_name("c_num_fixed").unwrap().data_type(), &DataType::Decimal128(18, 4));
    assert_eq!(all_schema.field_with_name("c_num_unbounded").unwrap().data_type(), &DataType::Utf8View);
    assert_eq!(all_schema.field_with_name("c_date").unwrap().data_type(), &DataType::Date32);
    assert_eq!(
        all_schema.field_with_name("c_time").unwrap().data_type(),
        &DataType::Time64(arrow_schema::TimeUnit::Microsecond)
    );
    assert_eq!(
        all_schema.field_with_name("c_ts").unwrap().data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None)
    );
    assert_eq!(
        all_schema.field_with_name("c_tstz").unwrap().data_type(),
        &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(Arc::from("UTC")))
    );

    let mut all_bridge = make_ready_bridge(1, 1, "public", "all_types", Arc::clone(&all_schema), vec!["id".into()]);
    let mut comp_bridge = make_ready_bridge(
        1,
        2,
        "public",
        "comp_pk",
        comp_tbl.to_arrow_schema(),
        vec!["tenant".into(), "seq".into()],
    );

    let mut repl = PgReplicationClient::connect(&pg.repl_config()).expect("repl connect");
    repl.start_logical_replication("slot_all_types", 0, &["pub_all_types"]).expect("start repl");

    // 3. Execute rich normal mutations + external TOAST UPDATE + DELETE + ROLLBACK.
    pg.psql(&format!(
        "INSERT INTO public.all_types VALUES (
            1, true, -32768, -2147483648, 9000000000000, 3000000000::oid,
            '-0.0'::real, '-0.0'::double precision, -12345678901234.5678, {big_60_digit}, 1234.56::money,
            '1965-07-04', '00:00:00', '12:34:56+08', '1969-12-31 23:59:59.999999',
            '2024-06-15 08:30:45.123456+08:00', '1 year 2 mons 3 days 04:05:06'::interval,
            '{toast_text}', '量子引擎🚀', 'AB', 'pg_name_ok', '<order id=\"1\">ok</order>'::xml,
            '550e8400-e29b-41d4-a716-446655440000'::uuid, decode('{toast_bin_hex}', 'hex'),
            '{{\"b\": 2, \"a\": 1}}'::json, '{{\"b\": 2, \"a\": 1}}'::jsonb,
            '192.168.1.10/24'::inet, '10.20.0.0/16'::cidr, '08:00:2b:01:02:03'::macaddr,
            '08:00:2b:01:02:03:04:05'::macaddr8, B'10101100', B'1100101',
            '(1.5,-2.25)'::point, '{{1,-1,0}}'::line, '[(0,0),(3,4)]'::lseg, '((0,0),(2,2))'::box,
            '[(0,0),(1,1),(2,0)]'::path, '((0,0),(2,0),(1,2))'::polygon, '<(1,2),5>'::circle,
            to_tsvector('simple', 'deltaring engine stream'), to_tsquery('simple', 'deltaring & stream'),
            '16/B374D848'::pg_lsn,
            '[1,10)'::int4range, '[100,200]'::int8range, '[1.5,9.5)'::numrange,
            '[2024-01-01,2024-12-31)'::daterange,
            '[2024-01-01 00:00:00,2024-01-02 00:00:00)'::tsrange,
            '[2024-01-01 00:00:00+00,2024-01-02 00:00:00+00)'::tstzrange,
            '{{[1,3), [5,8)}}'::int4multirange,
            ARRAY[1, NULL, 3]::int4[], ARRAY['a,b', 'c\"d', NULL, '量子🚀']::text[],
            ARRAY[[1,2],[3,4]]::int4[][], ARRAY[1.25, -3.50]::numeric(10,2)[],
            ARRAY['2024-01-01 00:00:00+00'::timestamptz, '2024-06-01 12:00:00+00'::timestamptz],
            'bullish'::order_mood, 42::pos_score, ROW('us-east', 7)::geo_tag,
            ARRAY['calm', 'panic']::order_mood[]
        );"
    ));

    // Row 2: BC date, 23:59:59.999999 time, unbounded NUMERIC 'NaN', empty string/bytea, -05:30 epoch 0
    pg.psql(
        "INSERT INTO public.all_types (
            id, c_bool, c_i2, c_i4, c_i8, c_oid, c_f4, c_f8, c_num_fixed, c_num_unbounded,
            c_date, c_time, c_ts, c_tstz, c_text, c_varchar, c_bytea
        ) VALUES (
            2, false, 32767, 2147483647, -9000000000000, 4294967295::oid,
            3.5::real, 123456.789::double precision, 0.0000, 'NaN'::numeric,
            '0044-03-15 BC', '23:59:59.999999', '2000-02-29 12:34:56.789', '1969-12-31 18:30:00-05:30',
            '', 'edge_bc_row', E'\\\\x'
        );",
    );

    // Row 3: AD leap date 2000-02-29, 0-frac timestamp, UTF-8 Chinese/Emoji in c_text, \x00ffdeadbeef
    pg.psql(
        "INSERT INTO public.all_types (
            id, c_bool, c_date, c_time, c_ts, c_tstz, c_text, c_bytea, c_num_fixed
        ) VALUES (
            3, true, '2000-02-29', '12:30:45.5', '1999-12-31 23:59:59', '2026-01-01 00:00:00+00',
            '量子引擎🚀', E'\\\\x00ffdeadbeef', 99999999999999.9999
        );",
    );

    // Row 4: all non-PK columns NULL
    pg.psql("INSERT INTO public.all_types (id) VALUES (4);");

    // Capture exact live PG wire text output (`type_out`, matching pgoutput) for Row 1's Tier-2
    // & locale-sensitive columns BEFORE UPDATE/TRUNCATE so Python compares 100% against real PG!
    let text_cols = [
        "c_money", "c_timetz", "c_interval", "c_char", "c_name", "c_xml", "c_uuid", "c_json",
        "c_jsonb", "c_inet", "c_cidr", "c_mac", "c_mac8", "c_bit", "c_varbit", "c_point", "c_line",
        "c_lseg", "c_box", "c_path", "c_polygon", "c_circle", "c_tsv", "c_tsq", "c_lsn",
        "c_i4range", "c_i8range", "c_numrange", "c_daterange", "c_tsrange", "c_tstzrange",
        "c_i4multi", "c_arr_i4", "c_arr_text", "c_arr_2d", "c_arr_num", "c_arr_tstz", "c_enum",
        "c_domain", "c_comp", "c_arr_enum",
    ];
    let mut pg_row1_text: BTreeMap<String, String> = BTreeMap::new();
    let sel_sql = format!("SELECT {} FROM public.all_types WHERE id = 1;", text_cols.join(", "));
    let qr1 = qclient.query_rows(&sel_sql).expect("query row1 text parity");
    assert_eq!(qr1.rows.len(), 1);
    for (idx, col_name) in text_cols.iter().enumerate() {
        let val = std::str::from_utf8(qr1.rows[0][idx].as_deref().expect("non-null row1 col"))
            .expect("utf8")
            .to_string();
        pg_row1_text.insert((*col_name).to_string(), val);
    }

    // UPDATE Row 1 without touching 14KB EXTERNAL TOAST c_text or c_bytea -> forces real PG 'u'!
    pg.psql("UPDATE public.all_types SET c_i4 = 777 WHERE id = 1;");

    // Row 5: INSERT then DELETE (verify -1 retraction weight)
    pg.psql("INSERT INTO public.all_types (id, c_text) VALUES (5, 'to_delete');");
    pg.psql("DELETE FROM public.all_types WHERE id = 5;");

    // ROLLBACK transaction: MUST emit 0 rows!
    pg.psql("BEGIN; INSERT INTO public.all_types (id, c_text) VALUES (999, 'rolled_back'); ROLLBACK;");

    // 7 Anomaly rows -> ALL must route to 1-bit ParseError DLQ without crashing pipeline!
    pg.psql("INSERT INTO public.all_types (id, c_num_fixed) VALUES (101, 'NaN'::numeric(18,4));");
    pg.psql("INSERT INTO public.all_types (id, c_date) VALUES (102, 'infinity'::date);");
    pg.psql("INSERT INTO public.all_types (id, c_tstz) VALUES (103, '-infinity'::timestamptz);");
    pg.psql("INSERT INTO public.all_types (id, c_time) VALUES (104, '24:00:00'::time);");
    pg.psql("INSERT INTO public.all_types (id, c_f8) VALUES (105, 'NaN'::double precision);");
    pg.psql("INSERT INTO public.all_types (id, c_f8) VALUES (106, 'Infinity'::double precision);");
    pg.psql("INSERT INTO public.all_types (id, c_f4) VALUES (107, '-Infinity'::real);");

    // Healthy row after anomalies proves zero pipeline abort
    pg.psql("INSERT INTO public.all_types (id, c_text, c_num_fixed) VALUES (6, 'after_anomalies', 42.1250);");

    // TRUNCATE TABLE followed by post-TRUNCATE INSERT
    pg.psql("TRUNCATE TABLE public.all_types;");
    pg.psql("INSERT INTO public.all_types (id, c_text, c_i2) VALUES (200, 'after_truncate', 123);");

    // Composite PK REPLICA IDENTITY FULL key-mutating UPDATE
    pg.psql("INSERT INTO public.comp_pk VALUES ('acme', 1, 'v1');");
    pg.psql("UPDATE public.comp_pk SET seq = 2, val = 'v2' WHERE tenant = 'acme' AND seq = 1;");

    // 4. Stream WAL into DeterministicRingRuntime for all_types and collect comp_pk events.
    let mut rt_all = DeterministicRingRuntime::new(
        Some(SchemaEvolutionAligner::new(Arc::clone(&all_schema), 1).expect("aligner")),
        Vec::new(),
        None,
    );
    let mut comp_events: Vec<(String, i64, String, i32)> = Vec::new();
    let mut saw_post_truncate_id200 = false;
    let mut saw_id5_delete_neg1 = false;
    let deadline = Instant::now() + Duration::from_secs(20);

    while Instant::now() < deadline && !(saw_post_truncate_id200 && comp_events.len() >= 3) {
        let Some(raw) = repl.read_copy_data(Duration::from_millis(400)).expect("read_copy_data") else {
            continue;
        };
        let step_all = all_bridge.on_copy_data(&raw).expect("all_bridge step");
        if let Some(reply) = step_all.status_reply {
            repl.send_standby_status_update(&reply).expect("status reply");
        }
        for frame in step_all.frames {
            if frame.envelope.kind == FrameKind::Data {
                let ids = frame.payload.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..frame.num_rows() {
                    if !ids.is_null(i) {
                        assert_ne!(ids.value(i), 999, "ROLLBACK row id=999 must NEVER be emitted");
                        if ids.value(i) == 200 {
                            saw_post_truncate_id200 = true;
                        }
                        if ids.value(i) == 5 && frame.z_weight(i) == -1 {
                            saw_id5_delete_neg1 = true;
                        }
                    }
                }
            }
            rt_all.step_frame(frame).expect("rt_all step_frame");
        }

        let step_comp = comp_bridge.on_copy_data(&raw).expect("comp_bridge step");
        for frame in step_comp.frames {
            if frame.envelope.kind == FrameKind::Data {
                let tenants = frame.payload.column_by_name("tenant").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                let seqs = frame.payload.column_by_name("seq").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                let vals = frame.payload.column_by_name("val").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
                for i in 0..frame.num_rows() {
                    comp_events.push((
                        tenants.value(i).to_string(),
                        seqs.value(i),
                        vals.value(i).to_string(),
                        frame.z_weight(i),
                    ));
                }
            }
        }
    }

    assert!(saw_post_truncate_id200, "must receive post-TRUNCATE row id=200");
    assert!(saw_id5_delete_neg1, "must receive DELETE retraction (-1) for id=5");
    assert!(all_bridge.truncate_count() >= 1, "expected truncate_count >= 1, got {}", all_bridge.truncate_count());

    // Seal EpochBarrier & verify Four Iron Ledgers conservation
    let barrier = deltaring_core::DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 1, 2_000_000, 1),
        Arc::clone(&all_schema),
    );
    rt_all.step_frame(barrier).expect("epoch barrier");
    assert_eq!(rt_all.sealed_ledgers().len(), 1);
    let ledger = &rt_all.sealed_ledgers()[0];
    ledger.verify().expect("Four Iron Ledgers must balance 100%");
    assert_eq!(ledger.aux_dlq_rows, 7, "all 7 anomaly rows must route to Aux DLQ; got {ledger:?}");
    // Clean committed rows: id=1(ins), id=2, id=3, id=4, id=1(upd), id=5(ins), id=5(del), id=6, id=200 => 9 rows
    assert_eq!(ledger.sink_committed_rows, 9, "expected 9 clean committed rows; got {ledger:?}");

    // Verify all 7 anomaly ids landed in aux_dlq_batches
    let mut dlq_ids: Vec<i64> = Vec::new();
    for b in rt_all.aux_dlq_batches() {
        let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        for i in 0..ids.len() {
            dlq_ids.push(ids.value(i));
        }
    }
    dlq_ids.sort_unstable();
    assert_eq!(dlq_ids, vec![101, 102, 103, 104, 105, 106, 107]);

    // Verify composite PK UPDATE emitted exact (-1 old, +1 new)
    assert_eq!(
        comp_events,
        vec![
            ("acme".to_string(), 1, "v1".to_string(), 1),
            ("acme".to_string(), 1, "v1".to_string(), -1),
            ("acme".to_string(), 2, "v2".to_string(), 1),
        ],
        "composite PK REPLICA IDENTITY FULL update must emit -1 old + +1 new"
    );

    // Rust-side exact spot checks across committed_batches (including BC date, TOAST, -0.0, all-NULL)
    let mut saw_updated_row1_toast = false;
    let mut saw_row2_bc = false;
    let mut saw_row4_all_null = false;
    for rb in rt_all.committed_batches() {
        let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let c_bool = rb.column_by_name("c_bool").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
        let c_i2 = rb.column_by_name("c_i2").unwrap().as_any().downcast_ref::<Int16Array>().unwrap();
        let c_i4 = rb.column_by_name("c_i4").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
        let c_oid = rb.column_by_name("c_oid").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let c_f4 = rb.column_by_name("c_f4").unwrap().as_any().downcast_ref::<Float32Array>().unwrap();
        let c_f8 = rb.column_by_name("c_f8").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let c_dec = rb.column_by_name("c_num_fixed").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
        let c_dt = rb.column_by_name("c_date").unwrap().as_any().downcast_ref::<Date32Array>().unwrap();
        let c_tm = rb.column_by_name("c_time").unwrap().as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
        let c_tstz = rb.column_by_name("c_tstz").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        let c_txt = rb.column_by_name("c_text").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let c_bin = rb.column_by_name("c_bytea").unwrap().as_any().downcast_ref::<BinaryViewArray>().unwrap();

        for i in 0..rb.num_rows() {
            match ids.value(i) {
                1 if !c_i4.is_null(i) && c_i4.value(i) == 777 => {
                    assert!(c_bool.value(i));
                    assert_eq!(c_i2.value(i), -32768);
                    assert_eq!(c_oid.value(i), 3_000_000_000);
                    assert_eq!(c_f4.value(i).to_bits(), (-0.0f32).to_bits());
                    assert_eq!(c_f8.value(i).to_bits(), (-0.0f64).to_bits());
                    assert_eq!(c_dec.value(i), -123_456_789_012_345_678);
                    assert_eq!(c_txt.value(i), toast_text, "14KB EXTERNAL TOAST text must survive UPDATE");
                    assert_eq!(c_bin.value(i), toast_bin.as_slice(), "14KB EXTERNAL TOAST bytea must survive UPDATE");
                    saw_updated_row1_toast = true;
                }
                2 => {
                    assert_eq!(c_dt.value(i), days_from_civil(-43, 3, 15).unwrap());
                    assert_eq!(c_tm.value(i), US_PER_DAY - 1);
                    assert_eq!(c_tstz.value(i), 0);
                    assert_eq!(c_txt.value(i), "");
                    assert!(c_bin.value(i).is_empty());
                    saw_row2_bc = true;
                }
                4 => {
                    assert!((1..rb.num_columns()).all(|c| rb.column(c).is_null(i)), "row 4 must be all-NULL");
                    saw_row4_all_null = true;
                }
                _ => {}
            }
        }
    }
    assert!(saw_updated_row1_toast && saw_row2_bc && saw_row4_all_null);

    // Close PG clients and drop container BEFORE external Python verification to keep RAM minimal
    repl.close().expect("close repl");
    qclient.close().expect("close qclient");
    drop(pg);

    // 5. Commit all 58-column clean batches into SyncIcebergV2Committer
    let work = ScopedTempDir::new("pg16_all_58_types_iceberg");
    let ice_dir = work.path().join("all_types_iceberg");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&ice_dir).expect("open iceberg backend"));
    let mut committer = SyncIcebergV2Committer::open_or_create(ice_be, "all_types", Vec::new()).expect("open iceberg");
    let receipt = committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_750_000_000_000,
            batches: rt_all.committed_batches(),
        })
        .expect("commit 58-col Iceberg v2");
    assert_eq!(receipt.metadata_version, 1);
    assert_eq!(receipt.added_records, 9);

    // 6. External PyIceberg + PyArrow + DuckDB verification across all 58 columns via uv
    let expected_json = serde_json::json!({
        "row1_text_parity": pg_row1_text,
        "toast_text_len": toast_text.len(),
        "toast_text_head": &toast_text[..64],
        "toast_bin_len": toast_bin.len(),
        "toast_bin_head_hex": bytes_to_hex(&toast_bin[..16]),
        "big_60_digit": big_60_digit,
        "bc_date_days": days_from_civil(-43, 3, 15).unwrap(),
        "ad_1965_days": days_from_civil(1965, 7, 4).unwrap(),
        "ad_2000_leap_days": days_from_civil(2000, 2, 29).unwrap(),
    });
    let expected_path = work.path().join("expected.json");
    std::fs::write(&expected_path, serde_json::to_vec(&expected_json).unwrap()).expect("write expected.json");

    let uv_cache = std::env::var("DELTARING_UV_CACHE_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| work.path().join("uv_cache"));

    let py_script = r#"
import datetime, decimal, json, math, pathlib, sys
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.table import StaticTable

ice_dir = pathlib.Path(sys.argv[1])
pq_path = ice_dir / sys.argv[2]
exp = json.loads(pathlib.Path(sys.argv[3]).read_text(encoding="utf-8"))
v1_meta = ice_dir / "metadata" / "v1.metadata.json"

# 1. PyIceberg 3-layer StaticTable scan (with win32 PyArrowFileIO fallback per upstream #1005)
try:
    tbl = StaticTable.from_metadata(v1_meta.as_uri())
    ice_arrow = tbl.scan().to_arrow()
except OSError as e:
    if sys.platform == "win32" and (getattr(e, "winerror", None) == 123 or "WinError 123" in str(e)):
        tbl = StaticTable.from_metadata(
            v1_meta.as_uri(),
            properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
        )
        ice_arrow = tbl.scan().to_arrow()
    else:
        raise

assert len(ice_arrow.schema) == 58, f"expected 58 columns, got {len(ice_arrow.schema)}"
assert ice_arrow.num_rows == 9, f"expected 9 rows, got {ice_arrow.num_rows}"
assert ice_arrow.schema.field("c_time").type == pa.time64("us"), f"c_time={ice_arrow.schema.field('c_time').type}"
assert ice_arrow.schema.field("c_num_fixed").type == pa.decimal128(18, 4)
assert ice_arrow.schema.field("c_date").type == pa.date32()
assert ice_arrow.schema.field("c_i2").type == pa.int32()

# Direct PyArrow Parquet readback parity
pa_tbl = pq.read_table(pq_path)
assert len(pa_tbl.schema) == 58 and pa_tbl.num_rows == 9

# Extract rows safely (cast c_date to int32 first because Python datetime.date rejects BC years!)
ids = ice_arrow.column("id").to_pylist()
c_i4_list = ice_arrow.column("c_i4").to_pylist()
date_days = ice_arrow.column("c_date").cast(pa.int32()).to_pylist()

idx_r1_upd = next(i for i, (rid, i4v) in enumerate(zip(ids, c_i4_list)) if rid == 1 and i4v == 777)
idx_r2 = ids.index(2)
idx_r3 = ids.index(3)
idx_r4 = ids.index(4)
idx_r200 = ids.index(200)

# Verify Row 1 updated (with preserved 14KB external TOAST & exact PG ::text parity across all Tier-2 cols)
assert ice_arrow.column("c_bool")[idx_r1_upd].as_py() is True
assert ice_arrow.column("c_i2")[idx_r1_upd].as_py() == -32768
assert ice_arrow.column("c_oid")[idx_r1_upd].as_py() == 3_000_000_000
f4_v = ice_arrow.column("c_f4")[idx_r1_upd].as_py()
f8_v = ice_arrow.column("c_f8")[idx_r1_upd].as_py()
assert f4_v == 0.0 and math.copysign(1.0, f4_v) == -1.0, f"c_f4 must keep -0.0 sign bit, got {f4_v!r}"
assert f8_v == 0.0 and math.copysign(1.0, f8_v) == -1.0, f"c_f8 must keep -0.0 sign bit, got {f8_v!r}"
assert ice_arrow.column("c_num_fixed")[idx_r1_upd].as_py() == decimal.Decimal("-12345678901234.5678")
assert ice_arrow.column("c_num_unbounded")[idx_r1_upd].as_py() == exp["big_60_digit"]
assert date_days[idx_r1_upd] == exp["ad_1965_days"]
assert ice_arrow.column("c_date")[idx_r1_upd].as_py() == datetime.date(1965, 7, 4)
assert ice_arrow.column("c_time")[idx_r1_upd].as_py() == datetime.time(0, 0, 0)
assert ice_arrow.column("c_ts").cast(pa.int64())[idx_r1_upd].as_py() == -1
assert ice_arrow.column("c_varchar")[idx_r1_upd].as_py() == "量子引擎🚀"
r1_txt = ice_arrow.column("c_text")[idx_r1_upd].as_py()
assert len(r1_txt) == exp["toast_text_len"] and r1_txt.startswith(exp["toast_text_head"])
r1_bin = ice_arrow.column("c_bytea")[idx_r1_upd].as_py()
assert len(r1_bin) == exp["toast_bin_len"] and r1_bin[:16].hex() == exp["toast_bin_head_hex"]
for col_name, pg_val in exp["row1_text_parity"].items():
    got = ice_arrow.column(col_name)[idx_r1_upd].as_py()
    assert got == pg_val, f"PG ::text parity mismatch on {col_name}: got={got!r}, pg={pg_val!r}"

# Verify Row 2 (BC date via int32 days, 23:59:59.999999 time, unbounded NUMERIC 'NaN', empty str/bytea, UTC epoch 0)
assert date_days[idx_r2] == exp["bc_date_days"]
assert ice_arrow.column("c_time")[idx_r2].as_py() == datetime.time(23, 59, 59, 999999)
assert ice_arrow.column("c_num_unbounded")[idx_r2].as_py() == "NaN"
assert ice_arrow.column("c_num_fixed")[idx_r2].as_py() == decimal.Decimal("0.0000")
assert ice_arrow.column("c_tstz").cast(pa.int64())[idx_r2].as_py() == 0
assert ice_arrow.column("c_text")[idx_r2].as_py() == ""
assert ice_arrow.column("c_bytea")[idx_r2].as_py() == b""

# Verify Row 3 (2000-02-29 leap date, Chinese/Emoji c_text, \x00ffdeadbeef)
assert ice_arrow.column("c_date")[idx_r3].as_py() == datetime.date(2000, 2, 29)
assert ice_arrow.column("c_text")[idx_r3].as_py() == "量子引擎🚀"
assert ice_arrow.column("c_bytea")[idx_r3].as_py() == bytes.fromhex("00ffdeadbeef")
assert ice_arrow.column("c_num_fixed")[idx_r3].as_py() == decimal.Decimal("99999999999999.9999")

# Verify Row 4 (all non-PK columns NULL) and Row 200 (post-TRUNCATE)
assert all(ice_arrow.column(c)[idx_r4].as_py() is None for c in range(1, 58))
assert ice_arrow.column("c_text")[idx_r200].as_py() == "after_truncate"
assert ice_arrow.column("c_i2")[idx_r200].as_py() == 123

# 2. DuckDB direct Parquet SQL verification (including BC date arithmetic & TIME/DECIMAL128)
con = duckdb.connect(":memory:")
dk_bc = con.execute(
    "SELECT datediff('day', DATE '1970-01-01', c_date), c_time::VARCHAR, c_num_unbounded FROM read_parquet(?) WHERE id = 2",
    [str(pq_path)],
).fetchone()
assert dk_bc == (exp["bc_date_days"], "23:59:59.999999", "NaN"), f"duckdb row2 mismatch: {dk_bc}"
dk_r3 = con.execute(
    "SELECT c_date::VARCHAR, c_text, c_num_fixed::VARCHAR FROM read_parquet(?) WHERE id = 3",
    [str(pq_path)],
).fetchone()
assert dk_r3 == ("2000-02-29", "量子引擎🚀", "99999999999999.9999"), f"duckdb row3 mismatch: {dk_r3}"

print("SCENARIO_1_ALL_58_TYPES_PASS=OK")
"#;

    let out = Command::new("uv")
        .args([
            "run",
            "--cache-dir",
            uv_cache.to_str().unwrap(),
            "--with",
            "duckdb",
            "--with",
            "pyarrow",
            "--with",
            "pyiceberg",
            "python",
            "-c",
            py_script,
            ice_dir.to_str().unwrap(),
            &receipt.data_file_path,
            expected_path.to_str().unwrap(),
        ])
        .output()
        .expect("failed to execute `uv run` for Scenario 1 external readers");

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    println!("{stdout}");
    assert!(
        out.status.success(),
        "Scenario 1 PyIceberg/PyArrow/DuckDB verification failed:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}"
    );
    assert!(stdout.contains("SCENARIO_1_ALL_58_TYPES_PASS=OK"));
}
