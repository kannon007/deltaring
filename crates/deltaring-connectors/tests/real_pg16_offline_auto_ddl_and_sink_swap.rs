//! Real PostgreSQL 16 Offline Auto-Create Table, Multi-Round DDL Evolution, and Pluggable
//! Downstream Sink Swap (`Iceberg v2` / `StarRocks` / `Apache Doris`) End-to-End Test.
//!
//! Spawns an ephemeral in-memory `postgres:16-alpine` container (`--rm --tmpfs`) with **ZERO
//! replication slots** and verifies real offline sync across 3 rounds:
//! - Round 1: `pg_catalog` discovers BOTH a populated table (`public.orders_off`) AND a brand-new
//!   0-row empty table (`public.empty_audit`), auto-creating both Iceberg v2 tables (`v1`).
//! - DDL Storm on live PG 16: `ADD COLUMN region`, `ALTER COLUMN qty INT -> BIGINT`,
//!   `ALTER COLUMN rate REAL -> DOUBLE PRECISION`, `ALTER COLUMN amount NUMERIC(10,2) -> NUMERIC(18,2)`,
//!   `DROP COLUMN legacy_tag`, populate `empty_audit`, and `CREATE TABLE public.brand_new_rates`.
//! - Round 2: Offline sync auto-evolves `orders_off` (`v2`), commits first snapshot to `empty_audit`
//!   (`v2`), and auto-creates `brand_new_rates` (`v1`).
//! - Round 3: `ALTER TABLE public.orders_off ADD COLUMN legacy_tag BIGINT` (re-adding dropped column
//!   name with a DIFFERENT type!) -> verifies fresh Iceberg `field-id` (ZERO old `TEXT` value
//!   resurrection!) + incompatible DDL (`brand_new_rates.mid NUMERIC(12,6) -> TEXT`) accurately
//!   rejected with `SchemaConflict`.
//! - Pluggable Downstream Swap: Replays the exact PG 16 offline batches through a single generic
//!   `&mut dyn ManagedTableSink` helper targeting `Iceberg v2`, `StarRocks`, and `Apache Doris`.
//! - External Verification: Real **PyIceberg + PyArrow + DuckDB** via ephemeral `uv` cache verifies
//!   empty table readability (`empty_audit` v1 == 0 rows, v2 == 2 rows), widened columns across all
//!   3 epochs (`qty > i32::MAX`, `Decimal(18,2)`), and ZERO resurrected deleted values on `legacy_tag`.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --test real_pg16_offline_auto_ddl_and_sink_swap -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use deltaring_connector::{
    align_sink_table_schema, ManagedTableSink, SinkWriteOp, SourceCapabilities, SyncRunnerConfig,
    TableId, TableSpec, WriteMode,
};
use deltaring_connectors::pg_wal::{
    discover_database_tables, fetch_table_batches_offline, PgQueryClient, PgReplicationClientConfig,
};
use deltaring_connectors::{
    BeginTxnResponse, ConnectorError, DropColumnPolicy, LakehouseError, LocalFsBackend,
    OlapDdlExecutor, OlapDialect, OlapTableSink, StarRocks2PcCommitter, StarRocksTransport,
    SyncIcebergTransactionalSink, SyncIcebergV2Committer,
};
use deltaring_core::CoreError;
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
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs", "/var/lib/postgresql/data:rw,size=256m",
                "-p", "127.0.0.1::5432",
                PG_IMAGE,
                "-c", "timezone=UTC",
                "-c", "datestyle=ISO, MDY",
            ])
            .output()
            .expect("failed to execute `docker run`");
        assert!(out.status.success(), "docker run failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty());
        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_host_port();
        guard.wait_ready(Duration::from_secs(30));
        guard
    }

    fn resolve_host_port(&self) -> u16 {
        let out = Command::new("docker").args(["port", &self.container_id, "5432/tcp"]).output().unwrap();
        assert!(out.status.success());
        let text = String::from_utf8_lossy(&out.stdout);
        let first = text.lines().next().unwrap_or("").trim();
        first.rsplit(':').next().unwrap().parse::<u16>().expect("port")
    }

    fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if Command::new("docker")
                .args(["exec", &self.container_id, "pg_isready", "-U", "postgres"])
                .output()
                .is_ok_and(|o| o.status.success())
            {
                return;
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("ephemeral PG 16 did not become ready");
    }

    fn psql(&self, sql: &str) -> String {
        let mut child = Command::new("docker")
            .args(["exec", "-i", &self.container_id, "psql", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1", "-At"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn psql");
        child.stdin.as_mut().unwrap().write_all(sql.as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success(),
            "psql failed:\nSQL:\n{sql}\nSTDERR:\n{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn query_config(&self) -> PgReplicationClientConfig {
        PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "postgres")
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

/// Completely downstream-agnostic offline sync helper: works identically for Iceberg, StarRocks, Doris.
fn sync_pg_table_to_sink(
    pg: &mut PgQueryClient,
    table: &deltaring_connectors::DiscoveredPgTable,
    where_clause: Option<&str>,
    epoch_id: u64,
    drop_policy: DropColumnPolicy,
    sink: &mut dyn ManagedTableSink,
) -> Result<(bool, u64), ConnectorError> {
    let schema = table.to_arrow_schema();
    let batches = fetch_table_batches_offline(pg, table, where_clause, 2)
        .map_err(|e| ConnectorError::Transport(e.to_string()))?;
    let spec = TableSpec::new(sink.table_id().clone(), schema, table.pk_columns.clone());
    let cfg = SyncRunnerConfig {
        write_mode: WriteMode::Append,
        drop_policy,
        ..Default::default()
    };
    let (_, changed) = align_sink_table_schema(SourceCapabilities::default(), &spec, sink, &cfg)?;
    if batches.is_empty() {
        return Ok((changed, 0));
    }
    let label = format!("off_e{epoch_id}");
    sink.begin_epoch(&label, epoch_id, WriteMode::Append)?;
    for b in &batches {
        if b.num_rows() > 0 {
            sink.write_op(SinkWriteOp::Append(b))?;
        }
    }
    let tok = sink.prepare_epoch(&label, epoch_id)?;
    let rec = sink.commit_epoch(&tok)?;
    Ok((changed, rec.physical_rows_written))
}

#[test]
#[ignore = "requires local Docker daemon with postgres:16-alpine and uv for PyIceberg/DuckDB verification"]
fn real_pg16_offline_auto_create_empty_and_ddl_evolution_plus_pluggable_sinks() {
    let pg = EphemeralPg16::start();
    let work = ScopedTempDir::new("pg16_offline_auto_ddl");
    let ice_root = work.path().join("warehouse");

    // Verify 0 replication slots exist (pure offline mode!)
    assert_eq!(pg.psql("SELECT count(*) FROM pg_replication_slots;"), "0");

    // =========================================================================
    // ROUND 1: Initial PG schema (1 populated table + 1 brand-new 0-row empty table)
    // =========================================================================
    pg.psql(
        "CREATE TABLE public.orders_off (
            id BIGINT PRIMARY KEY,
            qty INTEGER,
            rate REAL,
            amount NUMERIC(10, 2),
            legacy_tag TEXT,
            created_at TIMESTAMPTZ
        );
        INSERT INTO public.orders_off VALUES
            (1, 10, 1.5, 100.25, 'old_v1_tag_a', '2026-01-01 08:00:00+00'),
            (2, 20, 2.25, 250.50, 'old_v1_tag_b', '2026-01-01 09:00:00+00'),
            (3, 30, 3.75, 400.00, 'old_v1_tag_c', '2026-01-01 10:00:00+00');

        CREATE TABLE public.empty_audit (
            id BIGINT PRIMARY KEY,
            actor TEXT,
            ts TIMESTAMPTZ
        );",
    );

    let mut q = PgQueryClient::connect(&pg.query_config()).expect("connect query");
    let tables_r1 = discover_database_tables(&mut q, Some(&["public"])).expect("discover r1");
    assert_eq!(tables_r1.len(), 2);

    let mut ice_sinks: BTreeMap<String, SyncIcebergTransactionalSink> = BTreeMap::new();
    for tbl in &tables_r1 {
        let be = Arc::new(LocalFsBackend::open_or_create(ice_root.join(&tbl.name)).unwrap());
        let cm = SyncIcebergV2Committer::open_or_create(be, &tbl.name, Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(
            TableId::new("public", &tbl.name),
            tbl.pk_columns.clone(),
            cm,
        );
        sink.set_commit_timestamp_ms(1_760_000_001_000);
        let (changed, rows) =
            sync_pg_table_to_sink(&mut q, tbl, None, 1, DropColumnPolicy::KeepNullable, &mut sink).unwrap();
        assert!(changed, "table {} must auto-create on Round 1", tbl.name);
        if tbl.name == "orders_off" {
            assert_eq!(rows, 3);
        } else {
            assert_eq!(tbl.name, "empty_audit");
            assert_eq!(rows, 0);
            assert_eq!(sink.committer().current_version(), 1);
            assert_eq!(sink.committer().current_metadata().unwrap().current_snapshot_id, None);
        }
        ice_sinks.insert(tbl.name.clone(), sink);
    }

    // Prepare StarRocks & Doris sinks using the EXACT same Round 1 -> Round 2 PG batches!
    struct RecordingDdl { stmts: Vec<String> }
    impl OlapDdlExecutor for RecordingDdl {
        fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> { self.stmts.push(sql.to_string()); Ok(()) }
    }
    struct MemOlapTx { next_txn: i64, rows: u64 }
    impl StarRocksTransport for MemOlapTx {
        fn begin(&mut self, _: &str) -> Result<BeginTxnResponse, LakehouseError> {
            self.next_txn += 1;
            Ok(BeginTxnResponse::Started { txn_id: self.next_txn })
        }
        fn load(&mut self, _: &str, _: i64, b: &RecordBatch) -> Result<u64, LakehouseError> { Ok(b.num_rows() as u64) }
        fn pre_commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _: &str, _: i64) -> Result<(), LakehouseError> { self.rows += 1; Ok(()) }
        fn abort(&mut self, _: &str, _: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    let mut sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks, "dw", "orders_off",
        StarRocks2PcCommitter::new(201, MemOlapTx { next_txn: 0, rows: 0 }),
        RecordingDdl { stmts: vec![] },
    );
    let mut doris_sink = OlapTableSink::new(
        OlapDialect::Doris, "dw", "orders_off",
        StarRocks2PcCommitter::new(202, MemOlapTx { next_txn: 0, rows: 0 }),
        RecordingDdl { stmts: vec![] },
    ).with_drop_policy(DropColumnPolicy::Apply);

    let orders_r1 = tables_r1.iter().find(|t| t.name == "orders_off").unwrap();
    assert_eq!(sync_pg_table_to_sink(&mut q, orders_r1, None, 1, sr_sink.drop_policy(), &mut sr_sink).unwrap(), (true, 3));
    assert_eq!(sync_pg_table_to_sink(&mut q, orders_r1, None, 1, doris_sink.drop_policy(), &mut doris_sink).unwrap(), (true, 3));

    // =========================================================================
    // DDL STORM on live PG 16 between Round 1 and Round 2
    // =========================================================================
    pg.psql(
        "ALTER TABLE public.orders_off ADD COLUMN region TEXT;
         ALTER TABLE public.orders_off ALTER COLUMN qty TYPE BIGINT;
         ALTER TABLE public.orders_off ALTER COLUMN rate TYPE DOUBLE PRECISION;
         ALTER TABLE public.orders_off ALTER COLUMN amount TYPE NUMERIC(18, 2);
         ALTER TABLE public.orders_off DROP COLUMN legacy_tag;
         INSERT INTO public.orders_off (id, qty, rate, amount, created_at, region) VALUES
            (4, 3000000004, 4.125, 12345678901234.56, '2026-01-02 08:00:00+00', 'APAC'),
            (5, 3000000005, 5.500, 98765432109876.78, '2026-01-02 09:00:00+00', 'EMEA');

         INSERT INTO public.empty_audit VALUES
            (10, 'alice', '2026-01-02 10:00:00+00'),
            (11, 'bob',   '2026-01-02 11:00:00+00');

         CREATE TABLE public.brand_new_rates (
            ccy TEXT PRIMARY KEY,
            mid NUMERIC(12, 6)
         );
         INSERT INTO public.brand_new_rates VALUES
            ('USDJPY', 152.123456),
            ('EURUSD', 1.087654);",
    );

    // =========================================================================
    // ROUND 2: Auto-discover brand_new_rates + Auto-evolve orders_off + Populate empty_audit
    // =========================================================================
    let tables_r2 = discover_database_tables(&mut q, Some(&["public"])).expect("discover r2");
    assert_eq!(tables_r2.len(), 3, "must auto-discover brand_new_rates");

    for tbl in &tables_r2 {
        let where_inc = if tbl.name == "orders_off" { Some("id > 3") } else { None };
        let sink = ice_sinks.entry(tbl.name.clone()).or_insert_with(|| {
            let be = Arc::new(LocalFsBackend::open_or_create(ice_root.join(&tbl.name)).unwrap());
            let cm = SyncIcebergV2Committer::open_or_create(be, &tbl.name, Vec::new()).unwrap();
            SyncIcebergTransactionalSink::new(TableId::new("public", &tbl.name), tbl.pk_columns.clone(), cm)
        });
        sink.set_commit_timestamp_ms(1_760_000_002_000);
        let (changed, rows) =
            sync_pg_table_to_sink(&mut q, tbl, where_inc, 2, DropColumnPolicy::KeepNullable, sink).unwrap();
        match tbl.name.as_str() {
            "orders_off" => {
                assert!(changed);
                assert_eq!(rows, 2);
                assert_eq!(sink.committer().current_metadata().unwrap().snapshots.len(), 2);
            }
            "empty_audit" => {
                assert!(!changed);
                assert_eq!(rows, 2);
                assert_eq!(sink.committer().current_version(), 2);
            }
            "brand_new_rates" => {
                assert!(changed);
                assert_eq!(rows, 2);
                assert_eq!(sink.committer().current_metadata().unwrap().snapshots.len(), 1);
            }
            other => panic!("unexpected table {other}"),
        }
    }

    // Same Round 2 incremental PG pull fed into StarRocks & Doris sinks!
    let orders_r2 = tables_r2.iter().find(|t| t.name == "orders_off").unwrap();
    assert_eq!(sync_pg_table_to_sink(&mut q, orders_r2, Some("id > 3"), 2, sr_sink.drop_policy(), &mut sr_sink).unwrap(), (true, 2));
    assert_eq!(sync_pg_table_to_sink(&mut q, orders_r2, Some("id > 3"), 2, doris_sink.drop_policy(), &mut doris_sink).unwrap(), (true, 2));

    assert!(sr_sink.ddl().stmts[0].contains("PRIMARY KEY(`id`)"));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("MODIFY COLUMN `qty` BIGINT NULL")));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("MODIFY COLUMN `rate` DOUBLE NULL")));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("MODIFY COLUMN `amount` DECIMAL(18, 2) NULL")));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("ADD COLUMN `region` STRING NULL")));
    assert!(!sr_sink.ddl().stmts.iter().any(|s| s.contains("DROP COLUMN")));
    assert!(doris_sink.ddl().stmts[0].contains("UNIQUE KEY(`id`)"));
    assert!(doris_sink.ddl().stmts[0].contains("enable_unique_key_merge_on_write"));
    assert!(doris_sink.ddl().stmts.iter().any(|s| s.contains("DROP COLUMN `legacy_tag`")));

    // =========================================================================
    // ROUND 3: Re-ADD dropped column `legacy_tag` as BIGINT (different type!) + incompatible DDL guard
    // =========================================================================
    pg.psql(
        "ALTER TABLE public.orders_off ADD COLUMN legacy_tag BIGINT;
         INSERT INTO public.orders_off (id, qty, rate, amount, created_at, region, legacy_tag) VALUES
            (6, 3000000006, 6.25, 500.00, '2026-01-03 08:00:00+00', 'AMER', 777);
         ALTER TABLE public.brand_new_rates ALTER COLUMN mid TYPE TEXT;",
    );

    let tables_r3 = discover_database_tables(&mut q, Some(&["public"])).expect("discover r3");
    let orders_r3 = tables_r3.iter().find(|t| t.name == "orders_off").unwrap();
    let orders_ice = ice_sinks.get_mut("orders_off").unwrap();
    orders_ice.set_commit_timestamp_ms(1_760_000_003_000);
    let (changed_r3, rows_r3) =
        sync_pg_table_to_sink(&mut q, orders_r3, Some("id > 5"), 3, DropColumnPolicy::KeepNullable, orders_ice).unwrap();
    assert!(changed_r3);
    assert_eq!(rows_r3, 1);
    assert_eq!(orders_ice.committer().current_metadata().unwrap().snapshots.len(), 3);

    // Incompatible DDL (DECIMAL(12,6) -> TEXT on brand_new_rates.mid) MUST be rejected with SchemaConflict!
    let rates_r3 = tables_r3.iter().find(|t| t.name == "brand_new_rates").unwrap();
    let rates_ice = ice_sinks.get_mut("brand_new_rates").unwrap();
    rates_ice.set_commit_timestamp_ms(1_760_000_003_000);
    let bad = sync_pg_table_to_sink(&mut q, rates_r3, None, 3, DropColumnPolicy::KeepNullable, rates_ice);
    assert!(
        matches!(bad, Err(ConnectorError::Core(CoreError::SchemaConflict { .. }))),
        "expected SchemaConflict on decimal->string mutation, got {bad:?}"
    );

    // Still zero replication slots!
    assert_eq!(pg.psql("SELECT count(*) FROM pg_replication_slots;"), "0");
    drop(q);
    drop(pg);

    // =========================================================================
    // EXTERNAL VERIFICATION: Real PyIceberg + PyArrow + DuckDB via ephemeral uv cache
    // =========================================================================
    let uv_cache = work.path().join("uv_cache");
    let py_script = r#"
import decimal, pathlib, sys
import duckdb
from pyiceberg.table import StaticTable

ice_root = pathlib.Path(sys.argv[1])

def load_arrow(meta_path: pathlib.Path):
    try:
        return StaticTable.from_metadata(meta_path.as_uri()).scan().to_arrow()
    except OSError as e:
        if sys.platform == "win32" and (getattr(e, "winerror", None) == 123 or "WinError 123" in str(e)):
            return StaticTable.from_metadata(
                meta_path.as_uri(),
                properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"},
            ).scan().to_arrow()
        raise

def latest_meta(tbl_dir: pathlib.Path) -> pathlib.Path:
    ver = int((tbl_dir / "metadata" / "version-hint.text").read_text().strip())
    return tbl_dir / "metadata" / f"v{ver}.metadata.json"

# 1. Verify 0-row empty table v1 metadata is readable by PyIceberg!
arr_empty_v1 = load_arrow(ice_root / "empty_audit" / "metadata" / "v1.metadata.json")
assert arr_empty_v1.num_rows == 0, f"expected 0 rows in empty_audit v1, got {arr_empty_v1.num_rows}"
assert arr_empty_v1.schema.names == ["id", "actor", "ts"]

# 2. Verify empty_audit v2 after first data load
arr_empty_v2 = load_arrow(ice_root / "empty_audit" / "metadata" / "v2.metadata.json").sort_by("id")
assert arr_empty_v2.num_rows == 2
assert arr_empty_v2.column("actor").to_pylist() == ["alice", "bob"]

# 3. Verify orders_off latest version across ALL 3 rounds of schema evolution!
arr_ord = load_arrow(latest_meta(ice_root / "orders_off")).sort_by("id")
assert arr_ord.num_rows == 6, f"expected 6 total rows, got {arr_ord.num_rows}"
assert arr_ord.column("id").to_pylist() == [1, 2, 3, 4, 5, 6]
assert arr_ord.column("qty").to_pylist() == [10, 20, 30, 3000000004, 3000000005, 3000000006]
assert arr_ord.column("rate").to_pylist() == [1.5, 2.25, 3.75, 4.125, 5.5, 6.25]
assert arr_ord.column("amount").to_pylist() == [
    decimal.Decimal("100.25"),
    decimal.Decimal("250.50"),
    decimal.Decimal("400.00"),
    decimal.Decimal("12345678901234.56"),
    decimal.Decimal("98765432109876.78"),
    decimal.Decimal("500.00"),
]
assert arr_ord.column("region").to_pylist() == [None, None, None, "APAC", "EMEA", "AMER"]
# CRITICAL: DROP + re-ADD `legacy_tag` as BIGINT MUST NOT resurrect old v1 TEXT values!
assert arr_ord.column("legacy_tag").to_pylist() == [None, None, None, None, None, 777], (
    f"old deleted TEXT column must NOT resurrect: got {arr_ord.column('legacy_tag').to_pylist()}"
)

# 4. Verify brand_new_rates latest version (auto-created on Round 2) via PyIceberg + DuckDB
arr_rates = load_arrow(latest_meta(ice_root / "brand_new_rates")).sort_by("ccy")
assert arr_rates.column("ccy").to_pylist() == ["EURUSD", "USDJPY"]
assert arr_rates.column("mid").to_pylist() == [decimal.Decimal("1.087654"), decimal.Decimal("152.123456")]

con = duckdb.connect(":memory:")
dk = con.execute("SELECT ccy, mid FROM read_parquet(?) ORDER BY ccy", [(ice_root / "brand_new_rates" / "data" / "*.parquet").as_posix()]).fetchall()
assert dk == [("EURUSD", decimal.Decimal("1.087654")), ("USDJPY", decimal.Decimal("152.123456"))], f"duckdb mismatch: {dk}"

print("OFFLINE_AUTO_DDL_AND_SINK_SWAP_PASS=OK")
"#;

    let out = Command::new("uv")
        .args([
            "run", "--cache-dir", uv_cache.to_str().unwrap(),
            "--with", "duckdb", "--with", "pyarrow", "--with", "pyiceberg",
            "python", "-c", py_script,
            ice_root.to_str().unwrap(),
        ])
        .output()
        .expect("run uv pyiceberg/duckdb check");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    println!("{stdout}");
    assert!(out.status.success(), "PyIceberg/DuckDB check failed:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
    assert!(stdout.contains("OFFLINE_AUTO_DDL_AND_SINK_SWAP_PASS=OK"));
}
