//! Tier-2 LIVE Ephemeral `--tmpfs` Docker ClickHouse 22.8 Compatibility E2E Test:
//! 1. Live `SELECT version()` detects ClickHouse `22.8.x` (`!supports_non_replicated_dedup_window`,
//!    `!supports_insert_dedup_token`, `!supports_replacing_is_deleted`).
//! 2. `ClickHouseSink` auto-creates `CollapsingMergeTree(sign)` cleanly on 22.8 (omitting
//!    `SETTINGS non_replicated_deduplication_window`), reports `CommitGuarantee::AtLeastOnce`,
//!    streams `+1/-1` Z-set `ArrowStream` writes cleanly (omitting `insert_deduplication_token`),
//!    and reads back exact collapsed rows via `ClickHouseSource` (`FINAL`).
//! 3. `ClickHouseSink` with `ReplacingMergeTree` fails closed cleanly on live 22.8 (both
//!    `apply_plan(CreateTable)` and direct `begin_epoch`), and `run_doctor_checks` emits pass on
//!    version, warn on `< 22.10` / `< 22.12` dedup limits, and fail on `< 23.2` `ReplacingMergeTree`.
//!
//! Run explicitly via:
//! `cargo test -p deltaring-connectors --all-features --test real_clickhouse22_compat_e2e -- --ignored --nocapture --test-threads=1`

#![cfg(feature = "olap")]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ClickHouseEngineSpec, ClickHouseSinkConfig, ClickHouseSourceConfig,
    CommitGuarantee, ConnectorError, DoctorStatus, DropPolicySpec, JobReadMode, JobSpec,
    JobWriteMode, LimitsConfig, ObservabilityConfig, ReconcileConfig, SinkConfig, SinkSchemaAdmin,
    SinkWriteOp, SourceConfig, SourceMetadata, SplitEnumerator, SplitReader, StateConfig, TableId,
    TableSchemaPlan, TablesFilter, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    run_doctor_checks, ClickHouseClientConfig, ClickHouseEngine, ClickHouseHttpClient,
    ClickHouseSink, ClickHouseSource,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;

const CLICKHOUSE_22_IMAGE: &str = "clickhouse/clickhouse-server:22.8-alpine";

struct EphemeralClickHouse22 {
    container_id: String,
    host_port: u16,
}

impl EphemeralClickHouse22 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/var/lib/clickhouse:rw,size=512m,mode=1777",
                "-e", "CLICKHOUSE_DB=testdb",
                "-e", "CLICKHOUSE_USER=default",
                "-e", "CLICKHOUSE_PASSWORD=",
                "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1",
                "-p", "127.0.0.1::8123",
                CLICKHOUSE_22_IMAGE,
            ])
            .output()
            .expect("docker run clickhouse 22.8");
        assert!(
            out.status.success(),
            "docker run ClickHouse 22.8 failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_port();
        guard.wait_ready();
        guard
    }

    fn resolve_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "8123/tcp"])
            .output()
            .unwrap();
        assert!(out.status.success());
        let txt = String::from_utf8_lossy(&out.stdout);
        txt.lines().next().unwrap().trim().rsplit(':').next().unwrap().parse().unwrap()
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        let addr = format!("127.0.0.1:{}", self.host_port);
        let mut client = self.client("testdb");
        loop {
            if client.query_tsv("SELECT 1").is_ok() {
                return;
            }
            assert!(Instant::now() < deadline, "ClickHouse 22.8 timed out on {addr}");
            std::thread::sleep(Duration::from_millis(300));
        }
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.host_port)
    }

    fn client(&self, db: &str) -> ClickHouseHttpClient {
        ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![self.endpoint()], db)).unwrap()
    }
}

impl Drop for EphemeralClickHouse22 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn make_ch_doctor_spec(
    endpoint: String,
    engine: ClickHouseEngineSpec,
    src_table: &str,
    dst_table: &str,
    ckpt_dir: std::path::PathBuf,
) -> JobSpec {
    JobSpec {
        version: 1,
        name: "ch22_doctor_compat".into(),
        pipeline_id: Some(22),
        read_mode: JobReadMode::FullSnapshot,
        write_mode: JobWriteMode("upsert".into()),
        source: SourceConfig::Clickhouse(ClickHouseSourceConfig {
            endpoints: vec![endpoint.clone()],
            database: "testdb".into(),
            user: "default".into(),
            password: None,
            use_final: false,
            batch_size: 1024,
            connect_timeout_ms: 5000,
            io_timeout_ms: 10000,
            tls: None,
        }),
        tables: TablesFilter {
            namespaces: Some(vec!["testdb".into()]),
            include: vec![format!("testdb.{src_table}")],
            exclude: vec![],
        },
        transform: None,
        sink: SinkConfig::Clickhouse(ClickHouseSinkConfig {
            endpoints: vec![endpoint],
            database: "testdb".into(),
            table_name: Some(dst_table.into()),
            user: "default".into(),
            password: None,
            engine,
            sign_column: "sign".into(),
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
            order_by: vec!["id".into()],
            non_replicated_deduplication_window: 1000,
            drop_column_policy: DropPolicySpec::KeepNullable,
            require_exact_once: false,
            connect_timeout_ms: 5000,
            io_timeout_ms: 10000,
            tls: None,
        }),
        state: StateConfig {
            checkpoint_dir: ckpt_dir,
            dlq_dir: None,
            max_dlq_bytes: 1024 * 1024,
            checkpoint_interval_ms: 500,
            poll_interval_ms: 50,
            retention: Default::default(),
            checkpoint_mirror: None,
        },
        limits: LimitsConfig::default(),
        observability: ObservabilityConfig::default(),
        reconcile: ReconcileConfig::default(),
        compact: None,
    }
}

#[test]
#[ignore = "requires live Docker clickhouse/clickhouse-server:22.8-alpine (--tmpfs)"]
fn real_clickhouse22_compat_caps_collapsing_stream_readback_and_replacing_fail_closed() {
    let ch = EphemeralClickHouse22::start();
    let mut admin = ch.client("testdb");
    admin.execute("CREATE DATABASE IF NOT EXISTS testdb").expect("create db");

    // 1. Live `SELECT version()` detects ClickHouse 22.8.x capabilities accurately.
    let caps = admin.server_capabilities().expect("detect 22.8 capabilities");
    assert_eq!(caps.version.0, 22, "expected ClickHouse 22.x, got {caps:?}");
    assert_eq!(caps.version.1, 8, "expected ClickHouse 22.8.x, got {caps:?}");
    assert!(!caps.supports_non_replicated_dedup_window);
    assert!(!caps.supports_insert_dedup_token);
    assert!(!caps.supports_replacing_is_deleted);
    assert!(!caps.supports_arrow_compression_setting());

    // 2. CollapsingMergeTree(sign): auto-create table (omitting dedup_window), stream +1/-1 Z-set
    //    ArrowStream writes (omitting insert_deduplication_token), and read back via ClickHouseSource (FINAL).
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let tid_col = TableId::new("testdb", "zset_collapsing_22");
    let mut col_sink = ClickHouseSink::new(
        ch.client("testdb"),
        tid_col.clone(),
        vec!["id".into()],
        ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() },
    );
    col_sink
        .apply_plan(
            &tid_col,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&schema),
                pk_columns: vec!["id".into()],
            },
        )
        .expect("create CollapsingMergeTree on ClickHouse 22.8");
    assert_eq!(
        TransactionalTableSink::capabilities(&col_sink).commit_guarantee,
        CommitGuarantee::AtLeastOnce,
        "ClickHouse 22.8 sink must report AtLeastOnce"
    );

    // Epoch 1: Insert 3 rows (id=1,2,3) with Z-set weights [+1, +1, +1]
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec!["alice", "bob", "carol"])),
            Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0])),
        ],
    )
    .unwrap();
    let cb1 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3),
            b1,
            None,
            Some(ScalarBuffer::from(vec![1i32, 1, 1])),
        )
        .unwrap(),
    );
    col_sink.begin_epoch("ch22_ep1", 1, WriteMode::Upsert).unwrap();
    col_sink.write_op(SinkWriteOp::OrderedChangelog(&cb1)).unwrap();
    let tok1 = col_sink.prepare_epoch("ch22_ep1", 1).unwrap();
    let r1 = col_sink.commit_epoch(&tok1).expect("commit ep1 on 22.8");
    assert_eq!(r1.physical_rows_written, 3);

    // Epoch 2: Direct Z-set update (id=2: -1 old + +1 new) & delete (id=3: -1)
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![2, 2, 3])),
            Arc::new(StringViewArray::from(vec!["bob", "bob_v2", "carol"])),
            Arc::new(Float64Array::from(vec![20.0, 250.0, 30.0])),
        ],
    )
    .unwrap();
    let cb2 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 3),
            b2,
            None,
            Some(ScalarBuffer::from(vec![-1i32, 1, -1])),
        )
        .unwrap(),
    );
    col_sink.begin_epoch("ch22_ep2", 2, WriteMode::Upsert).unwrap();
    col_sink.write_op(SinkWriteOp::OrderedChangelog(&cb2)).unwrap();
    let tok2 = col_sink.prepare_epoch("ch22_ep2", 2).unwrap();
    let r2 = col_sink.commit_epoch(&tok2).expect("commit ep2 on 22.8");
    assert_eq!(r2.physical_rows_written, 3);

    // Read back exact collapsed rows via ClickHouseSource (`FINAL`, hiding `sign`).
    let mut ch_src = ClickHouseSource::new(ch.client("testdb"), 22)
        .with_use_final(true)
        .with_hidden_internal_cols(vec!["sign".into()], None);
    let r_spec = ch_src.table_spec(&tid_col).expect("table_spec on 22.8");
    let mut got: BTreeMap<i64, (String, f64)> = BTreeMap::new();
    let mut cur = None;
    while let Some((sp, nc)) = ch_src.next_split(&r_spec, cur.as_ref(), 2).expect("next_split") {
        cur = Some(nc);
        for batch_res in ch_src.read_split(&r_spec, &sp).expect("read_split") {
            let rb = batch_res.expect("batch").payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let vals = rb.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..rb.num_rows() {
                got.insert(ids.value(i), (names.value(i).to_string(), vals.value(i)));
            }
        }
    }
    assert_eq!(got.len(), 2, "expected 2 collapsed rows, got {got:?}");
    assert_eq!(got[&1], ("alice".into(), 10.0));
    assert_eq!(got[&2], ("bob_v2".into(), 250.0));

    // 3. ReplacingMergeTree MUST fail closed cleanly on live ClickHouse 22.8!
    let tid_rep = TableId::new("testdb", "zset_replacing_22");
    let mut rep_sink_ddl = ClickHouseSink::new(
        ch.client("testdb"),
        tid_rep.clone(),
        vec!["id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    );
    let ddl_err = rep_sink_ddl
        .apply_plan(
            &tid_rep,
            &TableSchemaPlan::CreateTable {
                schema: Arc::clone(&schema),
                pk_columns: vec!["id".into()],
            },
        )
        .expect_err("ReplacingMergeTree DDL must fail closed on 22.8");
    assert!(
        ddl_err.to_string().contains("23.2") && ddl_err.to_string().contains("CollapsingMergeTree"),
        "unexpected DDL error: {ddl_err}"
    );

    let mut rep_sink_begin = ClickHouseSink::new(
        ch.client("testdb"),
        tid_rep.clone(),
        vec!["id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    );
    let begin_err = rep_sink_begin
        .begin_epoch("rep22_ep1", 1, WriteMode::Upsert)
        .expect_err("ReplacingMergeTree begin_epoch must fail closed on 22.8");
    assert!(
        matches!(begin_err, ConnectorError::PreflightRejected(_)),
        "expected PreflightRejected, got {begin_err:?}"
    );

    // 4. Live `run_doctor_checks` against ClickHouse 22.8: warn on dedup limits, fail on ReplacingMergeTree.
    admin
        .execute("CREATE TABLE IF NOT EXISTS testdb.doc_src_22 (id Int64, name String) ENGINE = MergeTree() ORDER BY id")
        .expect("create doc_src_22");
    let tmp = ScopedTempDir::new("ch22_doctor_e2e");
    let col_doc_spec = make_ch_doctor_spec(
        ch.endpoint(),
        ClickHouseEngineSpec::CollapsingMergeTree,
        "doc_src_22",
        "doc_tgt_col_22",
        tmp.path().join("ckpt_col"),
    );
    let col_doc = run_doctor_checks(&col_doc_spec);
    assert!(col_doc.healthy, "CollapsingMergeTree doctor on 22.8 must be healthy: {:?}", col_doc.checks);
    assert!(
        col_doc.checks.iter().any(|c| c.name == "sink.clickhouse.version" && c.status == DoctorStatus::Pass && c.detail.contains("22.8")),
        "expected version pass: {:?}", col_doc.checks
    );
    assert!(
        col_doc.checks.iter().any(|c| c.name == "sink.clickhouse.compat.dedup_window" && c.status == DoctorStatus::Warn),
        "expected <22.10 dedup_window warn: {:?}", col_doc.checks
    );
    assert!(
        col_doc.checks.iter().any(|c| c.name == "sink.clickhouse.compat.dedup_token" && c.status == DoctorStatus::Warn),
        "expected <22.12 dedup_token warn: {:?}", col_doc.checks
    );

    let rep_doc_spec = make_ch_doctor_spec(
        ch.endpoint(),
        ClickHouseEngineSpec::ReplacingMergeTree,
        "doc_src_22",
        "doc_tgt_rep_22",
        tmp.path().join("ckpt_rep"),
    );
    let rep_doc = run_doctor_checks(&rep_doc_spec);
    assert!(!rep_doc.healthy, "ReplacingMergeTree doctor on 22.8 must be unhealthy");
    assert!(
        rep_doc.checks.iter().any(|c| c.name == "sink.clickhouse.compat.replacing_is_deleted" && c.status == DoctorStatus::Fail),
        "expected <23.2 replacing fail: {:?}", rep_doc.checks
    );
    println!("[LIVE CLICKHOUSE 22.8 COMPAT PASS] version detect, CollapsingMergeTree DDL/write/FINAL readback, ReplacingMergeTree fail-closed & doctor PASSED!");
}
