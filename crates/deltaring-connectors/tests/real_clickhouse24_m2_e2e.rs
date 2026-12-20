//! Tier-2 LIVE Ephemeral `--tmpfs` Docker ClickHouse 24 Integration Test (`P2.6` + `C1`):
//! 1. `CollapsingMergeTree(sign)` direct Zero-HashMap DBSP Z-set `+1 / -1` (`Insert`, `UpdateBefore`
//!    `-1` + `UpdateAfter` `+1`, `Delete` `-1`) + `FINAL` readback parity.
//! 2. `VersionedCollapsingMergeTree(sign, version)` direct Z-set `+1 / -1` with monotonic version.
//! 3. `ReplacingMergeTree(_version, _is_deleted)` versioned upserts + logical deletes.
//! 4. **Real duplicate `insert_deduplication_token` suppression proof** (`SETTINGS non_replicated_deduplication_window = 1000`).
//! 5. `deltaring doctor` warning proof when an existing non-replicated table has `non_replicated_deduplication_window = 0`.
//! 6. Online `ALTER TABLE` DDL evolution + `ClickHouseSource` keyset cursor splits.
//! 7. Live `JobRunner::run` (Files Parquet -> ClickHouse) + live C1 `run_job_reconcile` (`all_matched = true`)!
//!
//! Run explicitly via:
//! `cargo test -p deltaring-connectors --all-features --test real_clickhouse24_m2_e2e -- --ignored --nocapture --test-threads=1`

#![cfg(all(feature = "olap", feature = "lakehouse", feature = "formats"))]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    align_sink_table_schema, run_job_reconcile, BatchTransformStage, ChangelogBatch, ClickHouseEngineSpec,
    ClickHouseSinkConfig, ColumnEvolution, ConnectorError, DoctorStatus, DropPolicySpec,
    FilesFormatSpec, FilesSourceConfig, JobConnectorHost, JobControlSignals, JobReadMode,
    JobRunner, JobSpec, JobWriteMode, LimitsConfig, ManagedBatchSource, ManagedTableSink,
    MultiplexedCdcStream, ObservabilityConfig, OpaqueCursor, ReconcileConfig, ReconcileMode,
    ReconcileOptions, RowKind, SinkConfig, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities,
    SourceConfig, SourceMetadata, SplitEnumerator, SplitReader, StateConfig, SyncRunnerConfig,
    TableId, TableSchemaPlan, TableSpec, TablesFilter, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    open_batch_source, open_cdc_stream, open_sink_as_batch_source, open_table_sink,
    run_doctor_checks, ClickHouseClientConfig, ClickHouseEngine, ClickHouseHttpClient,
    ClickHouseSink, ClickHouseSource, LocalFsBackend, ObjectStoreFilesSink,
    ObjectStoreFilesSinkConfig, SyncObjectBackend,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;

const CLICKHOUSE_IMAGE: &str = "clickhouse/clickhouse-server:24-alpine";

struct EphemeralClickHouse {
    container_id: String,
    host_port: u16,
}

impl EphemeralClickHouse {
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
                CLICKHOUSE_IMAGE,
            ])
            .output()
            .expect("docker run clickhouse");
        assert!(out.status.success(), "docker run ClickHouse failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_port();
        guard.wait_ready();
        guard
    }

    fn resolve_port(&self) -> u16 {
        let out = Command::new("docker").args(["port", &self.container_id, "8123/tcp"]).output().unwrap();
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
            assert!(Instant::now() < deadline, "ClickHouse 24 timed out on {addr}");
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

impl Drop for EphemeralClickHouse {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

struct SimpleConnectorHost;
impl JobConnectorHost for SimpleConnectorHost {
    fn open_batch_source(&mut self, cfg: &SourceConfig, pid: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_batch_source(cfg, pid)
    }
    fn open_cdc_stream(&mut self, cfg: &SourceConfig, pid: u32, t: &[TableSpec], c: Option<&OpaqueCursor>, p: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        open_cdc_stream(cfg, pid, t, c, p)
    }
    fn open_table_sink(&mut self, cfg: &SinkConfig, t: &TableId, pks: &[String], pid: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        open_table_sink(cfg, t, pks, pid)
    }
    fn open_sink_as_batch_source(&mut self, cfg: &SinkConfig, t: &TableId, pks: &[String], pid: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_sink_as_batch_source(cfg, t, pks, pid)
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

fn read_ch_rows(client: &mut ClickHouseHttpClient, sql: &str) -> BTreeMap<i64, (String, f64)> {
    let batches = client.query_arrow_stream(sql).expect("query_arrow_stream");
    let mut out = BTreeMap::new();
    for rb in batches {
        let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let vals = rb.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..rb.num_rows() {
            out.insert(ids.value(r), (names.value(r).to_string(), vals.value(r)));
        }
    }
    out
}

#[test]
#[ignore = "requires live Docker clickhouse/clickhouse-server:24-alpine (--tmpfs)"]
fn real_clickhouse24_collapsing_versioned_replacing_dedup_ddl_splits_and_reconcile() {
    let ch = EphemeralClickHouse::start();
    let mut admin = ch.client("testdb");
    admin.execute("CREATE DATABASE IF NOT EXISTS testdb").expect("create db");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));

    // =========================================================================
    // 1. CollapsingMergeTree(sign) direct Z-set +1/-1 + REAL duplicate token suppression!
    // =========================================================================
    let tid_col = TableId::new("testdb", "zset_collapsing");
    let mut col_sink = ClickHouseSink::new(
        ch.client("testdb"),
        tid_col.clone(),
        vec!["id".into()],
        ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() },
    );
    col_sink.apply_plan(&tid_col, &TableSchemaPlan::CreateTable {
        schema: Arc::clone(&schema), pk_columns: vec!["id".into()],
    }).expect("create CollapsingMergeTree");

    // Epoch 1: Insert 3 rows (id=1,2,3) via direct Z-set weights [+1, +1, +1]
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        Arc::new(StringViewArray::from(vec!["alice", "bob", "carol"])),
        Arc::new(Float64Array::from(vec![10.0, 20.0, 30.0])),
    ]).unwrap();
    let env1 = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 3);
    let cb1 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(env1, b1, None, Some(ScalarBuffer::from(vec![1i32, 1, 1]))).unwrap(),
    );
    col_sink.begin_epoch("ch_ep1_tok", 1, WriteMode::Upsert).unwrap();
    col_sink.write_op(SinkWriteOp::OrderedChangelog(&cb1)).unwrap();
    let tok1 = col_sink.prepare_epoch("ch_ep1_tok", 1).unwrap();
    col_sink.commit_epoch(&tok1).expect("commit ep1");

    // PROOF: Replaying the EXACT same epoch with identical `insert_deduplication_token` suppresses duplicates!
    col_sink.begin_epoch("ch_ep1_tok", 1, WriteMode::Upsert).unwrap();
    col_sink.write_op(SinkWriteOp::OrderedChangelog(&cb1)).unwrap();
    let tok1_dup = col_sink.prepare_epoch("ch_ep1_tok", 1).unwrap();
    col_sink.commit_epoch(&tok1_dup).expect("duplicate replay ep1");
    let raw_cnt_rows = admin.query_tsv("SELECT count() FROM testdb.zset_collapsing").unwrap();
    assert_eq!(
        raw_cnt_rows[0][0].trim(), "3",
        "SETTINGS non_replicated_deduplication_window = 1000 + insert_deduplication_token MUST suppress duplicate insert!"
    );

    // Epoch 2: Direct Z-set update (id=2: -1 old + +1 new) & delete (id=3: -1) with ZERO HashMap folding!
    let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![2, 2, 3])),
        Arc::new(StringViewArray::from(vec!["bob", "bob_v2", "carol"])),
        Arc::new(Float64Array::from(vec![20.0, 250.0, 30.0])),
    ]).unwrap();
    let env2 = FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 3);
    let cb2 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(env2, b2, None, Some(ScalarBuffer::from(vec![-1i32, 1, -1]))).unwrap(),
    );
    col_sink.begin_epoch("ch_ep2_tok", 2, WriteMode::Upsert).unwrap();
    col_sink.write_op(SinkWriteOp::OrderedChangelog(&cb2)).unwrap();
    let tok2 = col_sink.prepare_epoch("ch_ep2_tok", 2).unwrap();
    col_sink.commit_epoch(&tok2).expect("commit ep2");

    let net_col = read_ch_rows(&mut admin, "SELECT id, name, amount FROM testdb.zset_collapsing FINAL ORDER BY id");
    assert_eq!(net_col.len(), 2);
    assert_eq!(net_col[&1], ("alice".into(), 10.0));
    assert_eq!(net_col[&2], ("bob_v2".into(), 250.0));

    // =========================================================================
    // 2. VersionedCollapsingMergeTree(sign, version): real Update + Delete collapse + fail-fast guard
    // =========================================================================
    let tid_vcol = TableId::new("testdb", "zset_versioned_collapsing");
    let vcol_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("version", DataType::UInt64, false),
    ]));
    let mut vcol_sink = ClickHouseSink::new(
        ch.client("testdb"),
        tid_vcol.clone(),
        vec!["id".into()],
        ClickHouseEngine::VersionedCollapsingMergeTree {
            sign_column: "sign".into(),
            version_column: "version".into(),
        },
    );
    vcol_sink.apply_plan(&tid_vcol, &TableSchemaPlan::CreateTable {
        schema: Arc::clone(&vcol_schema), pk_columns: vec!["id".into()],
    }).expect("create VersionedCollapsingMergeTree");

    // Guard check: attempting -1 retraction WITHOUT input `version` column MUST fail cleanly!
    vcol_sink.begin_epoch("vcol_bad_neg", 0, WriteMode::Upsert).unwrap();
    assert!(
        vcol_sink.write_op(SinkWriteOp::OrderedChangelog(&cb2)).is_err(),
        "VersionedCollapsingMergeTree must reject -1 retraction when input version column is absent"
    );
    vcol_sink.abort_by_label("vcol_bad_neg", None).unwrap();

    // Epoch 1: Insert (id=1, v=1) and (id=2, v=1) with +1
    let vb1 = RecordBatch::try_new(Arc::clone(&vcol_schema), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["alice", "bob"])),
        Arc::new(Float64Array::from(vec![10.0, 20.0])),
        Arc::new(UInt64Array::from(vec![1u64, 1])),
    ]).unwrap();
    let vcb1 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2), vb1, None, Some(ScalarBuffer::from(vec![1i32, 1]))).unwrap(),
    );
    vcol_sink.begin_epoch("vcol_ep1", 1, WriteMode::Upsert).unwrap();
    vcol_sink.write_op(SinkWriteOp::OrderedChangelog(&vcb1)).unwrap();
    let vtok1 = vcol_sink.prepare_epoch("vcol_ep1", 1).unwrap();
    vcol_sink.commit_epoch(&vtok1).unwrap();

    // Epoch 2: Update id=1 (UpdateBefore v=1 -1 + UpdateAfter v=2 +1) AND Delete id=2 (v=1 -1)
    let vb2 = RecordBatch::try_new(Arc::clone(&vcol_schema), vec![
        Arc::new(Int64Array::from(vec![1, 1, 2])),
        Arc::new(StringViewArray::from(vec!["alice", "alice_v2", "bob"])),
        Arc::new(Float64Array::from(vec![10.0, 99.5, 20.0])),
        Arc::new(UInt64Array::from(vec![1u64, 2, 1])),
    ]).unwrap();
    let vcb2 = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 3), vb2, None, Some(ScalarBuffer::from(vec![-1i32, 1, -1]))).unwrap(),
    );
    vcol_sink.begin_epoch("vcol_ep2", 2, WriteMode::Upsert).unwrap();
    vcol_sink.write_op(SinkWriteOp::OrderedChangelog(&vcb2)).unwrap();
    let vtok2 = vcol_sink.prepare_epoch("vcol_ep2", 2).unwrap();
    vcol_sink.commit_epoch(&vtok2).unwrap();

    let net_vcol = read_ch_rows(&mut admin, "SELECT id, name, amount FROM testdb.zset_versioned_collapsing FINAL ORDER BY id");
    assert_eq!(net_vcol.len(), 1, "VersionedCollapsingMergeTree FINAL must collapse id=1 v=1 and delete id=2 v=1");
    assert_eq!(net_vcol[&1], ("alice_v2".into(), 99.5));
    let phantom_neg = admin.query_tsv("SELECT count() FROM testdb.zset_versioned_collapsing FINAL WHERE sign = -1").unwrap();
    assert_eq!(phantom_neg[0][0], "0", "must have ZERO phantom -1 rows after FINAL collapse");
    let surviving_ver = admin.query_tsv("SELECT version FROM testdb.zset_versioned_collapsing FINAL WHERE id = 1").unwrap();
    assert_eq!(surviving_ver[0][0], "2");

    // =========================================================================
    // 3. ReplacingMergeTree(_version, _is_deleted) + Online ALTER TABLE DDL
    // =========================================================================
    let tid_rep = TableId::new("testdb", "zset_replacing");
    let mut rep_sink = ClickHouseSink::new(
        ch.client("testdb"),
        tid_rep.clone(),
        vec!["id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    );
    rep_sink.apply_plan(&tid_rep, &TableSchemaPlan::CreateTable {
        schema: Arc::clone(&schema), pk_columns: vec!["id".into()],
    }).expect("create ReplacingMergeTree");

    rep_sink.begin_epoch("rep_ep1", 1, WriteMode::Upsert).unwrap();
    rep_sink.write_op(SinkWriteOp::OrderedChangelog(&cb1)).unwrap();
    let rtok1 = rep_sink.prepare_epoch("rep_ep1", 1).unwrap();
    rep_sink.commit_epoch(&rtok1).unwrap();

    // Update id=2 and delete id=3 via RowKinds
    let b2_rk = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![2, 2, 3])),
        Arc::new(StringViewArray::from(vec!["bob", "bob_rep", "carol"])),
        Arc::new(Float64Array::from(vec![20.0, 500.0, 30.0])),
    ]).unwrap();
    let cb2_rk = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 3), b2_rk, None, None).unwrap(),
    ).with_row_kinds(ScalarBuffer::from(vec![
        RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8, RowKind::Delete as u8,
    ]));
    rep_sink.begin_epoch("rep_ep2", 2, WriteMode::Upsert).unwrap();
    rep_sink.write_op(SinkWriteOp::OrderedChangelog(&cb2_rk)).unwrap();
    let rtok2 = rep_sink.prepare_epoch("rep_ep2", 2).unwrap();
    rep_sink.commit_epoch(&rtok2).unwrap();

    let net_rep = read_ch_rows(&mut admin, "SELECT id, name, amount FROM testdb.zset_replacing FINAL WHERE _is_deleted = 0 ORDER BY id");
    assert_eq!(net_rep.len(), 2);
    assert_eq!(net_rep[&2], ("bob_rep".into(), 500.0));

    // Online ALTER TABLE ADD COLUMN
    rep_sink.apply_plan(&tid_rep, &TableSchemaPlan::Evolve(vec![
        ColumnEvolution::AddColumn { field: Field::new("note", DataType::Utf8View, true) },
    ])).expect("online ALTER TABLE ADD COLUMN");
    let evolved_spec = rep_sink.inspect_table(&tid_rep).unwrap().expect("evolved spec");
    assert!(evolved_spec.schema.field_with_name("note").is_ok());

    // =========================================================================
    // 4. `deltaring doctor` warns if existing non-replicated MergeTree has window == 0!
    // =========================================================================
    admin.execute(
        "CREATE TABLE testdb.zero_win (id Int64, v String, created_at DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY id SETTINGS non_replicated_deduplication_window = 0",
    ).expect("create zero_win table");
    let tmp = ScopedTempDir::new("ch_m2_e2e");
    let files_dir = tmp.path().join("src_files");
    let files_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&files_dir).unwrap());
    let mut fsink = ObjectStoreFilesSink::new(Arc::clone(&files_be), ObjectStoreFilesSinkConfig {
        table_id: TableId::new("testdb", "zero_win"), prefix: String::new(), format: FilesFormatSpec::Parquet,
        partition_by: vec![], max_rows_per_file: 100, max_bytes_per_file: 16 * 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 1,
    });
    let doc_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Utf8View, false),
        Field::new("created_at", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), false),
    ]));
    let doc_rb = RecordBatch::try_new(Arc::clone(&doc_schema), vec![
        Arc::new(Int64Array::from((1..=10).collect::<Vec<i64>>())),
        Arc::new(StringViewArray::from((1..=10).map(|i| format!("row_{i}")).collect::<Vec<_>>())),
        Arc::new(
            TimestampMicrosecondArray::from((1..=10).map(|i| 1_735_734_896_000_000i64 + i * 1_000).collect::<Vec<_>>())
                .with_timezone("UTC"),
        ),
    ]).unwrap();
    fsink.begin_epoch("d1", 1, WriteMode::Append).unwrap();
    fsink.write_op(SinkWriteOp::Append(&doc_rb)).unwrap();
    let dtok = fsink.prepare_epoch("d1", 1).unwrap();
    fsink.commit_epoch(&dtok).unwrap();

    let doc_spec = JobSpec {
        version: 1, name: "ch_doctor_check".into(), pipeline_id: Some(11),
        read_mode: JobReadMode::FullSnapshot, write_mode: JobWriteMode("append".into()),
        source: SourceConfig::Files(FilesSourceConfig {
            path: Some(files_dir.clone()), s3: None, prefix: String::new(), glob: Some("*.parquet".into()),
            format: FilesFormatSpec::Parquet, namespace: "testdb".into(), table: "zero_win".into(),
            schema: vec![], pk_columns: vec!["id".into()], delimiter: None, has_header: true,
            null_literal: None, infer_hive_partitions: false, batch_size: 16,
        }),
        tables: TablesFilter::default(), transform: None,
        sink: SinkConfig::Clickhouse(ClickHouseSinkConfig {
            endpoints: vec![ch.endpoint()], database: "testdb".into(), table_name: Some("zero_win".into()),
            user: "default".into(), password: None, engine: ClickHouseEngineSpec::MergeTree,
            sign_column: "sign".into(), version_column: "_version".into(), is_deleted_column: "_is_deleted".into(),
            order_by: vec!["id".into()], non_replicated_deduplication_window: 1000,
            drop_column_policy: DropPolicySpec::KeepNullable, require_exact_once: false,
            connect_timeout_ms: 5000, io_timeout_ms: 10000, tls: None,
        }),
        state: StateConfig {
            checkpoint_dir: tmp.path().join("doc_ckpt"), dlq_dir: None,
            max_dlq_bytes: 1024 * 1024, checkpoint_interval_ms: 500, poll_interval_ms: 50,
            retention: Default::default(), checkpoint_mirror: None,
        },
        limits: LimitsConfig::default(), observability: ObservabilityConfig::default(),
        reconcile: ReconcileConfig::default(), compact: None,
    };
    let doctor_rep = run_doctor_checks(&doc_spec);
    assert!(
        doctor_rep.checks.iter().any(|c| c.status == DoctorStatus::Warn && c.detail.contains("non_replicated_deduplication_window = 0")),
        "doctor MUST warn when existing non-replicated MergeTree has window=0, got {:?}", doctor_rep.checks
    );

    // =========================================================================
    // 5. Live `JobRunner::run` (Parquet Files -> ClickHouse ReplacingMergeTree) +
    //    `ClickHouseSource` keyset cursor splits + Live C1 `reconcile`!
    // =========================================================================
    let mut run_spec = doc_spec.clone();
    run_spec.name = "files_to_ch_e2e".into();
    run_spec.write_mode = JobWriteMode("upsert".into());
    run_spec.state.checkpoint_dir = tmp.path().join("run_ckpt");
    if let SinkConfig::Clickhouse(ref mut c) = run_spec.sink {
        c.table_name = Some("live_reconcile_tbl".into());
        c.engine = ClickHouseEngineSpec::ReplacingMergeTree;
    }

    let mut host = SimpleConnectorHost;
    let signals = JobControlSignals::new(None);
    let exit = JobRunner::run(&run_spec, None, &mut host, &signals).expect("live JobRunner Files -> ClickHouse");
    assert_eq!(exit.exit_code, 0);
    assert_eq!(exit.sink_committed_rows, 10);
    assert!(exit.ledger_balanced);

    // Verify snapshot -> CDC / restart re-alignment on TIMESTAMPTZ (DateTime64(6, 'UTC')) is a clean NoOp!
    let mut realign_sink = ClickHouseSink::new(
        ch.client("testdb"),
        TableId::new("testdb", "live_reconcile_tbl"),
        vec!["id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    );
    let src_tz_spec = TableSpec::new(
        TableId::new("testdb", "live_reconcile_tbl"),
        Arc::clone(&doc_schema),
        vec!["id".into()],
    );
    let (realigned, changed) = align_sink_table_schema(
        SourceCapabilities::default(),
        &src_tz_spec,
        &mut realign_sink,
        &SyncRunnerConfig::default(),
    ).expect("TIMESTAMPTZ re-alignment on ClickHouse MUST succeed without SchemaConflict");
    assert!(!changed, "re-aligning DateTime64(6, 'UTC') table must be NoOp");
    assert_eq!(
        realigned.schema.field_with_name("created_at").unwrap().data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
    );

    // Verify ClickHouseSource multi-split keyset cursor pagination (target_rows=3 across 10 rows -> 4 splits)
    let mut ch_src = ClickHouseSource::new(ch.client("testdb"), 11)
        .with_use_final(true)
        .with_hidden_internal_cols(vec!["_version".into(), "_is_deleted".into()], Some("_is_deleted".into()));
    let r_tid = TableId::new("testdb", "live_reconcile_tbl");
    let r_spec = ch_src.table_spec(&r_tid).unwrap();
    let mut split_cnt = 0usize;
    let mut got_ids = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = ch_src.next_split(&r_spec, cur.as_ref(), 3).unwrap() {
        split_cnt += 1;
        cur = Some(nc);
        for b in ch_src.read_split(&r_spec, &sp).unwrap() {
            let rb = b.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { got_ids.push(ids.value(r)); }
        }
    }
    assert_eq!(split_cnt, 4, "expected 4 cursor splits (3+3+3+1) across 10 rows");
    assert_eq!(got_ids, (1..=10).collect::<Vec<i64>>());

    // Live C1 Reconcile: Files Parquet source vs ClickHouse ReplacingMergeTree sink!
    let rec = run_job_reconcile(&run_spec, &mut host, &ReconcileOptions {
        mode: ReconcileMode::Live,
        table_filter: None,
        vnode_buckets: Some(64),
        checksum_columns: vec!["v".into()],
        repair: false,
    }).expect("live C1 reconcile against ClickHouse");
    assert!(rec.all_matched, "C1 reconcile Files <-> ClickHouse MUST match 100%: {rec:?}");
    assert!(rec.ledger_balanced);
    println!("[LIVE CLICKHOUSE 24 PASS] Collapsing/VersionedCollapsing/ReplacingMergeTree, real dedup_token suppression, doctor warning, online DDL, cursor splits, live run & C1 reconcile PASSED!");
}
