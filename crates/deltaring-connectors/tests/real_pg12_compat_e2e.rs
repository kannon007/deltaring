//! Real PostgreSQL 12 (`postgres:12-alpine`) Compatibility End-to-End Integration Test.
//!
//! All tests are marked `#[ignore]` so normal `cargo test` stays offline and zero-cost.
//! Runs strictly on in-memory `--tmpfs`, binds `127.0.0.1::<ephemeral_port>`, carries label
//! `deltaring.ephemeral=true`, and forces teardown (`docker rm -f -v`) in RAII `Drop`.
//!
//! Run via:
//! `cargo test -p deltaring-connectors --all-features --test real_pg12_compat_e2e -- --ignored --nocapture --test-threads=1`

#![cfg(feature = "postgres")]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, BooleanArray, Decimal128Array, Int64Array, StringViewArray};
use deltaring_connector::{
    align_sink_table_schema, parse_job_yaml_expanded, CdcEvent, DoctorStatus, DropColumnPolicy,
    MultiplexedCdcStream, PgFlavorSpec, RowKind, SinkWriteOp, SourceCapabilities, SourceMetadata,
    SplitEnumerator, SplitReader, SyncRunnerConfig, TableId, TableSpec, TransactionalTableSink,
    WriteMode,
};
use deltaring_connectors::postgres::doctor_cloud::check_pg_source_cloud;
use deltaring_connectors::{
    run_doctor_checks, PgCatalogSplitAdapter, PgCommitMode, PgMultiplexedCdcStream, PgQueryClient,
    PgReplicationClient, PgReplicationClientConfig, PgTransactionalSink,
};
use deltaring_state::ScopedTempDir;

const PG12_IMAGE: &str = "postgres:12-alpine";

/// Ephemeral in-memory PostgreSQL 12 Docker container with guaranteed `Drop` teardown.
struct EphemeralPg12 {
    container_id: String,
    host_port: u16,
}

impl EphemeralPg12 {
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
                PG12_IMAGE,
                "-c",
                "wal_level=logical",
                "-c",
                "max_replication_slots=8",
                "-c",
                "max_wal_senders=8",
            ])
            .output()
            .expect("failed to execute `docker run`; ensure Docker daemon is running");
        assert!(
            out.status.success(),
            "docker run {PG12_IMAGE} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty(), "empty container id from docker run");

        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_host_port();
        guard.wait_ready(Duration::from_secs(40));
        guard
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
        let cfg = self.cfg();
        while Instant::now() < deadline {
            if let Ok(mut q) = PgQueryClient::connect(&cfg) {
                if q.query_rows("SELECT 1").is_ok() {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("ephemeral {PG12_IMAGE} container {} did not become ready on port {}", self.container_id, self.host_port);
    }

    fn cfg(&self) -> PgReplicationClientConfig {
        PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "postgres")
    }
}

impl Drop for EphemeralPg12 {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.container_id])
            .output();
    }
}

fn query_rows_text(q: &mut PgQueryClient, sql: &str) -> Vec<Vec<String>> {
    let res = q.query_rows(sql).expect("query_rows");
    res.rows
        .into_iter()
        .map(|row| {
            row.into_iter()
                .map(|c| c.map_or_else(|| "<NULL>".to_string(), |b| String::from_utf8(b).unwrap()))
                .collect()
        })
        .collect()
}

fn snapshot_upsert_round(
    adapter: &mut PgCatalogSplitAdapter<PgQueryClient>,
    sink: &mut PgTransactionalSink<PgQueryClient>,
    src_id: &TableId,
    dst_id: &TableId,
    label: &str,
    epoch_id: u64,
) -> (bool, u64) {
    adapter.invalidate_cache();
    let src_spec = adapter.table_spec(src_id).expect("table_spec");
    let dst_spec = TableSpec::new(dst_id.clone(), src_spec.schema.clone(), src_spec.pk_columns.clone());
    let sync_cfg = SyncRunnerConfig {
        write_mode: WriteMode::Upsert,
        drop_policy: DropColumnPolicy::KeepNullable,
        ..Default::default()
    };
    let (_, schema_changed) =
        align_sink_table_schema(SourceCapabilities::default(), &dst_spec, sink, &sync_cfg)
            .expect("align_sink_table_schema");

    let mut splits = Vec::new();
    let mut cur = None;
    while let Some((split, next_cur)) = adapter.next_split(&src_spec, cur.as_ref(), 4096).expect("next_split") {
        splits.push(split);
        cur = Some(next_cur);
    }
    assert!(!splits.is_empty(), "expected >= 1 split for {src_id}");

    sink.begin_epoch(label, epoch_id, WriteMode::Upsert).expect("begin_epoch");
    for split in &splits {
        for batch_res in adapter.read_split(&src_spec, split).expect("read_split") {
            let db = batch_res.expect("read_split batch");
            if db.num_rows() > 0 {
                sink.write_op(SinkWriteOp::Upsert { batch: &db.payload, changed_cols_mask: None })
                    .expect("sink write_op");
            }
        }
    }
    let tok = sink.prepare_epoch(label, epoch_id).expect("prepare_epoch");
    let rec = sink.commit_epoch(&tok).expect("commit_epoch");
    (schema_changed, rec.physical_rows_written)
}

#[test]
#[ignore = "requires local Docker daemon with postgres:12-alpine"]
fn real_pg12_capabilities_cdc_snapshot_sink_ddl_and_doctor_e2e() {
    let pg = EphemeralPg12::start();
    let cfg = pg.cfg();

    // -------------------------------------------------------------------------
    // 1. Live handshake detects PG 12 capabilities on BOTH query & replication clients
    // -------------------------------------------------------------------------
    let mut admin = PgQueryClient::connect(&cfg).expect("PG12 PgQueryClient connect");
    let mut repl = PgReplicationClient::connect(&cfg).expect("PG12 PgReplicationClient connect");
    for caps in [admin.capabilities(), repl.capabilities()] {
        assert!((120_000..130_000).contains(&caps.server_version_num), "expected PG 12, got {caps:?}");
        assert_eq!(caps.flavor, PgFlavorSpec::Postgres);
        assert!(caps.supports_pg12_catalog() && caps.supports_pgoutput_cdc());
        assert!(!caps.supports_pgoutput_v2, "PG 12 must disable pgoutput v2");
        assert!(!caps.supports_pgoutput_binary, "PG 12 must disable pgoutput binary");
        assert!(!caps.supports_pgoutput_messages, "PG 12 must disable pgoutput messages");
        assert!(!caps.supports_pubviaroot, "PG 12 must disable pubviaroot");
    }
    let sys = repl.identify_system().expect("IDENTIFY_SYSTEM on PG12");
    assert!(!sys.system_id.is_empty() && sys.xlogpos > 0);
    repl.close().expect("close repl");

    // -------------------------------------------------------------------------
    // 2. Live PgMultiplexedCdcStream on PG 12 (proving `messages 'true'` fix!)
    //    Streams INSERT, UPDATE, DELETE, TRUNCATE + idle heartbeat cleanly.
    // -------------------------------------------------------------------------
    admin
        .execute(
            "CREATE TABLE public.pg12_events (
                id BIGINT PRIMARY KEY,
                label TEXT NOT NULL,
                amount NUMERIC(12, 2),
                active BOOLEAN NOT NULL
             );
             CREATE PUBLICATION pub_pg12 FOR TABLE public.pg12_events;",
        )
        .expect("create pg12_events + publication");

    let mut cdc_cat = PgCatalogSplitAdapter::new(PgQueryClient::connect(&cfg).unwrap(), 12, false);
    let ev_spec = cdc_cat.table_spec(&TableId::new("public", "pg12_events")).expect("ev_spec");
    let mut stream = PgMultiplexedCdcStream::connect(
        &cfg, "slot_pg12", "pub_pg12", true, 12, std::slice::from_ref(&ev_spec), None, Duration::from_millis(100),
    )
    .expect("PgMultiplexedCdcStream connect on PG12")
    .with_edge_options(true, Duration::from_millis(150), true);
    let _fence = stream.fence_cursor().expect("fence_cursor on PG12");

    // Start replication (proves bare PG 10+ START_REPLICATION without `messages 'true'`) + idle heartbeat!
    let init_ev = stream.next_event().expect("initial PG12 start_replication");
    assert!(
        matches!(init_ev, None | Some(CdcEvent::Commit { xid: 0, .. })),
        "unexpected initial event before DML: {init_ev:?}"
    );
    thread::sleep(Duration::from_millis(200));
    let hb_ev = stream.next_event().expect("idle heartbeat on PG12 must never error");
    assert!(
        matches!(hb_ev, None | Some(CdcEvent::Commit { xid: 0, .. })),
        "unexpected idle heartbeat event: {hb_ev:?}"
    );

    for sql in [
        "INSERT INTO public.pg12_events VALUES (1, 'alpha', 10.50, true), (2, 'beta', 20.25, false)",
        "UPDATE public.pg12_events SET label = 'alpha_v2', amount = 99.95 WHERE id = 1",
        "DELETE FROM public.pg12_events WHERE id = 2",
        "TRUNCATE public.pg12_events",
        "INSERT INTO public.pg12_events VALUES (3, 'post_trunc', 30.00, true)",
    ] {
        admin.execute(sql).expect("PG12 CDC DML + TRUNCATE");
    }

    let mut inserts: BTreeMap<i64, (String, i128, bool)> = BTreeMap::new();
    let mut updates: BTreeMap<i64, (String, i128, bool)> = BTreeMap::new();
    let mut deletes: Vec<i64> = Vec::new();
    let mut saw_truncate = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline
        && !(inserts.contains_key(&3) && updates.contains_key(&1) && saw_truncate && !deletes.is_empty())
    {
        let Some(ev) = stream.next_event().expect("PG12 next_event") else { continue };
        match ev {
            CdcEvent::Truncate { tables, .. } => {
                assert!(tables.contains(&ev_spec.id));
                saw_truncate = true;
            }
            CdcEvent::Data { batch, .. } => {
                let rb = &batch.batch.payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let labels = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let amounts = rb.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
                let flags = rb.column(3).as_any().downcast_ref::<BooleanArray>().unwrap();
                for r in 0..rb.num_rows() {
                    let kind = batch.row_kinds.as_ref().map_or(RowKind::Insert as u8, |ks| ks[r]);
                    let id = ids.value(r);
                    if kind == RowKind::Delete as u8 {
                        deletes.push(id);
                    } else if kind == RowKind::UpdateAfter as u8 {
                        updates.insert(id, (labels.value(r).to_string(), amounts.value(r), flags.value(r)));
                    } else if kind == RowKind::Insert as u8 {
                        inserts.insert(id, (labels.value(r).to_string(), amounts.value(r), flags.value(r)));
                    }
                }
            }
            CdcEvent::Commit { cursor, .. } => stream.ack_cursor(&cursor).expect("ack_cursor"),
            _ => {}
        }
    }
    assert_eq!(inserts.get(&1), Some(&("alpha".to_string(), 1050, true)));
    assert_eq!(inserts.get(&2), Some(&("beta".to_string(), 2025, false)));
    assert_eq!(inserts.get(&3), Some(&("post_trunc".to_string(), 3000, true)));
    assert_eq!(updates.get(&1), Some(&("alpha_v2".to_string(), 9995, true)));
    assert_eq!(deletes, vec![2]);
    assert!(saw_truncate, "expected TRUNCATE event from PG12");
    drop(stream);

    // -------------------------------------------------------------------------
    // 3. Live PgCatalogSplitAdapter snapshot + PgTransactionalSink
    //    (COPY BINARY >= 64 rows + SingleTxnLedger + DDL evolution) bit-exact roundtrip
    // -------------------------------------------------------------------------
    admin
        .execute(
            "CREATE SCHEMA dst;
             CREATE TABLE public.pg12_src (
                id BIGINT PRIMARY KEY,
                qty INTEGER NOT NULL,
                amount NUMERIC(12, 2),
                label TEXT NOT NULL,
                flag BOOLEAN NOT NULL
             );
             INSERT INTO public.pg12_src
             SELECT g, (g * 10)::int, (g * 1.25)::numeric(12,2), 'row_' || g, (g % 2 = 0)
             FROM generate_series(1, 80) g;",
        )
        .expect("seed pg12_src");

    let src_id = TableId::new("public", "pg12_src");
    let dst_id = TableId::new("dst", "pg12_dst");
    let mut adapter = PgCatalogSplitAdapter::new(PgQueryClient::connect(&cfg).unwrap(), 12, false);
    let mut sink = PgTransactionalSink::new(PgQueryClient::connect(&cfg).unwrap(), dst_id.clone(), vec!["id".into()])
        .with_commit_mode(PgCommitMode::SingleTxnLedger)
        .with_pipeline_id(12);

    // Round 1: auto-create dst.pg12_dst + COPY BINARY upsert 80 rows + verify SingleTxnLedger idempotency
    let (created, written_r1) = snapshot_upsert_round(&mut adapter, &mut sink, &src_id, &dst_id, "pg12_r1", 1);
    assert!(created && written_r1 == 80, "expected create + 80 rows, got created={created} written={written_r1}");
    let (_, dup_written) = snapshot_upsert_round(&mut adapter, &mut sink, &src_id, &dst_id, "pg12_r1", 1);
    assert_eq!(dup_written, 0, "SingleTxnLedger replay of committed label must skip duplicate");

    // Online DDL evolution on PG 12 source (widen INT -> BIGINT + ADD COLUMN region TEXT) + mutations
    admin
        .execute(
            "ALTER TABLE public.pg12_src ALTER COLUMN qty TYPE BIGINT;
             ALTER TABLE public.pg12_src ADD COLUMN region TEXT;
             UPDATE public.pg12_src SET qty = 9999999999, region = 'US' WHERE id = 1;
             INSERT INTO public.pg12_src
             SELECT g, 3000000000 + g, (g * 2.50)::numeric(12,2), 'evolved_' || g, true, 'APAC'
             FROM generate_series(81, 90) g;",
        )
        .expect("evolve pg12_src");

    let (evolved, written_r2) = snapshot_upsert_round(&mut adapter, &mut sink, &src_id, &dst_id, "pg12_r2", 2);
    assert!(evolved && written_r2 == 90, "expected DDL evolve + 90 rows, got evolved={evolved} written={written_r2}");

    let src_rows = query_rows_text(
        &mut admin,
        "SELECT id::text, qty::text, amount::text, label, flag::text, COALESCE(region, '<NULL>') FROM public.pg12_src ORDER BY id",
    );
    let dst_rows = query_rows_text(
        &mut admin,
        "SELECT id::text, qty::text, amount::text, label, flag::text, COALESCE(region, '<NULL>') FROM dst.pg12_dst ORDER BY id",
    );
    assert_eq!(src_rows.len(), 90);
    assert_eq!(src_rows, dst_rows, "PG12 snapshot + COPY BINARY + DDL evolution must match bit-exact");

    // -------------------------------------------------------------------------
    // 4. Live run_doctor_checks & check_pg_source_cloud pass cleanly on PG 12
    // -------------------------------------------------------------------------
    let ckpt = ScopedTempDir::new("real_pg12_doctor");
    let yaml = format!(
        "version: 1\nname: pg12_compat_doctor\nread_mode: snapshot_then_cdc\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: {}\n  user: postgres\n  database: postgres\n\
           slot_name: slot_pg12_doc\n  publication: pub_pg12\n  create_slot: true\n\
         tables:\n  namespaces: [\"public\"]\n  include: [\"public.pg12_events\"]\n\
         sink:\n  kind: postgres\n  host: 127.0.0.1\n  port: {}\n  user: postgres\n  database: postgres\n\
           target_namespace: dst\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        pg.host_port,
        pg.host_port,
        ckpt.path().display().to_string().replace('\\', "/"),
    );
    let job = parse_job_yaml_expanded(&yaml).expect("parse PG12 doctor YAML");
    let report = run_doctor_checks(&job);
    assert!(report.healthy, "live PG12 run_doctor_checks failed: {report:#?}");
    let cdc_chk = report.checks.iter().find(|c| c.name == "source.pg.pgoutput_cdc").expect("pgoutput_cdc check");
    assert_eq!(cdc_chk.status, DoctorStatus::Pass);
    assert!(cdc_chk.detail.contains("pgoutput v1") && cdc_chk.detail.contains("PG 14+"));

    let mut cloud_checks = Vec::new();
    check_pg_source_cloud(&job, &mut admin, "127.0.0.1", pg.host_port, "postgres", PgFlavorSpec::Auto, &mut cloud_checks);
    assert!(!cloud_checks.iter().any(|c| c.status == DoctorStatus::Fail), "check_pg_source_cloud failed: {cloud_checks:#?}");
    assert!(cloud_checks.iter().any(|c| c.name == "source.pg.pgoutput_cdc" && c.status == DoctorStatus::Pass));
    println!("REAL_PG12_COMPAT_E2E=PASS");
}
