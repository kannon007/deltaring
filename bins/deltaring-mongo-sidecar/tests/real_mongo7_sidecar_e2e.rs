//! Tier-2 LIVE Ephemeral `--tmpfs` Docker MongoDB 7 Integration Test (`P3.2` + `C1`):
//! Spawns the real compiled standalone `deltaring-mongo-sidecar` binary (`mongodb = "=3.6.0"` +
//! `bson 3.1`) over `IpcSidecarBridge` against a live `mongo:7` replica set
//! (`--rm --tmpfs --replSet rs0 --keyFile`, RAII `Drop` cleanup):
//! 1. `SCRAM-SHA-256` auth success + bad-password rejection (zero secret leakage) + `--doctor` JSON.
//! 2. Bijective `_id` lazy splits (`ObjectId`, `String`, `$ext:` literal, `Int32`/`Int64`, composite `_id`)
//!    + IEEE 754-2008 `Decimal128` live round-trip.
//! 3. `_overflow_json` dynamic-key cap (`max_expanded_columns = 128` on 135-key docs).
//! 4. Real Change Streams (`insert`, `update`, `replace`, `delete`) with `postBatchResumeToken` fence
//!    and mid-stream OS `Child::kill()` sidecar crash -> automatic respawn + `resumeAfter` continuity.
//! 5. `updateLookup` preflight enforcement + live `run_doctor_checks` (replica set + sidecar binary).
//! 6. Idempotent `bulkWrite` sink (`ReplaceOne`, partial `$set`, `DeleteOne`) + `_deltaring_sink_commits`
//!    duplicate epoch suppression + exact native BSON `_id` type preservation.
//! 7. Live `JobRunner::run` (Mongo -> Mongo via real sidecars) + live C1 `run_job_reconcile --repair`.
//!
//! Run explicitly via:
//! `cargo test -j 2 -p deltaring-mongo-sidecar --test real_mongo7_sidecar_e2e -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use bson::{doc, Document};
use deltaring_connector::{
    build_command_spawner, run_job_reconcile, BatchTransformStage, CdcEvent, ConnectorError,
    DoctorStatus, DropPolicySpec, JobConnectorHost, JobControlSignals, JobReadMode, JobRunner,
    JobSpec, JobWriteMode, LimitsConfig, ManagedBatchSource, ManagedTableSink, MongoSchemaModeSpec,
    MongoSinkConfig, MongoSourceConfig, MultiplexedCdcStream, ObservabilityConfig, OpaqueCursor,
    ReadMode, ReconcileConfig, ReconcileMode, ReconcileOptions, RedactedString, RowKind,
    SidecarError, SidecarFrame, SidecarLimits, SidecarTransport, SinkConfig, SinkWriteOp,
    SourceConfig, SourceMetadata, SplitEnumerator, SplitReader, StateConfig, TableId, TableSpec,
    TablesFilter, TransactionalTableSink, WriteMode, OVERFLOW_JSON_COLUMN,
};
use deltaring_connectors::{
    build_mongo_sidecar_envs, open_batch_source, open_cdc_stream, open_sink_as_batch_source,
    open_table_sink, resolve_mongo_sidecar_bin, run_doctor_checks,
    validate_mongo_cdc_preflight_for_target, MongoSchemaMode, MongoSidecarConnector,
};
use deltaring_mongo_sidecar::config::{build_client_options, SidecarMongoConfig, SidecarTlsEnv};
use deltaring_mongo_sidecar::doctor_mode::MongoDoctorReport;
use deltaring_mongo_sidecar::driver_backend::OfficialMongoBackend;
use deltaring_mongo_sidecar::extjson::{doc_to_canonical_extjson_value, extjson_map_to_doc};
use deltaring_state::ScopedTempDir;
use mongodb::options::FindOptions;
use mongodb::Client;
use serde_json::{json, Map, Value};
use tokio::runtime::Runtime;

const MONGO_IMAGE: &str = "mongo:7";
const MONGO_USER: &str = "dr_admin";

fn ephemeral_secret() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("DrM3Ephem_{}_{}", std::process::id(), nanos)
}

fn extjson_int(v: &Value) -> Option<i64> {
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    let obj = v.as_object()?;
    obj.get("$numberLong")
        .or_else(|| obj.get("$numberInt"))
        .and_then(Value::as_str)
        .and_then(|s| s.parse::<i64>().ok())
}

struct EphemeralMongo7 {
    container_id: String,
    host_port: u16,
    password: String,
    rt: Runtime,
}

impl EphemeralMongo7 {
    fn start() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio test runtime");
        let password = ephemeral_secret();
        let key_cmd = "echo 'ZGVsdGFyaW5nLW0zLWVwaGVtZXJhbC1rZXlmaWxlLXNlZWQtMDAx' > /tmp/mongo-auth/keyfile && \
            chmod 400 /tmp/mongo-auth/keyfile && chown 999:999 /tmp/mongo-auth/keyfile && \
            exec docker-entrypoint.sh mongod --replSet rs0 --keyFile /tmp/mongo-auth/keyfile --bind_ip_all --port 27017";
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "--tmpfs",
                "/data/db:rw,size=512m",
                "--tmpfs",
                "/tmp/mongo-auth:rw,size=2m,mode=0755",
                "-e",
                &format!("MONGO_INITDB_ROOT_USERNAME={MONGO_USER}"),
                "-e",
                &format!("MONGO_INITDB_ROOT_PASSWORD={password}"),
                "-p",
                "127.0.0.1::27017",
                MONGO_IMAGE,
                "sh",
                "-c",
                key_cmd,
            ])
            .output()
            .expect("docker run mongo:7");
        assert!(
            out.status.success(),
            "docker run mongo:7 failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut guard = Self {
            container_id,
            host_port: 0,
            password,
            rt,
        };
        guard.host_port = guard.resolve_port();
        guard.wait_auth_ready();
        guard.init_replica_set();
        guard
    }

    fn resolve_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "27017/tcp"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "docker port failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let txt = String::from_utf8_lossy(&out.stdout);
        txt.lines()
            .next()
            .unwrap()
            .trim()
            .rsplit(':')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    fn sidecar_cfg(&self, password: &str) -> SidecarMongoConfig {
        SidecarMongoConfig {
            host: "127.0.0.1".into(),
            port: self.host_port,
            database: "app_db".into(),
            username: Some(MONGO_USER.into()),
            password: Some(password.to_string()),
            auth_source: "admin".into(),
            connect_timeout: Duration::from_secs(3),
            io_timeout: Duration::from_secs(5),
            change_stream_max_await_ms: 400,
            schema_mode: MongoSchemaMode::default(),
            full_document_update_lookup: true,
            tls: SidecarTlsEnv::default(),
        }
    }

    fn client(&self) -> Client {
        let cfg = self.sidecar_cfg(&self.password);
        let (opts, _guard) = self.rt.block_on(build_client_options(&cfg)).expect("client options");
        let _enter = self.rt.enter();
        Client::with_options(opts).expect("mongodb client")
    }

    fn wait_auth_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if OfficialMongoBackend::connect(self.sidecar_cfg(&self.password)).is_ok() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "MongoDB 7 auth timed out on 127.0.0.1:{}",
                self.host_port
            );
            std::thread::sleep(Duration::from_millis(400));
        }
    }

    fn init_replica_set(&self) {
        let c = self.client();
        let _ = self.rt.block_on(async {
            c.database("admin")
                .run_command(doc! {
                    "replSetInitiate": {
                        "_id": "rs0",
                        "members": [{ "_id": 0i32, "host": "127.0.0.1:27017" }]
                    }
                })
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(45);
        loop {
            if let Ok(b) = OfficialMongoBackend::connect(self.sidecar_cfg(&self.password)) {
                if b.is_replica_set() && b.is_writable_primary() {
                    return;
                }
            }
            assert!(
                Instant::now() < deadline,
                "MongoDB 7 rs0 primary election timed out"
            );
            std::thread::sleep(Duration::from_millis(300));
        }
    }

    fn insert_docs(&self, db: &str, coll: &str, docs: &[Value]) {
        let c = self.client();
        let bson_docs: Vec<Document> = docs
            .iter()
            .map(|d| extjson_map_to_doc(d.as_object().unwrap()).unwrap())
            .collect();
        self.rt
            .block_on(async {
                c.database(db)
                    .collection::<Document>(coll)
                    .insert_many(bson_docs)
                    .await
            })
            .expect("insert_docs");
    }

    fn update_one(&self, db: &str, coll: &str, q: Value, u: Value) {
        let c = self.client();
        let q_doc = extjson_map_to_doc(q.as_object().unwrap()).unwrap();
        let u_doc = extjson_map_to_doc(u.as_object().unwrap()).unwrap();
        let cmd = doc! {
            "update": coll,
            "updates": [{ "q": q_doc, "u": u_doc, "upsert": false }]
        };
        self.rt
            .block_on(async { c.database(db).run_command(cmd).await })
            .expect("update_one");
    }

    fn delete_one(&self, db: &str, coll: &str, q: Value) {
        let c = self.client();
        let q_doc = extjson_map_to_doc(q.as_object().unwrap()).unwrap();
        self.rt
            .block_on(async {
                c.database(db)
                    .collection::<Document>(coll)
                    .delete_one(q_doc)
                    .await
            })
            .expect("delete_one");
    }

    fn find_all(&self, db: &str, coll: &str) -> Vec<Value> {
        let c = self.client();
        self.rt.block_on(async {
            let opts = FindOptions::builder().sort(doc! { "_id": 1i32 }).build();
            let mut cur = c
                .database(db)
                .collection::<Document>(coll)
                .find(doc! {})
                .with_options(opts)
                .await
                .expect("find_all");
            let mut out = Vec::new();
            while cur.advance().await.expect("advance") {
                out.push(doc_to_canonical_extjson_value(
                    cur.deserialize_current().expect("deserialize"),
                ));
            }
            out
        })
    }
}

impl Drop for EphemeralMongo7 {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", "-v", &self.container_id])
            .output();
    }
}

/// Safe wrapper over real `ChildProcessSidecarTransport` that invokes real OS `terminate()`
/// (`Child::kill()`) after `kill_after` CDC Data frames on spawn #1, proving real OS
/// crash recovery & `resumeAfter` respawn on `IpcSidecarBridge`.
struct KillOnceSidecarTransport {
    inner: Box<dyn SidecarTransport>,
    is_first_spawn: bool,
    cdc_data_seen: usize,
    kill_after: usize,
    killed: bool,
}

impl SidecarTransport for KillOnceSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        if self.killed {
            return Err(SidecarError::UnexpectedEof);
        }
        self.inner.write_frame(frame)
    }
    fn flush(&mut self) -> Result<(), SidecarError> {
        if self.killed {
            return Err(SidecarError::UnexpectedEof);
        }
        self.inner.flush()
    }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        if self.killed {
            return Err(SidecarError::UnexpectedEof);
        }
        let f = self.inner.read_frame()?;
        if self.is_first_spawn && matches!(f, Some(SidecarFrame::Batch(_))) {
            self.cdc_data_seen += 1;
            if self.cdc_data_seen == self.kill_after {
                self.inner.terminate();
                self.killed = true;
            }
        }
        Ok(f)
    }
    fn terminate(&mut self) {
        self.inner.terminate();
    }
}

struct SimpleConnectorHost;
impl JobConnectorHost for SimpleConnectorHost {
    fn open_batch_source(
        &mut self,
        cfg: &SourceConfig,
        pid: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_batch_source(cfg, pid)
    }
    fn open_cdc_stream(
        &mut self,
        cfg: &SourceConfig,
        pid: u32,
        t: &[TableSpec],
        c: Option<&OpaqueCursor>,
        p: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        open_cdc_stream(cfg, pid, t, c, p)
    }
    fn open_table_sink(
        &mut self,
        cfg: &SinkConfig,
        t: &TableId,
        pks: &[String],
        pid: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        open_table_sink(cfg, t, pks, pid)
    }
    fn open_sink_as_batch_source(
        &mut self,
        cfg: &SinkConfig,
        t: &TableId,
        pks: &[String],
        pid: u32,
    ) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        open_sink_as_batch_source(cfg, t, pks, pid)
    }
    fn build_table_transform(
        &mut self,
        _: &JobSpec,
        _: &TableSpec,
        _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

fn mongo_src_cfg(mg: &EphemeralMongo7, bin: &str, update_lookup: bool) -> MongoSourceConfig {
    MongoSourceConfig {
        host: "127.0.0.1".into(),
        port: mg.host_port,
        database: "app_db".into(),
        user: Some(MONGO_USER.into()),
        password: Some(RedactedString::new(mg.password.clone())),
        auth_source: "admin".into(),
        schema_mode: MongoSchemaModeSpec::ControlledFlatten,
        max_expanded_columns: 128,
        full_document_update_lookup: update_lookup,
        connect_timeout_ms: 5_000,
        io_timeout_ms: 10_000,
        change_stream_max_await_ms: 400,
        sidecar_bin: Some(bin.to_string()),
        sidecar_limits: Default::default(),
        tls: None,
    }
}

fn mongo_sink_cfg(mg: &EphemeralMongo7, bin: &str, table: Option<&str>) -> MongoSinkConfig {
    MongoSinkConfig {
        host: "127.0.0.1".into(),
        port: mg.host_port,
        database: "app_db".into(),
        collection_name: table.map(str::to_string),
        user: Some(MONGO_USER.into()),
        password: Some(RedactedString::new(mg.password.clone())),
        auth_source: "admin".into(),
        schema_mode: MongoSchemaModeSpec::ControlledFlatten,
        max_expanded_columns: 128,
        connect_timeout_ms: 5_000,
        io_timeout_ms: 10_000,
        drop_column_policy: DropPolicySpec::KeepNullable,
        require_exact_once: false,
        sidecar_bin: Some(bin.to_string()),
        sidecar_limits: Default::default(),
        tls: None,
    }
}

#[test]
#[ignore = "requires live Docker mongo:7 (--tmpfs --replSet rs0 --keyFile)"]
fn real_mongo7_sidecar_scram_splits_overflow_cdc_respawn_bulkwrite_doctor_and_reconcile() {
    let sidecar_bin = option_env!("CARGO_BIN_EXE_deltaring-mongo-sidecar")
        .map(str::to_string)
        .unwrap_or_else(|| resolve_mongo_sidecar_bin(None).expect("resolve deltaring-mongo-sidecar"));
    assert!(
        std::path::Path::new(&sidecar_bin).is_file(),
        "deltaring-mongo-sidecar binary not found at '{sidecar_bin}'"
    );
    let mg = EphemeralMongo7::start();

    // =========================================================================
    // 1. SCRAM-SHA-256 auth success + bad-password rejection (zero leakage!) + `--doctor` JSON
    // =========================================================================
    let ok_backend = OfficialMongoBackend::connect(mg.sidecar_cfg(&mg.password)).expect("official connect");
    assert_eq!(ok_backend.replica_set_name(), Some("rs0"));
    assert!(ok_backend.is_writable_primary());
    let bad_pw = format!("{}_WRONG", ephemeral_secret());
    let auth_err = OfficialMongoBackend::connect(mg.sidecar_cfg(&bad_pw))
        .err()
        .expect("bad password must fail SCRAM-SHA-256");
    assert!(
        !auth_err.to_string().contains(&bad_pw),
        "error must never leak password: {auth_err}"
    );

    let envs = build_mongo_sidecar_envs(
        "127.0.0.1",
        mg.host_port,
        Some(MONGO_USER),
        Some(&mg.password),
        "admin",
        "app_db",
        MongoSchemaModeSpec::ControlledFlatten,
        128,
        true,
        5_000,
        10_000,
        400,
    );
    let doc_out = Command::new(&sidecar_bin)
        .arg("--doctor")
        .envs(envs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .output()
        .expect("run sidecar --doctor");
    assert!(doc_out.status.success(), "--doctor must exit 0 on healthy rs0");
    let doc_rep = MongoDoctorReport::from_json_str(&String::from_utf8_lossy(&doc_out.stdout))
        .expect("parse --doctor JSON");
    assert!(doc_rep.ok && doc_rep.replica_set.as_deref() == Some("rs0") && doc_rep.writable_primary);

    // =========================================================================
    // 2. Bijective `_id` lazy splits (ObjectId, String, $ext: literal, Int32/Int64, composite _id)
    //    + live IEEE 754-2008 Decimal128 round-trip via real `deltaring-mongo-sidecar`
    // =========================================================================
    let mixed_docs = vec![
        json!({ "_id": { "$oid": "65f000000000000000000001" }, "tag": "oid1", "price": { "$numberDecimal": "123456789012345678901234.5678901234" } }),
        json!({ "_id": { "$oid": "65f000000000000000000002" }, "tag": "oid2", "price": { "$numberDecimal": "-0.000125" } }),
        json!({ "_id": { "$oid": "65f000000000000000000003" }, "tag": "oid3", "price": { "$numberDecimal": "99.95" } }),
        json!({ "_id": "str_01", "tag": "s1", "price": { "$numberDecimal": "1.0" } }),
        json!({ "_id": "str_02", "tag": "s2", "price": { "$numberDecimal": "2.0" } }),
        json!({ "_id": "$ext:literal_prefix", "tag": "s_esc", "price": { "$numberDecimal": "3.0" } }),
        json!({ "_id": { "$numberInt": "100" }, "tag": "i32", "price": { "$numberDecimal": "4.0" } }),
        json!({ "_id": { "$numberLong": "9000000000001" }, "tag": "i64", "price": { "$numberDecimal": "5.0" } }),
        json!({ "_id": { "region": "ap", "seq": { "$numberInt": "1" } }, "tag": "comp1", "price": { "$numberDecimal": "6.0" } }),
        json!({ "_id": { "region": "eu", "seq": { "$numberInt": "2" } }, "tag": "comp2", "price": { "$numberDecimal": "7.0" } }),
        json!({ "_id": { "region": "us", "seq": { "$numberInt": "3" } }, "tag": "comp3", "price": { "$numberDecimal": "8.0" } }),
    ];
    mg.insert_docs("app_db", "mixed_ids", &mixed_docs);

    let mut sidecar = MongoSidecarConnector::from_command_bounded(
        sidecar_bin.clone(),
        Vec::new(),
        SidecarLimits {
            extra_envs: envs.clone(),
            ..SidecarLimits::default()
        },
        TableId::new("app_db", "bulk_target"),
        true,
    );
    let mixed_tid = TableId::new("app_db", "mixed_ids");
    let mixed_spec = sidecar.table_spec(&mixed_tid).expect("table_spec mixed_ids");
    let (mut cur, mut split_cnt, mut got_ids, mut saw_big_dec) = (None, 0usize, Vec::new(), false);
    while let Some((sp, nc)) = sidecar
        .next_split(&mixed_spec, cur.as_ref(), 3)
        .expect("next_split")
    {
        split_cnt += 1;
        cur = Some(nc);
        for qb in sidecar.read_split(&mixed_spec, &sp).expect("read_split") {
            let rb = qb.expect("split batch").payload;
            let ids = rb
                .column_by_name("_id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            let prices = rb
                .column_by_name("price")
                .unwrap()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            for r in 0..rb.num_rows() {
                got_ids.push(ids.value(r).to_string());
                if !prices.is_null(r) && prices.value(r) == "123456789012345678901234.5678901234" {
                    saw_big_dec = true;
                }
            }
        }
    }
    assert!(
        split_cnt >= 4,
        "expected >=4 splits across 11 mixed-id docs (target=3), got {split_cnt}"
    );
    assert_eq!(
        got_ids.len(),
        11,
        "all 11 mixed_ids docs must be returned without loss: {got_ids:?}"
    );
    assert!(got_ids
        .iter()
        .any(|s| s == "$ext:{\"$oid\":\"65f000000000000000000001\"}"));
    assert!(got_ids
        .iter()
        .any(|s| s == "$ext:{\"$str\":\"$ext:literal_prefix\"}"));
    assert!(got_ids.iter().any(|s| s == "$ext:{\"$numberInt\":\"100\"}"));
    assert!(got_ids
        .iter()
        .any(|s| s == "$ext:{\"$numberLong\":\"9000000000001\"}"));
    assert!(got_ids
        .iter()
        .any(|s| s == "$ext:{\"region\":\"us\",\"seq\":{\"$numberInt\":\"3\"}}"));
    assert!(
        saw_big_dec,
        "34-digit IEEE 754-2008 Decimal128 must round-trip losslessly from MongoDB 7"
    );

    // =========================================================================
    // 3. `_overflow_json` cap (`max_expanded_columns = 128` on 135-key document)
    // =========================================================================
    let mut wide_map = Map::new();
    wide_map.insert("_id".into(), json!("wide_01"));
    for i in 0..135usize {
        wide_map.insert(format!("k_{i:03}"), json!(i as i64));
    }
    mg.insert_docs("app_db", "wide_docs", &[Value::Object(wide_map)]);
    let wide_tid = TableId::new("app_db", "wide_docs");
    let wide_spec = sidecar.table_spec(&wide_tid).expect("table_spec wide_docs");
    assert_eq!(
        wide_spec.schema.fields().len(),
        130,
        "schema must be capped at _id + 128 + _overflow_json"
    );
    assert!(wide_spec.schema.column_with_name(OVERFLOW_JSON_COLUMN).is_some());
    let (sp, _) = sidecar
        .next_split(&wide_spec, None, 10)
        .unwrap()
        .expect("wide split");
    let wide_rb = sidecar
        .read_split(&wide_spec, &sp)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .payload;
    let ov_arr = wide_rb
        .column_by_name(OVERFLOW_JSON_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    let ov_obj: Map<String, Value> =
        serde_json::from_str(ov_arr.value(0)).expect("parse _overflow_json");
    assert_eq!(
        ov_obj.len(),
        7,
        "7 excess dynamic keys (135 - 128) must be preserved in _overflow_json"
    );

    // =========================================================================
    // 4. Real Change Streams (`insert`, `update`, `replace`, `delete`) + mid-stream
    //    OS `Child::kill()` sidecar crash -> automatic respawn + `resumeAfter` continuity!
    // =========================================================================
    mg.insert_docs(
        "app_db",
        "events",
        &[json!({ "_id": "seed_0", "val": 1, "tag": "init" })],
    );
    let spawn_num = Arc::new(AtomicUsize::new(0));
    let mut raw_spawner = build_command_spawner(
        sidecar_bin.clone(),
        Vec::new(),
        SidecarLimits {
            extra_envs: envs.clone(),
            ..SidecarLimits::default()
        },
    );
    let sp_cnt = Arc::clone(&spawn_num);
    let kill_spawner: deltaring_connector::SidecarSpawner = Box::new(move || {
        let n = sp_cnt.fetch_add(1, Ordering::SeqCst);
        let inner = raw_spawner()?;
        Ok(Box::new(KillOnceSidecarTransport {
            inner,
            is_first_spawn: n == 0,
            cdc_data_seen: 0,
            kill_after: 2,
            killed: false,
        }))
    });
    let mut cdc = MongoSidecarConnector::new(kill_spawner, TableId::new("app_db", "events"), true);
    let _ev_spec = cdc
        .table_spec(&TableId::new("app_db", "events"))
        .expect("cache events schema");
    let fence = cdc.fence_cursor().expect("fence_cursor postBatchResumeToken");
    assert!(
        !fence.cursor().raw_bytes().is_empty(),
        "postBatchResumeToken must be non-empty BSON"
    );

    mg.insert_docs(
        "app_db",
        "events",
        &[json!({ "_id": "ev_1", "val": 10, "tag": "ins" })],
    );
    mg.update_one(
        "app_db",
        "events",
        json!({ "_id": "ev_1" }),
        json!({ "$set": { "val": 42 } }),
    );
    mg.update_one(
        "app_db",
        "events",
        json!({ "_id": "ev_1" }),
        json!({ "_id": "ev_1", "val": 99, "tag": "rep" }),
    );
    mg.delete_one("app_db", "events", json!({ "_id": "ev_1" }));

    let mut cdc_ops = Vec::new();
    let mut last_tok = None;
    let cdc_deadline = Instant::now() + Duration::from_secs(20);
    while cdc_ops.len() < 4 && Instant::now() < cdc_deadline {
        if let Some(CdcEvent::Data {
            table,
            cursor,
            batch,
            ..
        }) = cdc.next_event().expect("cdc next_event")
        {
            if table.name != "events" {
                continue;
            }
            let rk = batch.row_kinds.as_ref().map(|r| r[0]).unwrap_or(0);
            let w = batch.batch.z_weights.as_ref().map(|w| w[0]).unwrap_or(1);
            let rb = &batch.batch.payload;
            let id = rb
                .column_by_name("_id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(0)
                .to_string();
            let val = rb
                .column_by_name("val")
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
                .and_then(|a| (!a.is_null(0)).then(|| a.value(0)));
            cdc_ops.push((rk, w, id, val));
            last_tok = Some(cursor);
        }
    }
    assert_eq!(
        cdc.respawn_count(),
        1,
        "sidecar MUST respawn exactly once after mid-stream Child::kill()"
    );
    assert_eq!(
        cdc_ops,
        vec![
            (RowKind::Insert as u8, 1, "ev_1".into(), Some(10)),
            (RowKind::UpdateAfter as u8, 1, "ev_1".into(), Some(42)),
            (RowKind::UpdateAfter as u8, 1, "ev_1".into(), Some(99)),
            (RowKind::Delete as u8, -1, "ev_1".into(), None),
        ],
        "all 4 Change Stream events (insert, update, replace, delete) must survive SIGKILL + resumeAfter"
    );
    cdc.ack_cursor(last_tok.as_ref().unwrap()).expect("ack_cursor");

    // =========================================================================
    // 5. `updateLookup` preflight enforcement + live `run_doctor_checks`
    // =========================================================================
    let pg_sink_cfg = SinkConfig::Postgres {
        host: "127.0.0.1".into(),
        port: 1,
        user: "u".into(),
        password: None,
        database: "db".into(),
        target_namespace: None,
        table_name: None,
        commit_mode: Default::default(),
        drop_column_policy: DropPolicySpec::KeepNullable,
        require_exact_once: false,
        connect_timeout_ms: 200,
        io_timeout_ms: 200,
        startup_options: None,
        flavor: Default::default(),
        tls: None,
    };
    let pg_caps = deltaring_connector::sink_capabilities_for_config(&pg_sink_cfg, true);
    assert!(
        validate_mongo_cdc_preflight_for_target(
            false,
            MongoSchemaMode::default(),
            ReadMode::CdcOnly,
            &WriteMode::Upsert,
            pg_caps,
            false,
        )
        .is_err(),
        "updateLookup=false to relational sink MUST be rejected by preflight"
    );

    let tmp = ScopedTempDir::new("mongo7_e2e");
    let bad_doctor_spec = JobSpec {
        version: 1,
        name: "mongo_bad_lookup".into(),
        pipeline_id: Some(31),
        read_mode: JobReadMode::CdcOnly,
        write_mode: JobWriteMode("upsert".into()),
        source: SourceConfig::Mongodb(mongo_src_cfg(&mg, &sidecar_bin, false)),
        tables: TablesFilter::default(),
        transform: None,
        sink: pg_sink_cfg,
        state: StateConfig {
            checkpoint_dir: tmp.path().join("doc_bad"),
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
    };
    assert!(
        matches!(
            bad_doctor_spec.validate(),
            Err(ConnectorError::PreflightRejected(_))
        ),
        "JobSpec::validate() MUST block updateLookup=false -> Postgres in CDC mode"
    );
    let mut raw_pg_spec = bad_doctor_spec.clone();
    if let SourceConfig::Mongodb(ref mut m) = raw_pg_spec.source {
        m.schema_mode = MongoSchemaModeSpec::RawDocument;
    }
    assert!(
        matches!(
            raw_pg_spec.validate(),
            Err(ConnectorError::PreflightRejected(_))
        ),
        "JobSpec::validate() MUST block RawDocument + updateLookup=false -> non-MongoDB in CDC mode"
    );
    let mut ok_raw_mongo_spec = raw_pg_spec;
    ok_raw_mongo_spec.sink = SinkConfig::Mongodb(mongo_sink_cfg(&mg, &sidecar_bin, Some("orders_raw")));
    assert!(
        ok_raw_mongo_spec.validate().is_ok(),
        "R-P0-5: JobSpec::validate() MUST allow RawDocument + updateLookup=false -> MongoDB ($deltaring_partial)"
    );
    let bad_rep = run_doctor_checks(&bad_doctor_spec);
    assert!(
        !bad_rep.healthy
            && bad_rep
                .checks
                .iter()
                .any(|c| c.status == DoctorStatus::Fail && c.detail.contains("full_document_update_lookup")),
        "doctor must fail update_lookup=false -> Postgres: {:?}",
        bad_rep.checks
    );

    let orders: Vec<Value> = (1..=10)
        .map(|i| {
            if i <= 4 {
                json!({ "_id": { "$oid": format!("65f1000000000000000000{i:02}") }, "amount": i * 10, "status": "ok" })
            } else if i <= 7 {
                json!({ "_id": { "$numberInt": i.to_string() }, "amount": i * 10, "status": "ok" })
            } else {
                json!({ "_id": format!("ord_{i:02}"), "amount": i * 10, "status": "ok" })
            }
        })
        .collect();
    mg.insert_docs("app_db", "orders", &orders);

    let ok_doctor_spec = JobSpec {
        version: 1,
        name: "mongo_live_doctor".into(),
        pipeline_id: Some(32),
        read_mode: JobReadMode::SnapshotThenCdc,
        write_mode: JobWriteMode("upsert".into()),
        source: SourceConfig::Mongodb(mongo_src_cfg(&mg, &sidecar_bin, true)),
        tables: TablesFilter {
            include: vec!["app_db.orders".into()],
            ..TablesFilter::default()
        },
        transform: None,
        sink: SinkConfig::Mongodb(mongo_sink_cfg(&mg, &sidecar_bin, Some("orders_mirror"))),
        state: StateConfig {
            checkpoint_dir: tmp.path().join("doc_ok"),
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
    };
    let ok_rep = run_doctor_checks(&ok_doctor_spec);
    assert!(
        ok_rep.healthy,
        "live Mongo7 doctor must be healthy: {:?}",
        ok_rep.checks
    );
    assert!(ok_rep
        .checks
        .iter()
        .any(|c| c.name == "source.mongodb.replica_set" && c.status == DoctorStatus::Pass));

    // =========================================================================
    // 6. Idempotent `bulkWrite` sink (ReplaceOne + partial $set + DeleteOne + duplicate epoch)
    // =========================================================================
    let bulk_schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("note", DataType::Utf8View, true),
    ]));
    let oid_key = "$ext:{\"$oid\":\"65f0000000000000000000aa\"}";
    let comp_key = "$ext:{\"region\":\"us\",\"seq\":{\"$numberInt\":\"7\"}}";
    let b_ins = RecordBatch::try_new(
        Arc::clone(&bulk_schema),
        vec![
            Arc::new(StringViewArray::from(vec![oid_key, comp_key, "del_me"])),
            Arc::new(Int64Array::from(vec![100, 200, 300])),
            Arc::new(StringViewArray::from(vec!["keep_note", "comp_note", "gone"])),
        ],
    )
    .unwrap();
    let b_part = RecordBatch::try_new(
        Arc::clone(&bulk_schema),
        vec![
            Arc::new(StringViewArray::from(vec![oid_key])),
            Arc::new(Int64Array::from(vec![555])),
            Arc::new(StringViewArray::from(vec!["ignored_because_masked"])),
        ],
    )
    .unwrap();
    let b_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8View, false)])),
        vec![Arc::new(StringViewArray::from(vec!["del_me"]))],
    )
    .unwrap();

    sidecar
        .begin_epoch("mongo7_ep1", 1, WriteMode::Upsert)
        .unwrap();
    assert_eq!(
        sidecar
            .write_op(SinkWriteOp::Upsert {
                batch: &b_ins,
                changed_cols_mask: None
            })
            .unwrap(),
        3
    );
    assert_eq!(
        sidecar
            .write_op(SinkWriteOp::Upsert {
                batch: &b_part,
                changed_cols_mask: Some(&[true, true, false])
            })
            .unwrap(),
        1
    );
    assert_eq!(
        sidecar.write_op(SinkWriteOp::DeleteByKey(&b_del)).unwrap(),
        1
    );
    let tok = sidecar.prepare_epoch("mongo7_ep1", 1).unwrap();
    let rec1 = sidecar.commit_epoch(&tok).unwrap();
    assert!(!rec1.skipped_duplicate);
    assert!(
        sidecar.commit_epoch(&tok).unwrap().skipped_duplicate,
        "duplicate epoch MUST be suppressed via _deltaring_sink_commits"
    );

    let stored = mg.find_all("app_db", "bulk_target");
    assert_eq!(
        stored.len(),
        2,
        "expected 2 surviving docs in bulk_target: {stored:?}"
    );
    let oid_doc = stored
        .iter()
        .find(|d| d.get("_id") == Some(&json!({ "$oid": "65f0000000000000000000aa" })))
        .expect("native ObjectId preserved");
    assert_eq!(
        oid_doc.get("note"),
        Some(&json!("keep_note")),
        "partial $set must preserve masked column"
    );
    assert_eq!(extjson_int(oid_doc.get("amount").unwrap()), Some(555));

    // =========================================================================
    // 7. Live `JobRunner::run` (Mongo -> Mongo) + Live C1 `reconcile --repair`
    // =========================================================================
    let mut run_spec = ok_doctor_spec;
    run_spec.name = "mongo7_to_mongo7_e2e".into();
    run_spec.read_mode = JobReadMode::FullSnapshot;
    run_spec.state.checkpoint_dir = tmp.path().join("run_ckpt");
    let mut host = SimpleConnectorHost;
    let exit = JobRunner::run(&run_spec, None, &mut host, &JobControlSignals::new(None))
        .expect("JobRunner Mongo -> Mongo");
    assert_eq!(exit.exit_code, 0);
    assert_eq!(exit.sink_committed_rows, 10);
    assert!(exit.ledger_balanced);

    mg.update_one(
        "app_db",
        "orders_mirror",
        json!({ "_id": "ord_08" }),
        json!({ "$set": { "amount": 9999 } }),
    );
    mg.delete_one("app_db", "orders_mirror", json!({ "_id": "ord_09" }));
    mg.insert_docs(
        "app_db",
        "orders_mirror",
        &[json!({ "_id": "rogue_99", "amount": 777, "status": "bad" })],
    );

    let drifted_rep = run_job_reconcile(
        &run_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            table_filter: None,
            vnode_buckets: Some(64),
            checksum_columns: vec!["amount".into()],
            repair: false,
        },
    )
    .expect("reconcile detect drift");
    assert!(
        !drifted_rep.all_matched,
        "C1 reconcile MUST detect drifted MongoDB target"
    );

    let repaired = run_job_reconcile(
        &run_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            table_filter: None,
            vnode_buckets: Some(64),
            checksum_columns: vec!["amount".into()],
            repair: true,
        },
    )
    .expect("reconcile --repair");
    assert!(
        repaired.all_matched,
        "C1 reconcile --repair MUST heal MongoDB drift 100%: {repaired:?}"
    );
    let rsum = repaired.tables[0].repair.as_ref().expect("repair summary");
    assert!(
        rsum.upserts_applied >= 2 && rsum.deletes_applied >= 1,
        "repair summary: {rsum:?}"
    );
    assert_eq!(mg.find_all("app_db", "orders_mirror").len(), 10);

    println!("[LIVE MONGO 7 OFFICIAL SIDECAR PASS] SCRAM-SHA-256, --doctor JSON, mixed _id splits, Decimal128, _overflow_json(128), Change Streams + Child::kill() respawn(1) + resumeAfter, updateLookup preflight/doctor, bulkWrite idempotency, JobRunner & C1 reconcile --repair PASSED!");
}
