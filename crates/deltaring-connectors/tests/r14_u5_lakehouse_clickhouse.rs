//! Round-1 Architectural Fix Regression Suite for Unit `U5-lakehouse-clickhouse`:
//! - `C-P0-1`: Iceberg GC data-before-metadata scan, monotonic `version-hint.text`, dual metadata check.
//! - `C-P0-2`: Iceberg REST full schema/field-id/spec CAS assertions & bounded 409 evolution retry.
//! - `C-P0-3`: ClickHouse framing-invariant `(rows, bytes)` chunking, checked `(32, 8, 24)` version
//!   packing (decimal `_r{n}` + hex `dr_..._r{x}`), and single-endpoint `INSERT` (no failover).
//! - `C-P0-4`: `*CollapsingMergeTree` accurate capabilities, strict `version_column` requirement,
//!   and `factory_reconcile` `sign > 0` filtering.

#![forbid(unsafe_code)]
#![cfg(all(feature = "lakehouse", feature = "olap"))]

use std::collections::BTreeMap;
use std::io::{Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{Int64Array, RecordBatch, StringArray, StringViewArray, UInt64Array};
use arrow_buffer::ScalarBuffer;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ChangelogBatch, ClickHouseEngineSpec, ClickHouseSinkConfig, ColumnEvolution, DropPolicySpec,
    SinkConfig, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use deltaring_connectors::clickhouse::{
    ClickHouseCapabilities, ClickHouseClientConfig, ClickHouseEngine, ClickHouseHttpClient,
    ClickHouseSink, ClickHouseStreamIngestConfig, ClickHouseStreamIngester,
};
use deltaring_connectors::lakehouse::{
    expire_snapshots_and_gc_orphans, IcebergField, IcebergPartitionSpec, IcebergRestClient,
    IcebergRestClientConfig, IcebergRestSink, IcebergSchema, IcebergSnapshot, IcebergSnapshotRef,
    LocalFsBackend, ObjectMetaInfo, SyncIcebergV2Committer, SyncObjectBackend, TableMetadataV2,
};
use deltaring_connectors::{open_sink_as_batch_source, LakehouseError};

struct ScopedTempDir(PathBuf);
impl ScopedTempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicUsize = AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let ts = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        let p = std::env::temp_dir().join(format!("dr_r14_u5_{tag}_{ts}_{n}"));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).expect("create temp dir");
        Self(p)
    }
}
impl Drop for ScopedTempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct MockReq {
    method: String,
    target: String,
    body: Vec<u8>,
}

struct MockResp {
    status: u16,
    body: Vec<u8>,
}
impl MockResp {
    fn json(status: u16, s: impl Into<String>) -> Self {
        Self { status, body: s.into().into_bytes() }
    }
    fn bin(status: u16, body: Vec<u8>) -> Self {
        Self { status, body }
    }
}

struct MockHttpServer {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}
impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(MockReq) -> MockResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock http");
        listener.set_nonblocking(true).expect("nonblocking");
        let addr = listener.local_addr().expect("local addr");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handler = Arc::new(handler);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        if let Some(req) = read_http_req(&mut stream) {
                            let resp = handler(req);
                            let _ = write!(
                                stream,
                                "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                resp.status,
                                resp.body.len()
                            );
                            let _ = stream.write_all(&resp.body);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::time::Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }
    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}
impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_req(stream: &mut TcpStream) -> Option<MockReq> {
    let mut raw = Vec::new();
    let mut hdr_end = None;
    let mut buf = [0u8; 4096];
    while hdr_end.is_none() {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            return None;
        }
        raw.extend_from_slice(&buf[..n]);
        hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
    }
    let end = hdr_end?;
    let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
    let mut parts = hdr.lines().next()?.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let clen: usize = hdr
        .lines()
        .find_map(|l| {
            l.to_ascii_lowercase()
                .strip_prefix("content-length:")
                .and_then(|v| v.trim().parse().ok())
        })
        .unwrap_or(0);
    while raw.len() < end + clen {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        raw.extend_from_slice(&buf[..n]);
    }
    Some(MockReq { method, target, body: raw[end..raw.len().min(end + clen)].to_vec() })
}

// =============================================================================
// C-P0-1: Iceberg GC Data-Before-Metadata Scan, Monotonic Hint & Dual Metadata Check
// =============================================================================

#[test]
fn c_p0_1_gc_data_before_metadata_and_dual_check_abort_concurrent_commit() {
    #[derive(Debug)]
    struct RaceInjectBackend {
        inner: LocalFsBackend,
        list_calls: Arc<Mutex<Vec<String>>>,
        meta_list_count: AtomicUsize,
        inject_on_meta_list_n: usize, // 1 = after data/ before 1st metadata/, 2 = before 2nd metadata/ recheck
        injected: AtomicBool,
        deleted_keys: Arc<Mutex<Vec<String>>>,
    }
    impl RaceInjectBackend {
        fn inject_concurrent_commit(&self) {
            let v_cur: u64 = String::from_utf8(self.inner.get("metadata/version-hint.text").unwrap())
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            let next_v = v_cur + 1;
            let cur_meta = self.inner.get(&format!("metadata/v{v_cur}.metadata.json")).unwrap();
            self.inner.put("data/concurrent_live_new.parquet", b"concurrent_live_bytes").unwrap();
            self.inner.put(&format!("metadata/v{next_v}.metadata.json"), &cur_meta).unwrap();
            self.inner.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes()).unwrap();
        }
    }
    impl SyncObjectBackend for RaceInjectBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> { self.inner.get(rel) }
        fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
            self.inner.get_if_exists(rel)
        }
        fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
            self.inner.head(rel)
        }
        fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
            self.inner.put(rel, bytes)
        }
        fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
            self.inner.put_if_absent(rel, bytes, ev, nv)
        }
        fn delete(&self, rel: &str) -> Result<(), LakehouseError> {
            self.deleted_keys.lock().unwrap().push(rel.to_string());
            self.inner.delete(rel)
        }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
            self.list_calls.lock().unwrap().push(prefix.to_string());
            if prefix == "metadata/" {
                let n = self.meta_list_count.fetch_add(1, Ordering::SeqCst) + 1;
                if n == self.inject_on_meta_list_n && !self.injected.swap(true, Ordering::SeqCst) {
                    self.inject_concurrent_commit();
                }
            }
            self.inner.list_prefix(prefix)
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();

    // Test both Window A (commit lands between data/ list and 1st metadata/ list)
    // AND Window B (commit lands between 1st metadata/ list and pre-delete 2nd metadata/ recheck)!
    for inject_n in [1usize, 2usize] {
        let dir = ScopedTempDir::new(&format!("gc_win_{inject_n}"));
        let local = LocalFsBackend::open_or_create(&dir.0).unwrap();
        let base_be: Arc<dyn SyncObjectBackend> = Arc::new(local.clone());
        let mut committer =
            SyncIcebergV2Committer::open_or_create(Arc::clone(&base_be), "gc_tbl", Vec::new()).unwrap();
        committer.commit_append_batches(1, 1_700_000_000_000, std::slice::from_ref(&b1)).unwrap();
        // Plant an unreferenced orphan AND lag version-hint.text to verify hint does not regress
        base_be.put("data/old_orphan.parquet", b"orphan").unwrap();

        let list_calls = Arc::new(Mutex::new(Vec::new()));
        let deleted_keys = Arc::new(Mutex::new(Vec::new()));
        let race_be: Arc<dyn SyncObjectBackend> = Arc::new(RaceInjectBackend {
            inner: local.clone(),
            list_calls: Arc::clone(&list_calls),
            meta_list_count: AtomicUsize::new(0),
            inject_on_meta_list_n: inject_n,
            injected: AtomicBool::new(false),
            deleted_keys: Arc::clone(&deleted_keys),
        });

        let err = expire_snapshots_and_gc_orphans(&race_be, 2, true, 0, 1_700_000_010_000, false, 2)
            .expect_err("concurrent v2 commit must abort GC with OptimisticLockConflict");
        assert!(
            matches!(err, LakehouseError::OptimisticLockConflict { expected_version: 1, next_version: 2 }),
            "window {inject_n}: unexpected err {err:?}"
        );

        let calls = list_calls.lock().unwrap().clone();
        let data_pos = calls.iter().position(|p| p == "data/").expect("must list data/");
        let meta_pos = calls.iter().position(|p| p == "metadata/").expect("must list metadata/");
        assert!(
            data_pos < meta_pos,
            "C-P0-1 invariant: GC MUST list data/ BEFORE metadata/, got {calls:?}"
        );
        if inject_n == 2 {
            assert_eq!(
                calls.iter().filter(|p| p.as_str() == "metadata/").count(),
                2,
                "C-P0-1 invariant: GC MUST perform dual metadata/ check before delete, got {calls:?}"
            );
        }
        assert!(deleted_keys.lock().unwrap().is_empty(), "aborted GC must delete 0 files");
        let hint_now: u64 = String::from_utf8(base_be.get("metadata/version-hint.text").unwrap())
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert_eq!(hint_now, 2, "version-hint.text must NOT regress backwards from 2 to 1");
        assert!(base_be.head("data/concurrent_live_new.parquet").unwrap().is_some());
        assert!(base_be.head("metadata/v2.metadata.json").unwrap().is_some());
    }

    // Clean run with explicit orphan_min_age_ms = 0 still deletes genuine orphans cleanly!
    let dir_clean = ScopedTempDir::new("gc_clean_zero_age");
    let clean_be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir_clean.0).unwrap());
    let mut committer =
        SyncIcebergV2Committer::open_or_create(Arc::clone(&clean_be), "gc_ok", Vec::new()).unwrap();
    let rec = committer.commit_append_batches(1, 1_700_000_000_000, std::slice::from_ref(&b1)).unwrap();
    clean_be.put("data/stale_orphan.parquet", b"orphan").unwrap();
    let rep = expire_snapshots_and_gc_orphans(&clean_be, 2, true, 0, 1_700_000_010_000, false, 2).unwrap();
    assert_eq!(rep.deleted_orphan_files, 1);
    assert!(clean_be.head(&rec.data_file_path).unwrap().is_some());
    assert!(clean_be.head("data/stale_orphan.parquet").unwrap().is_none());
}

// =============================================================================
// C-P0-2: Iceberg REST Full Schema/Spec CAS Assertions & Bounded 409 Retry
// =============================================================================

#[test]
fn c_p0_2_rest_schema_evolution_and_snapshot_commits_emit_all_cas_assertions_and_retry_409() {
    let dir = ScopedTempDir::new("rest_cas_retry");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let table_loc = backend.root_uri().to_string();
    let meta_state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let seen_reqs: Arc<Mutex<Vec<Vec<serde_json::Value>>>> = Arc::new(Mutex::new(Vec::new()));
    // 0=normal, 1=inject concurrent DDL once before validating CAS (triggers real 409!),
    // 2=always 409 (bounded retry exhaustion test)
    let mode = Arc::new(AtomicUsize::new(0));
    let commit_hits = Arc::new(AtomicUsize::new(0));
    let (ms, sr, md, ch, loc_bg) = (
        Arc::clone(&meta_state),
        Arc::clone(&seen_reqs),
        Arc::clone(&mode),
        Arc::clone(&commit_hits),
        table_loc.clone(),
    );

    let rest_srv = MockHttpServer::start(move |req| {
        if req.target.starts_with("/v1/config") {
            return MockResp::json(200, r#"{"defaults":{},"overrides":{}}"#);
        }
        if req.method == "POST" && req.target == "/v1/namespaces" {
            return MockResp::json(200, r#"{"namespace":["ns"],"properties":{}}"#);
        }
        if req.method == "GET" && req.target == "/v1/namespaces/ns/tables/cas_tbl" {
            let g = ms.lock().unwrap();
            return match &*g {
                Some(m) => MockResp::json(200, serde_json::json!({ "metadata": m }).to_string()),
                None => MockResp::json(404, r#"{"error":{"message":"not found"}}"#),
            };
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables" {
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
            let pspec: IcebergPartitionSpec = v
                .get("partition-spec")
                .and_then(|x| serde_json::from_value(x.clone()).ok())
                .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
            let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
            let meta = TableMetadataV2 {
                format_version: 2,
                table_uuid: "99999999-9999-4999-8999-999999999999".into(),
                location: loc_bg.clone(),
                last_sequence_number: 0,
                last_updated_ms: 1000,
                last_column_id: last_col,
                current_schema_id: schema.schema_id,
                schemas: vec![schema],
                default_spec_id: pspec.spec_id,
                partition_specs: vec![pspec],
                last_partition_id: 999,
                default_sort_order_id: 0,
                sort_orders: Vec::new(),
                properties: BTreeMap::new(),
                current_snapshot_id: None,
                refs: BTreeMap::new(),
                snapshots: Vec::new(),
                snapshot_log: Vec::new(),
                metadata_log: Vec::new(),
            };
            *ms.lock().unwrap() = Some(meta.clone());
            return MockResp::json(200, serde_json::json!({ "metadata": meta }).to_string());
        }
        if req.method == "POST" && req.target == "/v1/namespaces/ns/tables/cas_tbl" {
            ch.fetch_add(1, Ordering::SeqCst);
            let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
            let reqs = v["requirements"].as_array().cloned().unwrap_or_default();
            sr.lock().unwrap().push(reqs.clone());

            let cur_mode = md.load(Ordering::SeqCst);
            if cur_mode == 2 {
                return MockResp::json(409, r#"{"error":{"message":"persistent conflict","code":409}}"#);
            }
            let mut g = ms.lock().unwrap();
            let m = g.as_mut().unwrap();
            if cur_mode == 1 && md.compare_exchange(1, 0, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
                // Concurrent DDL adds optional column `concurrent_c` WITHOUT changing `main` ref snapshot!
                let mut flds = m.schemas.last().unwrap().fields.clone();
                let next_fid = m.last_column_id + 1;
                flds.push(IcebergField {
                    id: next_fid,
                    name: format!("concurrent_{next_fid}"),
                    required: false,
                    field_type: "string".into(),
                });
                let next_sid = m.schemas.iter().map(|s| s.schema_id).max().unwrap_or(0) + 1;
                m.last_column_id = next_fid;
                m.schemas.push(IcebergSchema { schema_type: "struct".into(), schema_id: next_sid, fields: flds });
                m.current_schema_id = next_sid;
            }
            // Enforce ALL Iceberg REST CAS requirements strictly just like a real REST catalog!
            for r in &reqs {
                match r["type"].as_str() {
                    Some("assert-table-uuid")
                        if r["uuid"].as_str() != Some(m.table_uuid.as_str()) =>
                    {
                        return MockResp::json(409, r#"{"error":{"message":"uuid mismatch"}}"#);
                    }
                    Some("assert-ref-snapshot-id")
                        if r["snapshot-id"].as_i64() != m.current_snapshot_id =>
                    {
                        return MockResp::json(409, r#"{"error":{"message":"ref snapshot mismatch"}}"#);
                    }
                    Some("assert-current-schema-id")
                        if r["current-schema-id"].as_i64() != Some(i64::from(m.current_schema_id)) =>
                    {
                        return MockResp::json(409, r#"{"error":{"message":"current-schema-id mismatch"}}"#);
                    }
                    Some("assert-last-assigned-field-id")
                        if r["last-assigned-field-id"].as_i64() != Some(i64::from(m.last_column_id)) =>
                    {
                        return MockResp::json(409, r#"{"error":{"message":"last-assigned-field-id mismatch"}}"#);
                    }
                    Some("assert-default-spec-id")
                        if r["default-spec-id"].as_i64() != Some(i64::from(m.default_spec_id)) =>
                    {
                        return MockResp::json(409, r#"{"error":{"message":"default-spec-id mismatch"}}"#);
                    }
                    _ => {}
                }
            }
            for upd in v["updates"].as_array().into_iter().flatten() {
                match upd["action"].as_str() {
                    Some("add-schema") => {
                        let s: IcebergSchema = serde_json::from_value(upd["schema"].clone()).unwrap();
                        if let Some(lc) = upd["last-column-id"].as_i64() {
                            m.last_column_id = m.last_column_id.max(lc as i32);
                        }
                        m.schemas.push(s);
                    }
                    Some("set-current-schema") => {
                        m.current_schema_id = upd["schema-id"].as_i64().unwrap() as i32;
                    }
                    Some("add-snapshot") => {
                        let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                        m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                        m.snapshots.push(snap);
                    }
                    Some("set-snapshot-ref") => {
                        let sid = upd["snapshot-id"].as_i64().unwrap();
                        m.current_snapshot_id = Some(sid);
                        m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                    }
                    _ => {}
                }
            }
            return MockResp::json(200, serde_json::json!({ "metadata": &*m }).to_string());
        }
        MockResp::json(404, r#"{"error":"not found"}"#)
    });

    let mut cfg = IcebergRestClientConfig::new(rest_srv.base_url());
    cfg.max_commit_retries = 3;
    let client = IcebergRestClient::connect(cfg).unwrap();
    let tid = TableId::new("ns", "cas_tbl");
    let mut sink = IcebergRestSink::new(client, Arc::clone(&backend), tid.clone(), vec!["id".into()], Vec::new());

    let s0 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&s0), pk_columns: vec!["id".into()] }).unwrap();

    // 1. Concurrent DDL during schema evolution `apply_plan(Evolve)`:
    //    First POST sends schema CAS (sid=0, last_field_id=2, spec=0) -> server rejects with 409!
    //    Sink reloads (sid=1, last_field_id=3), assigns fresh field_id=4 to `col_d`, retries & commits!
    mode.store(1, Ordering::SeqCst);
    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
            field: Field::new("col_d", DataType::Int64, true),
        }]),
    )
    .expect("schema evolution must reload, re-diff field IDs, and retry 409 cleanly");
    assert_eq!(sink.last_conflict_retries(), 1);
    {
        let m = meta_state.lock().unwrap().clone().unwrap();
        let active = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).unwrap();
        assert_eq!(active.fields.iter().find(|f| f.name == "concurrent_3").map(|f| f.id), Some(3));
        assert_eq!(active.fields.iter().find(|f| f.name == "col_d").map(|f| f.id), Some(4));
        assert_eq!(m.last_column_id, 4);
    }

    // Verify all 4 CAS assertions were present on schema-evolution commits!
    {
        let reqs = seen_reqs.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        for req_list in reqs.iter() {
            let types: Vec<&str> = req_list.iter().filter_map(|v| v["type"].as_str()).collect();
            assert_eq!(
                types,
                vec![
                    "assert-table-uuid",
                    "assert-current-schema-id",
                    "assert-last-assigned-field-id",
                    "assert-default-spec-id"
                ]
            );
        }
    }

    // 2. Concurrent pure-DDL during snapshot commit (main ref UNCHANGED!):
    //    Snapshot commit's schema CAS assertions detect the concurrent DDL via 409, reload,
    //    reconcile field IDs, and succeed!
    let s_with_e = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("col_d", DataType::Int64, true),
        Field::new("col_e", DataType::Int64, true),
    ]));
    let b1 = RecordBatch::try_new(s_with_e, vec![
        Arc::new(Int64Array::from(vec![10, 20])),
        Arc::new(StringViewArray::from(vec!["a", "b"])),
        Arc::new(Int64Array::from(vec![Some(1), None])),
        Arc::new(Int64Array::from(vec![Some(99), Some(100)])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    mode.store(1, Ordering::SeqCst);
    let rec = sink.commit_epoch(&tok1).expect("snapshot commit must reconcile concurrent pure-DDL via 409 CAS");
    assert_eq!(rec.physical_rows_written, 2);
    assert_eq!(sink.last_conflict_retries(), 1);
    {
        let m = meta_state.lock().unwrap().clone().unwrap();
        let active = m.schemas.iter().find(|s| s.schema_id == m.current_schema_id).unwrap();
        assert_eq!(active.fields.iter().find(|f| f.name == "concurrent_5").map(|f| f.id), Some(5));
        assert_eq!(active.fields.iter().find(|f| f.name == "col_e").map(|f| f.id), Some(6));
        let last_reqs = seen_reqs.lock().unwrap().last().unwrap().clone();
        let types: Vec<&str> = last_reqs.iter().filter_map(|v| v["type"].as_str()).collect();
        assert_eq!(
            types,
            vec![
                "assert-table-uuid",
                "assert-ref-snapshot-id",
                "assert-current-schema-id",
                "assert-last-assigned-field-id",
                "assert-default-spec-id"
            ]
        );
    }

    // 3. Persistent 409 on schema evolution terminates cleanly after bounded `max_commit_retries = 3`!
    let hits_before = commit_hits.load(Ordering::SeqCst);
    mode.store(2, Ordering::SeqCst);
    let err = sink
        .apply_plan(
            &tid,
            &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
                field: Field::new("col_never", DataType::Int64, true),
            }]),
        )
        .expect_err("persistent 409 must fail after bounded retries");
    assert!(err.to_string().contains("optimistic lock") || err.to_string().contains("conflict"), "got {err}");
    assert_eq!(commit_hits.load(Ordering::SeqCst) - hits_before, 3, "must attempt exactly max_commit_retries=3 times");
}

// =============================================================================
// C-P0-3: ClickHouse Framing-Invariant Chunking, (32, 8, 24) Packing & No Write Failover
// =============================================================================

fn make_ch_rows(ids: &[i64], payload_len: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let vals: Vec<String> = ids.iter().map(|id| format!("k{id:03}_{}", "x".repeat(payload_len))).collect();
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int64Array::from(ids.to_vec())), Arc::new(StringArray::from(vals))],
    )
    .unwrap()
}

fn extract_dedup_token(target: &str) -> String {
    target
        .split("insert_deduplication_token=")
        .nth(1)
        .and_then(|s| s.split('&').next())
        .unwrap_or("")
        .to_string()
}

fn decode_ipc_ids(body: &[u8]) -> Vec<i64> {
    let mut out = Vec::new();
    for b in StreamReader::try_new(Cursor::new(body), None).unwrap() {
        let rb = b.unwrap();
        let col = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        out.extend_from_slice(col.values());
    }
    out
}

#[test]
fn c_p0_3_clickhouse_chunking_is_framing_invariant_for_rows_and_bytes() {
    let all_ids = [1i64, 2, 3, 4, 5, 6, 7];
    let framings: [&[&[i64]]; 4] = [
        &[&[1, 2], &[3, 4], &[5, 6, 7]],
        &[&[1, 2, 3, 4], &[5, 6, 7]],
        &[&[1], &[2], &[3], &[4], &[5], &[6], &[7]],
        &[&[1, 2, 3, 4, 5, 6, 7]],
    ];

    // Measure exact Arrow IPC size of 3 vs 4 rows (with 128-byte strings) to pick a tight byte cap
    // that deterministically forces `rows / 2` bisection!
    let mut probe_ing = ClickHouseStreamIngester::default();
    let probe_3 = make_ch_rows(&[1, 2, 3], 128);
    let probe_4 = make_ch_rows(&[1, 2, 3, 4], 128);
    probe_ing.encode_batches_into_buf(&[probe_3]).unwrap();
    let bytes_3 = probe_ing.ipc_buf().len();
    probe_ing.encode_batches_into_buf(&[probe_4]).unwrap();
    let bytes_4 = probe_ing.ipc_buf().len();
    assert!(bytes_3 < bytes_4);
    let tight_byte_cap = bytes_3 + (bytes_4 - bytes_3) / 2;

    for (label, row_cap, byte_cap) in [
        ("row_cap_4", 4usize, 1024 * 1024usize),
        ("byte_cap_bisect", 100usize, tight_byte_cap),
    ] {
        type CapturedChunk = (String, Vec<i64>, usize);
        let mut baseline_sink: Option<Vec<CapturedChunk>> = None;
        let mut baseline_ing: Option<Vec<CapturedChunk>> = None;

        for framing in framings {
            let captured: Arc<Mutex<Vec<CapturedChunk>>> = Arc::new(Mutex::new(Vec::new()));
            let cap_bg = Arc::clone(&captured);
            let srv = MockHttpServer::start(move |req| {
                let tok = extract_dedup_token(&req.target);
                let ids = decode_ipc_ids(&req.body);
                cap_bg.lock().unwrap().push((tok, ids, req.body.len()));
                MockResp::bin(200, Vec::new())
            });

            // 1. Test ClickHouseStreamIngester::ingest_batches directly
            let mut client = ClickHouseHttpClient::new(
                ClickHouseClientConfig::new(vec![srv.base_url()], "analytics"),
            )
            .unwrap();
            client.set_cached_capabilities(ClickHouseCapabilities::default());
            let mut ingester = ClickHouseStreamIngester::new(ClickHouseStreamIngestConfig {
                target_batch_rows: row_cap,
                target_batch_bytes: byte_cap,
                initial_ipc_buf_bytes: 2048,
                max_retained_ipc_buf_bytes: 8192,
            });
            let batches: Vec<RecordBatch> = framing.iter().map(|s| make_ch_rows(s, 128)).collect();
            let sent = ingester
                .ingest_batches(&mut client, "analytics", "events", &batches, Some("tok_ing"))
                .unwrap();
            assert_eq!(sent, all_ids.len() as u64);
            let got_ing = std::mem::take(&mut *captured.lock().unwrap());
            assert!(got_ing.len() >= 2, "{label}: expected multi-chunk split, got {got_ing:?}");
            for (_, _, sz) in &got_ing {
                assert!(*sz <= byte_cap, "{label}: encoded chunk {sz} exceeded byte cap {byte_cap}");
            }
            if let Some(ref exp) = baseline_ing {
                assert_eq!(&got_ing, exp, "{label} ingester framing mismatch for {framing:?}");
            } else {
                baseline_ing = Some(got_ing);
            }

            // 2. Test ClickHouseSink::prepare_epoch + commit_epoch with identical (row_cap, byte_cap)
            //    on MergeTree (zero extra columns -> exact same IPC sizes as StreamIngester above!)
            let mut mt_sink = ClickHouseSink::new(
                ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![srv.base_url()], "analytics")).unwrap(),
                TableId::new("analytics", "events"),
                vec!["id".into()],
                ClickHouseEngine::MergeTree,
            )
            .with_server_capabilities(ClickHouseCapabilities::default())
            .with_stream_ingest_config(ClickHouseStreamIngestConfig {
                target_batch_rows: row_cap,
                target_batch_bytes: byte_cap,
                initial_ipc_buf_bytes: 2048,
                max_retained_ipc_buf_bytes: 8192,
            });
            mt_sink.begin_epoch("tok_sink", 1, WriteMode::Append).unwrap();
            for b in &batches {
                mt_sink.write_op(SinkWriteOp::Append(b)).unwrap();
            }
            let ptok = mt_sink.prepare_epoch("tok_sink", 1).unwrap();
            let rec = mt_sink.commit_epoch(&ptok).unwrap();
            assert_eq!(rec.physical_rows_written, 7);
            let mut got_sink = std::mem::take(&mut *captured.lock().unwrap());
            got_sink.sort_by(|a, b| a.0.cmp(&b.0));
            assert!(got_sink.len() >= 2, "{label} sink: expected multi-chunk split, got {got_sink:?}");
            for (_, _, sz) in &got_sink {
                assert!(*sz <= byte_cap, "{label} sink: encoded chunk {sz} exceeded byte cap {byte_cap}");
            }
            if let Some(ref exp) = baseline_sink {
                assert_eq!(&got_sink, exp, "{label} sink framing mismatch for {framing:?}");
            } else {
                baseline_sink = Some(got_sink);
            }
        }
    }
}

#[test]
fn c_p0_3_clickhouse_checked_32_8_24_attempt_version_packing_and_overflow_guards() {
    type CapturedVersions = (String, Vec<u64>);
    let captured_vers: Arc<Mutex<Vec<CapturedVersions>>> = Arc::new(Mutex::new(Vec::new()));
    let cv_bg = Arc::clone(&captured_vers);
    let srv = MockHttpServer::start(move |req| {
        let tok = extract_dedup_token(&req.target);
        let mut vers = Vec::new();
        for b in StreamReader::try_new(Cursor::new(&req.body), None).unwrap() {
            let rb = b.unwrap();
            let col = rb.column_by_name("_version").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
            vers.extend_from_slice(col.values());
        }
        cv_bg.lock().unwrap().push((tok, vers));
        MockResp::bin(200, Vec::new())
    });

    let client = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![srv.base_url()], "db")).unwrap();
    let mut sink = ClickHouseSink::new(
        client,
        TableId::new("db", "users"),
        vec!["id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    )
    .with_server_capabilities(ClickHouseCapabilities::default());
    let rb = make_ch_rows(&[1, 2], 4);

    // 1. Attempt 0, decimal `_r1`, and compact hex `dr_..._ra` (attempt = 10)
    for lbl in ["deltaring_p1_t0_e5", "deltaring_p1_t0_e5_r1", "dr_1_0_5_ra"] {
        sink.begin_epoch(lbl, 5, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
        let tok = sink.prepare_epoch(lbl, 5).unwrap();
        sink.commit_epoch(&tok).unwrap();
    }
    let got = captured_vers.lock().unwrap().clone();
    assert_eq!(got.len(), 3);
    assert_eq!(got[0].1, vec![(5u64 << 32) | 1, (5u64 << 32) | 2]);
    assert_eq!(got[1].1, vec![(5u64 << 32) | (1u64 << 24) | 1, (5u64 << 32) | (1u64 << 24) | 2]);
    assert_eq!(got[2].1, vec![(5u64 << 32) | (10u64 << 24) | 1, (5u64 << 32) | (10u64 << 24) | 2]);
    assert!(got[1].1[0] > got[0].1[1], "decimal _r1 must dominate all attempt-0 rows");
    assert!(got[2].1[0] > got[1].1[1], "hex _ra must dominate all attempt-1 rows");

    // 2. Attempt > u8::MAX fails closed on begin_epoch (both decimal and hex!)
    assert!(sink.begin_epoch("deltaring_p1_t0_e5_r256", 5, WriteMode::Upsert).is_err());
    assert!(sink.begin_epoch("dr_1_0_5_r100", 5, WriteMode::Upsert).is_err());

    // 3. epoch_id > u32::MAX fails closed on write_op (never wraps!)
    sink.begin_epoch("deltaring_p1_t0_e4294967296", u64::from(u32::MAX) + 1, WriteMode::Upsert).unwrap();
    assert!(
        sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).is_err(),
        "epoch_id > u32::MAX must fail closed"
    );
}

#[test]
fn c_p0_3_clickhouse_insert_never_fails_over_to_second_endpoint() {
    let ep1_hits = Arc::new(AtomicUsize::new(0));
    let ep2_hits = Arc::new(AtomicUsize::new(0));
    let (h1, h2) = (Arc::clone(&ep1_hits), Arc::clone(&ep2_hits));

    let srv1 = MockHttpServer::start(move |_| {
        h1.fetch_add(1, Ordering::SeqCst);
        MockResp::json(503, "node1 transient error")
    });
    let srv2 = MockHttpServer::start(move |_| {
        h2.fetch_add(1, Ordering::SeqCst);
        MockResp::bin(200, b"1\n".to_vec())
    });

    let cfg = ClickHouseClientConfig::new(vec![srv1.base_url(), srv2.base_url()], "db");
    let rb = make_ch_rows(&[1, 2], 4);

    // 1. ClickHouseSink::commit_epoch MUST NOT fail over to ep2!
    let mut cli1 = ClickHouseHttpClient::new(cfg.clone()).unwrap();
    cli1.set_cached_capabilities(ClickHouseCapabilities::default());
    let mut sink = ClickHouseSink::new(cli1, TableId::new("db", "t"), vec!["id".into()], ClickHouseEngine::MergeTree)
        .with_server_capabilities(ClickHouseCapabilities::default());
    sink.begin_epoch("no_fo_1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("no_fo_1", 1).unwrap();
    assert!(sink.commit_epoch(&tok).is_err(), "INSERT 503 on ep1 must fail without failing over");
    assert_eq!(ep2_hits.load(Ordering::SeqCst), 0, "ep2 MUST receive 0 INSERT requests from ClickHouseSink");

    // 2. ClickHouseStreamIngester::ingest_batches MUST NOT fail over to ep2!
    let mut cli2 = ClickHouseHttpClient::new(cfg.clone()).unwrap();
    cli2.set_cached_capabilities(ClickHouseCapabilities::default());
    let mut ing = ClickHouseStreamIngester::default();
    assert!(ing.ingest_batches(&mut cli2, "db", "t", std::slice::from_ref(&rb), Some("no_fo_2")).is_err());
    assert_eq!(ep2_hits.load(Ordering::SeqCst), 0, "ep2 MUST receive 0 INSERT requests from StreamIngester");

    // 3. ClickHouseHttpClient::insert_arrow_stream_batches MUST NOT fail over to ep2!
    let mut cli3 = ClickHouseHttpClient::new(cfg.clone()).unwrap();
    cli3.set_cached_capabilities(ClickHouseCapabilities::default());
    assert!(cli3.insert_arrow_stream_batches("db", "t", std::slice::from_ref(&rb), Some("no_fo_3")).is_err());
    assert_eq!(ep2_hits.load(Ordering::SeqCst), 0, "ep2 MUST receive 0 INSERT requests from insert_arrow_stream_batches");
    assert_eq!(ep1_hits.load(Ordering::SeqCst), 3);

    // 4. Idempotent read/metadata query (`execute`) STILL fails over cleanly from ep1 to ep2!
    let mut cli4 = ClickHouseHttpClient::new(cfg).unwrap();
    assert_eq!(cli4.execute("SELECT 1").unwrap().trim(), "1");
    assert_eq!(ep2_hits.load(Ordering::SeqCst), 1, "idempotent SELECT must still fail over to ep2");
}

// =============================================================================
// C-P0-4: *CollapsingMergeTree Capabilities, Strict Version Col & Reconcile `sign > 0`
// =============================================================================

#[test]
fn c_p0_4_collapsing_engines_capabilities_reject_upsert_delete_and_require_version_col() {
    let eng_mt = ClickHouseEngine::MergeTree;
    let eng_col = ClickHouseEngine::CollapsingMergeTree { sign_column: "sign".into() };
    let eng_vcol = ClickHouseEngine::VersionedCollapsingMergeTree {
        sign_column: "sign".into(),
        version_column: "ver".into(),
    };
    let eng_rep = ClickHouseEngine::ReplacingMergeTree {
        version_column: "_version".into(),
        is_deleted_column: "_is_deleted".into(),
    };
    assert!(!eng_mt.supports_replacing_upsert());
    assert!(!eng_col.supports_replacing_upsert());
    assert!(!eng_vcol.supports_replacing_upsert());
    assert!(eng_rep.supports_replacing_upsert());

    let rb_no_ver = make_ch_rows(&[1, 2], 4);
    let cb_pos_no_ver = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2),
            rb_no_ver.clone(),
            None,
            Some(ScalarBuffer::from(vec![1i32, 1])),
        )
        .unwrap(),
    );

    for eng in [eng_col, eng_vcol.clone()] {
        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec!["http://127.0.0.1:1".into()], "db")).unwrap();
        let mut sink = ClickHouseSink::new(cli, TableId::new("db", "t"), vec!["id".into()], eng)
            .with_server_capabilities(ClickHouseCapabilities::default());
        let caps = TransactionalTableSink::capabilities(&sink);
        assert!(caps.accepts_ordered_op_stream);
        assert!(!caps.supports_upsert, "*CollapsingMergeTree must advertise supports_upsert = false");
        assert!(!caps.supports_delete_by_key, "*CollapsingMergeTree must advertise supports_delete_by_key = false");

        sink.begin_epoch("ep_guard", 1, WriteMode::Upsert).unwrap();
        assert!(
            sink.write_op(SinkWriteOp::Upsert { batch: &rb_no_ver, changed_cols_mask: None }).is_err(),
            "*CollapsingMergeTree must reject Upsert"
        );
        assert!(
            sink.write_op(SinkWriteOp::DeleteByKey(&rb_no_ver)).is_err(),
            "*CollapsingMergeTree must reject DeleteByKey"
        );
    }

    // VersionedCollapsingMergeTree MUST fail closed on BOTH +1 Append AND +1 OrderedChangelog
    // when explicit `ver` column is missing (no silent synthetic version generation!).
    let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec!["http://127.0.0.1:1".into()], "db")).unwrap();
    let mut vcol_sink = ClickHouseSink::new(cli, TableId::new("db", "vt"), vec!["id".into()], eng_vcol)
        .with_server_capabilities(ClickHouseCapabilities::default());
    vcol_sink.begin_epoch("vcol_missing", 1, WriteMode::Append).unwrap();
    assert!(vcol_sink.write_op(SinkWriteOp::Append(&rb_no_ver)).is_err());
    assert!(vcol_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_pos_no_ver)).is_err());

    // When explicit `ver` column IS present, +1/-1 OrderedChangelog succeeds cleanly!
    let with_ver_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ver", DataType::UInt64, false),
    ]));
    let rb_with_ver = RecordBatch::try_new(
        with_ver_schema,
        vec![Arc::new(Int64Array::from(vec![1, 1])), Arc::new(UInt64Array::from(vec![1u64, 2]))],
    )
    .unwrap();
    let cb_with_ver = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 2),
            rb_with_ver,
            None,
            Some(ScalarBuffer::from(vec![-1i32, 1])),
        )
        .unwrap(),
    );
    vcol_sink.begin_epoch("vcol_ok", 2, WriteMode::Upsert).unwrap();
    assert_eq!(vcol_sink.write_op(SinkWriteOp::OrderedChangelog(&cb_with_ver)).unwrap(), 2);
}

#[test]
fn c_p0_4_factory_reconcile_filters_sign_gt_zero_for_collapsing_engines() {
    for (eng_spec, engine_name, cols_tsv) in [
        (
            ClickHouseEngineSpec::CollapsingMergeTree,
            "CollapsingMergeTree",
            "id\tInt64\t1\t1\nsign\tInt8\t0\t0\n",
        ),
        (
            ClickHouseEngineSpec::VersionedCollapsingMergeTree,
            "VersionedCollapsingMergeTree",
            "id\tInt64\t1\t1\nsign\tInt8\t0\t0\n_version\tUInt64\t0\t0\n",
        ),
    ] {
        let queries: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let qs_bg = Arc::clone(&queries);
        let eng_str = engine_name.to_string();
        let cols_str = cols_tsv.to_string();
        let srv = MockHttpServer::start(move |req| {
            let q = String::from_utf8_lossy(&req.body).into_owned();
            qs_bg.lock().unwrap().push(q.clone());
            if q.contains("FROM system.tables") {
                MockResp::bin(200, format!("{eng_str}\tCREATE TABLE t\n").into_bytes())
            } else if q.contains("FROM system.columns") {
                MockResp::bin(200, cols_str.as_bytes().to_vec())
            } else if q.contains("SELECT MIN(`id`), MAX(`id`), count()") {
                MockResp::bin(200, b"1\t10\t2\n".to_vec())
            } else {
                let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
                let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1i64, 10]))]).unwrap();
                let mut ipc = Vec::new();
                let mut w = StreamWriter::try_new(&mut ipc, schema.as_ref()).unwrap();
                w.write(&rb).unwrap();
                w.finish().unwrap();
                MockResp::bin(200, ipc)
            }
        });

        let sink_cfg = SinkConfig::Clickhouse(ClickHouseSinkConfig {
            endpoints: vec![srv.base_url()],
            database: "db".into(),
            table_name: Some("col_tbl".into()),
            user: "default".into(),
            password: None,
            engine: eng_spec,
            sign_column: "sign".into(),
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
            order_by: vec!["id".into()],
            non_replicated_deduplication_window: 1000,
            drop_column_policy: DropPolicySpec::KeepNullable,
            require_exact_once: false,
            connect_timeout_ms: 2000,
            io_timeout_ms: 2000,
            tls: None,
        });
        let tid = TableId::new("db", "col_tbl");
        let mut src = open_sink_as_batch_source(&sink_cfg, &tid, &["id".into()], 1).unwrap();
        let spec: TableSpec = src.table_spec(&tid).unwrap();
        assert_eq!(spec.schema.fields().len(), 1, "internal sign/version columns must be hidden");
        assert_eq!(spec.schema.field(0).name(), "id");

        let (sp, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
        let rows: usize = src.read_split(&spec, &sp).unwrap().map(|r| r.unwrap().payload.num_rows()).sum();
        assert_eq!(rows, 2);

        let pk_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1i64]))],
        )
        .unwrap();
        let _ = src.read_rows_by_pks(&spec, &pk_batch).unwrap().unwrap();

        let recorded = queries.lock().unwrap().clone();
        let min_max_q = recorded.iter().find(|q| q.contains("SELECT MIN(`id`)")).expect("min/max query");
        assert!(min_max_q.contains("FINAL") && min_max_q.contains("`sign` > 0"), "min/max query missing FINAL/`sign` > 0: {min_max_q}");

        let scan_q = recorded
            .iter()
            .find(|q| {
                q.contains("ORDER BY `id`")
                    && q.contains("SETTINGS max_block_size =")
                    && q.contains("FORMAT ArrowStream")
            })
            .expect("scan query");
        assert!(scan_q.contains("FINAL") && scan_q.contains("`sign` > 0"), "scan query missing FINAL/`sign` > 0: {scan_q}");

        let pk_q = recorded.iter().find(|q| q.contains("`id` IN (1)")).expect("pk lookup query");
        assert!(pk_q.contains("FINAL") && pk_q.contains("`sign` > 0"), "pk lookup query missing FINAL/`sign` > 0: {pk_q}");
    }
}
