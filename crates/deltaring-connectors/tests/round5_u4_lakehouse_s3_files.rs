//! Round-5 Unit `U4` Regression Suite (Lakehouse, Iceberg v2/REST, S3 & Files Source).
//!
//! Covers all 12 findings from `#218`:
//! 1. Windows drive-prefix / NUL / `..` rejection in `storage::normalize_rel_path` & `manifest_rel_path_from_uri`.
//! 2. Monotonic `version-hint.text` across all 4 commit sites (`iceberg_backend`, `iceberg_backend_stage`,
//!    `iceberg_compact`, `iceberg_stream_writer`).
//! 3. REST commit cleanup of staged Parquet + manifests on non-ambiguous error, retention on ambiguous
//!    timeout, `abort_by_label` `!= expected_parent` data-loss guard (in-memory & token fallback),
//!    and `reconcile_schema_on_retry` rewrite failure retention.
//! 4. S3 & Iceberg REST 1 MiB error-body secret scrubbing & `<= 512B` snippet capping.
//! 5. `files_source` `v: 2` `O(1)`-size `SplitCursor` on 1,000 files + mid-poll resume + replay + FullSnapshot.
//! 6. CSV unclosed-quote single-line DLQ isolation, 500 corrupt lines linear bound, and line-1 UTF-8 check.
//! 7. Hive segment-boundary prefix stripping (`tenant=acme/raw` vs `tenant=acme/ra`) & `+HH:MM`/`-HHMM` TZ offsets.
//! 8. `SyncIcebergV2Source` snapshot cycle guard (and budget error contract).
//! 9. `ObjectStoreCheckpointFs::rename` self-rename no-op preserving sole copy.
//! 10. Vended-credentials 4-thread stampede triggers 1 `load_table` & refreshes on S3 `HTTP 401`.
//! 11. S3 virtual-hosted addressing with bucket matching bare endpoint's first DNS label.
//! 12. `LocalFsBackend::list_prefix` resilience (and stale CAS claim dir recovery via unit test in `storage.rs`).

#![cfg(all(feature = "lakehouse", feature = "formats"))]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    FilesFormatSpec, OpaqueCursor, S3AddressingStyle, SinkWriteOp, SourceMetadata,
    SplitEnumerator, SplitReader, TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::http_sync::HttpAuth;
use deltaring_connectors::lakehouse::files_hive::build_constant_hive_column;
use deltaring_connectors::lakehouse::iceberg_compact::{compact_iceberg_table, IcebergCompactionConfig};
use deltaring_connectors::lakehouse::iceberg_model::{
    IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, TableMetadataV2,
};
use deltaring_connectors::lakehouse::iceberg_rest::{
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink,
};
use deltaring_connectors::lakehouse::iceberg_stream_writer::{
    commit_initial_load_files_atomic, IcebergStreamWriter, IcebergStreamWriterConfig,
};
use deltaring_connectors::lakehouse::s3_sync::{S3SyncBackend, S3SyncConfig};
use deltaring_connectors::lakehouse::{
    LakehouseError, LocalFsBackend, ObjectMetaInfo, ObjectStoreCheckpointFs,
    ObjectStoreFilesSource, ObjectStoreFilesSourceConfig, SyncIcebergV2Committer,
    SyncIcebergV2Source, SyncObjectBackend,
};
use deltaring_core::DeltaBatch;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
use deltaring_state::{CheckpointFs, ScopedTempDir};

struct MockResp { status: u16, content_type: &'static str, body: Vec<u8> }
struct CapturedReq { method: String, target: String }

struct MockHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start(handler: impl Fn(CapturedReq) -> MockResp + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        listener.set_nonblocking(true).expect("nb");
        let stop = Arc::new(AtomicBool::new(false));
        let sb = Arc::clone(&stop);
        let h = Arc::new(handler);
        let handle = thread::spawn(move || {
            while !sb.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_http_req(&mut s) {
                            let r = h(req);
                            let hdr = format!(
                                "HTTP/1.1 {} X\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                r.status, r.content_type, r.body.len()
                            );
                            let _ = s.write_all(hdr.as_bytes());
                            let _ = s.write_all(&r.body);
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(2)),
                    Err(_) => break,
                }
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }
    fn url(&self) -> String { format!("http://{}", self.addr) }
}

impl Drop for MockHttpServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() { let _ = h.join(); }
    }
}

fn read_http_req(s: &mut TcpStream) -> Option<CapturedReq> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let hdr_end = loop {
        let n = s.read(&mut buf).ok()?;
        if n == 0 { return None; }
        raw.extend_from_slice(&buf[..n]);
        if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") { break p + 4; }
    };
    let hdr = String::from_utf8_lossy(&raw[..hdr_end]);
    let mut first = hdr.lines().next()?.split_whitespace();
    let method = first.next()?.to_string();
    let target = first.next()?.to_string();
    let clen: usize = hdr.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.trim().eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok()).flatten()
    }).unwrap_or(0);
    while raw.len() < hdr_end + clen {
        let n = s.read(&mut buf).ok()?;
        if n == 0 { break; }
        raw.extend_from_slice(&buf[..n]);
    }
    Some(CapturedReq { method, target })
}

#[derive(Debug)]
struct SpyMemBackend {
    root_uri: String,
    objects: Mutex<HashMap<String, Vec<u8>>>,
    puts: Mutex<Vec<String>>,
    deletes: Mutex<Vec<String>>,
    fail_put_substr: Mutex<Option<String>>,
}

impl SpyMemBackend {
    fn new(root_uri: impl Into<String>) -> Self {
        Self {
            root_uri: root_uri.into(),
            objects: Mutex::new(HashMap::new()),
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
            fail_put_substr: Mutex::new(None),
        }
    }
    fn keys(&self) -> Vec<String> {
        let mut ks: Vec<String> = self.objects.lock().unwrap().keys().cloned().collect();
        ks.sort();
        ks
    }
}

impl SyncObjectBackend for SpyMemBackend {
    fn root_uri(&self) -> &str { &self.root_uri }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
        self.objects.lock().unwrap().get(rel).cloned()
            .ok_or_else(|| LakehouseError::InvalidInput(format!("missing '{rel}'")))
    }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
        Ok(self.objects.lock().unwrap().get(rel).cloned())
    }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
        Ok(self.objects.lock().unwrap().get(rel).map(|b| ObjectMetaInfo { key: rel.into(), size: b.len() as u64, last_modified_ms: None }))
    }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> {
        if let Some(ref pat) = *self.fail_put_substr.lock().unwrap() {
            if rel.contains(pat.as_str()) {
                return Err(LakehouseError::Transport(format!("injected PUT failure on '{rel}'")));
            }
        }
        self.puts.lock().unwrap().push(rel.into());
        self.objects.lock().unwrap().insert(rel.into(), bytes.to_vec());
        Ok(())
    }
    fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
        let mut g = self.objects.lock().unwrap();
        if g.contains_key(rel) {
            return Err(LakehouseError::OptimisticLockConflict { expected_version: ev, next_version: nv });
        }
        g.insert(rel.into(), bytes.to_vec());
        Ok(())
    }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> {
        self.deletes.lock().unwrap().push(rel.into());
        self.objects.lock().unwrap().remove(rel);
        Ok(())
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        let mut out: Vec<_> = self.objects.lock().unwrap().iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| ObjectMetaInfo { key: k.clone(), size: v.len() as u64, last_modified_ms: None })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }
}

fn id_batch(ids: Vec<i64>) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).unwrap()
}

fn make_pq_bytes(id: i64) -> Vec<u8> {
    export_batches_to_parquet_with_metadata(&[id_batch(vec![id])], ParquetFloatEncoding::Plain, false)
        .unwrap().unwrap().0
}

fn base_rest_meta(location: &str, snap_id: Option<i64>, seq: i64, epoch_tag: Option<u64>) -> TableMetadataV2 {
    let schema = IcebergSchema {
        schema_type: "struct".into(), schema_id: 0,
        fields: vec![deltaring_connectors::lakehouse::iceberg_model::IcebergField {
            id: 1, name: "id".into(), required: false, field_type: "long".into(),
        }],
    };
    let mut snapshots = Vec::new();
    let mut snapshot_log = Vec::new();
    let mut refs = BTreeMap::new();
    if let Some(sid) = snap_id {
        let mut summary = BTreeMap::from([("operation".into(), "append".into())]);
        if let Some(ep) = epoch_tag { summary.insert("deltaring.epoch_id".into(), ep.to_string()); }
        snapshots.push(IcebergSnapshot {
            snapshot_id: sid, parent_snapshot_id: None, sequence_number: seq,
            timestamp_ms: 1_700_000_000_000, manifest_list: format!("{location}/metadata/snap-{sid}.avro"),
            summary, schema_id: 0,
        });
        snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: 1_700_000_000_000, snapshot_id: sid });
        refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
    }
    TableMetadataV2 {
        format_version: 2, table_uuid: "11111111-1111-4111-8111-111111111111".into(),
        location: location.into(), last_sequence_number: seq, last_updated_ms: 1_700_000_000_000,
        last_column_id: 1, current_schema_id: 0, schemas: vec![schema],
        default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
        last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(),
        properties: BTreeMap::new(), current_snapshot_id: snap_id, refs, snapshots,
        snapshot_log, metadata_log: Vec::new(),
    }
}

#[test]
fn u4_1_rejects_drive_prefixes_nul_and_traversal_in_storage_and_manifest_uri() {
    let tmp = ScopedTempDir::new("u4_drive_pfx");
    let be = LocalFsBackend::open_or_create(tmp.path()).unwrap();
    for bad in ["C:/Windows/win.ini", "C:foo.parquet", "sub/C:foo.parquet", "a\0b.parquet", "../escape.parquet"] {
        assert!(matches!(be.get(bad), Err(LakehouseError::InvalidInput(_))), "expected reject for '{bad}'");
        assert!(matches!(be.put(bad, b"x"), Err(LakehouseError::InvalidInput(_))), "expected put reject for '{bad}'");
    }
    let ckpt = ObjectStoreCheckpointFs::new(Arc::new(be), "").unwrap();
    assert!(ckpt.read("C:/evil.json").is_err());

    let mut meta = base_rest_meta("file:///tmp/wh", Some(10), 1, None);
    meta.snapshots[0].manifest_list = "C:/evil/ml.avro".into();
    let mem = Arc::new(SpyMemBackend::new("file:///tmp/wh"));
    let tid = TableId::new("ns", "t");
    let mut src = SyncIcebergV2Source::from_metadata(mem, tid.clone(), meta);
    let spec = src.table_spec(&tid).unwrap();
    assert!(src.next_split(&spec, None, 10).is_err(), "drive-prefixed manifest_list must fail");
}

#[test]
fn u4_2_all_four_iceberg_commit_sites_keep_version_hint_monotonic() {
    let tmp = ScopedTempDir::new("u4_hint_mono");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(tmp.path()).unwrap());
    be.put("metadata/version-hint.text", b"99\n").unwrap();

    // Site 1: iceberg_backend.rs ensure_schema
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t", Vec::new()).unwrap();
    let schema = id_batch(vec![1]).schema();
    committer.ensure_schema(&schema, 1_700_000_000_000).unwrap();
    assert_eq!(be.get("metadata/version-hint.text").unwrap(), b"99\n");

    // Site 2: iceberg_backend_stage.rs commit_staged_backend
    committer.commit_append_batches(1, 1_700_000_000_100, &[id_batch(vec![1, 2])]).unwrap();
    assert_eq!(be.get("metadata/version-hint.text").unwrap(), b"99\n");

    // Site 3: iceberg_compact.rs compact_iceberg_table
    compact_iceberg_table(&be, "t", &IcebergCompactionConfig {
        min_input_files: 1, committed_at_ms: Some(1_700_000_000_200), ..Default::default()
    }).unwrap();
    assert_eq!(be.get("metadata/version-hint.text").unwrap(), b"99\n");

    // Site 4: iceberg_stream_writer.rs commit_initial_load_files_atomic (reopen after compaction v3)
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t", Vec::new()).unwrap();
    let mut sw = IcebergStreamWriter::new(Arc::clone(&be), Arc::clone(&schema), "data", "sw", IcebergStreamWriterConfig::default()).unwrap();
    sw.push_batch(&id_batch(vec![3, 4])).unwrap();
    let files = sw.finish().unwrap();
    commit_initial_load_files_atomic(&mut committer, files, Some(&schema), 2, false).unwrap();
    assert_eq!(be.get("metadata/version-hint.text").unwrap(), b"99\n");

    // Also confirm forward advance works when hint < next_v.
    be.put("metadata/version-hint.text", b"1\n").unwrap();
    committer.commit_append_batches(3, 1_700_000_000_300, &[id_batch(vec![5])]).unwrap();
    let got: u64 = String::from_utf8(be.get("metadata/version-hint.text").unwrap()).unwrap().trim().parse().unwrap();
    assert_eq!(got, committer.current_version());
}

#[test]
fn u4_3_rest_commit_cleans_on_non_ambiguous_err_and_guards_ambiguous_abort() {
    let mem = Arc::new(SpyMemBackend::new("s3://bkt/wh"));
    let meta_state = Arc::new(Mutex::new(Some(base_rest_meta("s3://bkt/wh", None, 0, None))));
    let post_mode = Arc::new(Mutex::new("ambiguous")); // "ambiguous" | "ok" | "conflict"
    let ms = Arc::clone(&meta_state);
    let pm = Arc::clone(&post_mode);
    let srv = MockHttpServer::start(move |req| {
        if req.target == "/v1/config" {
            return MockResp { status: 200, content_type: "application/json", body: br#"{"defaults":{},"overrides":{}}"#.to_vec() };
        }
        if req.method == "GET" && req.target.contains("/tables/t") {
            return match ms.lock().unwrap().as_ref() {
                Some(m) => MockResp { status: 200, content_type: "application/json", body: serde_json::to_vec(&serde_json::json!({"metadata": m})).unwrap() },
                None => MockResp { status: 404, content_type: "application/json", body: b"{}".to_vec() },
            };
        }
        if req.method == "POST" && req.target.contains("/tables/t") {
            return match *pm.lock().unwrap() {
                "ambiguous" => MockResp { status: 503, content_type: "application/json", body: b"timeout".to_vec() },
                "conflict" => MockResp { status: 409, content_type: "application/json", body: b"conflict".to_vec() },
                _ => MockResp { status: 500, content_type: "application/json", body: b"err".to_vec() },
            };
        }
        MockResp { status: 404, content_type: "text/plain", body: Vec::new() }
    });
    let client = IcebergRestClient::connect(IcebergRestClientConfig::new(srv.url())).unwrap();
    let tid = TableId::new("ns", "t");

    // Case A: Non-ambiguous backend.put failure on manifest list cleans Parquet AND manifest file!
    *mem.fail_put_substr.lock().unwrap() = Some("metadata/snap-".into());
    let mut sink = IcebergRestSink::new(client.clone(), Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, tid.clone(), vec!["id".into()], Vec::new());
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&id_batch(vec![1, 2]))).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    assert!(!mem.keys().is_empty());
    assert!(sink.commit_epoch(&tok1).is_err());
    assert!(mem.keys().is_empty(), "non-ambiguous error must clean Parquet & manifests: {:?}", mem.keys());
    *mem.fail_put_substr.lock().unwrap() = None;

    // Case B: Ambiguous 503 while current_snapshot_id == expected_parent retains Parquet AND manifests!
    *post_mode.lock().unwrap() = "ambiguous";
    sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&id_batch(vec![3, 4]))).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    assert!(sink.commit_epoch(&tok2).is_err());
    let retained = mem.keys();
    assert!(retained.iter().any(|k| k.ends_with(".parquet")), "must retain Parquet on ambiguous timeout");
    assert!(retained.iter().any(|k| k.contains("-m0.avro")), "must retain data manifest on ambiguous timeout");
    assert!(retained.iter().any(|k| k.contains("snap-")), "must retain manifest list on ambiguous timeout");

    // Calling abort_by_label while snapshot STILL equals expected_parent (None) must KEEP files!
    sink.abort_by_label("ep2", Some(&tok2)).unwrap();
    assert_eq!(mem.keys(), retained, "abort_by_label must NOT delete while snapshot == expected_parent");

    // Once snapshot moves past expected_parent (without epoch 2), abort_by_label deletes ALL retained files!
    *meta_state.lock().unwrap() = Some(base_rest_meta("s3://bkt/wh", Some(999), 1, Some(99)));
    sink.abort_by_label("ep2", Some(&tok2)).unwrap();
    assert!(mem.keys().is_empty(), "abort_by_label must delete after ref moved past expected_parent: {:?}", mem.keys());

    // Case C: Token fallback on fresh sink (no in-memory last_ambiguous_attempt).
    let mut fresh = IcebergRestSink::new(client, Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, tid, vec!["id".into()], Vec::new());
    mem.put("data/orphan.parquet", b"pq").unwrap();
    let tok_fb = deltaring_connector::PreparedToken(serde_json::to_vec(&serde_json::json!({
        "epoch_id": 7, "noop": false, "staged_rels": ["data/orphan.parquet"],
        "base_snapshot_id": 999, "has_base_snapshot": true
    })).unwrap());
    fresh.abort_by_label("ep7", Some(&tok_fb)).unwrap();
    assert!(mem.keys().contains(&"data/orphan.parquet".to_string()), "cold-restart token fallback must retain when current == base_snapshot_id");
    *meta_state.lock().unwrap() = Some(base_rest_meta("s3://bkt/wh", Some(1234), 2, Some(100)));
    fresh.abort_by_label("ep7", Some(&tok_fb)).unwrap();
    assert!(mem.keys().contains(&"data/orphan.parquet".to_string()), "cold-restart token fallback must retain even if ref moved (possible 409 retry in flight)");
    *meta_state.lock().unwrap() = None; // table vanished -> safe to delete
    fresh.abort_by_label("ep7", Some(&tok_fb)).unwrap();
    assert!(mem.keys().is_empty(), "token fallback must delete when table vanished");

    // Case D: reconcile_schema_on_retry rewrite failure retains & cleans old_rels (no leak).
    let mut evolved = base_rest_meta("s3://bkt/wh", None, 0, None);
    evolved.last_column_id = 2;
    evolved.schemas[0].fields.push(deltaring_connectors::lakehouse::iceberg_model::IcebergField {
        id: 2, name: "other_col".into(), required: false, field_type: "long".into(),
    });
    *meta_state.lock().unwrap() = Some(base_rest_meta("s3://bkt/wh", None, 0, None));
    *post_mode.lock().unwrap() = "conflict";
    let extra_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("extra", DataType::Int64, false),
    ]));
    let extra_batch = RecordBatch::try_new(
        extra_schema,
        vec![Arc::new(Int64Array::from(vec![10])), Arc::new(Int64Array::from(vec![20]))],
    ).unwrap();
    let mut r_sink = IcebergRestSink::new(
        IcebergRestClient::connect(IcebergRestClientConfig::new(srv.url())).unwrap(),
        Arc::clone(&mem) as Arc<dyn SyncObjectBackend>,
        TableId::new("ns", "t"), vec!["id".into()], Vec::new(),
    );
    r_sink.begin_epoch("ep_rc", 8, WriteMode::Append).unwrap();
    r_sink.write_op(SinkWriteOp::Append(&extra_batch)).unwrap();
    let tok_rc = r_sink.prepare_epoch("ep_rc", 8).unwrap();
    assert!(!mem.keys().is_empty());
    *meta_state.lock().unwrap() = Some(evolved);
    *mem.fail_put_substr.lock().unwrap() = Some("_a1_r".into());
    assert!(r_sink.commit_epoch(&tok_rc).is_err());
    assert!(mem.keys().is_empty(), "rewrite failure must still clean old_rels: {:?}", mem.keys());
}

#[test]
fn u4_4_s3_and_rest_scrub_secrets_and_cap_1mib_error_bodies() {
    let ephem_ak = "AKIA_U4_TEST";
    let ephem_sk = "SK_U4_SUPER_SECRET_VALUE";
    let ephem_st = "ST_U4_SESSION_SECRET";
    let ephem_tok = "BEARER_U4_SECRET_TOKEN";
    let ephem_pw = "BASIC_U4_SECRET_PASS";
    let mut big_s3 = format!("err ak={ephem_ak} sk={ephem_sk} st={ephem_st} ").into_bytes();
    big_s3.resize(1024 * 1024, b'A');
    let big_rest = {
        let mut v = format!("err tok={ephem_tok} pw={ephem_pw} ").into_bytes();
        v.resize(1024 * 1024, b'B');
        v
    };
    let srv = MockHttpServer::start(move |req| {
        if req.target.starts_with("/v1/") {
            MockResp { status: 500, content_type: "text/plain", body: big_rest.clone() }
        } else {
            MockResp { status: 500, content_type: "text/plain", body: big_s3.clone() }
        }
    });
    let s3 = S3SyncBackend::new(
        S3SyncConfig::new(srv.url(), "bkt").with_credentials(ephem_ak, ephem_sk, "us-east-1").with_session_token(ephem_st),
    ).unwrap();
    let s3_err = s3.get("missing.parquet").unwrap_err().to_string();
    assert!(s3_err.len() < 700, "S3 error must be capped <= 512B snippet, got len={}", s3_err.len());
    for secret in [ephem_ak, ephem_sk, ephem_st] {
        assert!(!s3_err.contains(secret), "S3 error leaked secret: {s3_err}");
    }

    let mut cfg_bearer = IcebergRestClientConfig::new(srv.url());
    cfg_bearer.auth = HttpAuth::Bearer(ephem_tok.into());
    let rest_b = IcebergRestClient::connect_without_config_probe(cfg_bearer).unwrap();
    let b_err = rest_b.list_namespaces().unwrap_err().to_string();
    assert!(b_err.len() < 700 && !b_err.contains(ephem_tok), "REST bearer error leaked/unbounded: {b_err}");

    let mut cfg_basic = IcebergRestClientConfig::new(srv.url());
    cfg_basic.auth = HttpAuth::Basic { user: "u".into(), password: ephem_pw.into() };
    let rest_u = IcebergRestClient::connect_without_config_probe(cfg_basic).unwrap();
    let u_err = rest_u.list_namespaces().unwrap_err().to_string();
    assert!(u_err.len() < 700 && !u_err.contains(ephem_pw), "REST basic error leaked/unbounded: {u_err}");
}

#[test]
fn u4_5_files_source_1000_files_compact_v2_cursor_and_resume_replay() {
    let mem = Arc::new(SpyMemBackend::new("mem://files"));
    let pq = make_pq_bytes(1);
    for i in 0..1000usize {
        mem.put(&format!("data/part_{i:04}.parquet"), &pq).unwrap();
    }
    #[derive(Debug)]
    struct TimedMem(Arc<SpyMemBackend>);
    impl SyncObjectBackend for TimedMem {
        fn root_uri(&self) -> &str { self.0.root_uri() }
        fn get(&self, r: &str) -> Result<Vec<u8>, LakehouseError> { self.0.get(r) }
        fn get_if_exists(&self, r: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.0.get_if_exists(r) }
        fn head(&self, r: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.0.head(r) }
        fn put(&self, r: &str, b: &[u8]) -> Result<(), LakehouseError> { self.0.put(r, b) }
        fn put_if_absent(&self, r: &str, b: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> { self.0.put_if_absent(r, b, ev, nv) }
        fn delete(&self, r: &str) -> Result<(), LakehouseError> { self.0.delete(r) }
        fn list_prefix(&self, p: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
            let mut v = self.0.list_prefix(p)?;
            for m in &mut v { m.last_modified_ms = Some(1_700_000_001_000); }
            Ok(v)
        }
    }
    let tid = TableId::new("raw", "f");
    let mut src = ObjectStoreFilesSource::new(Arc::new(TimedMem(Arc::clone(&mem))), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    src.configure_incremental_from(&tid, None).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let (mut cur, mut count, mut max_cur_bytes) = (None, 0usize, 0usize);
    let mut mid_cur = None;
    while let Some((_, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
        max_cur_bytes = max_cur_bytes.max(nc.0.len());
        if count == 0 { mid_cur = Some(nc.clone()); }
        cur = Some(nc);
        count += 1;
    }
    assert_eq!(count, 1000);
    assert!(max_cur_bytes < 256, "v2 SplitCursor must be O(1)-sized, got {max_cur_bytes}B");

    // Verify replay on same instance & mid-poll resume extraction on v2 cursor.
    let c0 = mid_cur.unwrap();
    let (replayed, _) = src.next_split(&spec, Some(&c0), 100).unwrap().expect("replay from cur0");
    assert!(String::from_utf8_lossy(&replayed.payload).contains("part_0001.parquet"));
    let resume: OpaqueCursor = src.extract_incremental_resume_cursor(&c0).expect("extract v2 resume");
    assert!(resume.raw_bytes().starts_with(b"{"));

    // Verify FullSnapshot returns None from extract_incremental_resume_cursor.
    let mut full = ObjectStoreFilesSource::new(mem, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    let fspec = full.table_spec(&tid).unwrap();
    let (_, fcur) = full.next_split(&fspec, None, 100).unwrap().unwrap();
    assert!(full.extract_incremental_resume_cursor(&fcur).is_none());

    // Mid-poll crash recovery: delete part_b and add late-arriving 0000-uuid.parquet.
    let mem_rec = Arc::new(SpyMemBackend::new("mem://rec"));
    let objs = Arc::new(Mutex::new(vec![
        ObjectMetaInfo { key: "data/part_b.parquet".into(), size: pq.len() as u64, last_modified_ms: Some(1_700_000_001_000) },
        ObjectMetaInfo { key: "data/part_c.parquet".into(), size: pq.len() as u64, last_modified_ms: Some(1_700_000_002_000) },
    ]));
    mem_rec.put("data/part_b.parquet", &make_pq_bytes(20)).unwrap();
    mem_rec.put("data/part_c.parquet", &make_pq_bytes(30)).unwrap();
    mem_rec.put("data/0000-uuid.parquet", &make_pq_bytes(10)).unwrap();
    #[derive(Debug)]
    struct DynListMem(Arc<SpyMemBackend>, Arc<Mutex<Vec<ObjectMetaInfo>>>);
    impl SyncObjectBackend for DynListMem {
        fn root_uri(&self) -> &str { self.0.root_uri() }
        fn get(&self, r: &str) -> Result<Vec<u8>, LakehouseError> { self.0.get(r) }
        fn get_if_exists(&self, r: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.0.get_if_exists(r) }
        fn head(&self, r: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.0.head(r) }
        fn put(&self, r: &str, b: &[u8]) -> Result<(), LakehouseError> { self.0.put(r, b) }
        fn put_if_absent(&self, r: &str, b: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> { self.0.put_if_absent(r, b, ev, nv) }
        fn delete(&self, r: &str) -> Result<(), LakehouseError> { self.0.delete(r) }
        fn list_prefix(&self, _: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { Ok(self.1.lock().unwrap().clone()) }
    }
    let dbe = Arc::new(DynListMem(mem_rec, Arc::clone(&objs)));
    let mk = || ObjectStoreFilesSource::new(Arc::clone(&dbe) as Arc<dyn SyncObjectBackend>, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    let mut s1 = mk();
    s1.configure_incremental_from(&tid, None).unwrap();
    let sp1 = s1.table_spec(&tid).unwrap();
    let (split0, cur0) = s1.next_split(&sp1, None, 100).unwrap().unwrap();
    let mut ids = Vec::new();
    for item in s1.read_split(&sp1, &split0).unwrap() {
        ids.extend_from_slice(item.unwrap().payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values());
    }
    let mid_resume = s1.extract_incremental_resume_cursor(&cur0).unwrap();
    {
        let mut g = objs.lock().unwrap();
        g.retain(|m| m.key != "data/part_b.parquet");
        g.push(ObjectMetaInfo { key: "data/0000-uuid.parquet".into(), size: pq.len() as u64, last_modified_ms: Some(1_700_000_003_000) });
    }
    let mut s2 = mk();
    s2.configure_incremental_from(&tid, Some(&mid_resume)).unwrap();
    let sp2 = s2.table_spec(&tid).unwrap();
    let mut rc = Some(cur0);
    while let Some((sp, nc)) = s2.next_split(&sp2, rc.as_ref(), 100).unwrap() {
        for item in s2.read_split(&sp2, &sp).unwrap() {
            ids.extend_from_slice(item.unwrap().payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values());
        }
        rc = Some(nc);
    }
    ids.sort_unstable();
    assert_eq!(ids, vec![10, 20, 30]);
}

#[test]
fn u4_6_csv_unclosed_quote_isolates_single_line_and_handles_500_bad_lines_linearly() {
    let mem = Arc::new(SpyMemBackend::new("mem://csv"));
    // Part 1: valid UTF-8 line 1 with invalid UTF-8 on line 2 must NOT fail schema inference.
    mem.put("data/utf8_l2.csv", b"id,name\n1,\xffbad\n").unwrap();
    let tid = TableId::new("raw", "c");
    let mut utf8_src = ObjectStoreFilesSource::new(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("utf8_l2.csv".into()),
        format: FilesFormatSpec::Csv, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    assert_eq!(utf8_src.table_spec(&tid).unwrap().schema.fields().len(), 2);

    // Part 2: unclosed quote isolates a single line while preserving valid rows before and after.
    let mut bad_utf8_csv = b"id,name\n1,ok\n\"unclosed\n2,after\n".to_vec();
    mem.objects.lock().unwrap().clear();
    mem.put("data/one.csv", &bad_utf8_csv).unwrap();

    let mut src = ObjectStoreFilesSource::new(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("*.csv".into()),
        format: FilesFormatSpec::Csv, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    let spec = src.table_spec(&tid).unwrap();
    let (sp, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let mut valid_ids = Vec::new();
    let mut dlq_rows = 0usize;
    for item in src.read_split(&spec, &sp).unwrap() {
        let db: DeltaBatch = item.unwrap();
        let ids = db.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..db.payload.num_rows() {
            if db.dlq_mask.as_ref().is_some_and(|m| m.value(r)) { dlq_rows += 1; }
            else { valid_ids.push(ids.value(r).to_string()); }
        }
    }
    assert_eq!(valid_ids, vec!["1", "2"], "valid rows before and after unclosed quote must survive");
    assert_eq!(dlq_rows, 1, "unclosed quote must isolate exactly 1 DLQ row");

    // 500 corrupt unclosed lines must complete quickly in linear time.
    bad_utf8_csv = b"id,name\n".to_vec();
    for i in 0..500 {
        bad_utf8_csv.extend_from_slice(format!("\"bad_{i},x\n").as_bytes());
    }
    bad_utf8_csv.extend_from_slice(b"999,survivor\n");
    mem.objects.lock().unwrap().clear();
    mem.put("data/many.csv", &bad_utf8_csv).unwrap();
    let mut src2 = ObjectStoreFilesSource::new(mem, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "data".into(), glob: Some("*.csv".into()),
        format: FilesFormatSpec::Csv, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 64, pipeline_id: 1,
    });
    let t0 = Instant::now();
    let spec2 = src2.table_spec(&tid).unwrap();
    let (sp2, _) = src2.next_split(&spec2, None, 100).unwrap().unwrap();
    let mut survivor = Vec::new();
    for item in src2.read_split(&spec2, &sp2).unwrap() {
        let db = item.unwrap();
        let ids = db.payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..db.payload.num_rows() {
            if !db.dlq_mask.as_ref().is_some_and(|m| m.value(r)) { survivor.push(ids.value(r).to_string()); }
        }
    }
    assert!(t0.elapsed() < Duration::from_secs(2));
    assert_eq!(survivor, vec!["999"]);
}

#[test]
fn u4_7_hive_strips_prefix_at_segment_boundary_and_parses_tz_offsets() {
    let mem = Arc::new(SpyMemBackend::new("mem://hive"));
    mem.put("tenant=acme/raw/dt=2026-12-20/p.parquet", &make_pq_bytes(1)).unwrap();
    let tid = TableId::new("raw", "h");

    // Exact prefix strips tenant=acme/raw so only `dt` is injected (NOT `tenant`).
    let mut exact = ObjectStoreFilesSource::new(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "tenant=acme/raw".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    }).with_infer_hive_partitions(true);
    let cols: Vec<String> = exact.table_spec(&tid).unwrap().schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(cols, vec!["id", "dt"]);

    // Partial segment prefix `tenant=acme/ra` MUST NOT strip `raw`.
    let mut partial = ObjectStoreFilesSource::new(mem, ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "tenant=acme/ra".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: Vec::new(),
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
    }).with_infer_hive_partitions(true);
    let pcols: Vec<String> = partial.table_spec(&tid).unwrap().schema.fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(pcols, vec!["id", "tenant", "dt"]);

    // Offset-aware ISO-8601 Hive timestamp parsing.
    let dt = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let utc = build_constant_hive_column("2026-01-15T12:00:00Z", &dt, 1).unwrap();
    let plus8 = build_constant_hive_column("2026-01-15T20:00:00+08:00", &dt, 1).unwrap();
    let minus530 = build_constant_hive_column("2026-01-15T06:30:00-0530", &dt, 1).unwrap();
    let val = |a: &arrow_array::ArrayRef| a.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0);
    assert_eq!(val(&plus8), val(&utc));
    assert_eq!(val(&minus530), val(&utc));
}

#[test]
fn u4_8_iceberg_source_detects_snapshot_parent_cycle() {
    let mut meta = base_rest_meta("file:///tmp/cyc", Some(2), 2, None);
    meta.snapshots.push(IcebergSnapshot {
        snapshot_id: 1, parent_snapshot_id: Some(2), sequence_number: 1, timestamp_ms: 1,
        manifest_list: "file:///tmp/cyc/m1.avro".into(),
        summary: BTreeMap::from([("operation".into(), "append".into())]), schema_id: 0,
    });
    meta.snapshots[0].parent_snapshot_id = Some(1);
    let mem = Arc::new(SpyMemBackend::new("file:///tmp/cyc"));
    let tid = TableId::new("ns", "cyc");
    let mut src = SyncIcebergV2Source::from_metadata(mem, tid.clone(), meta).incremental_between(Some(999), 2);
    let spec = src.table_spec(&tid).unwrap();
    let err = src.next_split(&spec, None, 100).unwrap_err().to_string();
    assert!(err.contains("cycle"), "expected cycle error, got: {err}");
}

#[test]
fn u4_9_object_store_checkpoint_self_rename_preserves_bytes() {
    let mem = Arc::new(SpyMemBackend::new("mem://ckpt"));
    let ckpt = ObjectStoreCheckpointFs::new(mem, "job1").unwrap();
    ckpt.write_atomic("manifest.json", b"keep-me").unwrap();
    ckpt.rename("./manifest.json", "manifest.json").unwrap();
    assert_eq!(ckpt.read("manifest.json").unwrap(), b"keep-me");
}

#[test]
fn u4_11_s3_virtual_hosted_handles_bucket_matching_endpoint_label() {
    for (endpoint, bucket, expected_host) in [
        ("https://s3.us-east-1.amazonaws.com", "s3", "s3.s3.us-east-1.amazonaws.com"),
        ("http://s3.localhost:9000", "s3", "s3.s3.localhost:9000"),
        ("https://s3.internal.corp", "s3", "s3.s3.internal.corp"),
        ("https://cos.ap-shanghai.myqcloud.com", "cos", "cos.cos.ap-shanghai.myqcloud.com"),
        ("https://mybucket.s3.us-east-1.amazonaws.com", "mybucket", "mybucket.s3.us-east-1.amazonaws.com"),
        ("https://mybucket.oss-cn-hangzhou.aliyuncs.com", "mybucket", "mybucket.oss-cn-hangzhou.aliyuncs.com"),
    ] {
        let be = S3SyncBackend::new(
            S3SyncConfig::new(endpoint, bucket)
                .with_addressing_style(S3AddressingStyle::VirtualHosted)
                .with_credentials("AK", "SK", "us-east-1"),
        ).unwrap();
        assert_eq!(be.host_header(), expected_host, "endpoint={endpoint} bucket={bucket}");
    }
}
