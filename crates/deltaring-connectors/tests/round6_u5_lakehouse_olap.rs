//! Round-6 Unit `U5` Regression Suite (Lakehouse, Files/CSV, Iceberg REST, BigQuery, Snowflake, OLAP & ClickHouse).

#![cfg(all(feature = "lakehouse", feature = "cloud_dw", feature = "olap", feature = "formats"))]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    with_logical_type, BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig,
    BigQueryWriteStrategy, ColumnEvolution, FilesFormatSpec, LogicalType, RedactedString,
    SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitCursor, SplitEnumerator, SplitReader,
    TableId, TableSchemaPlan, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::bigquery::BigQueryClient;
use deltaring_connectors::clickhouse::{ClickHouseClientConfig, ClickHouseHttpClient};
use deltaring_connectors::http_sync::{HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient};
use deltaring_connectors::lakehouse::iceberg_model::{
    IcebergField, IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotRef,
    TableMetadataV2,
};
use deltaring_connectors::lakehouse::iceberg_rest::{
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink,
};
use deltaring_connectors::lakehouse::iceberg_rest_auth::{OAuth2ClientConfig, RestAuthProvider};
use deltaring_connectors::lakehouse::{
    LakehouseError, ObjectMetaInfo, ObjectStoreCheckpointFs, ObjectStoreFilesSource,
    ObjectStoreFilesSourceConfig, SyncObjectBackend,
};
use deltaring_connectors::olap::{render_olap_alter_table_sql, OlapDialect};
use deltaring_connectors::snowflake::sql::{
    render_direct_merge_sql, render_evolve_table_sql_with_schema, render_stage_merge_sql,
};
use deltaring_core::DeltaBatch;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};
use deltaring_state::CheckpointFs;
use serde_json::json;

struct MockResp { status: u16, content_type: &'static str, headers: Vec<(String, String)>, body: Vec<u8> }
impl MockResp {
    fn ok_json(body: Vec<u8>) -> Self { Self { status: 200, content_type: "application/json", headers: Vec::new(), body } }
    fn text(status: u16, body: impl Into<Vec<u8>>) -> Self { Self { status, content_type: "text/plain", headers: Vec::new(), body: body.into() } }
}
struct CapturedReq { method: String, target: String, headers: BTreeMap<String, String>, body: Vec<u8> }

struct MockHttpServer { addr: SocketAddr, stop: Arc<AtomicBool>, handle: Option<thread::JoinHandle<()>> }
impl MockHttpServer {
    fn start(handler: impl Fn(CapturedReq) -> MockResp + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        listener.set_nonblocking(true).expect("nb");
        let stop = Arc::new(AtomicBool::new(false));
        let (sb, h) = (Arc::clone(&stop), Arc::new(handler));
        let handle = thread::spawn(move || {
            while !sb.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
                        if let Some(req) = read_http_req(&mut s) {
                            let r = h(req);
                            let mut hdr = format!(
                                "HTTP/1.1 {} X\r\nContent-Type: {}\r\nContent-Length: {}\r\n",
                                r.status, r.content_type, r.body.len()
                            );
                            for (k, v) in &r.headers { hdr.push_str(&format!("{k}: {v}\r\n")); }
                            hdr.push_str("Connection: close\r\n\r\n");
                            let _ = s.write_all(hdr.as_bytes());
                            let _ = s.write_all(&r.body);
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(2)),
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
    let (mut buf, mut tmp) = (Vec::new(), [0u8; 4096]);
    let hdr_end = loop {
        let n = s.read(&mut tmp).ok()?;
        if n == 0 { return None; }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break pos + 4; }
    };
    let head = String::from_utf8_lossy(&buf[..hdr_end - 4]).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next()?;
    let mut parts = first.split_whitespace();
    let (method, target) = (parts.next()?.to_string(), parts.next()?.to_string());
    let mut headers = BTreeMap::new();
    for l in lines {
        if let Some((k, v)) = l.split_once(':') { headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string()); }
    }
    let cl: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    while buf.len() < hdr_end + cl {
        let n = s.read(&mut tmp).ok()?;
        if n == 0 { break; }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body = buf[hdr_end..buf.len().min(hdr_end + cl)].to_vec();
    Some(CapturedReq { method, target, headers, body })
}

#[derive(Debug)]
struct DynMemBackend {
    root: String,
    objects: Mutex<HashMap<String, Vec<u8>>>,
    metas: Mutex<Vec<ObjectMetaInfo>>,
    delete_err: Mutex<Option<String>>,
    delete_not_found: AtomicBool,
}
impl DynMemBackend {
    fn new(root: &str) -> Self {
        Self { root: root.into(), objects: Mutex::new(HashMap::new()), metas: Mutex::new(Vec::new()), delete_err: Mutex::new(None), delete_not_found: AtomicBool::new(false) }
    }
    fn put_with_mtime(&self, key: &str, bytes: Vec<u8>, mtime_ms: Option<i64>) {
        let sz = bytes.len() as u64;
        self.objects.lock().unwrap().insert(key.to_string(), bytes);
        let mut ms = self.metas.lock().unwrap();
        ms.retain(|m| m.key != key);
        ms.push(ObjectMetaInfo { key: key.to_string(), size: sz, last_modified_ms: mtime_ms });
    }
}
impl SyncObjectBackend for DynMemBackend {
    fn root_uri(&self) -> &str { &self.root }
    fn get(&self, r: &str) -> Result<Vec<u8>, LakehouseError> {
        self.objects.lock().unwrap().get(r).cloned().ok_or_else(|| LakehouseError::Io(std::io::Error::new(ErrorKind::NotFound, r)))
    }
    fn get_if_exists(&self, r: &str) -> Result<Option<Vec<u8>>, LakehouseError> { Ok(self.objects.lock().unwrap().get(r).cloned()) }
    fn head(&self, r: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { Ok(self.metas.lock().unwrap().iter().find(|m| m.key == r).cloned()) }
    fn put(&self, r: &str, b: &[u8]) -> Result<(), LakehouseError> { self.put_with_mtime(r, b.to_vec(), None); Ok(()) }
    fn put_if_absent(&self, r: &str, b: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
        let mut g = self.objects.lock().unwrap();
        if g.contains_key(r) { return Err(LakehouseError::OptimisticLockConflict { expected_version: ev, next_version: nv }); }
        g.insert(r.to_string(), b.to_vec()); Ok(())
    }
    fn delete(&self, r: &str) -> Result<(), LakehouseError> {
        if self.delete_not_found.load(Ordering::Relaxed) {
            return Err(LakehouseError::Io(std::io::Error::new(ErrorKind::NotFound, r)));
        }
        if let Some(msg) = self.delete_err.lock().unwrap().clone() {
            return Err(LakehouseError::Transport(msg));
        }
        self.objects.lock().unwrap().remove(r);
        self.metas.lock().unwrap().retain(|m| m.key != r);
        Ok(())
    }
    fn list_prefix(&self, _: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { Ok(self.metas.lock().unwrap().clone()) }
}

fn make_pq_bytes(id: i64) -> Vec<u8> {
    let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let b = RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
    export_batches_to_parquet_with_metadata(&[b], ParquetFloatEncoding::Plain, false).unwrap().unwrap().0
}

fn mk_files_src(be: Arc<dyn SyncObjectBackend>, fmt: FilesFormatSpec, schema: Option<Arc<Schema>>) -> ObjectStoreFilesSource {
    let glob = match fmt { FilesFormatSpec::Parquet => "*.parquet", FilesFormatSpec::Csv => "*.csv", FilesFormatSpec::Jsonl => "*.jsonl" };
    ObjectStoreFilesSource::new(be, ObjectStoreFilesSourceConfig {
        table_id: TableId::new("raw", "t"), prefix: "data".into(), glob: Some(glob.into()), format: fmt,
        explicit_schema: schema, pk_columns: Vec::new(), delimiter: b',', has_header: true,
        null_literal: None, batch_size: 16, pipeline_id: 1,
    })
}

fn collect_ids(src: &mut ObjectStoreFilesSource, spec: &deltaring_connector::TableSpec, start_cur: Option<SplitCursor>) -> Vec<i64> {
    let (mut cur, mut ids) = (start_cur, Vec::new());
    while let Some((sp, nc)) = src.next_split(spec, cur.as_ref(), 100).unwrap() {
        for item in src.read_split(spec, &sp).unwrap() {
            ids.extend_from_slice(item.unwrap().payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values());
        }
        cur = Some(nc);
    }
    ids.sort_unstable();
    ids
}

#[test]
fn r6_rl_1_same_second_late_file_cold_resume_and_legacy_v1() {
    let tid = TableId::new("raw", "t");
    let mem = Arc::new(DynMemBackend::new("mem://rl1"));
    mem.put_with_mtime("data/b.parquet", make_pq_bytes(2), Some(100));

    let mut s1 = mk_files_src(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, FilesFormatSpec::Parquet, None);
    s1.configure_incremental_from(&tid, None).unwrap();
    let sp1 = s1.table_spec(&tid).unwrap();
    let (split0, c0) = s1.next_split(&sp1, None, 100).unwrap().unwrap();
    assert!(c0.0.len() < 256, "v2 cursor exceeded 256B: {}", c0.0.len());
    assert!(String::from_utf8_lossy(&split0.payload).contains("b.parquet"));

    // Land same-second earlier-key file `a.parquet` BEFORE extracting resume cursor from `c0`.
    mem.put_with_mtime("data/a.parquet", make_pq_bytes(1), Some(100));
    let resume = s1.extract_incremental_resume_cursor(&c0).expect("warm resume cursor");

    // Cold instance MUST return None for unbacked v2 cursor, and MUST NOT skip `a.parquet` on next_split.
    let mut cold = mk_files_src(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, FilesFormatSpec::Parquet, None);
    cold.configure_incremental_from(&tid, Some(&resume)).unwrap();
    assert!(cold.extract_incremental_resume_cursor(&c0).is_none(), "cold v2 resume must return None");
    let sp_cold = cold.table_spec(&tid).unwrap();
    assert_eq!(collect_ids(&mut cold, &sp_cold, Some(c0.clone())), vec![1], "unbacked v2 cursor must emit `a` and skip `b`");

    // Resume from `resume` with no split cursor also emits only `a` (id=1), never re-emitting `b`.
    let mut s2 = mk_files_src(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, FilesFormatSpec::Parquet, None);
    s2.configure_incremental_from(&tid, Some(&resume)).unwrap();
    let sp2 = s2.table_spec(&tid).unwrap();
    assert_eq!(collect_ids(&mut s2, &sp2, None), vec![1]);

    // Legacy v1 cursor decodes cleanly via extract_incremental_resume_cursor.
    let legacy_v1 = SplitCursor(br#"{"v":1,"last_key":"data/b.parquet","last_mtime_ms":100,"is_incremental":true,"incremental":{"v":3,"high_water_mtime_ms":100}}"#.to_vec());
    let leg_res = s2.extract_incremental_resume_cursor(&legacy_v1).expect("legacy v1 resume");
    assert!(leg_res.raw_bytes().starts_with(b"{"));
}

#[test]
fn r6_rl_1_1000_same_second_files_compact_and_warm_replay() {
    let tid = TableId::new("raw", "t");
    let mem = Arc::new(DynMemBackend::new("mem://rl1-1k"));
    let pq = make_pq_bytes(7);
    for i in 0..1000usize { mem.put_with_mtime(&format!("data/part_{i:04}.parquet"), pq.clone(), Some(1_700_000_001_000)); }
    let mut src = mk_files_src(mem, FilesFormatSpec::Parquet, None);
    src.configure_incremental_from(&tid, None).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let (mut cur, mut count, mut max_b, mut c0) = (None, 0usize, 0usize, None);
    while let Some((_, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
        max_b = max_b.max(nc.0.len());
        if count == 0 { c0 = Some(nc.clone()); }
        cur = Some(nc);
        count += 1;
    }
    assert_eq!(count, 1000);
    assert!(max_b < 256, "max v2 cursor {max_b}B >= 256B");
    let c0 = c0.unwrap();
    let (replayed, _) = src.next_split(&spec, Some(&c0), 100).unwrap().unwrap();
    assert!(String::from_utf8_lossy(&replayed.payload).contains("part_0001.parquet"));
}

#[test]
fn r6_rl_5_csv_non_nullable_dlq_and_single_line_quote_parity() {
    let tid = TableId::new("raw", "t");
    let mem = Arc::new(DynMemBackend::new("mem://csv5"));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
    ]));
    let csv = "id,name\n\"unclosed1\n10,\"a\"\"b\"\n20,ok\n";
    mem.put_with_mtime("data/a.csv", csv.as_bytes().to_vec(), None);
    let mut src = mk_files_src(mem, FilesFormatSpec::Csv, Some(schema));
    let spec = src.table_spec(&tid).unwrap();
    let (sp, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let (mut dlq_rows, mut valid_ids) = (0usize, Vec::new());
    for item in src.read_split(&spec, &sp).unwrap() {
        let db: DeltaBatch = item.unwrap();
        let ids = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..db.payload.num_rows() {
            if db.dlq_mask.as_ref().is_some_and(|m| m.value(r)) {
                assert!(db.payload.schema().field(0).is_nullable());
                assert!(db.payload.schema().field(1).is_nullable());
                dlq_rows += 1;
            } else { valid_ids.push(ids.value(r)); }
        }
    }
    assert_eq!(dlq_rows, 1, "unclosed quote on non-nullable schema must yield nullable DLQ row");
    assert_eq!(valid_ids, vec![10, 20], "even-quote escaped row and trailing row must survive");
}

#[test]
fn r6_k_2_object_store_checkpoint_rename_tolerates_delete_error_and_not_found() {
    let mem = Arc::new(DynMemBackend::new("mem://ckpt-k2"));
    let ckpt = ObjectStoreCheckpointFs::new(Arc::clone(&mem) as Arc<dyn SyncObjectBackend>, "j1").unwrap();
    ckpt.write_atomic("old.json", b"v2").unwrap();
    *mem.delete_err.lock().unwrap() = Some("transient delete 500".into());
    ckpt.rename("old.json", "new.json").expect("delete error after put must not fail rename");
    assert_eq!(ckpt.read("new.json").unwrap(), b"v2");

    *mem.delete_err.lock().unwrap() = None;
    mem.delete_not_found.store(true, Ordering::Relaxed);
    ckpt.rename("new.json", "final.json").expect("NotFound delete after put must succeed");
    assert_eq!(ckpt.read("final.json").unwrap(), b"v2");
}

fn base_rest_meta(loc: &str, snap_id: Option<i64>, seq: i64) -> TableMetadataV2 {
    let snapshots = snap_id.map(|id| vec![IcebergSnapshot {
        snapshot_id: id, parent_snapshot_id: None, sequence_number: seq, timestamp_ms: 1,
        manifest_list: format!("{loc}/metadata/snap-{id}.avro"),
        summary: BTreeMap::from([("operation".into(), "append".into())]), schema_id: 0,
    }]).unwrap_or_default();
    let refs = snap_id.map(|id| BTreeMap::from([("main".into(), IcebergSnapshotRef {
        snapshot_id: id, ref_type: "branch".into(),
    })])).unwrap_or_default();
    TableMetadataV2 {
        format_version: 2, table_uuid: "11111111-1111-4111-8111-111111111111".into(),
        location: loc.into(), last_sequence_number: seq, last_updated_ms: 1, last_column_id: 1,
        current_schema_id: 0,
        schemas: vec![IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: vec![
            IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
        ] }],
        default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
        last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(), properties: BTreeMap::new(),
        current_snapshot_id: snap_id, refs, snapshots, snapshot_log: Vec::new(), metadata_log: Vec::new(),
    }
}

#[test]
fn r6_rl_9_rest_abort_refreshes_vended_scrubs_send_err_oauth_and_409() {
    // (a) Abort refreshes vended S3 backend inside `on_loaded` before DELETE runs.
    let s3_del_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let s3_del_auth_c = Arc::clone(&s3_del_auth);
    let ak = ["EPHEM", "AK", "V1"].join("_");
    let sk = ["EPHEM", "SK", "V1"].join("_");
    let tok1 = ["ephem", "tok", "v1"].join("_");
    let tok2 = ["ephem", "tok", "v2"].join("_");
    let s3_srv = MockHttpServer::start(move |req| {
        if req.method == "DELETE" {
            s3_del_auth_c.lock().unwrap().push(req.headers.get("x-amz-security-token").cloned().unwrap_or_default());
        }
        MockResp::text(204, "")
    });
    let s3_url = s3_srv.url();
    let loads = Arc::new(AtomicUsize::new(0));
    let loads_c = Arc::clone(&loads);
    let (ak_c, sk_c, t1_c, t2_c) = (ak.clone(), sk.clone(), tok1.clone(), tok2.clone());
    let rest_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.target.ends_with("/namespaces") {
            return MockResp::ok_json(b"{}".to_vec());
        }
        if req.method == "POST" && req.target.ends_with("/tables") {
            return MockResp::text(409, "conflict_without_http_marker");
        }
        if req.method == "POST" && req.target.ends_with("/tables/tbl") {
            return MockResp::text(500, "ambiguous commit failure");
        }
        let n = loads_c.fetch_add(1, Ordering::SeqCst);
        if n == 1 { return MockResp::text(500, "transient load failure during ambiguous commit"); }
        let (snap, st) = if n == 0 { (None, t1_c.as_str()) } else { (Some(20), t2_c.as_str()) };
        let body = serde_json::to_vec(&json!({
            "metadata": base_rest_meta("s3://bkt/tbl", snap, if n == 0 { 0 } else { 1 }),
            "config": {
                "s3.endpoint": s3_url,
                "s3.path-style-access": "true",
                "s3.access-key-id": ak_c,
                "s3.secret-access-key": sk_c,
                "s3.session-token": st,
                "client.region": "us-east-1"
            }
        })).unwrap();
        MockResp::ok_json(body)
    });
    let mut cfg = IcebergRestClientConfig::new(rest_srv.url()).with_vended_credentials(true);
    cfg.max_commit_retries = 2;
    let client = IcebergRestClient::connect_without_config_probe(cfg).unwrap();

    // (d) public create_table still returns Err on HTTP 409, while sink apply_plan retries on classified 409.
    let ice_sc = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: vec![
        IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
    ] };
    assert!(client.create_table("ns", "tbl", &ice_sc, None, None).is_err());

    let retry_loads = Arc::new(AtomicUsize::new(0));
    let rl_c = Arc::clone(&retry_loads);
    let create_hits = Arc::new(AtomicUsize::new(0));
    let ch_c = Arc::clone(&create_hits);
    let retry_srv = MockHttpServer::start(move |req| {
        if req.method == "POST" && req.target.ends_with("/tables") {
            ch_c.fetch_add(1, Ordering::SeqCst);
            return MockResp::text(409, "plain conflict");
        }
        if req.method == "POST" && req.target.ends_with("/namespaces") {
            return MockResp::ok_json(b"{}".to_vec());
        }
        if rl_c.fetch_add(1, Ordering::SeqCst) == 0 { return MockResp::text(404, "missing"); }
        MockResp::ok_json(serde_json::to_vec(&json!({ "metadata": base_rest_meta("s3://bkt/t2", None, 0) })).unwrap())
    });
    let mut rcfg = IcebergRestClientConfig::new(retry_srv.url());
    rcfg.max_commit_retries = 2;
    let rcli = IcebergRestClient::connect_without_config_probe(rcfg).unwrap();
    let tid2 = TableId::new("ns", "t2");
    let mut rsink = IcebergRestSink::new_vended(rcli, tid2.clone(), Vec::new(), Vec::new());
    let sc_ddl = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    rsink.apply_plan(&tid2, &TableSchemaPlan::CreateTable { schema: sc_ddl, pk_columns: Vec::new() }).unwrap();
    assert_eq!(create_hits.load(Ordering::SeqCst), 1);
    assert_eq!(rsink.last_conflict_retries(), 1);

    let tid = TableId::new("ns", "tbl");
    let mut sink = IcebergRestSink::new_vended(client, tid.clone(), Vec::new(), Vec::new());
    let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    sink.begin_epoch("l1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("l1", 1).unwrap();
    assert!(sink.commit_epoch(&tok).is_err(), "500 must return ambiguous Err");
    sink.abort_by_label("l1", Some(&tok)).unwrap();
    let seen_toks = s3_del_auth.lock().unwrap().clone();
    assert!(!seen_toks.is_empty(), "abort_by_label must issue S3 DELETE");
    assert!(seen_toks.iter().all(|t| t == &tok2), "abort DELETE must use refreshed vended token tok2, got {seen_toks:?}");

    // (b) send_authed transport error scrubs URL secrets and bearer token.
    let pw = ["ephem", "url", "pw", "99"].join("_");
    let qtok = ["ephem", "qry", "tok", "88"].join("_");
    let btok = ["ephem", "brr", "tok", "77"].join("_");
    let bad_url = format!("http://u:{pw}@127.0.0.1:1/cat?token={qtok}");
    let mut bcfg = IcebergRestClientConfig::new(bad_url);
    bcfg.auth = HttpAuth::Bearer(btok.clone());
    let bad_cli = IcebergRestClient::connect_without_config_probe(bcfg).unwrap();
    let err = bad_cli.list_namespaces().unwrap_err().to_string();
    for sec in [&pw, &qtok, &btok] { assert!(!err.contains(sec), "REST send error leaked secret: {err}"); }

    // (c) OAuth2 TTL clamped and monotonic: huge expires_in caches, short expires_in=1 refreshes.
    let oauth_hits = Arc::new(AtomicUsize::new(0));
    let oauth_hits_c = Arc::clone(&oauth_hits);
    let oauth_srv = MockHttpServer::start(move |_| {
        let n = oauth_hits_c.fetch_add(1, Ordering::SeqCst);
        let exp = if n == 0 { 999_999_999i64 } else { 1i64 };
        MockResp::ok_json(serde_json::to_vec(&json!({ "access_token": format!("t{n}"), "expires_in": exp })).unwrap())
    });
    let http = SyncHttpClient::new(HttpClientConfig::default()).unwrap();
    let oa = RestAuthProvider::oauth2(OAuth2ClientConfig {
        token_uri: oauth_srv.url(), client_id: "cid".into(), client_secret: ["ephem", "sec"].join("_"), scope: None,
    }, http);
    let _ = oa.headers_for_request(HttpMethod::Get, "http://x", &[], b"").unwrap();
    let _ = oa.headers_for_request(HttpMethod::Get, "http://x", &[], b"").unwrap();
    assert_eq!(oauth_hits.load(Ordering::SeqCst), 1, "huge expires_in must cache token");
    oa.invalidate();
    let _ = oa.headers_for_request(HttpMethod::Get, "http://x", &[], b"").unwrap();
    let _ = oa.headers_for_request(HttpMethod::Get, "http://x", &[], b"").unwrap();
    assert_eq!(oauth_hits.load(Ordering::SeqCst), 3, "expires_in=1 (< 60s skew) must refresh");
}

#[test]
fn r6_rl_12_bigquery_308_at_total_probes_status_to_200() {
    let payload = vec![b'x'; 262_144];
    let probe_ranges = Arc::new(Mutex::new(Vec::<String>::new()));
    let pr_c = Arc::clone(&probe_ranges);
    let stage = Arc::new(AtomicUsize::new(0));
    let st_c = Arc::clone(&stage);
    let srv = MockHttpServer::start(move |req| {
        if req.target.contains("uploadType=resumable") {
            return MockResp {
                status: 200, content_type: "application/json",
                headers: vec![("Location".into(), "/upload/session/1".into())], body: b"{}".to_vec(),
            };
        }
        if req.target == "/upload/session/1" {
            let n = st_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return MockResp {
                    status: 308, content_type: "text/plain",
                    headers: vec![("Range".into(), "bytes=0-262143".into())], body: Vec::new(),
                };
            }
            pr_c.lock().unwrap().push(req.headers.get("content-range").cloned().unwrap_or_default());
            if n == 1 {
                return MockResp { status: 308, content_type: "text/plain", headers: Vec::new(), body: Vec::new() };
            }
            return MockResp::ok_json(serde_json::to_vec(&json!({
                "jobReference": { "jobId": "job1" },
                "status": { "state": "DONE" }
            })).unwrap());
        }
        MockResp::text(404, "unexpected")
    });
    let cfg = BigQuerySinkConfig {
        project_id: "proj".into(), dataset: "ds".into(), table_name: Some("tbl".into()),
        location: "US".into(), auth_mode: BigQueryAuthMode::BearerToken,
        credentials_path: None, credentials_json: None,
        bearer_token: Some(RedactedString::new(["ephem", "bq", "tok"].join("_"))),
        load_format: BigQueryLoadFormat::Parquet, write_strategy: BigQueryWriteStrategy::LoadJob,
        staging_expiration_secs: 3600, drop_column_policy: Default::default(),
        require_exact_once: false, endpoint_override: Some(srv.url()),
        connect_timeout_ms: 3000, io_timeout_ms: 5000, tls: None,
    };
    let cli = BigQueryClient::from_sink_config(&cfg).unwrap()
        .with_multipart_limit(1)
        .with_resumable_chunk_bytes(262_144);
    let out = cli.upload_load_job("job1", "ds", "tbl", "NEWLINE_DELIMITED_JSON", "WRITE_APPEND", None, &payload).unwrap();
    assert_eq!(out.job_id, "job1");
    assert!(!out.was_duplicate);
    assert_eq!(*probe_ranges.lock().unwrap(), vec!["bytes */262144", "bytes */262144"]);
}

#[test]
fn r6_rl_13_snowflake_merge_case_sensitive_and_widen_preserves_logical_type() {
    let fields = vec![
        Arc::new(Field::new("id", DataType::Int64, false)),
        Arc::new(Field::new("ID", DataType::Utf8View, true)),
    ];
    let dm = render_direct_merge_sql("DB", "SC", "T", &fields, &["id".into()], &[(vec!["1".into(), "'a'".into()], 0)]);
    let sm = render_stage_merge_sql("DB", "SC", "T", "STG", &fields, &["id".into()]);
    assert!(dm.contains(r#"t."ID" = s."ID""#), "direct merge must update distinct quoted ID: {dm}");
    assert!(sm.contains(r#"t."ID" = s."ID""#), "stage merge must update distinct quoted ID: {sm}");

    let existing = Schema::new(vec![
        with_logical_type(Field::new("ts_ltz", DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), true), LogicalType::TimestampLtz),
        with_logical_type(Field::new("doc", DataType::Utf8View, true), LogicalType::Variant),
        with_logical_type(Field::new("code", DataType::Utf8View, true), LogicalType::Varchar(10)),
        with_logical_type(Field::new("amt", DataType::Decimal128(18, 4), true), LogicalType::DecimalVar),
    ]);
    let stmts = render_evolve_table_sql_with_schema("DB", "SC", "T", Some(&existing), &[
        ColumnEvolution::WidenType { name: "TS_LTZ".into(), from: DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), to: DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())) },
        ColumnEvolution::WidenType { name: "doc".into(), from: DataType::Utf8, to: DataType::Utf8View },
        ColumnEvolution::WidenType { name: "code".into(), from: DataType::Utf8, to: DataType::Utf8View },
        ColumnEvolution::WidenType { name: "amt".into(), from: DataType::Decimal128(18, 4), to: DataType::Decimal128(38, 10) },
    ]);
    assert!(stmts[0].contains("SET DATA TYPE TIMESTAMP_LTZ"), "got {}", stmts[0]);
    assert!(stmts[1].contains("SET DATA TYPE VARIANT"), "got {}", stmts[1]);
    assert!(stmts[2].ends_with("SET DATA TYPE VARCHAR"), "incompatible Varchar(10) must drop: {}", stmts[2]);
    assert!(stmts[3].contains("SET DATA TYPE NUMBER(38,10)"), "DecimalVar must not clamp scale: {}", stmts[3]);
}

#[test]
fn r6_rl_14_olap_widen_length_string_and_ci_schema_lookup() {
    let existing = Schema::new(vec![
        Field::new("USER_ID", DataType::Int32, false),
        Field::new("NOTE", DataType::Utf8View, false),
    ]);
    let stmts = render_olap_alter_table_sql(OlapDialect::Doris, "db", "tbl", Some(&existing), &[
        ColumnEvolution::WidenLength { name: "note".into(), from: 32, to: 65_533 },
        ColumnEvolution::WidenLength { name: "note".into(), from: 65_533, to: 65_534 },
        ColumnEvolution::WidenType { name: "user_id".into(), from: DataType::Int32, to: DataType::Int64 },
        ColumnEvolution::RelaxNullable { name: "user_id".into() },
    ]).unwrap();
    assert!(stmts[0].contains("VARCHAR(65533) NOT NULL"), "got {}", stmts[0]);
    assert!(stmts[1].contains("STRING NOT NULL"), "got {}", stmts[1]);
    assert!(stmts[2].contains("BIGINT NOT NULL"), "got {}", stmts[2]);
    assert!(stmts[3].contains("INT NULL"), "got {}", stmts[3]);
}

#[test]
fn r6_rl_15_clickhouse_probes_caps_before_dedup_token_insert() {
    let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rb = RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();

    for (ver, expect_token) in [("22.8.1.1", false), ("23.3.1.1", true)] {
        let log = Arc::new(Mutex::new(Vec::<String>::new()));
        let log_c = Arc::clone(&log);
        let srv = MockHttpServer::start(move |req| {
            let sql = String::from_utf8_lossy(&req.body).into_owned();
            if sql.contains("SELECT version()") {
                log_c.lock().unwrap().push("VERSION".into());
                return MockResp::text(200, format!("{ver}\n"));
            }
            log_c.lock().unwrap().push(req.target);
            MockResp::text(200, "")
        });
        let mut cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![srv.url()], "default")).unwrap();
        assert_eq!(cli.insert_arrow_stream_batches("default", "t", std::slice::from_ref(&rb), Some("tok1")).unwrap(), 1);
        let calls = log.lock().unwrap().clone();
        assert_eq!(calls.len(), 2, "expected VERSION then INSERT for {ver}, got {calls:?}");
        assert_eq!(calls[0], "VERSION");
        assert!(calls[1].contains("insert_deduplicate=1"), "got {}", calls[1]);
        assert_eq!(calls[1].contains("insert_deduplication_token=tok1"), expect_token, "ver={ver} target={}", calls[1]);
    }

    // Fail closed if capability probe errors: zero INSERTs sent.
    let inserts = Arc::new(AtomicUsize::new(0));
    let ins_c = Arc::clone(&inserts);
    let err_srv = MockHttpServer::start(move |req| {
        if String::from_utf8_lossy(&req.body).contains("SELECT version()") { return MockResp::text(500, "boom"); }
        ins_c.fetch_add(1, Ordering::SeqCst);
        MockResp::text(200, "")
    });
    let mut err_cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![err_srv.url()], "default")).unwrap();
    assert!(err_cli.insert_arrow_stream_batches("default", "t", &[rb], Some("tok1")).is_err());
    assert_eq!(inserts.load(Ordering::SeqCst), 0);
}
