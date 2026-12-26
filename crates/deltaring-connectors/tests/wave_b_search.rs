#![cfg(feature = "search")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    ColumnEvolution, CommitGuarantee, DoctorStatus, NamespaceFilter, RedactedString,
    SearchAuthMode, SearchSinkConfig, SearchSourceConfig, SinkSchemaAdmin, SinkWriteOp,
    SourceMetadata, SplitEnumerator, SplitReader, TableId, TableSchemaPlan,
    TransactionalTableSink, WriteMode,
};
use deltaring_connectors::http_sync::HttpMethod;
use deltaring_connectors::search::doctor::{check_search_sink, check_search_source};
use deltaring_connectors::search::mapping::{
    arrow_schema_to_es_mapping, es_mapping_response_to_arrow_schema,
};
use deltaring_connectors::{
    ElasticsearchSink, ElasticsearchSource, SearchDistribution, SearchHttpClient,
};
use serde_json::{json, Value};

#[derive(Clone, Debug)]
struct MockReq {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

struct MockResp {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl MockResp {
    fn json(status: u16, val: &Value) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "application/json".into())],
            body: serde_json::to_vec(val).expect("json"),
        }
    }
}

struct MockHttpServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockHttpServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(MockReq) -> MockResp + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock");
        let addr = listener.local_addr().expect("addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let h_fn = Arc::new(handler);
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let cb = Arc::clone(&h_fn);
                        workers.push(thread::spawn(move || handle_conn(stream, &*cb)));
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
            for w in workers {
                let _ = w.join();
            }
        });
        Self { addr, stop, handle: Some(handle) }
    }

    fn url(&self) -> String {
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

fn handle_conn(mut stream: TcpStream, handler: &(dyn Fn(MockReq) -> MockResp + Send + Sync)) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let hdr_end = loop {
        match stream.read(&mut buf) {
            Ok(0) => return,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                    break p + 4;
                }
            }
            Err(_) => return,
        }
    };
    let hdr_str = String::from_utf8_lossy(&raw[..hdr_end]).into_owned();
    let mut lines = hdr_str.lines();
    let req_line = lines.next().unwrap_or("");
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("GET").to_string();
    let path = parts.next().unwrap_or("/").to_string();
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let clen: usize = headers.get("content-length").and_then(|v| v.parse().ok()).unwrap_or(0);
    while raw.len() < hdr_end + clen {
        match stream.read(&mut buf) {
            Ok(0) | Err(_) => break,
            Ok(n) => raw.extend_from_slice(&buf[..n]),
        }
    }
    let body = raw[hdr_end..raw.len().min(hdr_end + clen)].to_vec();
    let resp = handler(MockReq { method, path, headers, body });
    let reason = match resp.status {
        200 => "OK",
        201 => "Created",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        429 => "Too Many Requests",
        503 => "Service Unavailable",
        _ => "Status",
    };
    let mut out = format!(
        "HTTP/1.1 {} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        resp.body.len()
    );
    for (k, v) in &resp.headers {
        out.push_str(&format!("{k}: {v}\r\n"));
    }
    out.push_str("\r\n");
    let _ = stream.write_all(out.as_bytes());
    let _ = stream.write_all(&resp.body);
    let _ = stream.flush();
}

fn base_source_cfg(endpoints: Vec<String>, index: &str) -> SearchSourceConfig {
    SearchSourceConfig {
        endpoints,
        index: index.into(),
        auth_mode: SearchAuthMode::None,
        user: None,
        password: None,
        api_key: None,
        token: None,
        sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(),
        aws_access_key_id: None,
        aws_secret_access_key: None,
        aws_session_token: None,
        watermark_field: None,
        pit_keep_alive: "5m".into(),
        slices: 2,
        page_size: 2,
        schema: Vec::new(),
        pk_columns: vec!["_id".into()],
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn base_sink_cfg(endpoints: Vec<String>, index: Option<&str>) -> SearchSinkConfig {
    SearchSinkConfig {
        endpoints,
        index: index.map(String::from),
        auth_mode: SearchAuthMode::None,
        user: None,
        password: None,
        api_key: None,
        token: None,
        sigv4_service: "es".into(),
        sigv4_region: "us-east-1".into(),
        aws_access_key_id: None,
        aws_secret_access_key: None,
        aws_session_token: None,
        id_columns: Vec::new(),
        id_delimiter: "_".into(),
        partial_update: false,
        refresh: "wait_for".into(),
        max_bulk_docs: 100,
        max_bulk_bytes: 1024 * 1024,
        parallel_workers: 4,
        drop_column_policy: Default::default(),
        require_exact_once: false,
        connect_timeout_ms: 2_000,
        io_timeout_ms: 5_000,
        tls: None,
    }
}

fn sample_orders_batch(ids: &[i64], names: &[&str], amounts: &[f64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("amount", DataType::Float64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(names.to_vec())),
            Arc::new(Float64Array::from(amounts.to_vec())),
        ],
    )
    .expect("batch")
}

#[test]
fn client_detects_es_vs_opensearch_auth_modes_and_multi_endpoint_failover() {
    let es_srv = MockHttpServer::start(|req| {
        assert_eq!(req.headers.get("authorization").map(String::as_str), Some("ApiKey test_k_123"));
        MockResp::json(200, &json!({
            "cluster_name": "prod-es",
            "version": { "number": "8.17.0", "build_flavor": "default" }
        }))
    });
    let mut cfg = base_source_cfg(vec![es_srv.url()], "orders");
    cfg.auth_mode = SearchAuthMode::ApiKey;
    cfg.api_key = Some(RedactedString::new("test_k_123"));
    let es_cli = SearchHttpClient::from_source_config(&cfg).expect("es cli");
    let info = es_cli.probe_root().expect("probe es");
    assert_eq!(info.distribution, SearchDistribution::Elasticsearch);
    assert_eq!(info.version, "8.17.0");
    assert_eq!(es_cli.cached_distribution(), Some(SearchDistribution::Elasticsearch));

    // OpenSearch detection + AWS SigV4 (aoss) header verification
    let seen_sigv4 = Arc::new(Mutex::new(BTreeMap::<String, String>::new()));
    let seen_bg = Arc::clone(&seen_sigv4);
    let os_srv = MockHttpServer::start(move |req| {
        *seen_bg.lock().unwrap() = req.headers.clone();
        MockResp::json(200, &json!({
            "cluster_name": "prod-os",
            "version": { "distribution": "opensearch", "number": "2.18.0" }
        }))
    });
    let mut os_cfg = base_source_cfg(vec![os_srv.url()], "orders");
    os_cfg.auth_mode = SearchAuthMode::Sigv4;
    os_cfg.sigv4_service = "aoss".into();
    os_cfg.sigv4_region = "us-west-2".into();
    os_cfg.aws_access_key_id = Some("ASIAEXAMPLEKEY".into());
    os_cfg.aws_secret_access_key = Some(RedactedString::new("ephem_secret_sigv4"));
    os_cfg.aws_session_token = Some(RedactedString::new("ephem_sess_tok"));
    let os_cli = SearchHttpClient::from_source_config(&os_cfg).expect("os cli");
    let os_info = os_cli.probe_root().expect("probe os");
    assert_eq!(os_info.distribution, SearchDistribution::OpenSearch);
    assert_eq!(os_info.version, "2.18.0");
    let hdrs = seen_sigv4.lock().unwrap();
    let auth_v = hdrs.get("authorization").expect("sigv4 auth header");
    assert!(auth_v.starts_with("AWS4-HMAC-SHA256 Credential=ASIAEXAMPLEKEY/"));
    assert!(auth_v.contains("/us-west-2/aoss/aws4_request"));
    assert!(hdrs.contains_key("x-amz-date"));
    assert!(hdrs.contains_key("x-amz-content-sha256"));
    assert_eq!(hdrs.get("x-amz-security-token").map(String::as_str), Some("ephem_sess_tok"));

    // Multi-endpoint failover: node 1 returns 503, node 2 returns 200
    let fail_srv = MockHttpServer::start(|_| MockResp::json(503, &json!({ "error": "overloaded" })));
    let ok_srv = MockHttpServer::start(|_| MockResp::json(200, &json!({ "ok": true })));
    let fo_cfg = base_source_cfg(vec![fail_srv.url(), ok_srv.url()], "orders");
    let fo_cli = SearchHttpClient::from_source_config(&fo_cfg).expect("fo cli");
    let resp = fo_cli.request(HttpMethod::Get, "/_cluster/health", None, b"").expect("failover");
    assert_eq!(resp.status, 200);
}

#[test]
fn sink_parallel_bulk_upsert_partial_update_delete_404_and_429_subset_retry() {
    #[derive(Default)]
    struct State {
        docs: HashMap<String, Value>,
        bulk_requests: usize,
        retry_429_injected: bool,
        retry_request_doc_ids: Vec<String>,
        saw_update_upsert: bool,
    }
    let state = Arc::new(Mutex::new(State::default()));
    let st_bg = Arc::clone(&state);

    let srv = MockHttpServer::start(move |req| {
        assert!(req.path.starts_with("/_bulk"));
        let body_str = String::from_utf8_lossy(&req.body);
        let lines: Vec<&str> = body_str.lines().filter(|l| !l.is_empty()).collect();
        let mut st = st_bg.lock().unwrap();
        st.bulk_requests += 1;

        let mut items = Vec::new();
        let mut i = 0usize;
        let mut req_ids = Vec::new();
        while i < lines.len() {
            let meta: Value = serde_json::from_str(lines[i]).expect("action json");
            i += 1;
            if let Some(obj) = meta.get("delete") {
                let id = obj["_id"].as_str().unwrap().to_string();
                req_ids.push(id.clone());
                let existed = st.docs.remove(&id).is_some();
                let status = if existed { 200 } else { 404 };
                items.push(json!({ "delete": { "_id": id, "status": status } }));
            } else if let Some(obj) = meta.get("update") {
                let id = obj["_id"].as_str().unwrap().to_string();
                let doc_wrap: Value = serde_json::from_str(lines[i]).expect("update doc");
                i += 1;
                assert_eq!(doc_wrap["doc_as_upsert"], json!(true));
                st.saw_update_upsert = true;
                req_ids.push(id.clone());
                let entry = st.docs.entry(id.clone()).or_insert_with(|| json!({}));
                if let (Some(dst), Some(src)) = (entry.as_object_mut(), doc_wrap["doc"].as_object()) {
                    for (k, v) in src { dst.insert(k.clone(), v.clone()); }
                }
                items.push(json!({ "update": { "_id": id, "status": 200 } }));
            } else if let Some(obj) = meta.get("index") {
                let id = obj["_id"].as_str().unwrap().to_string();
                let doc: Value = serde_json::from_str(lines[i]).expect("index doc");
                i += 1;
                req_ids.push(id.clone());
                // Inject 429 ONLY for _id == "2" on the very first attempt!
                if id == "2" && !st.retry_429_injected {
                    st.retry_429_injected = true;
                    items.push(json!({ "index": { "_id": id, "status": 429, "error": { "type": "es_rejected_execution_exception" } } }));
                } else {
                    st.docs.insert(id.clone(), doc);
                    items.push(json!({ "index": { "_id": id, "status": 201 } }));
                }
            }
        }
        if st.retry_429_injected && req_ids.len() == 1 && req_ids[0] == "2" {
            st.retry_request_doc_ids = req_ids;
        }
        let has_err = items.iter().any(|it| {
            let status = it.as_object().unwrap().values().next().unwrap()["status"].as_u64().unwrap();
            status >= 400 && status != 404
        });
        MockResp::json(200, &json!({ "errors": has_err, "items": items }))
    });

    // 1) Parallel chunked upsert (max_bulk_docs = 2 across 6 rows => 3 parallel chunks) + 429 subset retry on id="2"
    let mut cfg = base_sink_cfg(vec![srv.url()], Some("orders"));
    cfg.max_bulk_docs = 2;
    cfg.parallel_workers = 3;
    let target = TableId::new("elasticsearch", "orders");
    let mut sink = ElasticsearchSink::from_config(&cfg, &target, &["id".into()], 1).expect("sink");
    let caps = TransactionalTableSink::capabilities(&sink);
    assert_eq!(caps.commit_guarantee, CommitGuarantee::IdempotentReplay);
    assert!(caps.supports_upsert && caps.supports_delete_by_key && caps.supports_online_ddl);
    assert!(!caps.supports_partial_column_update);

    sink.begin_epoch("ep1", 1, WriteMode::Upsert).expect("begin");
    let b = sample_orders_batch(&[1, 2, 3, 4, 5, 6], &["a", "b", "c", "d", "e", "f"], &[10.0, 20.0, 30.0, 40.0, 50.0, 60.0]);
    assert_eq!(sink.write_op(SinkWriteOp::Upsert { batch: &b, changed_cols_mask: None }).expect("write"), 6);
    let tok = sink.prepare_epoch("ep1", 1).expect("prepare");
    let receipt = sink.commit_epoch(&tok).expect("commit");
    assert_eq!(receipt.physical_rows_written, 6, "exact 5-term Iron Ledger row count");
    {
        let st = state.lock().unwrap();
        assert_eq!(st.docs.len(), 6);
        assert_eq!(st.retry_request_doc_ids, vec!["2".to_string()], "ONLY failed 429 item subset must be retried");
        assert!(st.bulk_requests >= 4, "3 parallel chunks + 1 subset retry");
    }

    // 2) Partial update (`partial_update: true` + `changed_cols_mask` omits unchanged `name`!) + Delete with 404 idempotent success
    cfg.partial_update = true;
    let mut psink = ElasticsearchSink::from_config(&cfg, &target, &["id".into()], 1).expect("psink");
    assert!(TransactionalTableSink::capabilities(&psink).supports_partial_column_update);
    psink.begin_epoch("ep2", 2, WriteMode::Upsert).expect("begin2");
    let upd = sample_orders_batch(&[1], &["SHOULD_NOT_OVERWRITE"], &[99.5]);
    psink.write_op(SinkWriteOp::Upsert { batch: &upd, changed_cols_mask: Some(&[false, false, true]) }).expect("upd");
    let del_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let del_batch = RecordBatch::try_new(del_schema, vec![Arc::new(Int64Array::from(vec![3, 999]))]).unwrap();
    psink.write_op(SinkWriteOp::DeleteByKey(&del_batch)).expect("del");
    let tok2 = psink.prepare_epoch("ep2", 2).expect("prep2");
    let r2 = psink.commit_epoch(&tok2).expect("commit2");
    assert_eq!(r2.physical_rows_written, 3, "1 partial update + 2 deletes (incl. 404 idempotent)");
    let st = state.lock().unwrap();
    assert!(st.saw_update_upsert);
    assert_eq!(st.docs["1"]["name"], json!("a"), "unchanged column preserved on partial update");
    assert_eq!(st.docs["1"]["amount"], json!(99.5));
    assert!(!st.docs.contains_key("3"));
}

#[test]
fn sink_online_ddl_mapping_create_inspect_and_evolve() {
    let mapping_state: Arc<Mutex<Option<serde_json::Map<String, Value>>>> = Arc::new(Mutex::new(None));
    let ms_bg = Arc::clone(&mapping_state);
    let srv = MockHttpServer::start(move |req| {
        let mut st = ms_bg.lock().unwrap();
        match (req.method.as_str(), req.path.as_str()) {
            ("GET", "/orders/_mapping") => match st.as_ref() {
                None => MockResp::json(404, &json!({ "error": "index_not_found_exception" })),
                Some(props) => MockResp::json(200, &json!({ "orders": { "mappings": { "properties": props } } })),
            },
            ("PUT", "/orders") => {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let props = body["mappings"]["properties"].as_object().unwrap().clone();
                *st = Some(props);
                MockResp::json(200, &json!({ "acknowledged": true }))
            }
            ("PUT", "/orders/_mapping") => {
                let body: Value = serde_json::from_slice(&req.body).unwrap();
                let new_props = body["properties"].as_object().unwrap();
                let dst = st.as_mut().expect("index exists");
                for (k, v) in new_props { dst.insert(k.clone(), v.clone()); }
                MockResp::json(200, &json!({ "acknowledged": true }))
            }
            _ => MockResp::json(404, &json!({})),
        }
    });

    let cfg = base_sink_cfg(vec![srv.url()], Some("orders"));
    let target = TableId::new("elasticsearch", "orders");
    let mut sink = ElasticsearchSink::from_config(&cfg, &target, &["id".into()], 1).expect("sink");
    assert!(sink.inspect_table(&target).expect("inspect absent").is_none());

    let schema1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, true),
    ]));
    assert!(arrow_schema_to_es_mapping(&schema1)["properties"]["id"]["type"] == "long");
    sink.apply_plan(&target, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema1), pk_columns: vec!["id".into()] })
        .expect("create index");
    let spec1 = sink.inspect_table(&target).expect("inspect1").expect("exists");
    assert_eq!(spec1.schema.fields().len(), 2);

    sink.apply_plan(&target, &TableSchemaPlan::Evolve(vec![
        ColumnEvolution::AddColumn { field: Field::new("region", DataType::Utf8View, true) },
    ])).expect("evolve");
    let spec2 = sink.inspect_table(&target).expect("inspect2").expect("exists");
    assert_eq!(spec2.schema.fields().len(), 3);
    assert!(spec2.schema.index_of("region").is_ok());

    let raw_map = br#"{"orders":{"mappings":{"properties":{"id":{"type":"long"},"active":{"type":"boolean"}}}}}"#;
    let parsed = es_mapping_response_to_arrow_schema(raw_map, "orders", true).unwrap();
    assert_eq!(parsed.field(0).name(), "_id");
    assert_eq!(parsed.field_with_name("active").unwrap().data_type(), &DataType::Boolean);
}

#[test]
fn source_sliced_pit_es_and_opensearch_closes_pit_on_drop_and_fallback_without_pit() {
    for is_opensearch in [false, true] {
        let pit_opened = Arc::new(AtomicUsize::new(0));
        let pit_closed = Arc::new(AtomicUsize::new(0));
        let (po, pc) = (Arc::clone(&pit_opened), Arc::clone(&pit_closed));

        let srv = MockHttpServer::start(move |req| {
            match (req.method.as_str(), req.path.as_str()) {
                ("GET", "/") => {
                    if is_opensearch {
                        MockResp::json(200, &json!({ "cluster_name": "os", "version": { "distribution": "opensearch", "number": "2.18.0" } }))
                    } else {
                        MockResp::json(200, &json!({ "cluster_name": "es", "version": { "number": "8.17.0" } }))
                    }
                }
                ("GET", "/orders/_mapping") => MockResp::json(200, &json!({
                    "orders": { "mappings": { "properties": { "id": { "type": "long" }, "amount": { "type": "double" } } } }
                })),
                ("POST", p) if !is_opensearch && p.starts_with("/orders/_pit") => {
                    po.fetch_add(1, Ordering::Relaxed);
                    MockResp::json(200, &json!({ "id": "es_pit_42" }))
                }
                ("POST", p) if is_opensearch && p.starts_with("/orders/_search/point_in_time") => {
                    po.fetch_add(1, Ordering::Relaxed);
                    MockResp::json(200, &json!({ "pit_id": "os_pit_99" }))
                }
                ("DELETE", "/_pit") if !is_opensearch => {
                    let b: Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(b["id"], json!("es_pit_42"));
                    pc.fetch_add(1, Ordering::Relaxed);
                    MockResp::json(200, &json!({ "succeeded": true }))
                }
                ("DELETE", "/_search/point_in_time") if is_opensearch => {
                    let b: Value = serde_json::from_slice(&req.body).unwrap();
                    assert_eq!(b["pit_id"], json!(["os_pit_99"]));
                    pc.fetch_add(1, Ordering::Relaxed);
                    MockResp::json(200, &json!({ "pits": [{ "pit_id": "os_pit_99", "successful": true }] }))
                }
                ("POST", "/_search") => {
                    let b: Value = serde_json::from_slice(&req.body).unwrap();
                    let slice_id = b["slice"]["id"].as_u64().unwrap();
                    let has_sa = b.get("search_after").is_some();
                    if has_sa {
                        MockResp::json(200, &json!({ "hits": { "hits": [] } }))
                    } else if slice_id == 0 {
                        MockResp::json(200, &json!({ "hits": { "hits": [
                            { "_id": "d1", "_source": { "id": 1, "amount": 10.5 }, "sort": [0] },
                            { "_id": "d2", "_source": { "id": 2, "amount": "NOT_A_FLOAT" }, "sort": [1] }
                        ] } }))
                    } else {
                        MockResp::json(200, &json!({ "hits": { "hits": [
                            { "_id": "d3", "_source": { "id": 3, "amount": 30.0 }, "sort": [2] }
                        ] } }))
                    }
                }
                _ => MockResp::json(404, &json!({})),
            }
        });

        {
            let cfg = base_source_cfg(vec![srv.url()], "orders");
            let mut src = ElasticsearchSource::from_config(&cfg, 7).expect("src");
            let tables = src.list_tables(&NamespaceFilter::default()).unwrap();
            assert_eq!(tables.len(), 1);
            let spec = src.table_spec(&tables[0]).unwrap();
            let mut cur = None;
            let (mut total_rows, mut dlq_rows, mut splits) = (0usize, 0usize, 0usize);
            while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
                splits += 1;
                cur = Some(next_cur);
                for db_res in src.read_split(&spec, &split).unwrap() {
                    let db = db_res.unwrap();
                    total_rows += db.num_rows();
                    dlq_rows += db.dlq_count();
                }
            }
            assert_eq!(splits, 2, "2 PIT slices");
            assert_eq!(total_rows, 3);
            assert_eq!(dlq_rows, 1, "dirty doc isolated via 1-bit dlq_mask");
            assert_eq!(pit_opened.load(Ordering::Relaxed), 1);
        }
        assert_eq!(pit_closed.load(Ordering::Relaxed), 1, "PIT MUST always close on drop");
    }

    // Graceful fallback when PIT returns 404 (uses /{index}/_search?scroll=... + POST /_search/scroll + DELETE /_search/scroll)
    let scroll_closed = Arc::new(AtomicUsize::new(0));
    let sc_bg = Arc::clone(&scroll_closed);
    let fallback_srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "old-es", "version": { "number": "7.9.0" } })),
        ("GET", "/logs/_mapping") => MockResp::json(200, &json!({ "logs": { "mappings": { "properties": { "id": { "type": "long" } } } } })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({ "error": "no pit" })),
        ("POST", p) if p.starts_with("/logs/_search?scroll=") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert!(b.get("search_after").is_none(), "scroll start must not send search_after");
            assert_eq!(b["sort"], json!([{ "_doc": "asc" }]));
            MockResp::json(200, &json!({
                "_scroll_id": "logs_scroll_1",
                "hits": { "hits": [{ "_id": "k1", "_source": { "id": 10 }, "sort": [0] }] }
            }))
        }
        ("POST", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(b["scroll_id"], json!("logs_scroll_1"));
            MockResp::json(200, &json!({ "_scroll_id": "logs_scroll_1", "hits": { "hits": [] } }))
        }
        ("DELETE", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(b["scroll_id"], json!(["logs_scroll_1"]));
            sc_bg.fetch_add(1, Ordering::Relaxed);
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        _ => MockResp::json(404, &json!({})),
    });
    let cfg = base_source_cfg(vec![fallback_srv.url()], "logs");
    let mut src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let spec = src.table_spec(&TableId::new("elasticsearch", "logs")).unwrap();
    let (split, next_cur) = src.next_split(&spec, None, 100).unwrap().expect("1 fallback split");
    assert!(src.next_split(&spec, Some(&next_cur), 100).unwrap().is_none());
    let batches: Vec<_> = src.read_split(&spec, &split).unwrap().map(Result::unwrap).collect();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(scroll_closed.load(Ordering::Relaxed), 1, "ScrollGuard must close scroll context");
}

#[test]
fn source_incremental_composite_watermark_and_reconcile_from_sink_config() {
    let docs: Arc<Mutex<Vec<(String, i64, f64)>>> = Arc::new(Mutex::new(vec![
        ("a1".into(), 100, 1.0),
        ("a2".into(), 200, 2.0),
    ]));
    type ScrollSnapshot = (Vec<(String, i64, f64)>, usize, usize);
    let scrolls: Arc<Mutex<HashMap<String, ScrollSnapshot>>> = Arc::new(Mutex::new(HashMap::new()));
    let scroll_seq = Arc::new(AtomicUsize::new(0));
    let (docs_bg, scr_bg, sseq_bg) = (Arc::clone(&docs), Arc::clone(&scrolls), Arc::clone(&scroll_seq));
    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es", "version": { "number": "8.17.0" } })),
        ("GET", "/events/_mapping") => MockResp::json(200, &json!({
            "events": { "mappings": { "properties": { "updated_at": { "type": "long" }, "val": { "type": "double" } } } }
        })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({})),
        ("POST", "/events/_search") => {
            let mut list = docs_bg.lock().unwrap().clone();
            list.sort_by(|x, y| y.1.cmp(&x.1).then_with(|| y.0.cmp(&x.0)));
            let hits: Vec<Value> = list.into_iter().take(1)
                .map(|(id, wm, _)| json!({ "_id": id, "sort": [wm, id] })).collect();
            MockResp::json(200, &json!({ "hits": { "hits": hits } }))
        }
        ("POST", p) if p.starts_with("/events/_search?scroll=") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let mut list = docs_bg.lock().unwrap().clone();
            list.sort_by(|x, y| x.1.cmp(&y.1).then_with(|| x.0.cmp(&y.0)));
            let sz = b["size"].as_u64().unwrap_or(2) as usize;
            let end = sz.min(list.len());
            let hits: Vec<Value> = list[..end].iter().enumerate()
                .map(|(i, (id, wm, v))| json!({ "_id": id, "_source": { "updated_at": wm, "val": v }, "sort": [wm, i] }))
                .collect();
            let sid = format!("ev_scroll_{}", sseq_bg.fetch_add(1, Ordering::Relaxed) + 1);
            scr_bg.lock().unwrap().insert(sid.clone(), (list, end, sz));
            MockResp::json(200, &json!({ "_scroll_id": sid, "hits": { "hits": hits } }))
        }
        ("POST", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let sid = b["scroll_id"].as_str().unwrap().to_string();
            let mut guard = scr_bg.lock().unwrap();
            let Some((list, off, sz)) = guard.get_mut(&sid) else {
                return MockResp::json(404, &json!({ "error": "scroll missing" }));
            };
            let start = *off;
            let end = (start + *sz).min(list.len());
            *off = end;
            let hits: Vec<Value> = list[start..end].iter().enumerate()
                .map(|(k, (id, wm, v))| json!({ "_id": id, "_source": { "updated_at": wm, "val": v }, "sort": [wm, start + k] }))
                .collect();
            MockResp::json(200, &json!({ "_scroll_id": sid, "hits": { "hits": hits } }))
        }
        ("DELETE", "/_search/scroll") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            if let Some(arr) = b.get("scroll_id").and_then(Value::as_array) {
                let mut guard = scr_bg.lock().unwrap();
                for s in arr.iter().filter_map(Value::as_str) { guard.remove(s); }
            }
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg = base_source_cfg(vec![srv.url()], "events");
    cfg.watermark_field = Some("updated_at".into());
    let mut src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let tid = TableId::new("elasticsearch", "events");
    let spec = src.table_spec(&tid).unwrap();

    // Run 1: reads a1(100), a2(200) -> high_water = (200, "a2")
    src.configure_incremental_from(&tid, None).unwrap();
    let hw1 = src.incremental_high_water(&tid).unwrap().expect("hw1");
    let (sp1, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let r1: usize = src.read_split(&spec, &sp1).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(r1, 2);

    // Insert a3 with SAME watermark=200 (tie-broken by _id="a3" > "a2") and a4(300)
    docs.lock().unwrap().push(("a3".into(), 200, 3.0));
    docs.lock().unwrap().push(("a4".into(), 300, 4.0));

    // Run 2: resumes strictly after (200, "a2"), must emit ONLY a3 & a4 (zero dupes, zero missed ties!)
    src.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let _hw2 = src.incremental_high_water(&tid).unwrap().expect("hw2");
    let (sp2, _) = src.next_split(&spec, None, 100).unwrap().unwrap();
    let mut seen_ids = Vec::new();
    for b in src.read_split(&spec, &sp2).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("_id").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..col.len() { seen_ids.push(col.value(i).to_string()); }
    }
    assert_eq!(seen_ids, vec!["a3", "a4"]);

    // Reconcile readback via ElasticsearchSource::from_sink_config
    let sink_cfg = base_sink_cfg(vec![srv.url()], Some("events"));
    let mut rec_src = ElasticsearchSource::from_sink_config(&sink_cfg, &tid, &["_id".into()], 1).unwrap();
    let rec_spec = rec_src.table_spec(&tid).unwrap();
    let (rsp, _) = rec_src.next_split(&rec_spec, None, 100).unwrap().unwrap();
    let rec_rows: usize = rec_src.read_split(&rec_spec, &rsp).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rec_rows, 4);
}

#[test]
fn doctor_checks_health_green_yellow_red_index_existence_and_secret_scrubbing() {
    let health = Arc::new(Mutex::new("yellow".to_string()));
    let idx_status = Arc::new(Mutex::new(200u16));
    let (h_bg, i_bg) = (Arc::clone(&health), Arc::clone(&idx_status));

    let srv = MockHttpServer::start(move |req| match req.path.as_str() {
        "/" => MockResp::json(200, &json!({ "cluster_name": "doc-es", "version": { "number": "8.17.0" } })),
        "/_cluster/health" => {
            let st = h_bg.lock().unwrap().clone();
            MockResp::json(200, &json!({ "status": st, "number_of_nodes": 1, "unassigned_shards": 1 }))
        }
        "/orders/_mapping" => {
            let code = *i_bg.lock().unwrap();
            if code == 200 {
                MockResp::json(200, &json!({ "orders": { "mappings": { "properties": { "id": { "type": "long" } } } } }))
            } else {
                MockResp::json(code, &json!({ "error": "secret_tok_xyz denied" }))
            }
        }
        _ => MockResp::json(404, &json!({})),
    });

    let scrub = |s: String| s.replace("secret_tok_xyz", "***");

    // 1. Yellow health + existing source index -> Warn on health, Pass on cluster & index
    let mut scfg = base_source_cfg(vec![srv.url()], "orders");
    scfg.auth_mode = SearchAuthMode::Bearer;
    scfg.token = Some(RedactedString::new("secret_tok_xyz"));
    let mut checks = Vec::new();
    check_search_source(&scfg, &mut checks, &scrub);
    assert_eq!(checks.len(), 3);
    assert_eq!(checks[0].status, DoctorStatus::Pass);
    assert_eq!(checks[1].status, DoctorStatus::Warn);
    assert_eq!(checks[2].status, DoctorStatus::Pass);

    // 2. Red health + 404 index -> Fail on health; Fail on source index, Pass on sink index (auto-create)
    *health.lock().unwrap() = "red".into();
    *idx_status.lock().unwrap() = 404;
    let mut src_checks = Vec::new();
    check_search_source(&scfg, &mut src_checks, &scrub);
    assert_eq!(src_checks[1].status, DoctorStatus::Fail);
    assert_eq!(src_checks[2].status, DoctorStatus::Fail);

    let mut kcfg = base_sink_cfg(vec![srv.url()], Some("orders"));
    kcfg.auth_mode = SearchAuthMode::Bearer;
    kcfg.token = Some(RedactedString::new("secret_tok_xyz"));
    let mut sink_checks = Vec::new();
    check_search_sink(&kcfg, &mut sink_checks, &scrub);
    assert_eq!(sink_checks[1].status, DoctorStatus::Fail);
    assert_eq!(sink_checks[2].status, DoctorStatus::Pass, "absent sink index will auto-create");

    // 3. Green health + 403 permission error -> secret must be scrubbed!
    *health.lock().unwrap() = "green".into();
    *idx_status.lock().unwrap() = 403;
    let mut perm_checks = Vec::new();
    check_search_sink(&kcfg, &mut perm_checks, &scrub);
    assert_eq!(perm_checks[1].status, DoctorStatus::Pass);
    assert_eq!(perm_checks[2].status, DoctorStatus::Fail);
    assert!(!perm_checks.iter().any(|c| c.detail.contains("secret_tok_xyz")), "secrets must be scrubbed");
}

#[test]
fn sink_append_deterministic_id_overwrite_table_basic_auth_and_rich_types() {
    use arrow_array::{BinaryViewArray, Date32Array, Decimal128Array, TimestampMicrosecondArray};
    use arrow_schema::TimeUnit;

    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let saw_del_by_q = Arc::new(AtomicBool::new(false));
    let seen_docs = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let (sa_bg, dq_bg, sd_bg) = (Arc::clone(&seen_auth), Arc::clone(&saw_del_by_q), Arc::clone(&seen_docs));

    let srv = MockHttpServer::start(move |req| {
        if let Some(a) = req.headers.get("authorization") {
            sa_bg.lock().unwrap().push(a.clone());
        }
        if req.path.contains("_delete_by_query") {
            dq_bg.store(true, Ordering::Release);
            return MockResp::json(200, &json!({ "deleted": 10 }));
        }
        let body_str = String::from_utf8_lossy(&req.body);
        let lines: Vec<&str> = body_str.lines().filter(|l| !l.is_empty()).collect();
        let mut items = Vec::new();
        let mut i = 0;
        while i + 1 < lines.len() {
            let meta: Value = serde_json::from_str(lines[i]).unwrap();
            let doc: Value = serde_json::from_str(lines[i + 1]).unwrap();
            i += 2;
            let id = meta["index"]["_id"].as_str().unwrap().to_string();
            sd_bg.lock().unwrap().push((id.clone(), doc));
            items.push(json!({ "index": { "_id": id, "status": 201 } }));
        }
        MockResp::json(200, &json!({ "errors": false, "items": items }))
    });

    let mut cfg = base_sink_cfg(vec![srv.url()], Some("audit_log"));
    cfg.auth_mode = SearchAuthMode::Basic;
    cfg.user = Some("elastic".into());
    cfg.password = Some(RedactedString::new("ephem_pw"));
    let target = TableId::new("elasticsearch", "audit_log");
    let mut sink = ElasticsearchSink::from_config(&cfg, &target, &[], 1).expect("sink");

    let schema = Arc::new(Schema::new(vec![
        Field::new("price", DataType::Decimal128(10, 2), false),
        Field::new("dt", DataType::Date32, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("raw", DataType::BinaryView, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Decimal128Array::from(vec![12345i128, -500i128]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(Date32Array::from(vec![19_782i32, 0i32])),
            Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_000_000i64, 0i64]).with_timezone("UTC")),
            Arc::new(BinaryViewArray::from(vec![b"hi".as_slice(), b"ok".as_slice()])),
        ],
    ).unwrap();

    sink.begin_epoch("txn_ep9", 9, WriteMode::OverwriteTable).expect("begin");
    sink.write_op(SinkWriteOp::Append(&batch)).expect("append");
    let tok = sink.prepare_epoch("txn_ep9", 9).expect("prepare");
    let r = sink.commit_epoch(&tok).expect("commit");
    assert_eq!(r.physical_rows_written, 2);
    assert!(saw_del_by_q.load(Ordering::Acquire), "OverwriteTable must issue _delete_by_query");
    assert!(seen_auth.lock().unwrap().iter().all(|a| a.starts_with("Basic ")));
    let docs = seen_docs.lock().unwrap();
    assert_eq!(docs[0].0, "txn_ep9_0");
    assert_eq!(docs[1].0, "txn_ep9_1");
    assert_eq!(docs[0].1["price"], json!(123.45));
    assert_eq!(docs[0].1["dt"], json!("2024-02-29"));
    assert_eq!(docs[0].1["raw"], json!("aGk="));
}

#[test]
fn e2e_snapshot_runner_iron_ledger_whole_chunk_503_retry_ordered_and_abort() {
    use deltaring_connector::{
        run_table_snapshot_sync, ChangelogBatch, MemorySyncCheckpointStore, ReadMode,
        SyncRunnerConfig,
    };
    use deltaring_core::{DeltaBatch, FrameEnvelope};

    let dst_docs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
    let dst_mapping: Arc<Mutex<Option<serde_json::Map<String, Value>>>> = Arc::new(Mutex::new(None));
    let injected_503 = Arc::new(AtomicBool::new(false));
    let (d_bg, m_bg, f_bg) = (Arc::clone(&dst_docs), Arc::clone(&dst_mapping), Arc::clone(&injected_503));

    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "e2e", "version": { "number": "8.17.0" } })),
        ("GET", "/src_items/_mapping") => MockResp::json(200, &json!({
            "src_items": { "mappings": { "properties": { "id": { "type": "long" }, "amount": { "type": "double" } } } }
        })),
        ("POST", p) if p.starts_with("/src_items/_pit") => MockResp::json(200, &json!({ "id": "pit_e2e" })),
        ("DELETE", "/_pit") => MockResp::json(200, &json!({ "succeeded": true })),
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            if b.get("search_after").is_some() {
                MockResp::json(200, &json!({ "hits": { "hits": [] } }))
            } else {
                // 2 valid docs + 1 null-_source dirty doc => 2 committed + 1 DLQ = 3 source rows!
                MockResp::json(200, &json!({ "hits": { "hits": [
                    { "_id": "1", "_source": { "id": 1, "amount": 12.5 }, "sort": [0] },
                    { "_id": "2", "_source": null, "sort": [1] },
                    { "_id": "3", "_source": { "id": 3, "amount": 37.5 }, "sort": [2] }
                ] } }))
            }
        }
        ("GET", "/dst_items/_mapping") => match m_bg.lock().unwrap().as_ref() {
            None => MockResp::json(404, &json!({})),
            Some(p) => MockResp::json(200, &json!({ "dst_items": { "mappings": { "properties": p } } })),
        },
        ("PUT", "/dst_items") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            *m_bg.lock().unwrap() = Some(b["mappings"]["properties"].as_object().unwrap().clone());
            MockResp::json(200, &json!({ "acknowledged": true }))
        }
        ("POST", p) if p.starts_with("/_bulk") => {
            if !f_bg.swap(true, Ordering::AcqRel) {
                return MockResp::json(503, &json!({ "error": "transient_circuit_breaker" }));
            }
            let txt = String::from_utf8_lossy(&req.body);
            let lines: Vec<&str> = txt.lines().filter(|l| !l.is_empty()).collect();
            let mut st = d_bg.lock().unwrap();
            let mut items = Vec::new();
            let mut i = 0;
            while i < lines.len() {
                let meta: Value = serde_json::from_str(lines[i]).unwrap();
                i += 1;
                if let Some(d) = meta.get("delete") {
                    let id = d["_id"].as_str().unwrap().to_string();
                    st.remove(&id);
                    items.push(json!({ "delete": { "_id": id, "status": 200 } }));
                } else {
                    let id = meta["index"]["_id"].as_str().unwrap().to_string();
                    let doc: Value = serde_json::from_str(lines[i]).unwrap();
                    i += 1;
                    st.insert(id.clone(), doc);
                    items.push(json!({ "index": { "_id": id, "status": 201 } }));
                }
            }
            MockResp::json(200, &json!({ "errors": false, "items": items }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut scfg = base_source_cfg(vec![srv.url()], "src_items");
    scfg.slices = 1;
    scfg.pk_columns = vec!["id".into()];
    let mut source = ElasticsearchSource::from_config(&scfg, 1).unwrap();
    let kcfg = base_sink_cfg(vec![srv.url()], Some("dst_items"));
    let target = TableId::new("elasticsearch", "dst_items");
    let mut sink = ElasticsearchSink::from_config(&kcfg, &target, &["id".into()], 1).unwrap();
    let mut ckpt = MemorySyncCheckpointStore::default();
    let runner_cfg = SyncRunnerConfig {
        pipeline_id: 1,
        table_ord: 1,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };

    let rep = run_table_snapshot_sync(
        &mut source,
        &TableId::new("elasticsearch", "src_items"),
        &mut sink,
        &mut ckpt,
        None,
        &runner_cfg,
    )
    .expect("e2e snapshot sync");
    assert!(rep.iron_ledger.verify_conservation().is_ok(), "5-term Iron Ledger must balance");
    assert_eq!(rep.iron_ledger.source_rows, 3);
    assert_eq!(rep.iron_ledger.sink_committed_rows, 2);
    assert_eq!(rep.iron_ledger.aux_dlq_rows, 1);
    assert_eq!(dst_docs.lock().unwrap().len(), 2);

    // OrderedChangelog (+1 / -1) + abort_by_label
    let rb = sample_orders_batch(&[1, 4], &["del_1", "add_4"], &[12.5, 44.0]);
    let env = FrameEnvelope::new_data(1, 1, 0, 2, 0, 1, 2);
    let db = DeltaBatch::try_new(env, rb, None, Some(arrow_buffer::ScalarBuffer::from(vec![-1i32, 1i32]))).unwrap();
    let cb = ChangelogBatch::from_deltaring(db);
    sink.begin_epoch("ord_ep", 10, WriteMode::Upsert).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap(), 2);
    let tok = sink.prepare_epoch("ord_ep", 10).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);
    let final_docs = dst_docs.lock().unwrap();
    assert!(!final_docs.contains_key("1") && final_docs.contains_key("3") && final_docs.contains_key("4"));

    sink.begin_epoch("ab_ep", 11, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&sample_orders_batch(&[9], &["x"], &[1.0]))).unwrap();
    let ab_tok = sink.prepare_epoch("ab_ep", 11).unwrap();
    sink.abort_by_label("ab_ep", Some(&ab_tok)).unwrap();
}

#[test]
fn source_incremental_pit_pk_tiebreaker_rotation_close_and_sigv4_debug_redaction() {
    let closed_pits = Arc::new(Mutex::new(Vec::<String>::new()));
    let cp_bg = Arc::clone(&closed_pits);
    let saw_valid_bool_query = Arc::new(AtomicBool::new(false));
    let q_bg = Arc::clone(&saw_valid_bool_query);

    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/inc_pit/_mapping") => MockResp::json(200, &json!({
            "inc_pit": { "mappings": { "properties": {
                "order_id": { "type": "long" },
                "updated_at": { "type": "long" },
                "val": { "type": "double" }
            } } }
        })),
        ("POST", p) if p.starts_with("/inc_pit/_pit") => MockResp::json(200, &json!({ "id": "pit_v1" })),
        ("DELETE", "/_pit") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            cp_bg.lock().unwrap().push(b["id"].as_str().unwrap().to_string());
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        ("POST", "/inc_pit/_search") => {
            // high_water query (no PIT): MUST NOT sort by _id when pk_columns=["order_id"]
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let sort_str = b["sort"].to_string();
            assert!(!sort_str.contains("\"_id\""), "incremental high_water must use configured PK tiebreaker, not _id: {sort_str}");
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": "doc3", "sort": [200, 30] }] } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let sort_arr = b["sort"].as_array().expect("sort array");
            // Strictly enforce ES 8 PIT rules: no _id sort, 3 sort keys [wm, order_id, _shard_doc]
            assert_eq!(sort_arr.len(), 3, "incremental PIT sort must be [wm, pk, _shard_doc]");
            assert!(!b["sort"].to_string().contains("\"_id\""));
            if let Some(sa) = b.get("search_after").and_then(Value::as_array) {
                assert_eq!(sa.len(), 3, "PIT search_after MUST have 3 elements matching [wm, pk, _shard_doc]");
                // Page 2: exhausted
                MockResp::json(200, &json!({ "pit_id": "pit_v2", "hits": { "hits": [] } }))
            } else {
                // Page 1: verify bool.should ((wm > since_wm) OR (wm == since_wm AND pk > since_pk))
                let q_str = b["query"].to_string();
                assert!(q_str.contains("\"should\"") && q_str.contains("\"order_id\""), "expected bool.should PK tiebreak query: {q_str}");
                q_bg.store(true, Ordering::Release);
                // Rotate pit_v1 -> pit_v2!
                MockResp::json(200, &json!({
                    "pit_id": "pit_v2",
                    "hits": { "hits": [
                        { "_id": "doc2", "_source": { "order_id": 20, "updated_at": 200, "val": 2.0 }, "sort": [200, 20, 0] },
                        { "_id": "doc3", "_source": { "order_id": 30, "updated_at": 200, "val": 3.0 }, "sort": [200, 30, 1] }
                    ] }
                }))
            }
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg = base_source_cfg(vec![srv.url()], "inc_pit");
    cfg.watermark_field = Some("updated_at".into());
    cfg.pk_columns = vec!["order_id".into()];
    cfg.slices = 1;
    let mut src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let tid = TableId::new("elasticsearch", "inc_pit");
    let spec = src.table_spec(&tid).unwrap();

    let since = deltaring_connector::OpaqueCursor::opaque_token(
        serde_json::to_vec(&deltaring_connectors::search::SearchIncrementalCursor {
            watermark: json!(200),
            last_id: json!(10),
        }).unwrap(),
    );
    src.configure_incremental_from(&tid, Some(&since)).unwrap();
    let _hw = src.incremental_high_water(&tid).unwrap().expect("hw");
    let (split, _) = src.next_split(&spec, None, 100).unwrap().expect("split");
    let rows: usize = src.read_split(&spec, &split).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows, 2);
    assert!(saw_valid_bool_query.load(Ordering::Acquire));
    // PIT must already be closed (even BEFORE `src` drops!) with the ROTATED id "pit_v2"!
    assert_eq!(*closed_pits.lock().unwrap(), vec!["pit_v2".to_string()]);
    drop(src);

    // Redacted Debug + SigV4 canonical query string avoids double-encoding %20
    let mut s_cfg = base_source_cfg(vec![srv.url()], "inc_pit");
    s_cfg.auth_mode = SearchAuthMode::Sigv4;
    s_cfg.aws_access_key_id = Some("AKIA_TEST_KEY".into());
    s_cfg.aws_secret_access_key = Some(RedactedString::new("super_secret_aws_key"));
    s_cfg.aws_session_token = Some(RedactedString::new("super_secret_aws_sess"));
    let cli = SearchHttpClient::from_source_config(&s_cfg).unwrap();
    let dbg = format!("{cli:?}");
    assert!(!dbg.contains("super_secret_aws_key") && !dbg.contains("super_secret_aws_sess") && !dbg.contains("AKIA_TEST_KEY"));
}

#[test]
fn sink_preserves_same_doc_id_order_across_429_parallel_workers_abort_and_refresh_before_overwrite() {
    let ops_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let docs = Arc::new(Mutex::new(HashMap::<String, Value>::new()));
    let injected_429 = Arc::new(AtomicBool::new(false));
    let (ol, ds, f429) = (Arc::clone(&ops_log), Arc::clone(&docs), Arc::clone(&injected_429));

    let srv = MockHttpServer::start(move |req| {
        if req.path.ends_with("/_refresh") {
            ol.lock().unwrap().push("refresh".into());
            return MockResp::json(200, &json!({ "_shards": { "successful": 1 } }));
        }
        if req.path.contains("_delete_by_query") {
            ol.lock().unwrap().push("delete_by_query".into());
            ds.lock().unwrap().clear();
            return MockResp::json(200, &json!({ "deleted": 0 }));
        }
        let txt = String::from_utf8_lossy(&req.body);
        let lines: Vec<&str> = txt.lines().filter(|l| !l.is_empty()).collect();
        let mut items = Vec::new();
        let mut i = 0;
        let mut d = ds.lock().unwrap();
        while i < lines.len() {
            let meta: Value = serde_json::from_str(lines[i]).unwrap();
            i += 1;
            if let Some(del) = meta.get("delete") {
                let id = del["_id"].as_str().unwrap().to_string();
                d.remove(&id);
                ol.lock().unwrap().push(format!("del:{id}"));
                items.push(json!({ "delete": { "_id": id, "status": 200 } }));
            } else {
                let id = meta["index"]["_id"].as_str().unwrap().to_string();
                let doc: Value = serde_json::from_str(lines[i]).unwrap();
                i += 1;
                if id == "1" && !f429.swap(true, Ordering::AcqRel) {
                    ol.lock().unwrap().push("429:1".into());
                    items.push(json!({ "index": { "_id": id, "status": 429 } }));
                } else {
                    d.insert(id.clone(), doc);
                    ol.lock().unwrap().push(format!("idx:{id}"));
                    items.push(json!({ "index": { "_id": id, "status": 201 } }));
                }
            }
        }
        let has_err = items.iter().any(|it| it.as_object().unwrap().values().next().unwrap()["status"].as_u64().unwrap() >= 400);
        MockResp::json(200, &json!({ "errors": has_err, "items": items }))
    });

    let mut cfg = base_sink_cfg(vec![srv.url()], Some("ord_idx"));
    cfg.max_bulk_docs = 2;
    cfg.parallel_workers = 4;
    let tid = TableId::new("elasticsearch", "ord_idx");
    let mut sink = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();

    // Epoch: OverwriteTable + Upsert(id=1,2,3,4,5) followed by DeleteByKey(id=1) in same epoch
    // Even with 429 on index(id=1) AND parallel_workers=4, delete(id=1) MUST execute strictly AFTER retried index(id=1)!
    sink.begin_epoch("ep_ord", 1, WriteMode::OverwriteTable).unwrap();
    let b = sample_orders_batch(&[1, 2, 3, 4, 5], &["a", "b", "c", "d", "e"], &[1.0, 2.0, 3.0, 4.0, 5.0]);
    sink.write_op(SinkWriteOp::Upsert { batch: &b, changed_cols_mask: None }).unwrap();
    let del_rb = sample_orders_batch(&[1], &["a"], &[1.0]);
    sink.write_op(SinkWriteOp::DeleteByKey(&del_rb)).unwrap();
    let tok = sink.prepare_epoch("ep_ord", 1).unwrap();
    let rep = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rep.physical_rows_written, 6);

    // 1) _refresh called strictly BEFORE _delete_by_query
    let log = ops_log.lock().unwrap();
    assert_eq!(&log[0..2], &["refresh".to_string(), "delete_by_query".to_string()]);
    // 2) For id=1: 429:1 -> idx:1 -> del:1 in exact causal order; final doc "1" MUST remain deleted!
    let pos_429 = log.iter().position(|x| x == "429:1").unwrap();
    let pos_idx1 = log.iter().position(|x| x == "idx:1").unwrap();
    let pos_del1 = log.iter().position(|x| x == "del:1").unwrap();
    assert!(pos_429 < pos_idx1 && pos_idx1 < pos_del1, "same-_id ordering violated: {log:?}");
    assert!(!docs.lock().unwrap().contains_key("1"), "deleted doc 1 must NOT be resurrected by 429 retry");
}

#[test]
fn source_incremental_pit_id_only_no_early_truncate_and_keyword_numeric_string_pk() {
    use deltaring_connectors::search::SearchIncrementalCursor;

    // 1) Trigger A: _id-only PK with PIT enabled sorts by [wm asc, _shard_doc asc] (NOT _id order!).
    //    high_water picks arbitrary _id="m" at wm=100; Page 1 in _shard_doc order starts with _id="z" > "m".
    //    MUST NOT truncate + done=true on Page 1; MUST fetch Page 2 and emit ["a", "b", "m"] while stopping at wm=200!
    let page_calls = Arc::new(AtomicUsize::new(0));
    let pc_bg = Arc::clone(&page_calls);
    let srv_a = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/id_pit/_mapping") => MockResp::json(200, &json!({
            "id_pit": { "mappings": { "properties": { "updated_at": { "type": "long" }, "val": { "type": "long" } } } }
        })),
        ("POST", p) if p.starts_with("/id_pit/_pit") => MockResp::json(200, &json!({ "id": "pit_id_only" })),
        ("DELETE", "/_pit") => MockResp::json(200, &json!({ "succeeded": true })),
        ("POST", "/id_pit/_search") => {
            // Arbitrary tie pick at wm=100: _id="m"
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": "m", "sort": [100] }] } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            if b.get("_source") == Some(&json!(false)) {
                // High-water tie-scan for term: { updated_at: 100 } BEFORE concurrent doc "z" arrives:
                // docs at wm=100 are ["a", "b", "m"], so true lexicographic max _id is "m".
                if b.get("search_after").is_some() {
                    return MockResp::json(200, &json!({ "hits": { "hits": [] } }));
                }
                return MockResp::json(200, &json!({ "hits": { "hits": [
                    { "_id": "a", "sort": [0] },
                    { "_id": "b", "sort": [1] },
                    { "_id": "m", "sort": [2] }
                ] } }));
            }
            let n = pc_bg.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                // First hit in _shard_doc order has concurrent doc _id="z" > "m" at wm=100!
                MockResp::json(200, &json!({ "hits": { "hits": [
                    { "_id": "z", "_source": { "updated_at": 100, "val": 9 }, "sort": [100, 0] }
                ] } }))
            } else {
                // Second page has _id="a", "b", "m" at wm=100, followed by wm=200 (upper cutoff)
                MockResp::json(200, &json!({ "hits": { "hits": [
                    { "_id": "a", "_source": { "updated_at": 100, "val": 1 }, "sort": [100, 1] },
                    { "_id": "b", "_source": { "updated_at": 100, "val": 2 }, "sort": [100, 2] },
                    { "_id": "m", "_source": { "updated_at": 100, "val": 3 }, "sort": [100, 3] },
                    { "_id": "w", "_source": { "updated_at": 200, "val": 4 }, "sort": [200, 4] }
                ] } }))
            }
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg_a = base_source_cfg(vec![srv_a.url()], "id_pit");
    cfg_a.watermark_field = Some("updated_at".into());
    cfg_a.pk_columns = vec!["_id".into()];
    cfg_a.slices = 1;
    let mut src_a = ElasticsearchSource::from_config(&cfg_a, 1).unwrap();
    let tid_a = TableId::new("elasticsearch", "id_pit");
    let spec_a = src_a.table_spec(&tid_a).unwrap();
    src_a.configure_incremental_from(&tid_a, None).unwrap();
    let hw_a = src_a.incremental_high_water(&tid_a).unwrap().expect("hw_a");
    let hw_a_cur: SearchIncrementalCursor = serde_json::from_slice(hw_a.raw_bytes()).unwrap();
    assert_eq!(hw_a_cur.last_id, json!("m"));
    let (sp_a, _) = src_a.next_split(&spec_a, None, 100).unwrap().unwrap();
    let mut got_ids = Vec::new();
    for b in src_a.read_split(&spec_a, &sp_a).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("_id").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..col.len() { got_ids.push(col.value(i).to_string()); }
    }
    assert_eq!(page_calls.load(Ordering::Relaxed), 2, "must not stop on Page 1 when _id is not the active sort key");
    assert_eq!(got_ids, vec!["a", "b", "m"], "must emit all _id <= 'm' docs and stop on wm=200");

    // 2) Trigger B: keyword PK with numeric strings ("10" < "2" lexicographically in ES!).
    //    Must preserve Value::String in SearchIncrementalCursor.last_id, compare lexicographically
    //    (NEVER parse::<i128>()), and emit JSON string "10" in bool range query!
    let saw_string_range = Arc::new(AtomicBool::new(false));
    let sr_bg = Arc::clone(&saw_string_range);
    let srv_b = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/kw_pk/_mapping") => MockResp::json(200, &json!({
            "kw_pk": { "mappings": { "properties": { "code": { "type": "keyword" }, "updated_at": { "type": "long" } } } }
        })),
        ("POST", p) if p.starts_with("/kw_pk/_pit") => MockResp::json(200, &json!({ "id": "pit_kw" })),
        ("DELETE", "/_pit") => MockResp::json(200, &json!({ "succeeded": true })),
        ("POST", "/kw_pk/_search") => {
            // Lexicographic desc: "2" > "10"
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": "d2", "sort": [100, "2"] }] } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            if b.get("search_after").is_some() {
                return MockResp::json(200, &json!({ "hits": { "hits": [] } }));
            }
            if let Some(q) = b.get("query") {
                if q.to_string().contains("\"gt\":\"10\"") {
                    sr_bg.store(true, Ordering::Release);
                    // Only doc "2" > "10" lexicographically
                    return MockResp::json(200, &json!({ "hits": { "hits": [
                        { "_id": "d2", "_source": { "code": "2", "updated_at": 100 }, "sort": [100, "2", 1] }
                    ] } }));
                }
            }
            // Initial run: ES returns lexicographic order ["10", "2"]
            MockResp::json(200, &json!({ "hits": { "hits": [
                { "_id": "d10", "_source": { "code": "10", "updated_at": 100 }, "sort": [100, "10", 0] },
                { "_id": "d2", "_source": { "code": "2", "updated_at": 100 }, "sort": [100, "2", 1] }
            ] } }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg_b = base_source_cfg(vec![srv_b.url()], "kw_pk");
    cfg_b.watermark_field = Some("updated_at".into());
    cfg_b.pk_columns = vec!["code".into()];
    cfg_b.slices = 1;
    let mut src_b = ElasticsearchSource::from_config(&cfg_b, 1).unwrap();
    let tid_b = TableId::new("elasticsearch", "kw_pk");
    let spec_b = src_b.table_spec(&tid_b).unwrap();

    // Run 1: both "10" and "2" must be emitted (no false 10 > 2 truncation!)
    src_b.configure_incremental_from(&tid_b, None).unwrap();
    let hw_b1 = src_b.incremental_high_water(&tid_b).unwrap().expect("hw_b1");
    let hw_b1_cur: SearchIncrementalCursor = serde_json::from_slice(hw_b1.raw_bytes()).unwrap();
    assert_eq!(hw_b1_cur.last_id, Value::String("2".into()));
    let (sp_b1, _) = src_b.next_split(&spec_b, None, 100).unwrap().unwrap();
    let mut run1_codes = Vec::new();
    for b in src_b.read_split(&spec_b, &sp_b1).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("code").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..col.len() { run1_codes.push(col.value(i).to_string()); }
    }
    assert_eq!(run1_codes, vec!["10", "2"]);

    // Run 2: resuming from (100, "10") when "2" arrives -> "2" > "10" lexicographically!
    let since_10 = deltaring_connector::OpaqueCursor::opaque_token(
        serde_json::to_vec(&SearchIncrementalCursor { watermark: json!(100), last_id: json!("10") }).unwrap(),
    );
    src_b.configure_incremental_from(&tid_b, Some(&since_10)).unwrap();
    let hw_b2 = src_b.incremental_high_water(&tid_b).unwrap().expect("hw_b2");
    let hw_b2_cur: SearchIncrementalCursor = serde_json::from_slice(hw_b2.raw_bytes()).unwrap();
    assert_eq!(hw_b2_cur.last_id, json!("2"), "newly arrived keyword '2' must advance past '10'");
    let (sp_b2, _) = src_b.next_split(&spec_b, None, 100).unwrap().unwrap();
    let mut run2_codes = Vec::new();
    for b in src_b.read_split(&spec_b, &sp_b2).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("code").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..col.len() { run2_codes.push(col.value(i).to_string()); }
    }
    assert!(saw_string_range.load(Ordering::Acquire), "range query must preserve JSON string '10', not integer 10");
    assert_eq!(run2_codes, vec!["2"]);
}

#[test]
fn source_incremental_id_only_true_max_id_tie_scan_and_no_infinite_dup_loop() {
    use deltaring_connector::{
        run_table_snapshot_sync, MemorySyncCheckpointStore, ReadMode, SyncRunnerConfig,
    };

    // Exact Trigger (A) repro: docs {"_id":"a", updated_at:100}, {"_id":"m", updated_at:100},
    // {"_id":"z", updated_at:100} with _id-only PK (tiebreaker_pk() == None).
    // Step 1 high_water arbitrarily returns middle tie "_id":"m"; Step 2 PIT tie-scan MUST
    // paginate with _source:false + [_shard_doc:asc], rotate/close PIT, and compute true max "z".
    let src_docs: Arc<Mutex<Vec<(String, i64, i64)>>> = Arc::new(Mutex::new(vec![
        ("m".into(), 100, 2),
        ("a".into(), 100, 1),
        ("z".into(), 100, 3),
    ]));
    let dst_appended: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let closed_pits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let pit_seq = Arc::new(AtomicUsize::new(0));
    let data_search_calls = Arc::new(AtomicUsize::new(0));
    let (sd_bg, da_bg, cp_bg, ps_bg, ds_bg) = (
        Arc::clone(&src_docs),
        Arc::clone(&dst_appended),
        Arc::clone(&closed_pits),
        Arc::clone(&pit_seq),
        Arc::clone(&data_search_calls),
    );

    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/ties_src/_mapping") => MockResp::json(200, &json!({
            "ties_src": { "mappings": { "properties": { "updated_at": { "type": "long" }, "val": { "type": "long" } } } }
        })),
        ("GET", "/ties_dst/_mapping") => MockResp::json(200, &json!({
            "ties_dst": { "mappings": { "properties": { "updated_at": { "type": "long" }, "val": { "type": "long" } } } }
        })),
        ("POST", p) if p.starts_with("/ties_src/_pit") => {
            let n = ps_bg.fetch_add(1, Ordering::Relaxed) + 1;
            MockResp::json(200, &json!({ "id": format!("pit_{n}") }))
        }
        ("DELETE", "/_pit") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            cp_bg.lock().unwrap().push(b["id"].as_str().unwrap().to_string());
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        ("POST", "/ties_src/_search") => {
            // Deliberately return arbitrary middle tie "_id":"m" for max_wm!
            let list = sd_bg.lock().unwrap().clone();
            let max_wm = list.iter().map(|d| d.1).max().unwrap();
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": "m", "sort": [max_wm] }] } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let list = sd_bg.lock().unwrap().clone();
            if b.get("_source") == Some(&json!(false)) {
                // Dedicated PIT tie-scan: query = { term: { updated_at: max_wm } }, sort = [{ _shard_doc: asc }]
                let target_wm = b["query"]["term"]["updated_at"].as_i64().expect("term updated_at");
                let matching: Vec<(usize, String)> = list.iter().enumerate()
                    .filter(|(_, (_, wm, _))| *wm == target_wm)
                    .map(|(idx, (id, _, _))| (idx, id.clone()))
                    .collect();
                let start = b.get("search_after").and_then(Value::as_array)
                    .and_then(|a| a.first()).and_then(Value::as_u64).map_or(0, |s| (s as usize) + 1);
                let size = b["size"].as_u64().unwrap_or(2) as usize;
                let hits: Vec<Value> = matching.into_iter()
                    .filter(|(idx, _)| *idx >= start)
                    .take(size)
                    .map(|(idx, id)| json!({ "_id": id, "sort": [idx] }))
                    .collect();
                let cur_pit = b["pit"]["id"].as_str().unwrap();
                let rot_pit = format!("{cur_pit}_rot");
                return MockResp::json(200, &json!({ "pit_id": rot_pit, "hits": { "hits": hits } }));
            }
            // Data split scan (PIT with sort [updated_at asc, _shard_doc asc])
            ds_bg.fetch_add(1, Ordering::Relaxed);
            let mut indexed: Vec<(usize, String, i64, i64)> = list.into_iter().enumerate()
                .map(|(i, (id, wm, v))| (i, id, wm, v)).collect();
            indexed.sort_by_key(|(i, _, wm, _)| (*wm, *i));
            let after_wm_doc = b.get("search_after").and_then(Value::as_array)
                .map(|a| (a[0].as_i64().unwrap(), a[1].as_u64().unwrap() as usize));
            let size = b["size"].as_u64().unwrap_or(2) as usize;
            let hits: Vec<Value> = indexed.into_iter()
                .filter(|(i, _, wm, _)| after_wm_doc.is_none_or(|(aw, ai)| (*wm, *i) > (aw, ai)))
                .take(size)
                .map(|(i, id, wm, v)| json!({
                    "_id": id,
                    "_source": { "updated_at": wm, "val": v },
                    "sort": [wm, i]
                }))
                .collect();
            MockResp::json(200, &json!({ "hits": { "hits": hits } }))
        }
        ("POST", p) if p.starts_with("/_bulk") => {
            let txt = String::from_utf8_lossy(&req.body);
            let lines: Vec<&str> = txt.lines().filter(|l| !l.is_empty()).collect();
            let mut items = Vec::new();
            let mut i = 0;
            while i + 1 < lines.len() {
                let meta: Value = serde_json::from_str(lines[i]).unwrap();
                let doc: Value = serde_json::from_str(lines[i + 1]).unwrap();
                i += 2;
                let id = meta["index"]["_id"].as_str().unwrap().to_string();
                da_bg.lock().unwrap().push((id.clone(), doc));
                items.push(json!({ "index": { "_id": id, "status": 201 } }));
            }
            MockResp::json(200, &json!({ "errors": false, "items": items }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut scfg = base_source_cfg(vec![srv.url()], "ties_src");
    scfg.watermark_field = Some("updated_at".into());
    scfg.pk_columns = vec!["_id".into()];
    scfg.slices = 1;
    scfg.page_size = 2; // Forces multi-page PIT tie-scan across 3 tied docs!
    let mut source = ElasticsearchSource::from_config(&scfg, 1).unwrap();
    let kcfg = base_sink_cfg(vec![srv.url()], Some("ties_dst"));
    let dst_tid = TableId::new("elasticsearch", "ties_dst");
    let mut sink = ElasticsearchSink::from_config(&kcfg, &dst_tid, &[], 1).unwrap();
    let mut ckpt = MemorySyncCheckpointStore::default();
    let runner_cfg = SyncRunnerConfig {
        pipeline_id: 1,
        table_ord: 1,
        read_mode: ReadMode::IncrementalBatch,
        write_mode: WriteMode::Append,
        ..Default::default()
    };
    let src_tid = TableId::new("elasticsearch", "ties_src");

    // Run 1: must compute true max _id="z" (NOT arbitrary "m"), sync all 3 docs ["m","a","z"], and close rotated tie-scan PIT!
    let r1 = run_table_snapshot_sync(&mut source, &src_tid, &mut sink, &mut ckpt, None, &runner_cfg).unwrap();
    assert_eq!(r1.iron_ledger.sink_committed_rows, 3);
    assert_eq!(dst_appended.lock().unwrap().len(), 3);
    assert!(closed_pits.lock().unwrap().iter().any(|p| p.contains("_rot")), "rotated tie-scan PIT must be closed on drop");

    // Run 2 (no new docs): hw == (100, "z") <= since (100, "z") -> incremental_empty=true -> ZERO data scans, ZERO dupes!
    let data_calls_before_r2 = data_search_calls.load(Ordering::Relaxed);
    let r2 = run_table_snapshot_sync(&mut source, &src_tid, &mut sink, &mut ckpt, None, &runner_cfg).unwrap();
    assert_eq!(r2.iron_ledger.sink_committed_rows, 3, "Run 2 MUST commit 0 new rows (no infinite dup loop!)");
    assert_eq!(dst_appended.lock().unwrap().len(), 3);
    assert_eq!(data_search_calls.load(Ordering::Relaxed), data_calls_before_r2, "Run 2 MUST NOT execute data _search");

    // Run 3 (new tie "_id":"zz" arrives at SAME watermark 100!): must advance cursor to (100, "zz") and emit ONLY "zz"!
    src_docs.lock().unwrap().push(("zz".into(), 100, 4));
    let r3 = run_table_snapshot_sync(&mut source, &src_tid, &mut sink, &mut ckpt, None, &runner_cfg).unwrap();
    assert_eq!(r3.iron_ledger.sink_committed_rows, 4);
    assert_eq!(dst_appended.lock().unwrap().len(), 4);
    assert_eq!(dst_appended.lock().unwrap()[3].1["val"], json!(4));

    // Run 4 (no new docs): still 0 new rows!
    let r4 = run_table_snapshot_sync(&mut source, &src_tid, &mut sink, &mut ckpt, None, &runner_cfg).unwrap();
    assert_eq!(r4.iron_ledger.sink_committed_rows, 4);
    assert_eq!(dst_appended.lock().unwrap().len(), 4);
}

#[test]
fn source_incremental_empty_fence_blocks_unbounded_scan_and_non_pit_doc_fallback() {
    use deltaring_connectors::search::SearchIncrementalCursor;

    // 1) Trigger (B): PK tiebreaker & empty-index incremental_empty fence.
    //    When incremental_high_water sees empty hits OR hw <= since, next_split MUST return Ok(None)
    //    without opening a PIT or scanning — even if a new doc arrives right after incremental_high_water!
    let docs: Arc<Mutex<Vec<(i64, i64)>>> = Arc::new(Mutex::new(Vec::new()));
    let pit_opens = Arc::new(AtomicUsize::new(0));
    let (d_bg, po_bg) = (Arc::clone(&docs), Arc::clone(&pit_opens));

    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/fence_idx/_mapping") => MockResp::json(200, &json!({
            "fence_idx": { "mappings": { "properties": { "order_id": { "type": "long" }, "updated_at": { "type": "long" } } } }
        })),
        ("POST", p) if p.starts_with("/fence_idx/_pit") => {
            po_bg.fetch_add(1, Ordering::Relaxed);
            MockResp::json(200, &json!({ "id": "pit_fence" }))
        }
        ("DELETE", "/_pit") => MockResp::json(200, &json!({ "succeeded": true })),
        ("POST", "/fence_idx/_search") => {
            let mut list = d_bg.lock().unwrap().clone();
            list.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
            let hits: Vec<Value> = list.into_iter().take(1)
                .map(|(oid, wm)| json!({ "_id": format!("d{oid}"), "sort": [wm, oid] })).collect();
            MockResp::json(200, &json!({ "hits": { "hits": hits } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            if b.get("search_after").is_some() {
                return MockResp::json(200, &json!({ "hits": { "hits": [] } }));
            }
            let mut list = d_bg.lock().unwrap().clone();
            list.sort_by_key(|&(oid, wm)| (wm, oid));
            let hits: Vec<Value> = list.into_iter().enumerate()
                .map(|(i, (oid, wm))| json!({ "_id": format!("d{oid}"), "_source": { "order_id": oid, "updated_at": wm }, "sort": [wm, oid, i] }))
                .collect();
            MockResp::json(200, &json!({ "hits": { "hits": hits } }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg = base_source_cfg(vec![srv.url()], "fence_idx");
    cfg.watermark_field = Some("updated_at".into());
    cfg.pk_columns = vec!["order_id".into()];
    cfg.slices = 1;
    let mut src = ElasticsearchSource::from_config(&cfg, 1).unwrap();
    let tid = TableId::new("elasticsearch", "fence_idx");
    let spec = src.table_spec(&tid).unwrap();

    // Case 1a: empty index -> incremental_high_water returns None and sets incremental_empty=true.
    src.configure_incremental_from(&tid, None).unwrap();
    assert!(src.incremental_high_water(&tid).unwrap().is_none());
    // Even if a doc arrives between incremental_high_water and next_split, next_split MUST short-circuit!
    docs.lock().unwrap().push((10, 100));
    assert!(src.next_split(&spec, None, 100).unwrap().is_none());
    assert_eq!(pit_opens.load(Ordering::Relaxed), 0, "empty fence must NOT open PIT");

    // Case 1b: next run resets incremental_empty in configure_incremental_from -> syncs (10, 100)
    src.configure_incremental_from(&tid, None).unwrap();
    let hw1 = src.incremental_high_water(&tid).unwrap().expect("hw1");
    let (sp1, _) = src.next_split(&spec, None, 100).unwrap().expect("split 1");
    let rows1: usize = src.read_split(&spec, &sp1).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows1, 1);
    assert_eq!(pit_opens.load(Ordering::Relaxed), 1);

    // Case 1c: hw <= since -> incremental_empty=true blocks unbounded scan even if (20, 200) arrives right after!
    src.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let hw2 = src.incremental_high_water(&tid).unwrap().expect("hw2 == hw1");
    assert_eq!(hw2, hw1);
    docs.lock().unwrap().push((20, 200));
    assert!(src.next_split(&spec, None, 100).unwrap().is_none(), "hw <= since MUST short-circuit next_split");
    assert_eq!(pit_opens.load(Ordering::Relaxed), 1, "hw <= since must NOT open PIT");

    // Case 1d: subsequent run resets incremental_empty and cleanly ingests (20, 200)
    src.configure_incremental_from(&tid, Some(&hw2)).unwrap();
    let hw3 = src.incremental_high_water(&tid).unwrap().expect("hw3");
    let hw3_cur: SearchIncrementalCursor = serde_json::from_slice(hw3.raw_bytes()).unwrap();
    assert_eq!((hw3_cur.watermark, hw3_cur.last_id), (json!(200), json!(20)));
    let (sp3, _) = src.next_split(&spec, None, 100).unwrap().expect("split 3");
    let rows3: usize = src.read_split(&spec, &sp3).unwrap().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(rows3, 1);

    // 2) Non-PIT fallback when _id fielddata is disabled (400 on _id sort -> _doc pagination tie-scan)
    let srv_nopit = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({ "error": "pit disabled" })),
        ("POST", "/nopit/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let sort_s = b["sort"].to_string();
            if sort_s.contains("\"_id\"") {
                return MockResp::json(400, &json!({ "error": "Fielddata access on the _id field is disallowed" }));
            }
            if sort_s.contains("\"_doc\"") {
                let all = ["m", "a", "z"];
                let from = b["from"].as_u64().unwrap_or(0) as usize;
                let size = b["size"].as_u64().unwrap_or(2) as usize;
                let hits: Vec<Value> = all.iter().skip(from).take(size)
                    .map(|id| json!({ "_id": id, "sort": [0] })).collect();
                return MockResp::json(200, &json!({ "hits": { "hits": hits } }));
            }
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": "m", "sort": [100] }] } }))
        }
        _ => MockResp::json(404, &json!({})),
    });
    let mut np_cfg = base_source_cfg(vec![srv_nopit.url()], "nopit");
    np_cfg.watermark_field = Some("updated_at".into());
    np_cfg.pk_columns = vec!["_id".into()];
    np_cfg.page_size = 2;
    let mut np_src = ElasticsearchSource::from_config(&np_cfg, 1).unwrap();
    let np_tid = TableId::new("elasticsearch", "nopit");
    np_src.configure_incremental_from(&np_tid, None).unwrap();
    let np_hw = np_src.incremental_high_water(&np_tid).unwrap().expect("np_hw");
    let np_cur: SearchIncrementalCursor = serde_json::from_slice(np_hw.raw_bytes()).unwrap();
    assert_eq!((np_cur.watermark, np_cur.last_id), (json!(100), json!("z")));
}

#[test]
fn source_composite_pk_falls_back_to_unique_id_for_incremental_and_non_pit_pagination() {
    use deltaring_connectors::search::SearchIncrementalCursor;

    // 1) Incremental composite PK ["tenant_id", "order_id"] with watermark_field="updated_at":
    //    Run 1 commits (100, "t1", 1) with _id="t1|1". Then (100, "t1", 2) with _id="t1|2" arrives
    //    sharing the SAME watermark AND SAME leading PK column "t1". Falling back to unique _id
    //    tiebreaking MUST NOT drop order_id=2 or falsely set incremental_empty=true!
    type CompDoc = (String, String, i64, i64);
    let inc_docs: Arc<Mutex<Vec<CompDoc>>> = Arc::new(Mutex::new(vec![
        ("t1|1".into(), "t1".into(), 1, 100),
    ]));
    let id_bg = Arc::clone(&inc_docs);
    let srv_inc = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/comp_inc/_mapping") => MockResp::json(200, &json!({
            "comp_inc": { "mappings": { "properties": {
                "tenant_id": { "type": "keyword" }, "order_id": { "type": "long" }, "updated_at": { "type": "long" }
            } } }
        })),
        ("POST", p) if p.starts_with("/comp_inc/_pit") => MockResp::json(200, &json!({ "id": "pit_comp" })),
        ("DELETE", "/_pit") => MockResp::json(200, &json!({ "succeeded": true })),
        ("POST", "/comp_inc/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(b["sort"], json!([{ "updated_at": "desc" }]), "composite PK must NOT sort by leading PK column alone");
            let list = id_bg.lock().unwrap().clone();
            let max_wm = list.iter().map(|d| d.3).max().unwrap();
            let first = list.iter().find(|d| d.3 == max_wm).unwrap();
            MockResp::json(200, &json!({ "hits": { "hits": [{ "_id": first.0, "sort": [max_wm] }] } }))
        }
        ("POST", "/_search") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            let list = id_bg.lock().unwrap().clone();
            if b.get("_source") == Some(&json!(false)) {
                let target_wm = b["query"]["term"]["updated_at"].as_i64().unwrap();
                let start = b.get("search_after").and_then(Value::as_array)
                    .and_then(|a| a.first()).and_then(Value::as_u64).map_or(0, |s| (s as usize) + 1);
                let hits: Vec<Value> = list.iter().enumerate()
                    .filter(|(i, d)| d.3 == target_wm && *i >= start)
                    .map(|(i, d)| json!({ "_id": d.0, "sort": [i] }))
                    .collect();
                return MockResp::json(200, &json!({ "hits": { "hits": hits } }));
            }
            // Verify range query does NOT filter on tenant_id alone!
            let q_str = b.get("query").map(Value::to_string).unwrap_or_default();
            assert!(!q_str.contains("tenant_id"), "composite PK incremental query must not drop ties via tenant_id range: {q_str}");
            if b.get("search_after").is_some() {
                return MockResp::json(200, &json!({ "hits": { "hits": [] } }));
            }
            let hits: Vec<Value> = list.iter().enumerate()
                .map(|(i, (id, t, oid, wm))| json!({
                    "_id": id,
                    "_source": { "tenant_id": t, "order_id": oid, "updated_at": wm },
                    "sort": [wm, i]
                }))
                .collect();
            MockResp::json(200, &json!({ "hits": { "hits": hits } }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut inc_cfg = base_source_cfg(vec![srv_inc.url()], "comp_inc");
    inc_cfg.watermark_field = Some("updated_at".into());
    inc_cfg.pk_columns = vec!["tenant_id".into(), "order_id".into()];
    inc_cfg.slices = 1;
    let mut inc_src = ElasticsearchSource::from_config(&inc_cfg, 1).unwrap();
    let inc_tid = TableId::new("elasticsearch", "comp_inc");
    let inc_spec = inc_src.table_spec(&inc_tid).unwrap();

    // Run 1: commits (100, "t1", 1) -> cursor (100, "t1|1")
    inc_src.configure_incremental_from(&inc_tid, None).unwrap();
    let hw1 = inc_src.incremental_high_water(&inc_tid).unwrap().expect("hw1");
    let c1: SearchIncrementalCursor = serde_json::from_slice(hw1.raw_bytes()).unwrap();
    assert_eq!((c1.watermark, c1.last_id), (json!(100), json!("t1|1")));
    let (sp1, _) = inc_src.next_split(&inc_spec, None, 100).unwrap().expect("sp1");
    let mut r1_oids = Vec::new();
    for b in inc_src.read_split(&inc_spec, &sp1).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        r1_oids.extend_from_slice(col.values());
    }
    assert_eq!(r1_oids, vec![1]);

    // Run 2: doc (100, "t1", 2) arrives at SAME watermark=100 and SAME tenant_id="t1" -> MUST NOT be skipped!
    inc_docs.lock().unwrap().push(("t1|2".into(), "t1".into(), 2, 100));
    inc_src.configure_incremental_from(&inc_tid, Some(&hw1)).unwrap();
    let hw2 = inc_src.incremental_high_water(&inc_tid).unwrap().expect("hw2");
    let c2: SearchIncrementalCursor = serde_json::from_slice(hw2.raw_bytes()).unwrap();
    assert_eq!((c2.watermark, c2.last_id), (json!(100), json!("t1|2")));
    let (sp2, _) = inc_src.next_split(&inc_spec, None, 100).unwrap().expect("sp2 must NOT be None");
    let mut r2_oids = Vec::new();
    for b in inc_src.read_split(&inc_spec, &sp2).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        r2_oids.extend_from_slice(col.values());
    }
    assert_eq!(r2_oids, vec![2], "composite PK doc (100, t1, 2) must be emitted on Run 2");

    // 2) Non-PIT snapshot pagination with composite PK ["tenant_id", "order_id"] and page_size=1:
    //    All 3 docs share tenant_id="t1". Must paginate via _scroll with [{"_doc":"asc"}] (never search_after on _doc) and return ALL 3 docs!
    let np_offset = Arc::new(AtomicUsize::new(0));
    let np_closed = Arc::new(AtomicUsize::new(0));
    let (npo_bg, npc_bg) = (Arc::clone(&np_offset), Arc::clone(&np_closed));
    let srv_np = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => MockResp::json(200, &json!({ "cluster_name": "es8", "version": { "number": "8.17.0" } })),
        ("GET", "/comp_np/_mapping") => MockResp::json(200, &json!({
            "comp_np": { "mappings": { "properties": {
                "tenant_id": { "type": "keyword" }, "order_id": { "type": "long" }
            } } }
        })),
        ("POST", p) if p.contains("_pit") => MockResp::json(404, &json!({ "error": "pit disabled" })),
        ("POST", p) if p.starts_with("/comp_np/_search?scroll=") => {
            let b: Value = serde_json::from_slice(&req.body).unwrap();
            assert_eq!(b["sort"], json!([{ "_doc": "asc" }]), "non-PIT composite PK must scroll on _doc");
            assert!(b.get("search_after").is_none(), "scroll start must not use search_after");
            npo_bg.store(1, Ordering::Relaxed);
            MockResp::json(200, &json!({
                "_scroll_id": "comp_scroll_1",
                "hits": { "hits": [{ "_id": "t1|1", "_source": { "tenant_id": "t1", "order_id": 1 }, "sort": [0] }] }
            }))
        }
        ("POST", "/_search/scroll") => {
            let all = [("t1|1", "t1", 1i64), ("t1|2", "t1", 2), ("t1|3", "t1", 3)];
            let idx = npo_bg.fetch_add(1, Ordering::Relaxed);
            let hits: Vec<Value> = all.get(idx).into_iter()
                .map(|(id, t, oid)| json!({ "_id": id, "_source": { "tenant_id": t, "order_id": oid }, "sort": [idx] }))
                .collect();
            MockResp::json(200, &json!({ "_scroll_id": "comp_scroll_1", "hits": { "hits": hits } }))
        }
        ("DELETE", "/_search/scroll") => {
            npc_bg.fetch_add(1, Ordering::Relaxed);
            MockResp::json(200, &json!({ "succeeded": true }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut np_cfg = base_source_cfg(vec![srv_np.url()], "comp_np");
    np_cfg.pk_columns = vec!["tenant_id".into(), "order_id".into()];
    np_cfg.page_size = 1; // Forces multi-page _scroll across every doc sharing tenant_id="t1"
    let mut np_src = ElasticsearchSource::from_config(&np_cfg, 1).unwrap();
    let np_tid = TableId::new("elasticsearch", "comp_np");
    let np_spec = np_src.table_spec(&np_tid).unwrap();
    let (sp_np, _) = np_src.next_split(&np_spec, None, 100).unwrap().expect("non-PIT split");
    let mut got_oids = Vec::new();
    for b in np_src.read_split(&np_spec, &sp_np).unwrap() {
        let db = b.unwrap();
        let col = db.payload.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        got_oids.extend_from_slice(col.values());
    }
    assert_eq!(got_oids, vec![1, 2, 3], "non-PIT composite PK pagination must return all docs sharing tenant_id=t1");
    assert_eq!(np_closed.load(Ordering::Relaxed), 1, "non-PIT scroll must be closed via DELETE /_search/scroll");
}

#[test]
fn p1_search_commit_validates_prepared_before_overwrite_and_preserves_chunks_on_retry() {
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let del_by_q_calls = Arc::new(AtomicUsize::new(0));
    let bulk_calls = Arc::new(AtomicUsize::new(0));
    let fail_second_bulk = Arc::new(AtomicBool::new(true));
    let docs: Arc<Mutex<HashMap<String, Value>>> = Arc::new(Mutex::new(HashMap::from([
        ("stale_0".to_string(), json!({ "id": 999, "name": "stale", "amount": 0.0 })),
    ])));
    let (rc_bg, dc_bg, bc_bg, fb_bg, d_bg) = (
        Arc::clone(&refresh_calls),
        Arc::clone(&del_by_q_calls),
        Arc::clone(&bulk_calls),
        Arc::clone(&fail_second_bulk),
        Arc::clone(&docs),
    );
    let srv = MockHttpServer::start(move |req| match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/retry_idx/_refresh") => {
            rc_bg.fetch_add(1, Ordering::SeqCst);
            MockResp::json(200, &json!({ "_shards": { "total": 1, "successful": 1, "failed": 0 } }))
        }
        ("POST", p) if p.starts_with("/retry_idx/_delete_by_query") => {
            dc_bg.fetch_add(1, Ordering::SeqCst);
            d_bg.lock().unwrap().clear();
            MockResp::json(200, &json!({ "deleted": 1 }))
        }
        ("POST", p) if p.starts_with("/_bulk") => {
            let n = bc_bg.fetch_add(1, Ordering::SeqCst);
            if n == 1 && fb_bg.swap(false, Ordering::SeqCst) {
                return MockResp::json(500, &json!({ "error": "transient_chunk_2_fail" }));
            }
            let body = String::from_utf8_lossy(&req.body);
            let lines: Vec<&str> = body.lines().collect();
            let mut items = Vec::new();
            let mut i = 0;
            while i < lines.len() {
                let act: Value = serde_json::from_str(lines[i]).unwrap();
                let id = act["index"]["_id"].as_str().unwrap().to_string();
                let doc: Value = serde_json::from_str(lines[i + 1]).unwrap();
                d_bg.lock().unwrap().insert(id.clone(), doc);
                items.push(json!({ "index": { "_id": id, "status": 201 } }));
                i += 2;
            }
            MockResp::json(200, &json!({ "errors": false, "items": items }))
        }
        _ => MockResp::json(404, &json!({})),
    });

    let mut cfg = base_sink_cfg(vec![srv.url()], Some("retry_idx"));
    cfg.max_bulk_docs = 1;
    cfg.parallel_workers = 1;
    let tid = TableId::new("elasticsearch", "retry_idx");

    // 1) Prepare OverwriteTable with 2 chunks (id=1, id=2)
    let mut sink = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    let batch = sample_orders_batch(&[1, 2], &["one", "two"], &[10.0, 20.0]);
    sink.begin_epoch("ep_ow_1", 1, WriteMode::OverwriteTable).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("ep_ow_1", 1).unwrap();

    // 2) Cold-restarted sink (no prepared_lanes) calling commit_epoch(&tok) MUST fail WITHOUT wiping live index!
    let mut restarted = ElasticsearchSink::from_config(&cfg, &tid, &["id".into()], 1).unwrap();
    let err_cold = restarted.commit_epoch(&tok).unwrap_err();
    assert!(matches!(err_cold, deltaring_connector::ConnectorError::Transport(_)));
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 0, "cold commit must NOT call _refresh");
    assert_eq!(del_by_q_calls.load(Ordering::SeqCst), 0, "cold commit must NOT wipe live index");
    assert!(docs.lock().unwrap().contains_key("stale_0"), "live index data must remain intact");

    // 3) Mismatched txn_label on prepared sink MUST fail BEFORE wiping live index!
    let bad_tok = deltaring_connector::PreparedToken(
        serde_json::to_vec(&json!({ "txn_label": "wrong_lbl", "epoch_id": 1, "overwrite_table": true, "noop": false })).unwrap(),
    );
    assert!(sink.commit_epoch(&bad_tok).is_err());
    assert_eq!(del_by_q_calls.load(Ordering::SeqCst), 0, "mismatched txn_label must NOT wipe index");

    // 4) Attempt 1 on prepared sink: wipes once, indexes chunk 0, fails on chunk 1 -> retains prepared_lanes!
    assert!(sink.commit_epoch(&tok).is_err(), "chunk 1 transient 500 must fail attempt 1");
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);
    assert_eq!(del_by_q_calls.load(Ordering::SeqCst), 1);
    assert_eq!(bulk_calls.load(Ordering::SeqCst), 2);
    assert!(docs.lock().unwrap().contains_key("1"), "chunk 0 doc must be present after attempt 1");

    // 5) Retry commit_epoch(&tok): MUST NOT re-wipe or re-send chunk 0; sends ONLY chunk 1 and succeeds!
    let rec = sink.commit_epoch(&tok).expect("retry commit_epoch must succeed");
    assert_eq!(rec.physical_rows_written, 2);
    assert_eq!(refresh_calls.load(Ordering::SeqCst), 1, "retry must NOT re-call _refresh");
    assert_eq!(del_by_q_calls.load(Ordering::SeqCst), 1, "retry must NOT re-wipe already-indexed chunks");
    assert_eq!(bulk_calls.load(Ordering::SeqCst), 3, "retry must send ONLY undelivered chunk 1");
    let final_docs = docs.lock().unwrap();
    assert_eq!(final_docs.len(), 2);
    assert!(final_docs.contains_key("1") && final_docs.contains_key("2") && !final_docs.contains_key("stale_0"));
}
