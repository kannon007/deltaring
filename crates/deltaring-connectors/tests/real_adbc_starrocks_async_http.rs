//! Real Protocol Integration Tests:
//! 1. Full `adbc_core::Statement` (`ingest_statement`) + `AdbcBatchSink` epoch commit/abort lifecycle.
//! 2. Real loopback TCP HTTP/1.1 2PC protocol test for `StarRocks2PcCommitter` (including FE -> BE
//!    `307 Temporary Redirect`, `503` transient failure abort/retry, and `AlreadyCommitted` idempotency).
//! 3. Real loopback TCP HTTP/1.1 external scoring server test for `AsyncBatchOperator` (`async-callout`):
//!    bounded concurrency, real timeout/503/EOF degradation, hard session quota ceiling, and live HTTP
//!    recording -> offline bit-exact Parquet replay.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult, Statement};
use arrow_array::{
    Float64Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connectors::{
    AdbcBatchIngress, AdbcBatchSink, AdbcPortConfig, AdbcPortError, BeginTxnResponse,
    LakehouseError, StarRocks2PcCommitter, StarRocksTransport, StarRocksTxnState,
};
use deltaring_core::{assert_view_invariant, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::DeterministicRingRuntime;

// ================================================================================================
// 1. Real `adbc_core::Statement` + `AdbcBatchSink` full lifecycle test
// ================================================================================================

struct TestAdbcStatement {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
    sql: Option<String>,
    fail_on_execute: bool,
}

impl Optionable for TestAdbcStatement {
    type Option = OptionStatement;
    fn set_option(&mut self, _key: Self::Option, _value: OptionValue) -> AdbcResult<()> { Ok(()) }
    fn get_option_string(&self, _key: Self::Option) -> AdbcResult<String> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_bytes(&self, _key: Self::Option) -> AdbcResult<Vec<u8>> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_int(&self, _key: Self::Option) -> AdbcResult<i64> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_double(&self, _key: Self::Option) -> AdbcResult<f64> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
}

impl Statement for TestAdbcStatement {
    fn bind(&mut self, batch: RecordBatch) -> AdbcResult<()> {
        self.batches.push(batch);
        Ok(())
    }
    fn bind_stream(&mut self, reader: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> {
        for r in reader {
            let b = r.map_err(|e| AdbcError::with_message_and_status(e.to_string(), AdbcStatus::Internal))?;
            self.batches.push(b);
        }
        Ok(())
    }
    fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        if self.fail_on_execute {
            return Err(AdbcError::with_message_and_status("injected ADBC driver error", AdbcStatus::IO));
        }
        let items: Vec<Result<RecordBatch, arrow_schema::ArrowError>> =
            self.batches.clone().into_iter().map(Ok).collect();
        Ok(Box::new(RecordBatchIterator::new(items, Arc::clone(&self.schema))))
    }
    fn execute_update(&mut self) -> AdbcResult<Option<i64>> {
        Ok(Some(self.batches.iter().map(|b| b.num_rows() as i64).sum()))
    }
    fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok((*self.schema).clone()) }
    fn execute_partitions(&mut self) -> AdbcResult<PartitionedResult> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
    fn prepare(&mut self) -> AdbcResult<()> { Ok(()) }
    fn set_sql_query(&mut self, query: impl AsRef<str>) -> AdbcResult<()> {
        self.sql = Some(query.as_ref().to_string());
        Ok(())
    }
    fn set_substrait_plan(&mut self, _plan: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
}

struct TransactionalAdbcSink {
    staged: Vec<DeltaBatch>,
    committed_epochs: HashMap<u64, u64>,
    aborted_epochs: Vec<u64>,
}

impl TransactionalAdbcSink {
    fn new() -> Self {
        Self { staged: Vec::new(), committed_epochs: HashMap::new(), aborted_epochs: Vec::new() }
    }
}

impl AdbcBatchSink for TransactionalAdbcSink {
    fn write_batch(&mut self, batch: &DeltaBatch) -> Result<u64, AdbcPortError> {
        assert_view_invariant(&batch.payload)?;
        let valid_rows = (batch.num_rows() - batch.dlq_count()) as u64;
        self.staged.push(batch.clone());
        Ok(valid_rows)
    }
    fn commit_epoch(&mut self, epoch_id: u64) -> Result<(), AdbcPortError> {
        let rows: u64 = self.staged.iter().map(|b| (b.num_rows() - b.dlq_count()) as u64).sum();
        self.committed_epochs.insert(epoch_id, rows);
        self.staged.clear();
        Ok(())
    }
    fn abort_epoch(&mut self, epoch_id: u64) -> Result<(), AdbcPortError> {
        self.staged.clear();
        self.aborted_epochs.push(epoch_id);
        Ok(())
    }
}

#[test]
fn real_adbc_statement_and_sink_full_lifecycle() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("sym", DataType::Utf8, true),
        Field::new("px", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])),
            Arc::new(StringArray::from(vec![Some("AAPL"), Some("BAD"), Some("NVDA")])),
            Arc::new(Float64Array::from(vec![185.0, 0.0, 910.5])),
        ],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(4)])),
            Arc::new(StringArray::from(vec![Some("MSFT")])),
            Arc::new(Float64Array::from(vec![420.25])),
        ],
    )
    .unwrap();

    let mut stmt = TestAdbcStatement {
        schema: Arc::clone(&schema),
        batches: Vec::new(),
        sql: None,
        fail_on_execute: false,
    };
    stmt.set_sql_query("SELECT id, sym, px FROM live_quotes").unwrap();
    stmt.prepare().unwrap();
    stmt.bind(b1).unwrap();
    stmt.bind(b2).unwrap();

    let mut ingress = AdbcBatchIngress::new(AdbcPortConfig {
        pipeline_id: 55,
        table_id: 7,
        schema_ver: 1,
        vnode_count: 8,
        pk_columns: vec!["id".into()],
    })
    .unwrap();

    let frames = ingress.ingest_statement(&mut stmt, 1, 10_000).expect("ingest_statement");
    assert_eq!(ingress.ingested_rows(), 4);
    assert_eq!(ingress.dlq_rows(), 1);

    let mut rt = DeterministicRingRuntime::new(None, vec![], None);
    let mut sink = TransactionalAdbcSink::new();
    let mut sink_written = 0u64;
    for f in frames {
        sink_written += sink.write_batch(&f).unwrap();
        rt.step_frame(f).unwrap();
    }
    rt.step_frame(ingress.emit_epoch_barrier(Arc::clone(&schema), 1, 10_500)).unwrap();
    sink.commit_epoch(1).unwrap();

    assert_eq!(sink_written, 3);
    assert_eq!(sink.committed_epochs.get(&1), Some(&3));
    let ledger = rt.sealed_ledgers[0];
    ledger.verify().unwrap();
    assert_eq!(ledger.source_rows, 4);
    assert_eq!(ledger.sink_committed_rows, 3);
    assert_eq!(ledger.aux_dlq_rows, 1);

    // Driver execution failure surfaces as AdbcPortError::Adbc and triggers clean sink abort.
    stmt.fail_on_execute = true;
    let err = ingress.ingest_statement(&mut stmt, 2, 20_000).expect_err("must propagate ADBC error");
    assert!(matches!(err, AdbcPortError::Adbc(_)));
    sink.abort_epoch(2).unwrap();
    assert_eq!(sink.aborted_epochs, vec![2]);
}

// ================================================================================================
// 2. Real Loopback TCP HTTP/1.1 2PC Protocol Test for `StarRocks2PcCommitter` (FE + 307 -> BE)
// ================================================================================================

struct FakeSrState {
    next_txn: i64,
    txns: HashMap<String, (i64, StarRocksTxnState, u64)>,
    fail_be_load_once: bool,
    fe_redirects: usize,
    be_loads: usize,
}

type ParsedHttpRequest = (String, String, HashMap<String, String>, Vec<u8>);

fn read_http_request(stream: &mut TcpStream) -> Option<ParsedHttpRequest> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    header_end = pos + 4;
                    break;
                }
            }
            Err(_) => return None,
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = head.lines();
    let req_line = lines.next()?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next()?.to_string();
    let path = parts.next()?.to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let content_len = headers
        .get("content-length")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 { break; }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    Some((method, path, headers, body))
}

fn write_http_response(stream: &mut TcpStream, status: u16, extra_headers: &[(&str, &str)], body: &str) {
    let reason = match status {
        200 => "OK",
        307 => "Temporary Redirect",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let mut resp = format!("HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
    for (k, v) in extra_headers {
        resp.push_str(&format!("{k}: {v}\r\n"));
    }
    resp.push_str("\r\n");
    resp.push_str(body);
    let _ = stream.write_all(resp.as_bytes());
    let _ = stream.flush();
}

fn http_put_once(addr: SocketAddr, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Result<(u16, HashMap<String, String>, String), LakehouseError> {
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .map_err(|e| LakehouseError::Transport(format!("connect {addr}: {e}")))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
    let mut req = format!("PUT {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).map_err(|e| LakehouseError::Transport(e.to_string()))?;
    stream.write_all(body).map_err(|e| LakehouseError::Transport(e.to_string()))?;
    stream.flush().map_err(|e| LakehouseError::Transport(e.to_string()))?;

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).map_err(|e| LakehouseError::Transport(e.to_string()))?;
    let pos = raw.windows(4).position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| LakehouseError::Transport("malformed HTTP response".into()))?;
    let head = String::from_utf8_lossy(&raw[..pos]);
    let mut lines = head.lines();
    let status = lines.next().and_then(|l| l.split_whitespace().nth(1)).and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| LakehouseError::Transport("bad HTTP status line".into()))?;
    let mut resp_headers = HashMap::new();
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            resp_headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }
    let resp_body = String::from_utf8_lossy(&raw[pos + 4..]).to_string();
    Ok((status, resp_headers, resp_body))
}

struct HttpStarRocksTransport {
    fe_addr: SocketAddr,
}

impl HttpStarRocksTransport {
    fn put_follow_307(&self, path: &str, headers: &[(&str, &str)], body: &[u8]) -> Result<serde_json::Value, LakehouseError> {
        let (status, resp_headers, resp_body) = http_put_once(self.fe_addr, path, headers, body)?;
        let (final_status, final_body) = if status == 307 {
            let loc = resp_headers.get("location")
                .ok_or_else(|| LakehouseError::Transport("307 missing Location header".into()))?;
            let stripped = loc.strip_prefix("http://").unwrap_or(loc);
            let (host_port, new_path) = stripped.split_once('/').unwrap_or((stripped, ""));
            let be_addr: SocketAddr = host_port.parse()
                .map_err(|e| LakehouseError::Transport(format!("invalid redirect addr '{host_port}': {e}")))?;
            let (st2, _, b2) = http_put_once(be_addr, &format!("/{new_path}"), headers, body)?;
            (st2, b2)
        } else {
            (status, resp_body)
        };
        if final_status != 200 {
            return Err(LakehouseError::Transport(format!("HTTP {final_status}: {final_body}")));
        }
        serde_json::from_str(&final_body)
            .map_err(|e| LakehouseError::Transport(format!("invalid StarRocks JSON: {e}")))
    }
}

impl StarRocksTransport for HttpStarRocksTransport {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        let v = self.put_follow_307("/api/transaction/begin", &[("label", label)], b"")?;
        match v["Status"].as_str().unwrap_or("") {
            "OK" => Ok(BeginTxnResponse::Started { txn_id: v["TxnId"].as_i64().unwrap() }),
            "LABEL_ALREADY_EXISTS" => {
                if v["ExistingJobStatus"].as_str() == Some("VISIBLE") {
                    Ok(BeginTxnResponse::AlreadyCommitted)
                } else {
                    Ok(BeginTxnResponse::ExistingUncommitted { txn_id: v["TxnId"].as_i64().unwrap() })
                }
            }
            other => Err(LakehouseError::Transport(format!("begin failed: {other}"))),
        }
    }
    fn load(&mut self, label: &str, txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        let payload = format!("{{\"rows\":{}}}", batch.num_rows());
        let txn_s = txn_id.to_string();
        let v = self.put_follow_307(
            "/api/transaction/load",
            &[("label", label), ("txn_id", &txn_s)],
            payload.as_bytes(),
        )?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("load failed: {v}")));
        }
        Ok(v["NumberLoadedRows"].as_u64().unwrap_or(0))
    }
    fn pre_commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let v = self.put_follow_307("/api/transaction/prepare", &[("label", label), ("txn_id", &txn_s)], b"")?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("prepare failed: {v}")));
        }
        Ok(())
    }
    fn commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        let txn_s = txn_id.to_string();
        let v = self.put_follow_307("/api/transaction/commit", &[("label", label), ("txn_id", &txn_s)], b"")?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("commit failed: {v}")));
        }
        Ok(())
    }
    fn abort(&mut self, label: &str, _txn_id: Option<i64>) -> Result<(), LakehouseError> {
        let v = self.put_follow_307("/api/transaction/rollback", &[("label", label)], b"")?;
        if v["Status"].as_str() != Some("OK") {
            return Err(LakehouseError::Transport(format!("rollback failed: {v}")));
        }
        Ok(())
    }
}

#[test]
fn real_http_starrocks_2pc_with_307_redirect_fault_recovery_and_idempotency() {
    let state = Arc::new(Mutex::new(FakeSrState {
        next_txn: 100,
        txns: HashMap::new(),
        fail_be_load_once: true,
        fe_redirects: 0,
        be_loads: 0,
    }));
    let stop = Arc::new(AtomicBool::new(false));

    let be_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let be_addr = be_listener.local_addr().unwrap();
    be_listener.set_nonblocking(true).unwrap();

    let fe_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe_addr = fe_listener.local_addr().unwrap();
    fe_listener.set_nonblocking(true).unwrap();

    // BE HTTP Server (receives redirected `/api/transaction/load`)
    let be_state = Arc::clone(&state);
    let be_stop = Arc::clone(&stop);
    let be_thr = thread::spawn(move || {
        while !be_stop.load(Ordering::Relaxed) {
            if let Ok((mut s, _)) = be_listener.accept() {
                let _ = s.set_nonblocking(false);
                if let Some((_m, _p, hdrs, body)) = read_http_request(&mut s) {
                    let mut st = be_state.lock().unwrap();
                    if st.fail_be_load_once {
                        st.fail_be_load_once = false;
                        write_http_response(&mut s, 503, &[], r#"{"Status":"Fail","Message":"BE transient 503"}"#);
                        continue;
                    }
                    let label = hdrs.get("label").cloned().unwrap_or_default();
                    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let rows = parsed["rows"].as_u64().unwrap_or(0);
                    if let Some(entry) = st.txns.get_mut(&label) {
                        entry.2 += rows;
                    }
                    st.be_loads += 1;
                    write_http_response(&mut s, 200, &[], &format!(r#"{{"Status":"OK","NumberLoadedRows":{rows}}}"#));
                }
            } else {
                thread::sleep(Duration::from_millis(5));
            }
        }
    });

    // FE HTTP Server (handles begin/prepare/commit/rollback and returns 307 redirect to BE on load)
    let fe_state = Arc::clone(&state);
    let fe_stop = Arc::clone(&stop);
    let fe_thr = thread::spawn(move || {
        while !fe_stop.load(Ordering::Relaxed) {
            if let Ok((mut s, _)) = fe_listener.accept() {
                let _ = s.set_nonblocking(false);
                if let Some((_m, path, hdrs, _body)) = read_http_request(&mut s) {
                    let label = hdrs.get("label").cloned().unwrap_or_default();
                    let mut st = fe_state.lock().unwrap();
                    match path.as_str() {
                        "/api/transaction/begin" => {
                            if let Some(&(id, txn_st, _)) = st.txns.get(&label) {
                                if txn_st == StarRocksTxnState::Committed {
                                    write_http_response(&mut s, 200, &[], r#"{"Status":"LABEL_ALREADY_EXISTS","ExistingJobStatus":"VISIBLE"}"#);
                                } else {
                                    write_http_response(&mut s, 200, &[], &format!(r#"{{"Status":"LABEL_ALREADY_EXISTS","ExistingJobStatus":"PREPARED","TxnId":{id}}}"#));
                                }
                            } else {
                                st.next_txn += 1;
                                let id = st.next_txn;
                                st.txns.insert(label, (id, StarRocksTxnState::Prepared, 0));
                                write_http_response(&mut s, 200, &[], &format!(r#"{{"Status":"OK","TxnId":{id}}}"#));
                            }
                        }
                        "/api/transaction/load" => {
                            st.fe_redirects += 1;
                            let loc = format!("http://{be_addr}/api/transaction/load");
                            write_http_response(&mut s, 307, &[("Location", &loc)], "");
                        }
                        "/api/transaction/prepare" => {
                            if let Some(e) = st.txns.get_mut(&label) { e.1 = StarRocksTxnState::PreCommitted; }
                            write_http_response(&mut s, 200, &[], r#"{"Status":"OK"}"#);
                        }
                        "/api/transaction/commit" => {
                            if let Some(e) = st.txns.get_mut(&label) { e.1 = StarRocksTxnState::Committed; }
                            write_http_response(&mut s, 200, &[], r#"{"Status":"OK"}"#);
                        }
                        "/api/transaction/rollback" => {
                            st.txns.remove(&label);
                            write_http_response(&mut s, 200, &[], r#"{"Status":"OK"}"#);
                        }
                        _ => write_http_response(&mut s, 404, &[], r#"{"Status":"Fail"}"#),
                    }
                }
            } else {
                thread::sleep(Duration::from_millis(5));
            }
        }
    });

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3, 4]))]).unwrap();
    let mut committer = StarRocks2PcCommitter::new(42, HttpStarRocksTransport { fe_addr });

    // 1. First attempt hits FE -> 307 -> BE transient 503 -> committer auto-aborts over HTTP!
    let first_err = committer.commit_epoch_batches(1, std::slice::from_ref(&batch)).expect_err("BE 503");
    assert!(matches!(first_err, LakehouseError::Transport(_)));
    assert_eq!(committer.state(), StarRocksTxnState::Aborted);
    assert_eq!(committer.aborted_txns(), 1);

    // 2. Retry succeeds via FE -> 307 -> BE 200 -> prepare -> commit.
    let receipt = committer.commit_epoch_batches(1, std::slice::from_ref(&batch)).expect("retry commit");
    assert_eq!(receipt.rows_loaded, 4);
    assert!(!receipt.skipped_duplicate);
    assert_eq!(committer.committed_epochs(), 1);

    // 3. Replaying same epoch_id=1 hits LABEL_ALREADY_EXISTS(VISIBLE) -> idempotent skip!
    let dup = committer.commit_epoch_batches(1, std::slice::from_ref(&batch)).expect("idempotent skip");
    assert!(dup.skipped_duplicate);
    assert_eq!(committer.skipped_duplicate_epochs(), 1);

    {
        let st = state.lock().unwrap();
        assert_eq!(st.fe_redirects, 2, "must follow real 307 redirect on both attempts");
        assert_eq!(st.be_loads, 1);
    }

    stop.store(true, Ordering::Relaxed);
    let _ = fe_thr.join();
    let _ = be_thr.join();
}

// ================================================================================================
// 3. Real Loopback TCP HTTP/1.1 External Server Test for `AsyncBatchOperator` (`async-callout`)
// ================================================================================================

mod real_http_async_callout {
    use super::*;
    use deltaring_gateway::{
        AsyncBatchConfig, AsyncBatchOperator, AsyncBatchProvider, BoxFuture, CachedResponse,
        DegradePolicy, DeterministicCacheEnrichCartridge, L0DeterministicCache, OutputColumnType,
    };
    use deltaring_core::DeltaBatch;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener as TokioTcpListener, TcpStream as TokioTcpStream};

    struct RealHttpScoreClient {
        addr: SocketAddr,
        http_calls: AtomicUsize,
    }

    impl AsyncBatchProvider for RealHttpScoreClient {
        fn call_batch(&self, keys: Vec<Vec<u8>>) -> BoxFuture<'_, Result<Vec<CachedResponse>, String>> {
            let addr = self.addr;
            self.http_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(async move {
                let mut stream = TokioTcpStream::connect(addr).await.map_err(|e| format!("connect: {e}"))?;
                let hex_keys: Vec<String> = keys
                    .iter()
                    .map(|k| k.iter().map(|b| format!("{b:02x}")).collect::<String>())
                    .collect();
                let body = serde_json::to_string(&hex_keys).map_err(|e| e.to_string())?;
                let req = format!(
                    "POST /score HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(req.as_bytes()).await.map_err(|e| e.to_string())?;
                stream.flush().await.map_err(|e| e.to_string())?;

                let mut raw = Vec::new();
                stream.read_to_end(&mut raw).await.map_err(|e| e.to_string())?;
                let pos = raw.windows(4).position(|w| w == b"\r\n\r\n")
                    .ok_or_else(|| "EOF/malformed HTTP response".to_string())?;
                let head = String::from_utf8_lossy(&raw[..pos]);
                let status = head.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("0");
                if status != "200" {
                    return Err(format!("upstream HTTP {status}"));
                }
                let scores: Vec<f64> = serde_json::from_slice(&raw[pos + 4..]).map_err(|e| e.to_string())?;
                Ok(scores.into_iter().map(CachedResponse::Float64).collect())
            })
        }
    }

    async fn spawn_score_http_server(mode: &'static str) -> SocketAddr {
        let listener = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = listener.accept().await else { break };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 65536];
                    let Ok(n) = s.read(&mut buf).await else { return };
                    if n == 0 { return; }
                    match mode {
                        "slow" => {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                            let _ = s.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n[]").await;
                        }
                        "503" => {
                            let _ = s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\nbusy").await;
                        }
                        "rst" => {
                            drop(s);
                        }
                        _ => {
                            let Some(pos) = buf[..n].windows(4).position(|w| w == b"\r\n\r\n") else { return };
                            let keys: Vec<String> = serde_json::from_slice(&buf[pos + 4..n]).unwrap_or_default();
                            let scores: Vec<f64> = keys
                                .iter()
                                .map(|k| (deltaring_core::deterministic_hash64(k.as_bytes()) % 10_000) as f64 / 100.0)
                                .collect();
                            let body = serde_json::to_string(&scores).unwrap();
                            let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                            let _ = s.write_all(resp.as_bytes()).await;
                        }
                    }
                });
            }
        });
        addr
    }

    fn mk_batch(syms: &[&str], seq: u64) -> DeltaBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("symbol", DataType::Utf8View, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(StringViewArray::from(syms.to_vec()))]).unwrap();
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, seq, 1000 + seq as i64, 1, syms.len() as u32), rb, None, None).unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_http_async_batch_recording_to_offline_replay_and_fault_degradation() {
        // 1. Live HTTP server -> record into L0DeterministicCache -> serialize -> offline replay matches bit-exact!
        let ok_addr = spawn_score_http_server("ok").await;
        let client = Arc::new(RealHttpScoreClient { addr: ok_addr, http_calls: AtomicUsize::new(0) });
        let live_cache = Arc::new(L0DeterministicCache::new(64, 65_536));
        let cfg = AsyncBatchConfig {
            input_columns: vec!["symbol".into()],
            output_column: "score".into(),
            output_type: OutputColumnType::Float64,
            max_in_flight_batches: 2,
            batch_timeout_ms: 500,
            max_session_calls: 2, // hard quota cap
            max_session_items: 100,
            degrade_policy: DegradePolicy::MarkDlq,
        };
        let op = AsyncBatchOperator::try_new(cfg.clone(), Arc::clone(&client), Arc::clone(&live_cache)).unwrap();

        let f1 = mk_batch(&["AAPL", "NVDA", "AAPL"], 1);
        let f2 = mk_batch(&["NVDA", "MSFT"], 2);
        let f3_over_quota = mk_batch(&["TSLA"], 3); // 3rd live call exceeds max_session_calls=2!

        let out1 = op.enrich_batch(f1.clone()).await.unwrap();
        let out2 = op.enrich_batch(f2.clone()).await.unwrap();
        let out3 = op.enrich_batch(f3_over_quota).await.unwrap();

        assert_eq!(out1.dlq_count(), 0);
        assert_eq!(out2.dlq_count(), 0);
        assert_eq!(out3.dlq_count(), 1, "3rd call exceeding max_session_calls=2 must degrade to DLQ");
        assert_eq!(client.http_calls.load(Ordering::Relaxed), 2, "hard session quota must cap real HTTP calls at 2");

        // Run live outputs through DeterministicRingRuntime to get live Parquet
        let mut live_rt = DeterministicRingRuntime::new(None, vec![], Some("score".into()));
        live_rt.step_frame(out1).unwrap();
        live_rt.step_frame(out2).unwrap();
        live_rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 10, 2000, 1),
            Arc::new(Schema::empty()),
        )).unwrap();
        let live_pq = live_rt.export_committed_parquet().unwrap();

        // Serialize L0 cache & replay offline via DeterministicCacheEnrichCartridge (ZERO HTTP!)
        let cache_bytes = live_cache.to_bytes();
        let restored_cache = Arc::new(L0DeterministicCache::from_bytes(&cache_bytes).unwrap());
        let replay_cart = DeterministicCacheEnrichCartridge::try_new(cfg.clone(), restored_cache).unwrap();
        let mut replay_rt = DeterministicRingRuntime::new(None, vec![Box::new(replay_cart)], Some("score".into()));
        replay_rt.step_frame(f1).unwrap();
        replay_rt.step_frame(f2).unwrap();
        replay_rt.step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 1, 0, 10, 2000, 1),
            Arc::new(Schema::empty()),
        )).unwrap();
        let replay_pq = replay_rt.export_committed_parquet().unwrap();
        assert_eq!(live_pq, replay_pq, "live HTTP recording vs offline L0 replay must be 100% bit-exact");
        assert_eq!(live_rt.sealed_ledgers[0], replay_rt.sealed_ledgers[0]);

        // 2. Real HTTP timeout, 503, and abrupt TCP close (EOF) all degrade cleanly to DLQ without aborting!
        for mode in ["slow", "503", "rst"] {
            let bad_addr = spawn_score_http_server(mode).await;
            let bad_client = Arc::new(RealHttpScoreClient { addr: bad_addr, http_calls: AtomicUsize::new(0) });
            let mut bad_cfg = cfg.clone();
            bad_cfg.batch_timeout_ms = 60;
            bad_cfg.max_session_calls = 10;
            let bad_op = AsyncBatchOperator::try_new(
                bad_cfg,
                bad_client,
                Arc::new(L0DeterministicCache::new(16, 4096)),
            )
            .unwrap();
            let degraded = bad_op.enrich_batch(mk_batch(&["X", "Y"], 1)).await.unwrap();
            assert_eq!(degraded.dlq_count(), 2, "mode '{mode}' must isolate all rows to DLQ cleanly");
        }
    }
}
