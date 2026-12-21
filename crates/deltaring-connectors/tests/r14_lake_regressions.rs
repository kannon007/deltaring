//! Round 14 Regression Suite for Lakehouse (2 P0 + 2 P1).
//!
//! Covers:
//! - P0-1: Direct Iceberg DDL evolution (`apply_iceberg_evolutions`) invoked by BOTH
//!   `SyncIcebergTransactionalSink::apply_plan` and `IcebergRestSink::apply_plan` — preserving
//!   `PARQUET:field_id` across `RenameColumn`/`WidenType`/`RelaxNullable` (reads + compaction +
//!   partitions), allocating fresh `last_column_id` on `AddColumn` (ignoring incoming
//!   `PARQUET:field_id`), preventing resurrection on single-plan `Drop+Add` & `Rename+Add`,
//!   and deriving `current_schema_id` via `max()`.
//! - P0-2: `iceberg_partition` narrowing `Timestamp`/`Time64` arms to `TimeUnit::Microsecond` so
//!   non-microsecond arrays return `Err(LakehouseError::InvalidInput(_))` instead of panicking.
//! - P1-1: `SyncIcebergV2Source::table_spec` (and `IcebergRestSource`) using
//!   `metadata.current_schema_id` for latest scans (`LatestOrPinned(None)`) while preserving
//!   `snapshot(sid).schema_id` for explicit time-travel (`at_snapshot`) and `incremental_between`.
//! - P1-2: `ObjectStoreFilesSink::write_op` rejecting `SinkWriteOp::Upsert` with
//!   `Err(ConnectorError::InvalidInput("ObjectStoreFilesSink is append-only (supports_upsert = false)"))`.

#![cfg(feature = "lakehouse")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{
    Array, Int32Array, Int64Array, RecordBatch, StringViewArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    ColumnEvolution, ConnectorError, FilesFormatSpec, IcebergPartitionFieldSpec, SinkSchemaAdmin,
    SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId, TableSchemaPlan,
    TransactionalTableSink, WriteMode,
};
use deltaring_connectors::lakehouse::files_sink::{
    ObjectStoreFilesSink, ObjectStoreFilesSinkConfig,
};
use deltaring_connectors::lakehouse::iceberg_backend::{
    load_latest_metadata_from_backend, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
};
use deltaring_connectors::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
use deltaring_connectors::lakehouse::iceberg_compact::{
    compact_iceberg_table, IcebergCompactionConfig,
};
use deltaring_connectors::lakehouse::iceberg_meta::apply_iceberg_evolutions;
use deltaring_connectors::lakehouse::iceberg_model::{
    IcebergField, IcebergPartitionSpec, IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
use deltaring_connectors::lakehouse::iceberg_partition::{
    eval_partition_value, split_batch_by_partition, IcebergPartitionField, PartitionTransform,
    PartitionValue,
};
use deltaring_connectors::lakehouse::iceberg_rest::{
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink, IcebergRestSource,
};
use deltaring_connectors::lakehouse::{LocalFsBackend, SyncObjectBackend};
use deltaring_connectors::LakehouseError;
use deltaring_core::CoreError;

struct TmpDir(PathBuf);
impl TmpDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "deltaring_r14_{tag}_{}_{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TmpDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scan_source(src: &mut SyncIcebergV2Source, tid: &TableId) -> Vec<RecordBatch> {
    let spec = src.table_spec(tid).unwrap();
    let (mut cur, mut out) = (None, Vec::new());
    while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 100_000).unwrap() {
        for item in src.read_split(&spec, &sp).unwrap() {
            out.push(item.unwrap().payload);
        }
        cur = Some(next_c);
    }
    out
}

fn scan_latest(be: &Arc<dyn SyncObjectBackend>, tid: &TableId) -> Vec<RecordBatch> {
    let mut src = SyncIcebergV2Source::open(Arc::clone(be), tid.clone()).unwrap();
    scan_source(&mut src, tid)
}

fn collect_id_str(batches: &[RecordBatch]) -> Vec<(i64, Option<String>)> {
    let mut rows = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let vals = b.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..b.num_rows() {
            rows.push((ids.value(r), (!vals.is_null(r)).then(|| vals.value(r).to_string())));
        }
    }
    rows.sort_by_key(|r| r.0);
    rows
}

fn collect_id_str_str(batches: &[RecordBatch]) -> Vec<(i64, Option<String>, Option<String>)> {
    let mut rows = Vec::new();
    for b in batches {
        let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let c1 = b.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let c2 = b.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..b.num_rows() {
            rows.push((
                ids.value(r),
                (!c1.is_null(r)).then(|| c1.value(r).to_string()),
                (!c2.is_null(r)).then(|| c2.value(r).to_string()),
            ));
        }
    }
    rows.sort_by_key(|r| r.0);
    rows
}

struct MockRestCatalog {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
    state: Arc<Mutex<Option<TableMetadataV2>>>,
    commit_payloads: Arc<Mutex<Vec<serde_json::Value>>>,
}

impl MockRestCatalog {
    fn start(table_loc: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local_addr");
        listener.set_nonblocking(true).expect("nonblocking");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let state: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
        let commit_payloads: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let st_bg = Arc::clone(&state);
        let cp_bg = Arc::clone(&commit_payloads);
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        if let Some((method, target, body)) = read_http_req(&mut stream) {
                            let (status, resp_body) =
                                handle_rest_req(&method, &target, &body, &table_loc, &st_bg, &cp_bg);
                            let resp = format!(
                                "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                                resp_body.len()
                            );
                            let _ = stream.write_all(resp.as_bytes());
                            let _ = stream.flush();
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(3));
                    }
                    Err(_) => break,
                }
            }
        });
        Self { addr, stop, handle: Some(handle), state, commit_payloads }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for MockRestCatalog {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(self.addr);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn read_http_req(stream: &mut TcpStream) -> Option<(String, String, Vec<u8>)> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end - 4]);
    let mut lines = head.lines();
    let mut parts = lines.next()?.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut content_len = 0usize;
    for l in lines {
        if let Some((k, v)) = l.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_len = v.trim().parse().unwrap_or(0);
            }
        }
    }
    let mut body = buf[header_end..].to_vec();
    while body.len() < content_len {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(content_len);
    Some((method, target, body))
}

fn handle_rest_req(
    method: &str,
    target: &str,
    body: &[u8],
    table_loc: &str,
    state: &Arc<Mutex<Option<TableMetadataV2>>>,
    commits: &Arc<Mutex<Vec<serde_json::Value>>>,
) -> (u16, String) {
    if target.starts_with("/v1/config") {
        return (200, r#"{"defaults":{"prefix":"wh"},"overrides":{}}"#.into());
    }
    if method == "POST" && target == "/v1/wh/namespaces" {
        return (200, r#"{"namespace":["db"],"properties":{}}"#.into());
    }
    if method == "GET" && target == "/v1/wh/namespaces/db/tables/items" {
        let g = state.lock().unwrap();
        return match &*g {
            Some(m) => (
                200,
                serde_json::json!({
                    "metadata-location": format!("{table_loc}/metadata/v1.metadata.json"),
                    "metadata": m,
                    "config": {}
                })
                .to_string(),
            ),
            None => (404, r#"{"error":{"message":"not found"}}"#.into()),
        };
    }
    if method == "POST" && target == "/v1/wh/namespaces/db/tables" {
        let v: serde_json::Value = serde_json::from_slice(body).unwrap();
        let schema: IcebergSchema = serde_json::from_value(v["schema"].clone()).unwrap();
        let pspec: IcebergPartitionSpec = v
            .get("partition-spec")
            .and_then(|x| serde_json::from_value(x.clone()).ok())
            .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
        let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
        let meta = TableMetadataV2 {
            format_version: 2,
            table_uuid: "11111111-2222-4333-8444-555555555555".into(),
            location: table_loc.into(),
            last_sequence_number: 0,
            last_updated_ms: 1_000,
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
        *state.lock().unwrap() = Some(meta.clone());
        return (
            200,
            serde_json::json!({
                "metadata-location": format!("{table_loc}/metadata/v1.metadata.json"),
                "metadata": meta,
                "config": {}
            })
            .to_string(),
        );
    }
    if method == "POST" && target == "/v1/wh/namespaces/db/tables/items" {
        let v: serde_json::Value = serde_json::from_slice(body).unwrap();
        commits.lock().unwrap().push(v.clone());
        let mut g = state.lock().unwrap();
        let m = g.as_mut().expect("table exists");
        for upd in v["updates"].as_array().into_iter().flatten() {
            match upd["action"].as_str().unwrap_or("") {
                "add-schema" => {
                    let s: IcebergSchema = serde_json::from_value(upd["schema"].clone()).unwrap();
                    if let Some(lcid) = upd["last-column-id"].as_i64() {
                        m.last_column_id = m.last_column_id.max(lcid as i32);
                    }
                    m.schemas.push(s);
                }
                "set-current-schema" => {
                    m.current_schema_id = upd["schema-id"].as_i64().unwrap() as i32;
                }
                "add-snapshot" => {
                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                    m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                    m.snapshot_log.push(IcebergSnapshotLogEntry {
                        timestamp_ms: snap.timestamp_ms,
                        snapshot_id: snap.snapshot_id,
                    });
                    m.snapshots.push(snap);
                }
                "set-snapshot-ref" => {
                    let sid = upd["snapshot-id"].as_i64().unwrap();
                    m.current_snapshot_id = Some(sid);
                    m.refs.insert(
                        "main".into(),
                        IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() },
                    );
                }
                _ => {}
            }
        }
        return (
            200,
            serde_json::json!({
                "metadata-location": format!("{table_loc}/metadata/v2.metadata.json"),
                "metadata": &*m,
                "config": {}
            })
            .to_string(),
        );
    }
    (404, format!(r#"{{"error":"unmatched {method} {target}"}}"#))
}

#[test]
fn p0_1_sync_sink_rename_preserves_historical_values_across_reads_compaction_and_partitions() {
    let dir = TmpDir::new("p0_1_rename");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let tid = TableId::new("default", "t_rename");
    let pspecs = vec![IcebergPartitionFieldSpec {
        column: "col_a".into(),
        transform: "identity".into(),
        name: Some("col_a".into()),
    }];
    let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_rename", pspecs).unwrap();
    let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), Vec::new(), committer);
    sink.set_commit_timestamp_ms(1_700_000_001_000);

    let sc1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("col_a", DataType::Utf8View, false),
    ]));
    let b1 = RecordBatch::try_new(
        sc1,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["orig_1", "orig_2"])),
        ],
    )
    .unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let t1 = sink.prepare_epoch("e1", 1).unwrap();
    sink.commit_epoch(&t1).unwrap();

    // Online DDL: RenameColumn col_a -> col_b (must preserve field_id=2, required=true, type=string)
    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![ColumnEvolution::RenameColumn {
            from: "col_a".into(),
            to: "col_b".into(),
        }]),
    )
    .unwrap();
    let meta = sink.committer().current_metadata().unwrap();
    assert_eq!(meta.current_schema_id, 1);
    assert_eq!(meta.last_column_id, 2, "RenameColumn must NOT allocate a new column id");
    let act = meta.schemas.iter().find(|s| s.schema_id == 1).unwrap();
    assert_eq!(
        act.fields,
        vec![
            IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
            IcebergField { id: 2, name: "col_b".into(), required: true, field_type: "string".into() },
        ]
    );

    // Immediately after DDL (before Epoch 2!), latest scan must expose `col_b` with historical values!
    let mut src_imm = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap();
    let spec_imm = src_imm.table_spec(&tid).unwrap();
    assert_eq!(spec_imm.schema.field(1).name(), "col_b");
    assert_eq!(
        collect_id_str(&scan_source(&mut src_imm, &tid)),
        vec![(1, Some("orig_1".into())), (2, Some("orig_2".into()))]
    );

    // Epoch 2 writes new row under renamed partition source column `col_b`
    let sc2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("col_b", DataType::Utf8View, false),
    ]));
    let b2 = RecordBatch::try_new(
        sc2,
        vec![Arc::new(Int64Array::from(vec![3])), Arc::new(StringViewArray::from(vec!["new_3"]))],
    )
    .unwrap();
    sink.set_commit_timestamp_ms(1_700_000_002_000);
    sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let t2 = sink.prepare_epoch("e2", 2).unwrap();
    sink.commit_epoch(&t2).unwrap();

    let expected = vec![
        (1, Some("orig_1".into())),
        (2, Some("orig_2".into())),
        (3, Some("new_3".into())),
    ];
    assert_eq!(collect_id_str(&scan_latest(&be, &tid)), expected);

    // Compaction must preserve all historical renamed values!
    let rep = compact_iceberg_table(
        &be,
        "t_rename",
        &IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_003_000),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(rep.output_rows, 3);
    assert_eq!(collect_id_str(&scan_latest(&be, &tid)), expected);
}

#[test]
fn p0_1_sync_sink_single_plan_drop_add_and_rename_add_never_resurrect() {
    // 1) Single-plan DropColumn("tag") + AddColumn("tag") with poisoned PARQUET:field_id="2"
    let d1 = TmpDir::new("p0_1_drop_add_1plan");
    let be1: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d1.0).unwrap());
    let tid1 = TableId::new("default", "t_da");
    let mut sink1 = SyncIcebergTransactionalSink::new(
        tid1.clone(),
        Vec::new(),
        SyncIcebergV2Committer::open_or_create(Arc::clone(&be1), "t_da", Vec::new()).unwrap(),
    );
    sink1.set_commit_timestamp_ms(1_700_000_001_000);
    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8View, true),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&sc),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec![Some("secret_old_1"), Some("secret_old_2")])),
        ],
    )
    .unwrap();
    sink1.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink1.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink1.prepare_epoch("e1", 1).unwrap();
    sink1.commit_epoch(&tok1).unwrap();

    // Poison incoming AddColumn with stale PARQUET:field_id = "2" (must be ignored!)
    let poisoned_add = Field::new("tag", DataType::Utf8View, false)
        .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "2".into())]));
    sink1
        .apply_plan(
            &tid1,
            &TableSchemaPlan::Evolve(vec![
                ColumnEvolution::DropColumn { name: "tag".into() },
                ColumnEvolution::AddColumn { field: poisoned_add },
            ]),
        )
        .unwrap();
    let m1 = sink1.committer().current_metadata().unwrap();
    let act1 = m1.schemas.iter().find(|s| s.schema_id == m1.current_schema_id).unwrap();
    let tag_f = act1.fields.iter().find(|f| f.name == "tag").unwrap();
    assert_eq!(tag_f.id, 3, "single-plan Drop+Add must allocate fresh field_id=3 ignoring incoming metadata");
    assert!(!tag_f.required, "AddColumn must always be optional (required=false)");
    assert_eq!(m1.last_column_id, 3);

    // Immediately after DDL, historical values MUST be NULL!
    assert_eq!(collect_id_str(&scan_latest(&be1, &tid1)), vec![(1, None), (2, None)]);

    let b2 = RecordBatch::try_new(
        sc,
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringViewArray::from(vec![Some("fresh_v3")])),
        ],
    )
    .unwrap();
    sink1.set_commit_timestamp_ms(1_700_000_002_000);
    sink1.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    sink1.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink1.prepare_epoch("e2", 2).unwrap();
    sink1.commit_epoch(&tok2).unwrap();
    let exp1 = vec![(1, None), (2, None), (3, Some("fresh_v3".into()))];
    assert_eq!(collect_id_str(&scan_latest(&be1, &tid1)), exp1);

    compact_iceberg_table(
        &be1,
        "t_da",
        &IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_003_000),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(collect_id_str(&scan_latest(&be1, &tid1)), exp1);

    // 2) Single-plan RenameColumn(col_a -> col_b) + AddColumn(col_a) with poisoned PARQUET:field_id="2"
    let d2 = TmpDir::new("p0_1_rename_add_1plan");
    let be2: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d2.0).unwrap());
    let tid2 = TableId::new("default", "t_ra");
    let mut sink2 = SyncIcebergTransactionalSink::new(
        tid2.clone(),
        Vec::new(),
        SyncIcebergV2Committer::open_or_create(Arc::clone(&be2), "t_ra", Vec::new()).unwrap(),
    );
    sink2.set_commit_timestamp_ms(1_700_000_001_000);
    let sc_a = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("col_a", DataType::Utf8View, true),
    ]));
    let rb1 = RecordBatch::try_new(
        sc_a,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("orig_a")])),
        ],
    )
    .unwrap();
    sink2.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink2.write_op(SinkWriteOp::Append(&rb1)).unwrap();
    let tk1 = sink2.prepare_epoch("e1", 1).unwrap();
    sink2.commit_epoch(&tk1).unwrap();

    let poisoned_col_a = Field::new("col_a", DataType::Utf8, false)
        .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "2".into())]));
    sink2
        .apply_plan(
            &tid2,
            &TableSchemaPlan::Evolve(vec![
                ColumnEvolution::RenameColumn { from: "col_a".into(), to: "col_b".into() },
                ColumnEvolution::AddColumn { field: poisoned_col_a },
            ]),
        )
        .unwrap();
    let m2 = sink2.committer().current_metadata().unwrap();
    let act2 = m2.schemas.iter().find(|s| s.schema_id == m2.current_schema_id).unwrap();
    assert_eq!(act2.fields[1], IcebergField { id: 2, name: "col_b".into(), required: false, field_type: "string".into() });
    assert_eq!(act2.fields[2], IcebergField { id: 3, name: "col_a".into(), required: false, field_type: "string".into() });

    // Immediately after DDL: col_b preserves "orig_a", new col_a is NULL!
    assert_eq!(
        collect_id_str_str(&scan_latest(&be2, &tid2)),
        vec![(1, Some("orig_a".into()), None)]
    );

    let sc_ba = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("col_b", DataType::Utf8View, true),
        Field::new("col_a", DataType::Utf8View, true),
    ]));
    let rb2 = RecordBatch::try_new(
        sc_ba,
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringViewArray::from(vec![Some("b2")])),
            Arc::new(StringViewArray::from(vec![Some("a2")])),
        ],
    )
    .unwrap();
    sink2.set_commit_timestamp_ms(1_700_000_002_000);
    sink2.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    sink2.write_op(SinkWriteOp::Append(&rb2)).unwrap();
    let tk2 = sink2.prepare_epoch("e2", 2).unwrap();
    sink2.commit_epoch(&tk2).unwrap();

    let exp2 = vec![
        (1, Some("orig_a".into()), None),
        (2, Some("b2".into()), Some("a2".into())),
    ];
    assert_eq!(collect_id_str_str(&scan_latest(&be2, &tid2)), exp2);
    compact_iceberg_table(
        &be2,
        "t_ra",
        &IcebergCompactionConfig {
            min_input_files: 1,
            committed_at_ms: Some(1_700_000_003_000),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(collect_id_str_str(&scan_latest(&be2, &tid2)), exp2);
}

#[test]
fn p0_1_apply_iceberg_evolutions_widen_relax_conflicts_and_unsorted_max_schema_id() {
    let dir = TmpDir::new("p0_1_unsorted_sid");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let loc = be.root_uri().trim_end_matches('/').to_string();

    // Unsorted schemas [schema_id=5, schema_id=2] with current_schema_id=2
    let meta = TableMetadataV2 {
        format_version: 2,
        table_uuid: "aaaaaaaa-bbbb-4ccc-8ddd-111111111111".into(),
        location: loc,
        last_sequence_number: 0,
        last_updated_ms: 100,
        last_column_id: 4,
        current_schema_id: 2,
        schemas: vec![
            IcebergSchema {
                schema_type: "struct".into(),
                schema_id: 5,
                fields: vec![IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() }],
            },
            IcebergSchema {
                schema_type: "struct".into(),
                schema_id: 2,
                fields: vec![
                    IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                    IcebergField { id: 2, name: "cnt".into(), required: true, field_type: "int".into() },
                    IcebergField { id: 3, name: "ratio".into(), required: true, field_type: "float".into() },
                    IcebergField { id: 4, name: "amt".into(), required: true, field_type: "decimal(10,2)".into() },
                ],
            },
        ],
        default_spec_id: 0,
        partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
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
    be.put("metadata/v1.metadata.json", &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
    be.put("metadata/version-hint.text", b"1\n").unwrap();

    // Direct unit checks on apply_iceberg_evolutions: incompatible WidenType / bad Rename / dup Add
    assert!(matches!(
        apply_iceberg_evolutions(
            Some(&meta),
            &[ColumnEvolution::WidenType { name: "id".into(), from: DataType::Int64, to: DataType::Int32 }]
        ),
        Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))
    ));
    assert!(matches!(
        apply_iceberg_evolutions(
            Some(&meta),
            &[ColumnEvolution::WidenType {
                name: "amt".into(),
                from: DataType::Decimal128(10, 2),
                to: DataType::Decimal128(18, 3),
            }]
        ),
        Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))
    ));
    assert!(matches!(
        apply_iceberg_evolutions(
            Some(&meta),
            &[ColumnEvolution::RenameColumn { from: "cnt".into(), to: "amt".into() }]
        ),
        Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))
    ));
    assert!(matches!(
        apply_iceberg_evolutions(
            Some(&meta),
            &[ColumnEvolution::AddColumn { field: Field::new("cnt", DataType::Int32, true) }]
        ),
        Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))
    ));

    // Valid WidenType + RelaxNullable + AddColumn through committer derives schema_id = max(5,2)+1 = 6!
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_uns", Vec::new()).unwrap();
    let (v2, changed) = committer
        .apply_schema_evolutions(
            &[
                ColumnEvolution::WidenType { name: "cnt".into(), from: DataType::Int32, to: DataType::Int64 },
                ColumnEvolution::WidenType { name: "ratio".into(), from: DataType::Float32, to: DataType::Float64 },
                ColumnEvolution::WidenType {
                    name: "amt".into(),
                    from: DataType::Decimal128(10, 2),
                    to: DataType::Decimal128(18, 2),
                },
                ColumnEvolution::RelaxNullable { name: "cnt".into() },
                ColumnEvolution::AddColumn { field: Field::new("note", DataType::Utf8, false) },
            ],
            200,
        )
        .unwrap();
    assert_eq!(v2, 2);
    assert!(changed);
    let (_, m2, _) = load_latest_metadata_from_backend(be.as_ref()).unwrap().unwrap();
    assert_eq!(m2.current_schema_id, 6, "current_schema_id must use max()+1, never schemas.last()+1");
    assert_eq!(m2.last_column_id, 5);
    let s6 = m2.schemas.iter().find(|s| s.schema_id == 6).unwrap();
    assert_eq!(
        s6.fields,
        vec![
            IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
            IcebergField { id: 2, name: "cnt".into(), required: false, field_type: "long".into() },
            IcebergField { id: 3, name: "ratio".into(), required: true, field_type: "double".into() },
            IcebergField { id: 4, name: "amt".into(), required: true, field_type: "decimal(18,2)".into() },
            IcebergField { id: 5, name: "note".into(), required: false, field_type: "string".into() },
        ]
    );
}

#[test]
fn p0_1_and_p1_1_rest_sink_and_source_ddl_rename_drop_add_and_latest_schema() {
    let dir = TmpDir::new("p0_1_rest");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let srv = MockRestCatalog::start(be.root_uri().trim_end_matches('/').to_string());
    let client = IcebergRestClient::connect(IcebergRestClientConfig::new(srv.base_url())).unwrap();
    let tid = TableId::new("db", "items");
    let mut sink = IcebergRestSink::new(client.clone(), Arc::clone(&be), tid.clone(), Vec::new(), Vec::new());
    sink.set_commit_timestamp_ms(1_700_000_001_000);

    let sc0 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("col_a", DataType::Utf8View, false),
        Field::new("score", DataType::Int32, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&sc0), pk_columns: Vec::new() })
        .unwrap();

    // Commit Epoch 1 under schema_id=0
    let b1 = RecordBatch::try_new(
        sc0,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec!["orig_a"])),
            Arc::new(Int32Array::from(vec![42])),
        ],
    )
    .unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let t1 = sink.prepare_epoch("e1", 1).unwrap();
    sink.commit_epoch(&t1).unwrap();

    // Single-plan REST Evolve: Rename(col_a->col_b) + Widen(score: Int32->Int64) + Relax(col_b) + Add(col_a poisoned id=2)
    let poisoned = Field::new("col_a", DataType::Utf8, false)
        .with_metadata(HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "2".into())]));
    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::RenameColumn { from: "col_a".into(), to: "col_b".into() },
            ColumnEvolution::WidenType { name: "score".into(), from: DataType::Int32, to: DataType::Int64 },
            ColumnEvolution::RelaxNullable { name: "col_b".into() },
            ColumnEvolution::AddColumn { field: poisoned },
        ]),
    )
    .unwrap();

    // Verify REST commit payload preserved field_ids (2, 3) and allocated fresh id=4
    let meta1 = srv.state.lock().unwrap().clone().unwrap();
    assert_eq!(meta1.current_schema_id, 1);
    assert_eq!(meta1.last_column_id, 4);
    let s1 = meta1.schemas.iter().find(|s| s.schema_id == 1).unwrap();
    assert_eq!(
        s1.fields,
        vec![
            IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
            IcebergField { id: 2, name: "col_b".into(), required: false, field_type: "string".into() },
            IcebergField { id: 3, name: "score".into(), required: true, field_type: "long".into() },
            IcebergField { id: 4, name: "col_a".into(), required: false, field_type: "string".into() },
        ]
    );
    assert!(!srv.commit_payloads.lock().unwrap().is_empty());

    // Immediately open IcebergRestSource (BEFORE Epoch 2!): must use current_schema_id=1 (P1-1)!
    let mut rsrc = IcebergRestSource::open(&client, Arc::clone(&be), tid.clone(), Vec::new(), 1024, None).unwrap();
    let rspec = rsrc.table_spec(&tid).unwrap();
    let col_names: Vec<&str> = rspec.schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(col_names, vec!["id", "col_b", "score", "col_a"]);
    assert_eq!(rspec.schema.field(2).data_type(), &DataType::Int64);
    let mut cur = None;
    let mut got = Vec::new();
    while let Some((sp, nc)) = rsrc.next_split(&rspec, cur.as_ref(), 1000).unwrap() {
        for item in rsrc.read_split(&rspec, &sp).unwrap() {
            let rb = item.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let cb = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let sc = rb.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            let ca = rb.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                got.push((
                    ids.value(r),
                    (!cb.is_null(r)).then(|| cb.value(r).to_string()),
                    sc.value(r),
                    (!ca.is_null(r)).then(|| ca.value(r).to_string()),
                ));
            }
        }
        cur = Some(nc);
    }
    assert_eq!(got, vec![(1, Some("orig_a".into()), 42i64, None)]);

    // Single-plan Drop+Add on REST sink must allocate fresh id=5 and never resurrect
    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::DropColumn { name: "col_b".into() },
            ColumnEvolution::AddColumn { field: Field::new("col_b", DataType::Utf8View, true) },
        ]),
    )
    .unwrap();
    let meta2 = srv.state.lock().unwrap().clone().unwrap();
    assert_eq!(meta2.current_schema_id, 2);
    assert_eq!(meta2.last_column_id, 5);
    let s2 = meta2.schemas.iter().find(|s| s.schema_id == 2).unwrap();
    assert_eq!(s2.fields.iter().find(|f| f.name == "col_b").unwrap().id, 5);

    let mut rsrc2 = IcebergRestSource::open(&client, Arc::clone(&be), tid.clone(), Vec::new(), 1024, None).unwrap();
    let rspec2 = rsrc2.table_spec(&tid).unwrap();
    let (sp, _) = rsrc2.next_split(&rspec2, None, 1000).unwrap().unwrap();
    let rb = rsrc2.read_split(&rspec2, &sp).unwrap().next().unwrap().unwrap().payload;
    let cb_idx = rspec2.schema.index_of("col_b").unwrap();
    assert!(rb.column(cb_idx).is_null(0), "single-plan REST Drop+Add must NOT resurrect old col_b");
}

#[test]
fn p0_2_non_microsecond_timestamp_and_time64_return_invalid_input_never_panic() {
    let ts_sec = TimestampSecondArray::from(vec![1_700_000_000]);
    let ts_ms = TimestampMillisecondArray::from(vec![1_700_000_000_123]).with_timezone("UTC");
    let ts_ns = TimestampNanosecondArray::from(vec![1_700_000_000_000_000_000]);
    let t64_ns = Time64NanosecondArray::from(vec![12_345_000_000]);

    let all_transforms = [
        PartitionTransform::Identity,
        PartitionTransform::Bucket(8),
        PartitionTransform::Year,
        PartitionTransform::Month,
        PartitionTransform::Day,
        PartitionTransform::Hour,
    ];
    for tf in all_transforms {
        for (label, arr) in [
            ("TimestampSecond", &ts_sec as &dyn Array),
            ("TimestampMillisecond", &ts_ms as &dyn Array),
            ("TimestampNanosecond", &ts_ns as &dyn Array),
            ("Time64Nanosecond", &t64_ns as &dyn Array),
        ] {
            let res = eval_partition_value(arr, 0, tf);
            assert!(
                matches!(res, Err(LakehouseError::InvalidInput(_))),
                "expected InvalidInput for {label} with {tf:?}, got {res:?}"
            );
        }
    }

    // Also verify split_batch_by_partition returns InvalidInput instead of panicking
    let bad_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), false),
            Field::new("tm_ns", DataType::Time64(TimeUnit::Nanosecond), false),
        ])),
        vec![Arc::new(ts_ms), Arc::new(t64_ns)],
    )
    .unwrap();
    for (col_name, tf, avro_ty) in [
        ("ts_ms", PartitionTransform::Day, "int"),
        ("ts_ms", PartitionTransform::Hour, "int"),
        ("ts_ms", PartitionTransform::Identity, "long"),
        ("tm_ns", PartitionTransform::Bucket(4), "int"),
    ] {
        let pf = vec![IcebergPartitionField {
            source_id: 1,
            source_name: col_name.into(),
            field_id: 1000,
            name: col_name.into(),
            transform: tf,
            avro_type: avro_ty.into(),
        }];
        let res = split_batch_by_partition(&bad_batch, &pf);
        assert!(
            matches!(res, Err(LakehouseError::InvalidInput(_))),
            "split_batch_by_partition must reject {col_name}/{tf:?} without panicking, got {res:?}"
        );
    }

    // Positive sanity: Microsecond Timestamp & Time64 continue succeeding cleanly!
    let ts_us = TimestampMicrosecondArray::from(vec![86_400_000_000 + 3_600_000_000]).with_timezone("UTC");
    let t64_us = Time64MicrosecondArray::from(vec![3_600_000_000]);
    assert_eq!(
        eval_partition_value(&ts_us, 0, PartitionTransform::Identity).unwrap(),
        PartitionValue::Long(90_000_000_000)
    );
    assert_eq!(eval_partition_value(&ts_us, 0, PartitionTransform::Day).unwrap(), PartitionValue::Int(1));
    assert_eq!(eval_partition_value(&ts_us, 0, PartitionTransform::Hour).unwrap(), PartitionValue::Int(25));
    assert!(matches!(
        eval_partition_value(&ts_us, 0, PartitionTransform::Bucket(8)).unwrap(),
        PartitionValue::Int(0..=7)
    ));
    assert_eq!(
        eval_partition_value(&t64_us, 0, PartitionTransform::Identity).unwrap(),
        PartitionValue::Long(3_600_000_000)
    );
    assert!(matches!(
        eval_partition_value(&t64_us, 0, PartitionTransform::Bucket(8)).unwrap(),
        PartitionValue::Int(0..=7)
    ));
}

#[test]
fn p1_1_latest_scan_uses_current_schema_while_time_travel_and_incremental_use_snapshot_schema() {
    let dir = TmpDir::new("p1_1_schema_select");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let tid = TableId::new("default", "t_p1_1");
    let mut sink = SyncIcebergTransactionalSink::new(
        tid.clone(),
        Vec::new(),
        SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_p1_1", Vec::new()).unwrap(),
    );
    sink.set_commit_timestamp_ms(1_700_000_001_000);

    // Snapshot 1 (schema_id=0): [id(1): Int64, secret(2): Utf8View, amt(3): Int32]
    let sc0 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("secret", DataType::Utf8View, true),
        Field::new("amt", DataType::Int32, false),
    ]));
    let b1 = RecordBatch::try_new(
        sc0,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringViewArray::from(vec![Some("classified")])),
            Arc::new(Int32Array::from(vec![100])),
        ],
    )
    .unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let t1 = sink.prepare_epoch("e1", 1).unwrap();
    sink.commit_epoch(&t1).unwrap();
    let snap1 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    // Schema-only DDL (schema_id=1, NO new snapshot!): drop secret, widen amt -> Int64, add tag
    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::DropColumn { name: "secret".into() },
            ColumnEvolution::WidenType { name: "amt".into(), from: DataType::Int32, to: DataType::Int64 },
            ColumnEvolution::AddColumn { field: Field::new("tag", DataType::Utf8View, true) },
        ]),
    )
    .unwrap();
    let meta = sink.committer().current_metadata().unwrap();
    assert_eq!(meta.current_schema_id, 1);
    assert_eq!(meta.current_snapshot_id, Some(snap1));
    assert_eq!(meta.snapshots[0].schema_id, 0);

    // 1) Latest scan (LatestOrPinned(None)) MUST select current_schema_id=1!
    let mut latest = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap();
    let latest_spec = latest.table_spec(&tid).unwrap();
    let latest_cols: Vec<(&str, &DataType)> = latest_spec
        .schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();
    assert_eq!(
        latest_cols,
        vec![("id", &DataType::Int64), ("amt", &DataType::Int64), ("tag", &DataType::Utf8View)]
    );
    assert_eq!(
        latest_spec.properties.get("iceberg.snapshot_id").map(String::as_str),
        Some(snap1.to_string().as_str())
    );
    let latest_batches = scan_source(&mut latest, &tid);
    assert_eq!(latest_batches.len(), 1);
    assert_eq!(latest_batches[0].num_columns(), 3);
    assert_eq!(latest_batches[0].column(1).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 100);
    assert!(latest_batches[0].column(2).is_null(0));

    // 2) Explicit time-travel at_snapshot(snap1) MUST retain snap1.schema_id=0!
    let mut tt = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap().at_snapshot(snap1);
    let tt_spec = tt.table_spec(&tid).unwrap();
    let tt_cols: Vec<(&str, &DataType)> = tt_spec
        .schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type()))
        .collect();
    assert_eq!(
        tt_cols,
        vec![("id", &DataType::Int64), ("secret", &DataType::Utf8View), ("amt", &DataType::Int32)]
    );
    let tt_batches = scan_source(&mut tt, &tid);
    assert_eq!(
        tt_batches[0].column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0),
        "classified"
    );

    // 3) Incremental scan up to snap1 MUST also use snap1.schema_id=0!
    let mut inc = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone())
        .unwrap()
        .incremental_between(None, snap1);
    let inc_spec = inc.table_spec(&tid).unwrap();
    let inc_cols: Vec<&str> = inc_spec.schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(inc_cols, vec!["id", "secret", "amt"]);

    // 4) Commit Snapshot 2 under schema_id=1, then schema-only DDL to schema_id=2:
    //    incremental_between(Some(snap1), snap2) uses snap2.schema_id=1 while latest uses schema_id=2!
    let sc1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Int64, false),
        Field::new("tag", DataType::Utf8View, true),
    ]));
    let b2 = RecordBatch::try_new(
        sc1,
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Int64Array::from(vec![200])),
            Arc::new(StringViewArray::from(vec![Some("t2")])),
        ],
    )
    .unwrap();
    sink.set_commit_timestamp_ms(1_700_000_002_000);
    sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let t2 = sink.prepare_epoch("e2", 2).unwrap();
    sink.commit_epoch(&t2).unwrap();
    let snap2 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    sink.apply_plan(
        &tid,
        &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
            field: Field::new("extra", DataType::Utf8View, true),
        }]),
    )
    .unwrap();

    let mut inc2 = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone())
        .unwrap()
        .incremental_between(Some(snap1), snap2);
    let inc2_spec = inc2.table_spec(&tid).unwrap();
    let inc2_cols: Vec<&str> = inc2_spec.schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(inc2_cols, vec!["id", "amt", "tag"]);

    let mut latest2 = SyncIcebergV2Source::open(Arc::clone(&be), tid.clone()).unwrap();
    let latest2_spec = latest2.table_spec(&tid).unwrap();
    let latest2_cols: Vec<&str> = latest2_spec.schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(latest2_cols, vec!["id", "amt", "tag", "extra"]);
}

#[test]
fn p1_2_object_store_files_sink_rejects_upsert_and_preserves_append_only_contract() {
    let dir = TmpDir::new("p1_2_files_upsert");
    let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
    let tid = TableId::new("public", "events");
    let mut sink = ObjectStoreFilesSink::new(
        Arc::clone(&be),
        ObjectStoreFilesSinkConfig {
            table_id: tid,
            prefix: "events".into(),
            format: FilesFormatSpec::Parquet,
            partition_by: Vec::new(),
            max_rows_per_file: 1000,
            max_bytes_per_file: 1024 * 1024,
            delimiter: b',',
            write_header: true,
            null_literal: None,
            pipeline_id: 1,
        },
    );

    let caps = TransactionalTableSink::capabilities(&sink);
    assert!(!caps.supports_upsert);
    assert!(!caps.supports_partial_column_update);

    let sc = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(
        sc,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec![Some("a"), Some("b")])),
        ],
    )
    .unwrap();

    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    let err_full = sink
        .write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None })
        .unwrap_err();
    assert!(
        matches!(&err_full, ConnectorError::InvalidInput(msg) if msg == "ObjectStoreFilesSink is append-only (supports_upsert = false)"),
        "unexpected error for Upsert(None): {err_full:?}"
    );

    let err_partial = sink
        .write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: Some(&[true, false]) })
        .unwrap_err();
    assert!(
        matches!(&err_partial, ConnectorError::InvalidInput(msg) if msg == "ObjectStoreFilesSink is append-only (supports_upsert = false)"),
        "unexpected error for Upsert(Some): {err_partial:?}"
    );

    let err_del = sink.write_op(SinkWriteOp::DeleteByKey(&rb)).unwrap_err();
    assert!(matches!(err_del, ConnectorError::InvalidInput(_)));

    // Rejected ops must NOT have staged any rows or created any files
    let tok_empty = sink.prepare_epoch("e1", 1).unwrap();
    let rec_empty = sink.commit_epoch(&tok_empty).unwrap();
    assert_eq!(rec_empty.physical_rows_written, 0);
    assert!(be.list_prefix("events").unwrap().is_empty());

    // Append still works normally
    sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
    assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 2);
    let tok_ok = sink.prepare_epoch("e2", 2).unwrap();
    let rec_ok = sink.commit_epoch(&tok_ok).unwrap();
    assert_eq!(rec_ok.physical_rows_written, 2);
    assert_eq!(sink.last_written_keys().len(), 1);
}
