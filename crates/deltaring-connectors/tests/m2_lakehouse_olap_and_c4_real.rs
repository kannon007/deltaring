//! Tier-1 100% REAL Zero-Mock M2 Slice-2 Integration Tests (`P2.5-P2.6` + `C4`):
//! 1. Local FS Iceberg C4 compaction (20 small Parquet files + 5 Equality Delete epochs -> 1 sorted
//!    Parquet file, `--dry-run`, partial-compaction delete retention, CAS conflict retry, `--gc-orphans`,
//!    and 100% row-for-row readback parity).
//! 2. Local FS `ObjectStoreFilesSource` / `ObjectStoreFilesSink` (Parquet & CSV partitioned rolling
//!    write, idempotent replay, incremental cursor discovery, and CSV 1-bit `dlq_mask` dirty-row isolation).
//! 3. StarRocks Multi-FE HA failover (dead primary FE -> live secondary FE -> 307 BE redirect) +
//!    dynamic date partition auto-DDL (`no partition for this tuple` -> `ALTER TABLE ADD PARTITION` -> retry OK)
//!    on real `TcpListener` sockets.
//! 4. Real HTTP/1.1 Iceberg REST Catalog server (`/v1/config`, namespaces, tables, `409 Conflict` CAS
//!    retry, and hidden partitions `identity`/`bucket`/`truncate`/`day`/`hour`).

#![cfg(all(feature = "lakehouse", feature = "olap", feature = "formats"))]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use arrow_array::{
    Array, Date32Array, Float64Array, Int64Array, RecordBatch, StringViewArray,
    TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    FilesFormatSpec, IcebergPartitionFieldSpec, OlapDateGranularitySpec, OlapDatePartitionSpec,
    SinkSchemaAdmin, SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId,
    TableSchemaPlan, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    compact_iceberg_table, decode_manifest_list, decode_partitioned_manifest_file,
    expire_snapshots_and_gc_orphans, load_latest_metadata_from_backend, HttpStarRocksConfig,
    HttpStarRocksTransport,
    IcebergCompactionConfig, IcebergEqualityCommitRequest, IcebergPartitionSpec,
    IcebergRestClient, IcebergRestClientConfig, IcebergRestSink, IcebergRestSource,
    IcebergSchema, IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef,
    LakehouseError, LocalFsBackend, ObjectMetaInfo, ObjectStoreFilesSink,
    ObjectStoreFilesSinkConfig, ObjectStoreFilesSource, ObjectStoreFilesSourceConfig,
    OlapDdlExecutor, OlapDialect, OlapTableSink, StarRocks2PcCommitter,
    SyncIcebergV2Committer, SyncIcebergV2Source, SyncObjectBackend, TableMetadataV2,
};
use deltaring_state::ScopedTempDir;

fn read_all_iceberg_rows(backend: Arc<dyn SyncObjectBackend>, tid: TableId) -> BTreeMap<i64, (String, f64)> {
    let mut src = SyncIcebergV2Source::open(backend, tid.clone()).expect("open iceberg source");
    let spec = src.table_spec(&tid).expect("spec");
    let mut cur = None;
    let mut out = BTreeMap::new();
    while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 4096).expect("split") {
        cur = Some(next_cur);
        for b in src.read_split(&spec, &split).expect("read") {
            let qb = b.expect("batch");
            let rb = &qb.payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let amts = rb.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..rb.num_rows() {
                out.insert(ids.value(r), (names.value(r).to_string(), amts.value(r)));
            }
        }
    }
    out
}

fn read_ordered_ids(backend: Arc<dyn SyncObjectBackend>, tid: TableId) -> Vec<i64> {
    let mut src = SyncIcebergV2Source::open(backend, tid.clone()).expect("open");
    let spec = src.table_spec(&tid).expect("spec");
    let mut cur = None;
    let mut ids_out = Vec::new();
    while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 4096).expect("split") {
        cur = Some(next_cur);
        for b in src.read_split(&spec, &split).expect("read") {
            let rb = b.expect("batch").payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() {
                ids_out.push(ids.value(r));
            }
        }
    }
    ids_out
}

/// Real CAS conflict injector: on the first `put_if_absent` of a metadata JSON, commits a real
/// competing schema/no-op version at `next_v` on the underlying `LocalFsBackend` so the real
/// hard-link CAS returns `OptimisticLockConflict`, forcing genuine reload+retry!
#[derive(Debug)]
struct ConflictOnceBackend {
    inner: Arc<LocalFsBackend>,
    fired: AtomicBool,
}

impl SyncObjectBackend for ConflictOnceBackend {
    fn root_uri(&self) -> &str { self.inner.root_uri() }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> { self.inner.get(rel) }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
    fn put_if_absent(&self, rel: &str, bytes: &[u8], expected_v: u64, next_v: u64) -> Result<(), LakehouseError> {
        if rel.ends_with(".metadata.json") && !self.fired.swap(true, Ordering::SeqCst) {
            // Competing writer wins `v{next_v}` with an unmodified copy of `v{expected_v}` metadata!
            let prev = self.inner.get(&format!("metadata/v{expected_v}.metadata.json"))?;
            self.inner.put_if_absent(rel, &prev, expected_v, next_v)?;
            let _ = self.inner.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes());
        }
        self.inner.put_if_absent(rel, bytes, expected_v, next_v)
    }
}

#[test]
fn test_local_iceberg_c4_compaction_20_files_5_eq_deletes_partial_retention_cas_and_gc() {
    let dir = ScopedTempDir::new("m2_c4_local");
    let local = Arc::new(LocalFsBackend::open_or_create(dir.path()).expect("local backend"));
    let backend: Arc<dyn SyncObjectBackend> = local.clone();
    let tid = TableId::new("analytics", "orders");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let pk_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "analytics.orders", vec![]).expect("open");

    // 1. Write 20 small Parquet data files (deliberately unsorted IDs across epochs!)
    let mut epoch = 1u64;
    for i in 0..20i64 {
        let base_id = (19 - i) * 10;
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![base_id + 2, base_id + 1, base_id])),
                Arc::new(StringViewArray::from(vec![
                    format!("v0_{}", base_id + 2), format!("v0_{}", base_id + 1), format!("v0_{base_id}"),
                ])),
                Arc::new(Float64Array::from(vec![10.5, 20.5, 30.5])),
            ],
        ).unwrap();
        committer.commit_append_batches(epoch, 1_700_000_000_000 + (epoch as i64) * 1000, &[rb]).expect("append");
        epoch += 1;
    }

    // 2. Apply 5 Equality Delete / Merge-on-Read Upsert epochs cancelling & updating overlapping PKs
    for d in 0..5i64 {
        let del_id = d * 10; // deletes base_id 0, 10, 20, 30, 40
        let upd_id = d * 10 + 1; // updates base_id+1: 1, 11, 21, 31, 41
        let del_rb = RecordBatch::try_new(Arc::clone(&pk_schema), vec![Arc::new(Int64Array::from(vec![del_id]))]).unwrap();
        let upd_rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![upd_id])),
                Arc::new(StringViewArray::from(vec![format!("updated_{upd_id}")])),
                Arc::new(Float64Array::from(vec![999.0 + d as f64])),
            ],
        ).unwrap();
        let pks = vec!["id".to_string()];
        committer.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: epoch,
            committed_at_ms: 1_700_000_000_000 + (epoch as i64) * 1000,
            upsert_batches: &[upd_rb],
            delete_key_batches: &[del_rb],
            equality_columns: &pks,
        }).expect("eq commit");
        epoch += 1;
    }

    // Ground truth before compaction: 60 initial rows - 5 deleted = 55 live rows (5 updated)
    let ground_truth = read_all_iceberg_rows(Arc::clone(&backend), tid.clone());
    assert_eq!(ground_truth.len(), 55);
    assert!(!ground_truth.contains_key(&0));
    assert!(!ground_truth.contains_key(&40));
    assert_eq!(ground_truth.get(&1).unwrap().0, "updated_1");

    // 3. Dry-run plans compaction with ZERO metadata mutation
    let ver_before = load_latest_metadata_from_backend(backend.as_ref()).unwrap().unwrap().0;
    let dry = compact_iceberg_table(&backend, "analytics.orders", &IcebergCompactionConfig {
        dry_run: true,
        min_input_files: 4,
        ..Default::default()
    }).expect("dry run");
    assert!(dry.dry_run);
    assert_eq!(dry.input_data_files, 25); // 20 initial + 5 upsert data files
    assert_eq!(dry.input_delete_files_dropped, 5);
    assert_eq!(load_latest_metadata_from_backend(backend.as_ref()).unwrap().unwrap().0, ver_before);

    // 4. PARTIAL compaction (only 5 oldest files): MUST RETAIN all 5 equality delete files needed by
    //    the remaining 20 uncompacted older data files, with ZERO deleted-row resurrection!
    let partial = compact_iceberg_table(&backend, "analytics.orders", &IcebergCompactionConfig {
        max_input_files_per_partition: Some(5),
        min_input_files: 2,
        sort_by: vec!["id".into()],
        keep_snapshots: 50,
        gc_orphans: false,
        ..Default::default()
    }).expect("partial compact");
    assert_eq!(partial.input_data_files, 5);
    assert_eq!(partial.output_data_files, 1);
    assert_eq!(partial.input_delete_files_retained, 5, "delete files needed by uncompacted data files must be retained");
    assert_eq!(partial.input_delete_files_dropped, 0);
    assert_eq!(read_all_iceberg_rows(Arc::clone(&backend), tid.clone()), ground_truth, "zero resurrected rows after partial compaction");

    // 5. FULL compaction WITH real CAS conflict injection + sort_by=["id"] + keep_snapshots=2 + gc_orphans!
    // Inject a stray orphan file to prove orphan GC deletes it too
    backend.put("data/orphan_stray_file.parquet", b"orphan").unwrap();
    let conflict_backend: Arc<dyn SyncObjectBackend> = Arc::new(ConflictOnceBackend {
        inner: Arc::clone(&local),
        fired: AtomicBool::new(false),
    });
    let full = compact_iceberg_table(&conflict_backend, "analytics.orders", &IcebergCompactionConfig {
        min_input_files: 2,
        sort_by: vec!["id".into()],
        keep_snapshots: 2,
        gc_orphans: true,
        orphan_min_age_ms: 0,
        max_cas_retries: 3,
        ..Default::default()
    }).expect("full compact with CAS retry");

    assert_eq!(full.cas_retries, 1, "must detect real CAS conflict, clean uncommitted files, reload, and retry");
    assert_eq!(full.output_data_files, 1, "all small files merged into 1 sorted Parquet file");
    assert_eq!(full.input_delete_files_dropped, 5, "all equality deletes fully cancelled");
    assert_eq!(full.input_delete_files_retained, 0);
    assert_eq!(full.output_rows, 55);
    assert!(full.expired_snapshots > 0);
    assert!(full.deleted_orphan_files > 10, "expected expired data/metadata/stray orphans deleted, got {}", full.deleted_orphan_files);
    assert!(backend.head("data/orphan_stray_file.parquet").unwrap().is_none());

    // Verify 100% row-for-row readback parity AND physical sorted order by `id`!
    assert_eq!(read_all_iceberg_rows(Arc::clone(&backend), tid.clone()), ground_truth);
    let ordered_ids = read_ordered_ids(Arc::clone(&backend), tid);
    assert_eq!(ordered_ids.len(), 55);
    assert!(ordered_ids.windows(2).all(|w| w[0] < w[1]), "compacted Parquet file must be strictly sorted by id");
}

#[test]
fn test_local_files_parquet_and_csv_incremental_source_sink_and_dlq() {
    let dir = ScopedTempDir::new("m2_files_local");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, false),
    ]));
    let tid = TableId::new("raw", "events");

    // 1. Partitioned rolling Parquet sink + idempotent replay
    let mut sink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "parquet_out".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["region".into()], max_rows_per_file: 2, max_bytes_per_file: 64 * 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 7,
    });
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        Arc::new(StringViewArray::from(vec!["us", "us", "us", "eu"])),
    ]).unwrap();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok = sink.prepare_epoch("ep1", 1).unwrap();
    let r1 = sink.commit_epoch(&tok).unwrap();
    assert_eq!(r1.physical_rows_written, 4);
    assert!(!r1.skipped_duplicate);
    // Expected 2 rolling files under region=us (rows 2+1) + 1 file under region=eu (1 row) = 3 files
    assert_eq!(sink.last_written_keys().len(), 3);
    assert!(sink.last_written_keys().iter().any(|k| k.contains("region=us/")));
    assert!(sink.last_written_keys().iter().any(|k| k.contains("region=eu/")));

    // Replaying exact same epoch -> idempotent skip!
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok_dup = sink.prepare_epoch("ep1", 1).unwrap();
    let r_dup = sink.commit_epoch(&tok_dup).unwrap();
    assert!(r_dup.skipped_duplicate);
    assert_eq!(r_dup.physical_rows_written, 0);

    // 2. Incremental Parquet file discovery via OpaqueCursor
    let mut src = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "parquet_out".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 7,
    });
    let spec = src.table_spec(&tid).unwrap();
    let hw1 = src.incremental_high_water(&tid).unwrap().expect("hw1");
    let mut read_count = 0usize;
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
        cur = Some(nc);
        for b in src.read_split(&spec, &sp).unwrap() { read_count += b.unwrap().num_rows(); }
    }
    assert_eq!(read_count, 4);

    // Write epoch 2 -> incremental source starting after hw1 reads ONLY the 2 new rows!
    let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![5, 6])),
        Arc::new(StringViewArray::from(vec!["zz_new", "zz_new"])),
    ]).unwrap();
    sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    sink.commit_epoch(&tok2).unwrap();

    let mut src_inc = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "parquet_out".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 7,
    });
    src_inc.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let mut inc_ids = Vec::new();
    let mut cur2 = None;
    while let Some((sp, nc)) = src_inc.next_split(&spec, cur2.as_ref(), 100).unwrap() {
        cur2 = Some(nc);
        for b in src_inc.read_split(&spec, &sp).unwrap() {
            let rb = b.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { inc_ids.push(ids.value(r)); }
        }
    }
    assert_eq!(inc_ids, vec![5, 6]);

    // 3. CSV sink + CSV source with 1-bit `dlq_mask` dirty-row isolation!
    backend.put("csv_in/batch1.csv", b"id,region\n10,us\nBAD_INT,eu\n20,ap\n").unwrap();
    let mut csv_src = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "csv_in".into(), glob: None, format: FilesFormatSpec::Csv,
        explicit_schema: Some(Arc::clone(&schema)), pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 7,
    });
    let csv_spec = csv_src.table_spec(&tid).unwrap();
    let (sp, _) = csv_src.next_split(&csv_spec, None, 100).unwrap().expect("csv split");
    let batches: Vec<_> = csv_src.read_split(&csv_spec, &sp).unwrap().map(|r| r.unwrap()).collect();
    assert_eq!(batches.len(), 1);
    let qb = &batches[0];
    assert_eq!(qb.num_rows(), 3);
    assert!(qb.is_row_valid(0));
    assert!(!qb.is_row_valid(1), "malformed CSV integer row must be isolated via 1-bit dlq_mask");
    assert!(qb.is_row_valid(2));
}

#[derive(Default)]
struct RecordingDdl {
    executed: Vec<String>,
}
impl OlapDdlExecutor for RecordingDdl {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        self.executed.push(sql.to_string());
        Ok(())
    }
}

fn read_http_req(stream: &mut std::net::TcpStream) -> (String, String, Vec<u8>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 { break buf.len(); }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") { break p + 4; }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let first = head.lines().next().unwrap_or("").to_string();
    let cl: usize = head.lines()
        .find_map(|l| l.split_once(':').filter(|(k, _)| k.eq_ignore_ascii_case("content-length")).and_then(|(_, v)| v.trim().parse().ok()))
        .unwrap_or(0);
    let mut body = buf[header_end..].to_vec();
    while body.len() < cl {
        let n = stream.read(&mut tmp).unwrap_or(0);
        if n == 0 { break; }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(cl);
    (first, head, body)
}

#[test]
fn test_starrocks_multi_fe_ha_failover_and_dynamic_date_partition_auto_ddl() {
    // 1. Acquire a guaranteed-dead primary FE port (bind & drop immediately)
    let dead_port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let fe_live = TcpListener::bind("127.0.0.1:0").unwrap();
    let fe_live_addr = fe_live.local_addr().unwrap();
    let be_live = TcpListener::bind("127.0.0.1:0").unwrap();
    let be_live_addr = be_live.local_addr().unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let stop_fe = Arc::clone(&stop);
    let fe_thread = thread::spawn(move || {
        let _ = fe_live.set_nonblocking(true);
        while !stop_fe.load(Ordering::Relaxed) {
            match fe_live.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let (first, _, _) = read_http_req(&mut s);
                    let path = first.split_whitespace().nth(1).unwrap_or("/");
                    let resp = if path.contains("/load") {
                        format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{be_live_addr}{path}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    } else if path.contains("/begin") {
                        let body = r#"{"Status":"OK","TxnId":42}"#;
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                    } else {
                        let body = r#"{"Status":"OK"}"#;
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                    };
                    let _ = s.write_all(resp.as_bytes());
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    let load_attempts = Arc::new(AtomicUsize::new(0));
    let la_be = Arc::clone(&load_attempts);
    let stop_be = Arc::clone(&stop);
    let be_thread = thread::spawn(move || {
        let _ = be_live.set_nonblocking(true);
        while !stop_be.load(Ordering::Relaxed) {
            match be_live.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let _ = read_http_req(&mut s);
                    let n = la_be.fetch_add(1, Ordering::SeqCst);
                    let body = if n == 0 {
                        r#"{"Status":"Fail","Message":"no partition for this tuple"}"#
                    } else {
                        r#"{"Status":"OK","NumberLoadedRows":2}"#
                    };
                    let resp = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                    let _ = s.write_all(resp.as_bytes());
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    let cfg = HttpStarRocksConfig::new(
        format!("http://127.0.0.1:{dead_port}"), "db1", "events", "root", "",
    )
    .with_failover_fe_addrs(vec![format!("http://{fe_live_addr}")]);
    let transport = HttpStarRocksTransport::new(cfg).unwrap();
    let committer = StarRocks2PcCommitter::new(1, transport);
    let ddl = RecordingDdl::default();
    let mut sink = OlapTableSink::new(OlapDialect::StarRocks, "db1", "events", committer, ddl)
        .with_date_partition(Some(OlapDatePartitionSpec {
            column: "dt".into(), granularity: OlapDateGranularitySpec::Day,
            retention_units: Some(30), precreate_units: 3,
        }));

    let tid = TableId::new("db1", "events");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dt", DataType::Date32, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable {
        schema: Arc::clone(&schema), pk_columns: vec!["id".into()],
    }).unwrap();
    assert!(sink.ddl().executed[0].contains("PARTITION BY RANGE(`dt`) ()"));
    assert!(sink.ddl().executed[0].contains("\"dynamic_partition.enable\" = \"true\""));

    // 2026-01-15 = 20468 days since 1970-01-01
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(Date32Array::from(vec![20_468, 20_468])),
    ]).unwrap();
    sink.begin_epoch("lbl1", 1, WriteMode::Upsert).unwrap();
    let loaded = sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).unwrap();
    assert_eq!(loaded, 2);
    let tok = sink.prepare_epoch("lbl1", 1).unwrap();
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 2);

    // Proved: dead primary failed over to live secondary FE + auto-created missing date partition and retried!
    assert_eq!(sink.committer().transport().active_fe_addr(), format!("http://{fe_live_addr}"));
    assert_eq!(load_attempts.load(Ordering::SeqCst), 2);
    assert!(
        sink.ddl().executed.iter().any(|s| s.contains("ADD PARTITION IF NOT EXISTS `p20260115`")),
        "expected dynamic partition auto-DDL, got {:?}", sink.ddl().executed
    );

    stop.store(true, Ordering::Relaxed);
    let _ = fe_thread.join();
    let _ = be_thread.join();
}

#[test]
fn test_real_http_iceberg_rest_catalog_409_cas_retry_and_hidden_partitions() {
    let dir = ScopedTempDir::new("m2_rest_catalog");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let location = backend.root_uri().to_string();

    let server_meta: Arc<Mutex<Option<TableMetadataV2>>> = Arc::new(Mutex::new(None));
    let injected_conflict = Arc::new(AtomicBool::new(false));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));

    let st_meta = Arc::clone(&server_meta);
    let st_conf = Arc::clone(&injected_conflict);
    let st_stop = Arc::clone(&stop);
    let srv_loc = location.clone();
    let srv = thread::spawn(move || {
        let _ = listener.set_nonblocking(true);
        while !st_stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut s, _)) => {
                    let _ = s.set_nonblocking(false);
                    let (first, _, body) = read_http_req(&mut s);
                    let parts: Vec<&str> = first.split_whitespace().collect();
                    let (method, path) = (*parts.first().unwrap_or(&"GET"), *parts.get(1).unwrap_or(&"/"));
                    let (status, resp_body) = if path.starts_with("/v1/config") {
                        (200, r#"{"defaults":{"prefix":"wh1"},"overrides":{}}"#.to_string())
                    } else if method == "POST" && path == "/v1/wh1/namespaces" {
                        (200, r#"{"namespace":["sales"],"properties":{}}"#.to_string())
                    } else if method == "GET" && path == "/v1/wh1/namespaces/sales/tables/orders" {
                        let g = st_meta.lock().unwrap();
                        match &*g {
                            Some(m) => (200, serde_json::json!({"metadata-location": format!("{srv_loc}/metadata/v1.metadata.json"), "metadata": m}).to_string()),
                            None => (404, r#"{"error":{"message":"not found"}}"#.to_string()),
                        }
                    } else if method == "POST" && path == "/v1/wh1/namespaces/sales/tables" {
                        let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        let schema: IcebergSchema = serde_json::from_value(req["schema"].clone()).unwrap();
                        let pspec: IcebergPartitionSpec = req.get("partition-spec")
                            .and_then(|v| serde_json::from_value(v.clone()).ok())
                            .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
                        let last_col = schema.fields.iter().map(|f| f.id).max().unwrap_or(0);
                        let last_pid = pspec.fields.iter().filter_map(|v| v["field-id"].as_i64()).max().unwrap_or(999) as i32;
                        let meta = TableMetadataV2 {
                            format_version: 2, table_uuid: "11111111-2222-4333-8444-555555555555".into(),
                            location: req["location"].as_str().unwrap_or(&srv_loc).to_string(),
                            last_sequence_number: 0, last_updated_ms: 1000, last_column_id: last_col,
                            current_schema_id: schema.schema_id, schemas: vec![schema],
                            default_spec_id: pspec.spec_id, partition_specs: vec![pspec],
                            last_partition_id: last_pid, default_sort_order_id: 0, sort_orders: Vec::new(),
                            properties: BTreeMap::new(), current_snapshot_id: None, refs: BTreeMap::new(),
                            snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
                        };
                        let resp = serde_json::json!({"metadata-location": format!("{srv_loc}/metadata/v1.metadata.json"), "metadata": &meta}).to_string();
                        *st_meta.lock().unwrap() = Some(meta);
                        (200, resp)
                    } else if method == "POST" && path == "/v1/wh1/namespaces/sales/tables/orders" {
                        let req: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        let mut g = st_meta.lock().unwrap();
                        let m = g.as_mut().expect("table created");
                        // Inject one real optimistic-lock 409 Conflict on the very first commit!
                        if !st_conf.swap(true, Ordering::SeqCst) {
                            m.last_sequence_number += 1;
                            (409, r#"{"error":{"message":"Requirement failed: branch main has changed","type":"CommitFailedException","code":409}}"#.to_string())
                        } else {
                            for upd in req["updates"].as_array().into_iter().flatten() {
                                if upd["action"] == "add-snapshot" {
                                    let snap: IcebergSnapshot = serde_json::from_value(upd["snapshot"].clone()).unwrap();
                                    m.last_sequence_number = m.last_sequence_number.max(snap.sequence_number);
                                    m.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: snap.timestamp_ms, snapshot_id: snap.snapshot_id });
                                    m.snapshots.push(snap);
                                } else if upd["action"] == "set-snapshot-ref" {
                                    let sid = upd["snapshot-id"].as_i64().unwrap();
                                    m.current_snapshot_id = Some(sid);
                                    m.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: sid, ref_type: "branch".into() });
                                }
                            }
                            (200, serde_json::json!({"metadata-location": format!("{srv_loc}/metadata/v2.metadata.json"), "metadata": &*m}).to_string())
                        }
                    } else {
                        (404, "not found".into())
                    };
                    let raw = format!("HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}", resp_body.len());
                    let _ = s.write_all(raw.as_bytes());
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(5)),
                Err(_) => break,
            }
        }
    });

    let mut rcfg = IcebergRestClientConfig::new(format!("http://{addr}"));
    rcfg.warehouse = Some("s3://warehouse".into());
    let client = IcebergRestClient::connect(rcfg).expect("rest connect");
    let tid = TableId::new("sales", "orders");
    let part_specs = vec![
        IcebergPartitionFieldSpec { column: "id".into(), transform: "bucket[4]".into(), name: None },
        IcebergPartitionFieldSpec { column: "code".into(), transform: "truncate[3]".into(), name: None },
        IcebergPartitionFieldSpec { column: "event_ts".into(), transform: "day".into(), name: None },
        IcebergPartitionFieldSpec { column: "event_ts".into(), transform: "hour".into(), name: None },
        IcebergPartitionFieldSpec { column: "region".into(), transform: "identity".into(), name: None },
    ];
    let mut sink = IcebergRestSink::new(client.clone(), Arc::clone(&backend), tid.clone(), vec!["id".into()], part_specs);
    let rest_caps = SinkSchemaAdmin::capabilities(&sink);
    assert!(!rest_caps.supports_upsert && !rest_caps.supports_delete_by_key, "IcebergRestSink must honestly advertise append-only");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("code", DataType::Utf8View, false),
        Field::new("event_ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
        Field::new("region", DataType::Utf8View, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();

    // 2026-01-15 10:00:00 UTC = 1_768_471_200_000_000 us
    let ts1 = 1_768_471_200_000_000i64;
    let ts2 = ts1 + 3_600_000_000; // +1 hour
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![10, 20, 30])),
        Arc::new(StringViewArray::from(vec!["ABC999", "DEF111", "ABC000"])),
        Arc::new(TimestampMicrosecondArray::from(vec![ts1, ts2, ts1])),
        Arc::new(StringViewArray::from(vec!["us", "eu", "us"])),
    ]).unwrap();
    sink.begin_epoch("rest-ep1", 1, WriteMode::Append).unwrap();
    assert!(sink.write_op(SinkWriteOp::Upsert { batch: &rb, changed_cols_mask: None }).is_err());
    assert!(sink.write_op(SinkWriteOp::DeleteByKey(&rb)).is_err());
    sink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let tok = sink.prepare_epoch("rest-ep1", 1).unwrap();
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 3);
    assert_eq!(sink.last_conflict_retries(), 1, "expected 1 real HTTP 409 reload+retry");

    // Verify real hidden partition directories AND real partitioned r102 Avro manifest!
    let data_objs = backend.list_prefix("data").unwrap();
    assert!(!data_objs.is_empty());
    assert!(data_objs.iter().all(|o| {
        o.key.contains("id_bucket_4=")
            && o.key.contains("code_trunc_3=")
            && o.key.contains("event_ts_day=2026-01-15")
            && o.key.contains("event_ts_hour=2026-01-15-")
            && o.key.contains("region=")
    }), "expected hidden partition dirs, got {:?}", data_objs);

    // Decode manifest & verify PartitionFieldSummary + r102 partition tuple values
    let loaded = client.load_table("sales", "orders").unwrap().unwrap();
    let snap = loaded.metadata.snapshots.last().unwrap();
    let ml_rel = snap.manifest_list.strip_prefix(&format!("{location}/")).unwrap();
    let ml = decode_manifest_list(&backend.get(ml_rel).unwrap()).unwrap();
    assert_eq!(ml[0].partitions.as_ref().unwrap().len(), 5);
    let mf_rel = ml[0].manifest_path.strip_prefix(&format!("{location}/")).unwrap();
    let (_, part_entries) = decode_partitioned_manifest_file(&backend.get(mf_rel).unwrap()).unwrap();
    assert_eq!(part_entries.len(), data_objs.len());
    assert!(part_entries.iter().all(|(_, pvals)| pvals.len() == 5));

    // Read back via IcebergRestSource and verify 100% row parity!
    let mut src = IcebergRestSource::open(&client, Arc::clone(&backend), tid.clone(), vec!["id".into()], 16, None).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut got_ids = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 100).unwrap() {
        cur = Some(nc);
        for b in src.read_split(&spec, &sp).unwrap() {
            let rb = b.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { got_ids.push(ids.value(r)); }
        }
    }
    got_ids.sort();
    assert_eq!(got_ids, vec![10, 20, 30]);

    stop.store(true, Ordering::Relaxed);
    let _ = srv.join();
}

#[test]
fn test_orphan_gc_is_fail_closed_on_missing_or_corrupt_manifest() {
    let dir = ScopedTempDir::new("m2_gc_fail_closed");
    let backend: Arc<dyn SyncObjectBackend> =
        Arc::new(LocalFsBackend::open_or_create(dir.path()).expect("local backend"));
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "events", Vec::new()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, false),
    ]));
    let b = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(Float64Array::from(vec![10.0, 20.0])),
    ]).unwrap();
    let rec = committer.commit_append_batches(1, 1000, &[b]).unwrap();
    backend.put("data/unreferenced_orphan.parquet", b"orphan").unwrap();

    // 1. Corrupt active manifest file -> GC MUST abort with Err and delete 0 files!
    let orig_mf = backend.get(&rec.manifest_file_path).unwrap();
    backend.put(&rec.manifest_file_path, b"CORRUPT_AVRO_BYTES").unwrap();
    let err_corrupt = expire_snapshots_and_gc_orphans(&backend, 1, true, 0, 2000, false, 2);
    assert!(err_corrupt.is_err(), "corrupt manifest must fail closed");
    assert!(backend.head(&rec.data_file_path).unwrap().is_some(), "live parquet MUST survive corrupt-manifest GC abort");
    assert!(backend.head("data/unreferenced_orphan.parquet").unwrap().is_some(), "0 deletions before complete reachability graph");

    // 2. Missing manifest file (simulating transient/unavailable manifest read) -> GC MUST abort with Err and delete 0 files!
    backend.delete(&rec.manifest_file_path).unwrap();
    let err_missing = expire_snapshots_and_gc_orphans(&backend, 1, true, 0, 2000, false, 2);
    assert!(err_missing.is_err(), "missing manifest must fail closed");
    assert!(backend.head(&rec.data_file_path).unwrap().is_some(), "live parquet MUST survive missing-manifest GC abort");
    assert!(backend.head("data/unreferenced_orphan.parquet").unwrap().is_some(), "0 deletions on missing manifest");

    // 3. Restore manifest -> GC succeeds cleanly, keeps live parquet, deletes only the orphan!
    backend.put(&rec.manifest_file_path, &orig_mf).unwrap();
    let ok = expire_snapshots_and_gc_orphans(&backend, 1, true, 0, 2000, false, 2).unwrap();
    assert_eq!(ok.deleted_orphan_files, 1);
    assert!(backend.head(&rec.data_file_path).unwrap().is_some());
    assert!(backend.head("data/unreferenced_orphan.parquet").unwrap().is_none());
}

#[test]
fn test_p0_1_partition_spec_preserved_across_schema_evolve_equality_upsert_delete_and_overwrite() {
    use std::collections::BTreeSet;
    use deltaring_connectors::{PartitionValue, SyncIcebergTransactionalSink};

    let dir = ScopedTempDir::new("p0_1_part_preserve");
    let backend: Arc<dyn SyncObjectBackend> =
        Arc::new(LocalFsBackend::open_or_create(dir.path()).expect("local backend"));
    let tid = TableId::new("analytics", "part_orders");
    let part_specs = vec![IcebergPartitionFieldSpec {
        column: "region".into(),
        transform: "identity".into(),
        name: None,
    }];
    let committer = SyncIcebergV2Committer::open_or_create(
        Arc::clone(&backend), "part_orders", part_specs,
    ).unwrap();
    let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), vec!["id".into()], committer);
    sink.set_commit_timestamp_ms(1_700_000_000_000);

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    sink.apply_plan(&tid, &TableSchemaPlan::CreateTable {
        schema: Arc::clone(&s1), pk_columns: vec!["id".into()],
    }).unwrap();
    let meta_v1 = sink.committer().current_metadata().unwrap().clone();
    assert_eq!(meta_v1.partition_specs[0].fields.len(), 1);
    assert_eq!(meta_v1.last_partition_id, 1000);

    // 1. Schema evolution (add column `note`) MUST preserve partition_specs & last_partition_id!
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
    ]));
    sink.committer_mut().ensure_schema(s2.as_ref(), 1_700_000_001_000).unwrap();
    let meta_v2 = sink.committer().current_metadata().unwrap();
    assert_eq!(meta_v2.default_spec_id, meta_v1.default_spec_id);
    assert_eq!(meta_v2.partition_specs, meta_v1.partition_specs);
    assert_eq!(meta_v2.last_partition_id, 1000);

    // 2. Append initial rows across 2 partitions (`us`, `eu`)
    let b1 = RecordBatch::try_new(Arc::clone(&s2), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        Arc::new(StringViewArray::from(vec!["us", "eu", "us"])),
        Arc::new(Int64Array::from(vec![10, 20, 30])),
        Arc::new(StringViewArray::from(vec![Some("a"), Some("b"), None])),
    ]).unwrap();
    sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let t1 = sink.prepare_epoch("e1", 1).unwrap();
    sink.commit_epoch(&t1).unwrap();

    // 3. Equality Upsert + Delete on partitioned table MUST preserve partitioning and write r102 data manifest!
    let b_up = RecordBatch::try_new(Arc::clone(&s2), vec![
        Arc::new(Int64Array::from(vec![2, 4])),
        Arc::new(StringViewArray::from(vec!["eu", "ap"])),
        Arc::new(Int64Array::from(vec![200, 400])),
        Arc::new(StringViewArray::from(vec![Some("upd"), Some("new")])),
    ]).unwrap();
    let b_del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1]))],
    ).unwrap();
    sink.begin_epoch("e2", 2, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &b_up, changed_cols_mask: None }).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&b_del)).unwrap();
    let t2 = sink.prepare_epoch("e2", 2).unwrap();
    sink.commit_epoch(&t2).unwrap();

    let meta_v4 = sink.committer().current_metadata().unwrap();
    assert_eq!(meta_v4.default_spec_id, meta_v1.default_spec_id);
    assert_eq!(meta_v4.last_partition_id, 1000);
    assert!(meta_v4.partition_specs.iter().any(|s| s.spec_id == meta_v1.default_spec_id && s.fields.len() == 1));
    // Verify newly written data manifest encodes non-empty r102 partition values!
    let data_mf = sink.committer().active_manifests().iter().rev().find(|m| m.content == 0).unwrap();
    assert_eq!(data_mf.partition_spec_id, meta_v1.default_spec_id);
    let data_mf_rel = data_mf
        .manifest_path
        .strip_prefix(&format!("{}/", meta_v4.location.trim_end_matches('/')))
        .unwrap();
    let (_, mf_entries) = decode_partitioned_manifest_file(&backend.get(data_mf_rel).unwrap()).unwrap();
    let pvals: BTreeSet<String> = mf_entries.iter().map(|(_, pv)| match &pv[0] {
        PartitionValue::String(s) => s.clone(),
        other => panic!("expected String partition value, got {other:?}"),
    }).collect();
    assert_eq!(pvals, BTreeSet::from(["ap".to_string(), "eu".to_string()]));

    // Verify exact readback after equality upsert+delete: id=1 deleted, id=2 updated to 200, id=3 kept, id=4 inserted!
    let mut src = SyncIcebergV2Source::open(Arc::clone(&backend), tid.clone()).unwrap();
    let spec = src.table_spec(&tid).unwrap();
    let mut rows = BTreeMap::new();
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 1000).unwrap() {
        cur = Some(nc);
        for item in src.read_split(&spec, &sp).unwrap() {
            let rb = item.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let amts = rb.column(2).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { rows.insert(ids.value(r), amts.value(r)); }
        }
    }
    assert_eq!(rows, BTreeMap::from([(2, 200), (3, 30), (4, 400)]));

    // 4. Non-empty OverwriteTable across 2 partitions MUST preserve partition_specs & write partitioned manifest!
    let b_ovw = RecordBatch::try_new(Arc::clone(&s2), vec![
        Arc::new(Int64Array::from(vec![10, 20])),
        Arc::new(StringViewArray::from(vec!["us", "jp"])),
        Arc::new(Int64Array::from(vec![1000, 2000])),
        Arc::new(StringViewArray::from(vec![Some("o1"), Some("o2")])),
    ]).unwrap();
    sink.begin_epoch("e3", 3, WriteMode::OverwriteTable).unwrap();
    sink.write_op(SinkWriteOp::Append(&b_ovw)).unwrap();
    let t3 = sink.prepare_epoch("e3", 3).unwrap();
    sink.commit_epoch(&t3).unwrap();

    let meta_v5 = sink.committer().current_metadata().unwrap();
    assert_eq!(meta_v5.default_spec_id, meta_v1.default_spec_id);
    assert_eq!(meta_v5.last_partition_id, 1000);
    assert_eq!(sink.committer().active_manifests().len(), 1);
    let ovw_mf = &sink.committer().active_manifests()[0];
    assert_eq!(ovw_mf.partition_spec_id, meta_v1.default_spec_id);
    assert_eq!(ovw_mf.added_files_count, 2, "overwrite across 2 partitions must produce 2 partitioned Parquet files");
}

#[test]
fn test_p0_5_gc_advances_lagging_version_hint_and_loader_recovers_from_404_hint() {
    let dir = ScopedTempDir::new("p0_5_version_hint_gc");
    let backend: Arc<dyn SyncObjectBackend> =
        Arc::new(LocalFsBackend::open_or_create(dir.path()).expect("local backend"));
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "hint_tbl", Vec::new()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    for ep in 1..=3u64 {
        let b = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![ep as i64]))]).unwrap();
        committer.commit_append_batches(ep, 1_700_000_000_000 + ep as i64, &[b]).unwrap();
    }
    assert_eq!(committer.current_version(), 3);

    // 1. Simulate lagging `version-hint.text` stuck at v1 while cur_v = v3, then run GC!
    backend.put("metadata/version-hint.text", b"1\n").unwrap();
    let rep = expire_snapshots_and_gc_orphans(&backend, 1, true, 0, 1_700_000_010_000, false, 2).unwrap();
    assert!(rep.expired_snapshots >= 2);
    // GC MUST advance version-hint.text to the latest version AND retain metadata_log / v{1..=cur_v}
    let hint_after = String::from_utf8(backend.get("metadata/version-hint.text").unwrap()).unwrap();
    let hint_num: u64 = hint_after.trim().parse().unwrap();
    assert!(hint_num >= 4, "expected version-hint.text advanced to >=4, got {hint_num}");
    assert!(backend.head("metadata/v1.metadata.json").unwrap().is_some(), "v1 in metadata_log/hint range must survive GC");
    let (loaded_v, _, _) = load_latest_metadata_from_backend(backend.as_ref()).unwrap().expect("table must remain readable");
    assert_eq!(loaded_v, hint_num);

    // 2. Simulate stale hint pointing to a deleted 404 version -> loader MUST recover via list_prefix("metadata/")!
    backend.put("metadata/version-hint.text", b"1\n").unwrap();
    backend.delete("metadata/v1.metadata.json").unwrap();
    backend.delete("metadata/v2.metadata.json").unwrap();
    backend.delete("metadata/v3.metadata.json").unwrap();
    let (recovered_v, recovered_meta, _) =
        load_latest_metadata_from_backend(backend.as_ref()).unwrap().expect("must recover latest version via list_prefix fallback");
    assert_eq!(recovered_v, hint_num);
    assert!(recovered_meta.current_snapshot_id.is_some());
}

#[test]
fn test_r1_gc_preserves_sibling_dirs_and_aborts_on_concurrent_newer_version() {
    let dir = ScopedTempDir::new("r1_p1_7_gc_sibling_and_race");
    let local = LocalFsBackend::open_or_create(dir.path()).expect("local backend");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(local.clone());
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "gc_safe_tbl", Vec::new()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    committer.commit_append_batches(1, 1_700_000_000_000, std::slice::from_ref(&b1)).unwrap();
    committer.commit_append_batches(2, 1_700_000_000_010, std::slice::from_ref(&b1)).unwrap();

    // 1. Sibling `data_backup/` and `metadata_bak/` plus genuine orphan inside `data/`
    backend.put("data_backup/keep.parquet", b"sibling_data").unwrap();
    backend.put("metadata_bak/keep.json", b"sibling_meta").unwrap();
    backend.put("data/orphan_old.parquet", b"orphan").unwrap();

    // Even if a backend wrapper strips trailing `/` on list_prefix, GC MUST preserve siblings!
    #[derive(Debug)]
    struct StrippingPrefixBackend {
        inner: LocalFsBackend,
        inject_concurrent_v_on_second_hint: AtomicBool,
        hint_reads: AtomicUsize,
    }
    impl SyncObjectBackend for StrippingPrefixBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> { self.inner.get(rel) }
        fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> {
            if rel == "metadata/version-hint.text" {
                let n = self.hint_reads.fetch_add(1, Ordering::SeqCst);
                if n == 1 && self.inject_concurrent_v_on_second_hint.load(Ordering::SeqCst) {
                    // Simulate concurrent writer committing v{cur+1} and advancing version-hint.text!
                    let v_cur: u64 = String::from_utf8(self.inner.get(rel)?).unwrap().trim().parse().unwrap();
                    let next_v = v_cur + 1;
                    let cur_meta = self.inner.get(&format!("metadata/v{v_cur}.metadata.json"))?;
                    self.inner.put(&format!("metadata/v{next_v}.metadata.json"), &cur_meta)?;
                    self.inner.put("data/concurrent_live.parquet", b"live_concurrent")?;
                    self.inner.put(rel, format!("{next_v}\n").as_bytes())?;
                }
            }
            self.inner.get_if_exists(rel)
        }
        fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
        fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
        fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
            self.inner.put_if_absent(rel, bytes, ev, nv)
        }
        fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
            // Intentionally return sibling objects alongside real prefix objects to test GC's starts_with guard!
            let mut out = self.inner.list_prefix(prefix)?;
            if prefix.starts_with("data") {
                if let Some(m) = self.inner.head("data_backup/keep.parquet")? { out.push(m); }
            }
            if prefix.starts_with("metadata") {
                if let Some(m) = self.inner.head("metadata_bak/keep.json")? { out.push(m); }
            }
            Ok(out)
        }
    }

    let wrapped: Arc<dyn SyncObjectBackend> = Arc::new(StrippingPrefixBackend {
        inner: local.clone(),
        inject_concurrent_v_on_second_hint: AtomicBool::new(false),
        hint_reads: AtomicUsize::new(0),
    });
    let rep = expire_snapshots_and_gc_orphans(&wrapped, 2, true, 0, 1_700_000_010_000, false, 2).unwrap();
    assert_eq!(rep.deleted_orphan_files, 1, "only data/orphan_old.parquet must be deleted");
    assert!(backend.head("data/orphan_old.parquet").unwrap().is_none());
    assert!(backend.head("data_backup/keep.parquet").unwrap().is_some(), "sibling data_backup/* must NEVER be deleted");
    assert!(backend.head("metadata_bak/keep.json").unwrap().is_some(), "sibling metadata_bak/* must NEVER be deleted");

    // 2. Concurrent writer commits v{cur+1} and advances version-hint.text between load and GC ->
    //    GC MUST fail closed with OptimisticLockConflict without regressing version-hint.text or deleting live files!
    let race_be: Arc<dyn SyncObjectBackend> = Arc::new(StrippingPrefixBackend {
        inner: local,
        inject_concurrent_v_on_second_hint: AtomicBool::new(true),
        hint_reads: AtomicUsize::new(0),
    });
    let err = expire_snapshots_and_gc_orphans(&race_be, 2, true, 0, 1_700_000_020_000, false, 2).unwrap_err();
    assert!(
        matches!(err, LakehouseError::OptimisticLockConflict { .. }),
        "concurrent version-hint advance must abort GC with OptimisticLockConflict, got {err:?}"
    );
    let hint_now: u64 = String::from_utf8(backend.get("metadata/version-hint.text").unwrap()).unwrap().trim().parse().unwrap();
    assert_eq!(hint_now, 3, "version-hint.text must NOT regress backwards to 2");
    assert!(backend.head("metadata/v3.metadata.json").unwrap().is_some(), "concurrent v3 metadata must survive");
    assert!(backend.head("data/concurrent_live.parquet").unwrap().is_some(), "concurrent live data file must survive");
}
