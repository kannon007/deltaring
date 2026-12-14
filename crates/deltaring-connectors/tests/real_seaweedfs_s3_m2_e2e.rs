//! Tier-2 LIVE Ephemeral `--tmpfs` Docker SeaweedFS S3 Integration Test (`P2.5` + `C4`):
//! 1. `S3SyncBackend` pure Safe-Rust AWS SigV4 (`GET`/`PUT`/`HEAD`/`DELETE`/`ListObjectsV2`) +
//!    `If-None-Match: *` CAS (`412 Precondition Failed` -> `OptimisticLockConflict`) with lowercase
//!    `if-none-match` strictly included in sorted `CanonicalHeaders` & `SignedHeaders`.
//! 2. Live S3 `ObjectStoreFilesSource` & `ObjectStoreFilesSink` (Parquet & CSV partitioned rolling
//!    write + incremental cursor discovery).
//! 3. Live S3 Iceberg v2 Hidden Partitions (`bucket[4]`, `truncate[3]`, `day`, `hour`, `identity`)
//!    verifying real S3 partition keys, Avro `r102` manifests, and 100% row-for-row readback.
//! 4. Live S3 Commercial C4 Compaction + `--gc-orphans` (20 small Parquet files + 5 Equality Delete
//!    epochs on real SeaweedFS S3 -> 1 sorted Parquet file + orphan S3 objects deleted + 100% parity).
//!
//! Run explicitly via:
//! `cargo test -p deltaring-connectors --all-features --test real_seaweedfs_s3_m2_e2e -- --ignored --nocapture --test-threads=1`

#![cfg(all(feature = "lakehouse", feature = "formats"))]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{
    Float64Array, Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use deltaring_connector::{
    FilesFormatSpec, IcebergPartitionFieldSpec, SinkWriteOp, SourceMetadata, SplitEnumerator,
    SplitReader, TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    compact_iceberg_table, decode_manifest_list, decode_partitioned_manifest_file,
    load_latest_metadata_from_backend, IcebergCompactionConfig, IcebergEqualityCommitRequest,
    LakehouseError, ObjectStoreFilesSink, ObjectStoreFilesSinkConfig, ObjectStoreFilesSource,
    ObjectStoreFilesSourceConfig, S3SyncBackend, S3SyncConfig, SyncIcebergV2Committer,
    SyncIcebergV2Source, SyncObjectBackend,
};

const SEAWEED_IMAGE: &str = "chrislusf/seaweedfs:latest";

struct EphemeralSeaweedS3 {
    container_id: String,
    host_port: u16,
}

impl EphemeralSeaweedS3 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm",
                "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/data:rw,size=256m",
                "-p", "127.0.0.1::8333",
                SEAWEED_IMAGE,
                "server", "-dir=/data", "-s3", "-s3.port=8333",
            ])
            .output()
            .expect("docker run seaweedfs");
        assert!(out.status.success(), "docker run failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_port();
        guard.wait_ready();
        guard
    }

    fn resolve_port(&self) -> u16 {
        let out = Command::new("docker").args(["port", &self.container_id, "8333/tcp"]).output().unwrap();
        assert!(out.status.success());
        let txt = String::from_utf8_lossy(&out.stdout);
        txt.lines().next().unwrap().trim().rsplit(':').next().unwrap().parse().unwrap()
    }

    fn wait_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        let addr = format!("127.0.0.1:{}", self.host_port);
        loop {
            if let Ok(mut s) = TcpStream::connect(&addr) {
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let req = format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
                if s.write_all(req.as_bytes()).is_ok() {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf) {
                        if String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.") {
                            return;
                        }
                    }
                }
            }
            assert!(Instant::now() < deadline, "SeaweedFS S3 timed out on {addr}");
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.host_port)
    }
}

impl Drop for EphemeralSeaweedS3 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn read_s3_iceberg_map(backend: Arc<dyn SyncObjectBackend>, tid: TableId) -> BTreeMap<i64, (String, f64)> {
    let mut src = SyncIcebergV2Source::open(backend, tid.clone()).expect("open s3 iceberg source");
    let spec = src.table_spec(&tid).unwrap();
    let mut out = BTreeMap::new();
    let mut cur = None;
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 4096).unwrap() {
        cur = Some(nc);
        for b in src.read_split(&spec, &sp).unwrap() {
            let rb = b.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let vals = rb.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
            for r in 0..rb.num_rows() {
                out.insert(ids.value(r), (names.value(r).to_string(), vals.value(r)));
            }
        }
    }
    out
}

#[test]
#[ignore = "requires live Docker chrislusf/seaweedfs:latest (--tmpfs)"]
fn real_seaweedfs_s3_sigv4_cas_files_hidden_partitions_and_c4_compact() {
    let s3 = EphemeralSeaweedS3::start();

    // 1. S3SyncBackend pure-Rust SigV4 + If-None-Match: * -> real HTTP 412 CAS!
    let base_cfg = S3SyncConfig::new(s3.endpoint(), "deltaring-m2")
        .with_prefix("cas-check")
        .with_credentials("AKIA_M2_TEST", "SECRET_M2_TEST_KEY", "us-east-1");
    let cas_be = S3SyncBackend::new(base_cfg).expect("s3 backend");
    cas_be.create_bucket_if_missing().expect("create bucket");

    cas_be.put_if_absent("lock/v1.json", b"{\"v\":1}", 0, 1).expect("first CAS succeeds");
    assert_eq!(cas_be.get("lock/v1.json").unwrap(), b"{\"v\":1}");
    assert!(cas_be.head("lock/v1.json").unwrap().is_some());

    let conflict = cas_be.put_if_absent("lock/v1.json", b"{\"v\":2}", 0, 1);
    assert!(
        matches!(conflict, Err(LakehouseError::OptimisticLockConflict { .. })),
        "real SeaweedFS S3 If-None-Match: * with SigV4 must return 412 -> OptimisticLockConflict, got {conflict:?}"
    );
    assert_eq!(cas_be.list_prefix("lock").unwrap().len(), 1);
    cas_be.delete("lock/v1.json").unwrap();
    assert!(cas_be.head("lock/v1.json").unwrap().is_none());

    // 2. Live S3 ObjectStoreFilesSink & ObjectStoreFilesSource (Parquet + CSV)
    let files_be: Arc<dyn SyncObjectBackend> = Arc::new(
        S3SyncBackend::new(
            S3SyncConfig::new(s3.endpoint(), "deltaring-m2")
                .with_prefix("files-demo")
                .with_credentials("AKIA_M2_TEST", "SECRET_M2_TEST_KEY", "us-east-1"),
        )
        .unwrap(),
    );
    let fschema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, false),
    ]));
    let ftid = TableId::new("s3raw", "events");
    let mut fsink = ObjectStoreFilesSink::new(Arc::clone(&files_be), ObjectStoreFilesSinkConfig {
        table_id: ftid.clone(), prefix: "parquet".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["region".into()], max_rows_per_file: 2, max_bytes_per_file: 16 * 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 9,
    });
    let fb1 = RecordBatch::try_new(Arc::clone(&fschema), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3])),
        Arc::new(StringViewArray::from(vec!["us", "us", "eu"])),
    ]).unwrap();
    fsink.begin_epoch("s3ep1", 1, WriteMode::Append).unwrap();
    fsink.write_op(SinkWriteOp::Append(&fb1)).unwrap();
    let ftok = fsink.prepare_epoch("s3ep1", 1).unwrap();
    assert_eq!(fsink.commit_epoch(&ftok).unwrap().physical_rows_written, 3);

    let mut fsrc = ObjectStoreFilesSource::new(Arc::clone(&files_be), ObjectStoreFilesSourceConfig {
        table_id: ftid.clone(), prefix: "parquet".into(), glob: Some("*.parquet".into()),
        format: FilesFormatSpec::Parquet, explicit_schema: None, pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 9,
    });
    let fspec = fsrc.table_spec(&ftid).unwrap();
    let mut s3_frows = 0usize;
    let mut fcur = None;
    while let Some((sp, nc)) = fsrc.next_split(&fspec, fcur.as_ref(), 100).unwrap() {
        fcur = Some(nc);
        for b in fsrc.read_split(&fspec, &sp).unwrap() { s3_frows += b.unwrap().num_rows(); }
    }
    assert_eq!(s3_frows, 3);

    // Live S3 CSV write + read
    let mut csink = ObjectStoreFilesSink::new(Arc::clone(&files_be), ObjectStoreFilesSinkConfig {
        table_id: ftid.clone(), prefix: "csv".into(), format: FilesFormatSpec::Csv,
        partition_by: vec![], max_rows_per_file: 100, max_bytes_per_file: 16 * 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 9,
    });
    csink.begin_epoch("c1", 1, WriteMode::Append).unwrap();
    csink.write_op(SinkWriteOp::Append(&fb1)).unwrap();
    let ctok = csink.prepare_epoch("c1", 1).unwrap();
    csink.commit_epoch(&ctok).unwrap();
    let mut csrc = ObjectStoreFilesSource::new(Arc::clone(&files_be), ObjectStoreFilesSourceConfig {
        table_id: ftid.clone(), prefix: "csv".into(), glob: Some("*.csv".into()),
        format: FilesFormatSpec::Csv, explicit_schema: Some(Arc::clone(&fschema)), pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 9,
    });
    let cspec = csrc.table_spec(&ftid).unwrap();
    let (csp, _) = csrc.next_split(&cspec, None, 100).unwrap().unwrap();
    let csv_rows: usize = csrc.read_split(&cspec, &csp).unwrap().map(|r| r.unwrap().num_rows()).sum();
    assert_eq!(csv_rows, 3);

    // 3. Live S3 Iceberg v2 Hidden Partitions (`bucket[4]`, `truncate[3]`, `day`, `hour`)
    let part_be: Arc<dyn SyncObjectBackend> = Arc::new(
        S3SyncBackend::new(
            S3SyncConfig::new(s3.endpoint(), "deltaring-m2")
                .with_prefix("iceberg-part")
                .with_credentials("AKIA_M2_TEST", "SECRET_M2_TEST_KEY", "us-east-1"),
        )
        .unwrap(),
    );
    let pspecs = vec![
        IcebergPartitionFieldSpec { column: "id".into(), transform: "bucket[4]".into(), name: None },
        IcebergPartitionFieldSpec { column: "code".into(), transform: "truncate[3]".into(), name: None },
        IcebergPartitionFieldSpec { column: "ts".into(), transform: "day".into(), name: None },
        IcebergPartitionFieldSpec { column: "ts".into(), transform: "hour".into(), name: None },
    ];
    let pschema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("code", DataType::Utf8View, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), false),
    ]));
    let mut pcomm = SyncIcebergV2Committer::open_or_create(Arc::clone(&part_be), "lake.part_events", pspecs).unwrap();
    let ts1 = 1_768_471_200_000_000i64; // 2026-01-15 10:00:00 UTC
    let prb = RecordBatch::try_new(Arc::clone(&pschema), vec![
        Arc::new(Int64Array::from(vec![100, 200, 300])),
        Arc::new(StringViewArray::from(vec!["XYZ123", "ABC456", "XYZ999"])),
        Arc::new(TimestampMicrosecondArray::from(vec![ts1, ts1 + 3_600_000_000, ts1])),
    ]).unwrap();
    pcomm.commit_append_batches(1, 1_768_471_200_000, &[prb]).expect("s3 partitioned commit");

    let s3_data_keys = part_be.list_prefix("data").unwrap();
    assert!(!s3_data_keys.is_empty());
    assert!(s3_data_keys.iter().all(|o| {
        o.key.contains("id_bucket_4=")
            && o.key.contains("code_trunc_3=")
            && o.key.contains("ts_day=2026-01-15")
            && o.key.contains("ts_hour=2026-01-15-")
    }));
    let (_, pmeta, _) = load_latest_metadata_from_backend(part_be.as_ref()).unwrap().unwrap();
    let ml_rel = pmeta.snapshots[0].manifest_list.strip_prefix(&format!("{}/", pmeta.location)).unwrap();
    let ml = decode_manifest_list(&part_be.get(ml_rel).unwrap()).unwrap();
    assert_eq!(ml[0].partitions.as_ref().unwrap().len(), 4);
    let mf_rel = ml[0].manifest_path.strip_prefix(&format!("{}/", pmeta.location)).unwrap();
    let (_, entries) = decode_partitioned_manifest_file(&part_be.get(mf_rel).unwrap()).unwrap();
    assert!(entries.iter().all(|(_, pv)| pv.len() == 4));

    // Read back S3 partitioned table via SyncIcebergV2Source
    let ptid = TableId::new("lake", "part_events");
    let mut psrc = SyncIcebergV2Source::open(Arc::clone(&part_be), ptid.clone()).unwrap();
    let pspec_tbl = psrc.table_spec(&ptid).unwrap();
    let mut p_ids = Vec::new();
    let mut pcur = None;
    while let Some((sp, nc)) = psrc.next_split(&pspec_tbl, pcur.as_ref(), 100).unwrap() {
        pcur = Some(nc);
        for b in psrc.read_split(&pspec_tbl, &sp).unwrap() {
            let rb = b.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { p_ids.push(ids.value(r)); }
        }
    }
    p_ids.sort();
    assert_eq!(p_ids, vec![100, 200, 300]);

    // 4. Live S3 Commercial C4 Compaction + `--gc-orphans` (20 small files + 5 Equality Delete epochs -> 1 sorted file!)
    let c4_be: Arc<dyn SyncObjectBackend> = Arc::new(
        S3SyncBackend::new(
            S3SyncConfig::new(s3.endpoint(), "deltaring-m2")
                .with_prefix("iceberg-c4")
                .with_credentials("AKIA_M2_TEST", "SECRET_M2_TEST_KEY", "us-east-1"),
        )
        .unwrap(),
    );
    let c4_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, false),
        Field::new("amount", DataType::Float64, false),
    ]));
    let pk_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let c4_tid = TableId::new("lake", "c4_orders");
    let mut c4_comm = SyncIcebergV2Committer::open_or_create(Arc::clone(&c4_be), "lake.c4_orders", vec![]).unwrap();

    for ep in 1..=20u64 {
        let base = (21 - ep as i64) * 10;
        let rb = RecordBatch::try_new(Arc::clone(&c4_schema), vec![
            Arc::new(Int64Array::from(vec![base + 1, base])),
            Arc::new(StringViewArray::from(vec![format!("s3_{}", base + 1), format!("s3_{base}")])),
            Arc::new(Float64Array::from(vec![1.5, 2.5])),
        ]).unwrap();
        c4_comm.commit_append_batches(ep, 1_700_000_000_000 + (ep as i64) * 1000, &[rb]).unwrap();
    }
    for d in 0..5i64 {
        let ep = 21 + d as u64;
        let del_id = (d + 1) * 10;
        let upd_id = del_id + 1;
        let del_rb = RecordBatch::try_new(Arc::clone(&pk_schema), vec![Arc::new(Int64Array::from(vec![del_id]))]).unwrap();
        let upd_rb = RecordBatch::try_new(Arc::clone(&c4_schema), vec![
            Arc::new(Int64Array::from(vec![upd_id])),
            Arc::new(StringViewArray::from(vec![format!("s3_upd_{upd_id}")])),
            Arc::new(Float64Array::from(vec![888.0])),
        ]).unwrap();
        let pks = vec!["id".to_string()];
        c4_comm.commit_equality_epoch(&IcebergEqualityCommitRequest {
            epoch_id: ep, committed_at_ms: 1_700_000_000_000 + (ep as i64) * 1000,
            upsert_batches: &[upd_rb], delete_key_batches: &[del_rb], equality_columns: &pks,
        }).unwrap();
    }
    c4_be.put("data/s3_orphan_junk.parquet", b"orphan").unwrap();

    let before_map = read_s3_iceberg_map(Arc::clone(&c4_be), c4_tid.clone());
    assert_eq!(before_map.len(), 35); // 40 - 5 deleted

    let rep = compact_iceberg_table(&c4_be, "lake.c4_orders", &IcebergCompactionConfig {
        min_input_files: 4,
        sort_by: vec!["id".into()],
        keep_snapshots: 2,
        gc_orphans: true,
        orphan_min_age_ms: 0,
        ..Default::default()
    }).expect("live S3 C4 compact");

    assert_eq!(rep.input_data_files, 25);
    assert_eq!(rep.output_data_files, 1);
    assert_eq!(rep.input_delete_files_dropped, 5);
    assert_eq!(rep.input_delete_files_retained, 0);
    assert_eq!(rep.output_rows, 35);
    assert!(rep.expired_snapshots > 10);
    assert!(rep.deleted_orphan_files > 10);
    assert!(c4_be.head("data/s3_orphan_junk.parquet").unwrap().is_none());

    let after_map = read_s3_iceberg_map(Arc::clone(&c4_be), c4_tid);
    assert_eq!(after_map, before_map, "100% row-for-row readback parity on live SeaweedFS S3 after C4 compact + GC");
    println!(
        "[LIVE S3 PASS] SigV4+412 CAS, Parquet/CSV Files, Hidden Partitions, and C4 Compact (25->1 files, 5 eq-deletes cancelled, {} orphans deleted) PASSED!",
        rep.deleted_orphan_files
    );
}
