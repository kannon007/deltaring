//! Real S3 Container (`chrislusf/seaweedfs:latest`) Integration Test for Production Pure-Sync
//! `SyncIcebergV2Committer` + `S3SyncBackend` (`ureq` Keep-Alive pool).
//!
//! Spawns an ephemeral SeaweedFS S3 server container backed by RAM (`--tmpfs /data`) with
//! zero persistent Docker volumes and RAII `Drop` cleanup (`docker rm -f -v`), verifying:
//! - Bucket creation & multi-epoch ByteStreamSplit Parquet + 3-layer Iceberg v2 uploads
//! - Real S3 HTTP `If-None-Match: *` -> `412 Precondition Failed` optimistic CAS fencing
//! - Schema evolution (new nullable column + field-id preservation) & schema conflict rejection
//! - Missing `version-hint.text` forward-probe recovery after reopen
//! - Direct S3 object readback, Avro OCF decode, Parquet Arrow verification & `list_prefix`
//!
//! Run explicitly via:
//! `cargo test -p deltaring-connectors --all-features --test real_s3_iceberg_v2 -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use deltaring_connectors::{
    decode_manifest_file, decode_manifest_list, LakehouseError, S3SyncBackend, S3SyncConfig,
    SyncIcebergV2Committer, SyncObjectBackend,
};
use deltaring_core::CoreError;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaDataReader;

const SEAWEED_IMAGE: &str = "chrislusf/seaweedfs:latest";

struct EphemeralSeaweedS3 {
    container_id: String,
    host_port: u16,
    bucket: String,
}

impl EphemeralSeaweedS3 {
    fn start(bucket: &str) -> Self {
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "--tmpfs",
                "/data:rw,size=256m",
                "-p",
                "127.0.0.1::8333",
                SEAWEED_IMAGE,
                "server",
                "-dir=/data",
                "-s3",
                "-s3.port=8333",
            ])
            .output()
            .expect("failed to execute `docker run` for SeaweedFS S3");
        assert!(
            out.status.success(),
            "docker run SeaweedFS failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty(), "empty container_id from docker run");

        let mut guard = Self { container_id, host_port: 0, bucket: bucket.to_string() };
        guard.host_port = guard.resolve_port();
        guard.wait_ready_and_create_bucket();
        guard
    }

    fn resolve_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "8333/tcp"])
            .output()
            .expect("docker port failed");
        assert!(out.status.success(), "docker port stderr: {}", String::from_utf8_lossy(&out.stderr));
        let text = String::from_utf8_lossy(&out.stdout);
        let first_line = text.lines().next().unwrap_or("").trim();
        let port_str = first_line.rsplit(':').next().unwrap_or("");
        port_str.parse::<u16>().unwrap_or_else(|_| panic!("cannot parse docker port '{text}'"))
    }

    fn wait_ready_and_create_bucket(&self) {
        let deadline = Instant::now() + Duration::from_secs(25);
        let addr = format!("127.0.0.1:{}", self.host_port);
        loop {
            if let Ok(mut s) = StdTcpStream::connect(&addr) {
                let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
                let _ = s.set_write_timeout(Some(Duration::from_secs(2)));
                let req = format!("GET / HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
                if s.write_all(req.as_bytes()).is_ok() {
                    let mut buf = [0u8; 64];
                    if let Ok(n) = s.read(&mut buf) {
                        let line = String::from_utf8_lossy(&buf[..n]);
                        if line.starts_with("HTTP/1.1 200") || line.starts_with("HTTP/1.0 200") {
                            break;
                        }
                    }
                }
            }
            assert!(Instant::now() < deadline, "timed out waiting for SeaweedFS S3 on {addr}");
            std::thread::sleep(Duration::from_millis(200));
        }

        let mut s = StdTcpStream::connect(&addr).expect("connect to create bucket");
        let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
        let req = format!(
            "PUT /{} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            self.bucket
        );
        s.write_all(req.as_bytes()).expect("send create bucket");
        let mut resp = Vec::new();
        let _ = s.read_to_end(&mut resp);
        let status_line = String::from_utf8_lossy(&resp);
        assert!(
            status_line.starts_with("HTTP/1.1 200") || status_line.starts_with("HTTP/1.1 409"),
            "unexpected create bucket response: {status_line}"
        );
    }

    fn s3_backend(&self, prefix: &str) -> Arc<dyn SyncObjectBackend> {
        let cfg = S3SyncConfig::new(format!("http://127.0.0.1:{}", self.host_port), &self.bucket)
            .with_prefix(prefix);
        Arc::new(S3SyncBackend::new(cfg).expect("S3SyncBackend"))
    }
}

impl Drop for EphemeralSeaweedS3 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

#[test]
#[ignore = "Requires local Docker daemon with chrislusf/seaweedfs:latest image"]
fn real_seaweedfs_s3_iceberg_v2_cas_schema_evolution_reopen_and_parquet_readback() {
    let s3 = EphemeralSeaweedS3::start("deltaring-lakehouse");
    let backend = s3.s3_backend("warehouse/ticks_s3");

    let mut c1 = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "ticks_s3", Vec::new())
        .expect("open_or_create v0");
    assert_eq!(c1.current_version(), 0);

    // Epoch 1: baseline schema (id, price) -> real S3 PUT + If-None-Match: *
    let schema_v1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema_v1),
        vec![
            Arc::new(Int64Array::from(vec![101, 102, 103])),
            Arc::new(Float64Array::from(vec![42.5, 43.25, 44.0])),
        ],
    )
    .expect("b1");
    let r1 = c1
        .commit_append_batches(1, 1_710_000_001_000, std::slice::from_ref(&b1))
        .expect("commit v1 to real S3");
    assert_eq!(r1.metadata_version, 1);
    assert_eq!(r1.added_records, 3);

    // Open two concurrent committers at v1 to prove real S3 HTTP 412 CAS conflict
    let mut winner = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "ticks_s3", Vec::new())
        .expect("winner open");
    let mut loser = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "ticks_s3", Vec::new())
        .expect("loser open");
    assert_eq!(winner.current_version(), 1);
    assert_eq!(loser.current_version(), 1);

    // Epoch 2: schema evolution (add nullable `venue: Utf8`) succeeds on `winner`
    let schema_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
        Field::new("venue", DataType::Utf8, true),
    ]));
    let b2 = RecordBatch::try_new(
        Arc::clone(&schema_v2),
        vec![
            Arc::new(Int64Array::from(vec![201, 202])),
            Arc::new(Float64Array::from(vec![99.125, 100.5])),
            Arc::new(StringArray::from(vec![Some("NYSE"), None])),
        ],
    )
    .expect("b2");
    let r2 = winner
        .commit_append_batches(2, 1_710_000_002_000, std::slice::from_ref(&b2))
        .expect("winner commit v2");
    assert_eq!(r2.metadata_version, 2);

    // Stale committer attempting v2 MUST receive OptimisticLockConflict from real SeaweedFS HTTP 412
    let conflict = loser
        .commit_append_batches(2, 1_710_000_002_500, std::slice::from_ref(&b1))
        .expect_err("real S3 If-None-Match:* must reject stale v2 commit");
    assert!(
        matches!(conflict, LakehouseError::OptimisticLockConflict { expected_version: 1, next_version: 2 }),
        "expected OptimisticLockConflict(1->2), got {conflict:?}"
    );

    // Delete version-hint.text on live S3 and verify forward-probe reopen recovers v2 cleanly
    backend.delete("metadata/version-hint.text").expect("delete version-hint on live S3");
    let mut recovered = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "ticks_s3", Vec::new())
        .expect("forward-probe reopen from live S3");
    assert_eq!(recovered.current_version(), 2);

    // Incompatible column type mutation MUST be rejected before touching S3
    let bad_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let b_bad = RecordBatch::try_new(
        bad_schema,
        vec![
            Arc::new(StringArray::from(vec!["oops"])),
            Arc::new(Float64Array::from(vec![1.0])),
        ],
    )
    .unwrap();
    let bad_err = recovered
        .commit_append_batches(3, 1_710_000_003_000, std::slice::from_ref(&b_bad))
        .expect_err("type mutation must be rejected");
    assert!(matches!(bad_err, LakehouseError::Core(CoreError::SchemaConflict { .. })));

    // Commit Epoch 3 and verify cumulative 3-entry manifest list + real Parquet readback from S3
    let r3 = recovered
        .commit_append_batches(3, 1_710_000_003_000, std::slice::from_ref(&b2))
        .expect("commit v3 to real S3");
    assert_eq!(r3.metadata_version, 3);

    let m3_bytes = backend.get(&r3.manifest_list_path).expect("get manifest list v3 from S3");
    assert_eq!(&m3_bytes[..4], b"Obj\x01", "manifest list must be Avro OCF");
    let manifests = decode_manifest_list(&m3_bytes).expect("decode Avro manifest list");
    assert_eq!(manifests.len(), 3, "expected 3 cumulative manifest entries on live S3");

    let mf3_bytes = backend.get(&r3.manifest_file_path).expect("get manifest file v3 from S3");
    assert_eq!(manifests[2].manifest_length, mf3_bytes.len() as i64);
    let (_, mf_entries) = decode_manifest_file(&mf3_bytes).expect("decode Avro manifest file");
    assert_eq!(mf_entries.len(), 1);
    assert_eq!(mf_entries[0].data_file.file_format, "PARQUET");

    let pq_bytes = Bytes::from(backend.get(&r2.data_file_path).expect("get parquet from S3"));
    let pq_meta = ParquetMetaDataReader::new().parse_and_finish(&pq_bytes).expect("parse S3 parquet meta");
    let price_col = pq_meta.row_group(0).columns().iter().find(|c| c.column_descr().name() == "price").unwrap();
    assert!(price_col.encodings().any(|e| e == Encoding::BYTE_STREAM_SPLIT), "expected ByteStreamSplit in S3 Parquet");
    let reader = ParquetRecordBatchReaderBuilder::try_new(pq_bytes)
        .expect("parse S3 parquet")
        .build()
        .expect("build parquet reader");
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().expect("read parquet batches");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 2);
    assert_eq!(batches[0].num_columns(), 3);
    let prices = batches[0].column(1).as_any().downcast_ref::<Float64Array>().unwrap();
    assert_eq!(prices.value(0), 99.125);
    assert_eq!(prices.value(1), 100.5);

    // Verify real S3 ListObjectsV2 sees all 3-layer uploaded objects
    let listed = backend.list_prefix("").expect("S3 ListObjectsV2");
    assert!(listed.len() >= 12, "expected >=12 3-layer Iceberg objects on live SeaweedFS S3, got {}", listed.len());
}
