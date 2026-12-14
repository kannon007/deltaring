//! Real End-to-End Scenarios 2, 3, 4, and 5 for DeltaRing (L3 `deltaringd`).
//!
//! Lives at L3 (`bins/deltaringd`) so tests combine sibling L2 crates `deltaring-connector` / `deltaring-connectors` / `deltaring-gateway` and
//! `deltaring-plan` cleanly while preserving the strict L0 -> L1 -> L2 -> L3 DAG.
//!
//! Every Docker container runs strictly on in-memory `--tmpfs`, binds `127.0.0.1::<port>`,
//! carries `--rm --label deltaring.ephemeral=true`, uses RAII `Drop` (`docker rm -f -v`),
//! and NEVER runs more than one container concurrently (`--test-threads=1`).
//!
//! Run via:
//! `cargo test -p deltaringd --all-features --test real_pg16_complex_join_offline_wholedb -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{
    Array, Decimal128Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltaring_connectors::pg_wal::{
    discover_database_tables, fetch_table_batches_offline, fetch_table_deltaring_batches_offline,
    scatter_batch_by_key_columns, AutoRegisterPolicy, IngestOutcome, MultiTableWalMultiplexer,
    PgQueryClient, PgReplicationClient, PgReplicationClientConfig, PgWalDbLogBridge,
    TableRegistration,
};
use deltaring_connectors::{
    DbLogConfig, DbLogCursor, DbLogWatermarkMachine, IcebergCommitRequest, LocalIcebergV2Committer,
};
use deltaring_core::{FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_plan::{
    BinaryOp, CastTargetType, DlqSafeExpr, LiteralValue, NamedExpr, PkDeduplicateUpsertCartridge,
    PkDeduplicateUpsertConfig, StreamJoinCartridge, StreamJoinConfig,
    VectorProjectFilterCartridge, VectorProjectFilterConfig,
};
use deltaring_ring::{
    create_spsc_ring, AtomicQuotaTracker, CreditBackpressureController, DeterministicRingRuntime,
    SchemaEvolutionAligner, IDLE_SOURCE_LEASE_MS,
};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

const PG_IMAGE: &str = "postgres:16-alpine";

// ============================================================================
// Shared Ephemeral PG 16 Docker Guard & Helpers
// ============================================================================

struct EphemeralPg16 {
    container_id: String,
    host_port: u16,
}

impl EphemeralPg16 {
    fn start() -> Self {
        let out = Command::new("docker")
            .args([
                "run",
                "-d",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "-e",
                "POSTGRES_HOST_AUTH_METHOD=trust",
                "--tmpfs",
                "/var/lib/postgresql/data:rw,size=256m",
                "-p",
                "127.0.0.1::5432",
                PG_IMAGE,
                "-c",
                "wal_level=logical",
                "-c",
                "max_replication_slots=6",
                "-c",
                "max_wal_senders=6",
                "-c",
                "timezone=UTC",
                "-c",
                "datestyle=ISO, MDY",
            ])
            .output()
            .expect("failed to execute `docker run`; ensure Docker Desktop is running");
        assert!(
            out.status.success(),
            "docker run postgres:16-alpine failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        assert!(!container_id.is_empty(), "empty container_id from docker run");

        let mut guard = Self { container_id, host_port: 0 };
        guard.host_port = guard.resolve_host_port();
        guard.wait_ready(Duration::from_secs(30));
        guard
    }

    fn resolve_host_port(&self) -> u16 {
        let out = Command::new("docker")
            .args(["port", &self.container_id, "5432/tcp"])
            .output()
            .expect("docker port");
        assert!(out.status.success(), "docker port failed: {}", String::from_utf8_lossy(&out.stderr));
        let text = String::from_utf8_lossy(&out.stdout);
        let first_line = text.lines().next().expect("empty docker port output").trim();
        let (_, port_s) = first_line
            .rsplit_once(':')
            .unwrap_or_else(|| panic!("unexpected docker port line '{first_line}'"));
        port_s.parse::<u16>().expect("valid host port")
    }

    fn wait_ready(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let status = Command::new("docker")
                .args(["exec", &self.container_id, "pg_isready", "-U", "postgres"])
                .output()
                .expect("docker exec pg_isready");
            if status.status.success() {
                let probe = Command::new("docker")
                    .args([
                        "exec",
                        &self.container_id,
                        "psql",
                        "-U",
                        "postgres",
                        "-d",
                        "postgres",
                        "-tAc",
                        "SELECT 1",
                    ])
                    .output()
                    .expect("psql probe");
                if probe.status.success() && String::from_utf8_lossy(&probe.stdout).trim() == "1" {
                    return;
                }
            }
            thread::sleep(Duration::from_millis(250));
        }
        panic!("ephemeral postgres:16-alpine container {} did not become ready", self.container_id);
    }

    fn psql(&self, sql: &str) -> String {
        let mut child = Command::new("docker")
            .args([
                "exec",
                "-i",
                &self.container_id,
                "psql",
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-tA",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn docker exec -i psql");
        {
            let mut stdin = child.stdin.take().expect("psql stdin");
            stdin.write_all(sql.as_bytes()).expect("write sql to psql stdin");
            stdin.write_all(b"\n").expect("write newline to psql stdin");
        }
        let out = child.wait_with_output().expect("wait docker exec -i psql");
        assert!(
            out.status.success(),
            "psql failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    }

    fn repl_config(&self) -> PgReplicationClientConfig {
        PgReplicationClientConfig::new("127.0.0.1", self.host_port, "postgres", "postgres")
    }
}

impl Drop for EphemeralPg16 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn make_ready_bridge(
    pipeline_id: u32,
    table_id: u32,
    ns: &str,
    name: &str,
    schema: SchemaRef,
    pk_columns: Vec<String>,
) -> PgWalDbLogBridge {
    let cfg = DbLogConfig {
        pipeline_id,
        table_id,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns,
        min_chunk_rows: 1,
        max_chunk_rows: 4096,
        initial_chunk_rows: 256,
        target_chunk_bytes: 2 * 1024 * 1024,
        target_chunk_delta_ts: 1_000_000,
    };
    let mut cur = DbLogCursor::initial(table_id, 256);
    cur.backfill_complete = true;
    let dblog = DbLogWatermarkMachine::from_cursor(cfg, schema, cur).expect("dblog");
    PgWalDbLogBridge::new(dblog).with_target_table(ns, name)
}

fn read_parquet_file(path: &std::path::Path) -> Vec<RecordBatch> {
    let bytes = fs::read(path).expect("read parquet file");
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .expect("parquet reader builder")
        .build()
        .expect("parquet reader");
    reader.collect::<Result<Vec<_>, _>>().expect("collect parquet batches")
}

// ============================================================================
// Scenario 2: Multi-Stage PG CDC -> JSON Extract -> Filter -> Dedup -> SCD2 -> Live SeaweedFS S3 Iceberg v2
// ============================================================================

#[cfg(feature = "lakehouse-cloud")]
mod scenario2_s3_pipeline {
    use std::fmt;
    use std::future::Future;
    use std::io::{Read, Write};
    use std::net::TcpStream as StdTcpStream;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use arrow_array::BooleanArray;
    use futures::stream::{self, BoxStream, StreamExt};
    use object_store::path::Path as ObjectPath;
    use object_store::{
        CopyMode, CopyOptions, Error as OsError, GetOptions, GetResult, GetResultPayload,
        ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
        PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
    };
    use deltaring_connectors::{decode_manifest_file, decode_manifest_list, CloudIcebergV2Committer};
    use deltaring_plan::{
        JsonExtractField, ScdType2Cartridge, ScdType2Config, StringViewJsonExtractCartridge,
        StringViewJsonExtractConfig,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::*;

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
                .expect("docker run seaweedfs");
            assert!(out.status.success(), "seaweedfs failed: {}", String::from_utf8_lossy(&out.stderr));
            let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
            let mut guard = Self { container_id, host_port: 0, bucket: bucket.to_string() };
            guard.host_port = guard.resolve_port();
            guard.wait_ready_and_create_bucket();
            guard
        }

        fn resolve_port(&self) -> u16 {
            let out = Command::new("docker").args(["port", &self.container_id, "8333/tcp"]).output().expect("docker port");
            assert!(out.status.success());
            let text = String::from_utf8_lossy(&out.stdout);
            text.lines().next().unwrap_or("").trim().rsplit(':').next().unwrap_or("").parse().expect("port")
        }

        fn wait_ready_and_create_bucket(&self) {
            let deadline = Instant::now() + Duration::from_secs(25);
            let addr = format!("127.0.0.1:{}", self.host_port);
            loop {
                if let Ok(mut s) = StdTcpStream::connect(&addr) {
                    let _ = s.set_read_timeout(Some(Duration::from_secs(2)));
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
                thread::sleep(Duration::from_millis(200));
            }
            let mut s = StdTcpStream::connect(&addr).expect("connect create bucket");
            let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
            let req = format!("PUT /{} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", self.bucket);
            s.write_all(req.as_bytes()).expect("create bucket");
            let mut resp = Vec::new();
            let _ = s.read_to_end(&mut resp);
            let status = String::from_utf8_lossy(&resp);
            assert!(status.starts_with("HTTP/1.1 200") || status.starts_with("HTTP/1.1 409"), "bucket resp: {status}");
        }

        fn object_store(&self) -> Arc<dyn ObjectStore> {
            Arc::new(HttpS3ObjectStore { addr: format!("127.0.0.1:{}", self.host_port), bucket: self.bucket.clone() })
        }
    }

    impl Drop for EphemeralSeaweedS3 {
        fn drop(&mut self) {
            let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
        }
    }

    #[derive(Debug, Clone)]
    struct HttpS3ObjectStore {
        addr: String,
        bucket: String,
    }

    impl fmt::Display for HttpS3ObjectStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "HttpS3ObjectStore(http://{}/{})", self.addr, self.bucket)
        }
    }

    struct HttpResp {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    }

    impl HttpResp {
        fn header(&self, name: &str) -> Option<&str> {
            self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
        }
    }

    fn os_err(msg: impl Into<String>) -> OsError {
        OsError::Generic { store: "HttpS3ObjectStore", source: Box::new(std::io::Error::other(msg.into())) }
    }

    fn decode_chunked(mut raw: &[u8]) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        loop {
            let pos = raw.windows(2).position(|w| w == b"\r\n").ok_or("truncated chunked size")?;
            let hex = std::str::from_utf8(&raw[..pos]).map_err(|e| e.to_string())?.split(';').next().unwrap_or("").trim();
            let len = usize::from_str_radix(hex, 16).map_err(|e| format!("bad chunk '{hex}': {e}"))?;
            raw = &raw[pos + 2..];
            if len == 0 { break; }
            if raw.len() < len + 2 { return Err("truncated chunk body".into()); }
            out.extend_from_slice(&raw[..len]);
            raw = &raw[len + 2..];
        }
        Ok(out)
    }

    impl HttpS3ObjectStore {
        async fn send(&self, method: &str, target: &str, extra_headers: &[(&str, String)], body: &[u8]) -> object_store::Result<HttpResp> {
            let mut stream = TcpStream::connect(&self.addr).await.map_err(|e| os_err(e.to_string()))?;
            let mut req = format!("{method} {target} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n", self.addr);
            if !body.is_empty() || method == "PUT" { req.push_str(&format!("Content-Length: {}\r\n", body.len())); }
            for (k, v) in extra_headers { req.push_str(&format!("{k}: {v}\r\n")); }
            req.push_str("\r\n");
            stream.write_all(req.as_bytes()).await.map_err(|e| os_err(e.to_string()))?;
            if !body.is_empty() { stream.write_all(body).await.map_err(|e| os_err(e.to_string()))?; }
            stream.flush().await.map_err(|e| os_err(e.to_string()))?;

            let mut buf = Vec::new();
            stream.read_to_end(&mut buf).await.map_err(|e| os_err(e.to_string()))?;
            let hdr_end = buf.windows(4).position(|w| w == b"\r\n\r\n").ok_or_else(|| os_err("missing HTTP hdr end"))?;
            let hdr_text = std::str::from_utf8(&buf[..hdr_end]).map_err(|e| os_err(e.to_string()))?;
            let mut lines = hdr_text.split("\r\n");
            let status: u16 = lines.next().and_then(|l| l.split_whitespace().nth(1)).and_then(|s| s.parse().ok()).ok_or_else(|| os_err("bad HTTP status"))?;
            let mut headers = Vec::new();
            for line in lines {
                if let Some((k, v)) = line.split_once(':') { headers.push((k.trim().to_string(), v.trim().to_string())); }
            }
            let raw_body = &buf[hdr_end + 4..];
            let body = if method == "HEAD" {
                Vec::new()
            } else if headers.iter().any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked")) {
                decode_chunked(raw_body).map_err(os_err)?
            } else {
                raw_body.to_vec()
            };
            Ok(HttpResp { status, headers, body })
        }

        fn key_target(&self, location: &ObjectPath) -> String { format!("/{}/{}", self.bucket, location.as_ref()) }
    }

    #[derive(Debug)]
    struct BufferedMultipart {
        store: HttpS3ObjectStore,
        location: ObjectPath,
        parts: Arc<Mutex<Vec<Bytes>>>,
    }

    impl MultipartUpload for BufferedMultipart {
        fn put_part(&mut self, data: PutPayload) -> UploadPart {
            let parts = Arc::clone(&self.parts);
            let bytes: Bytes = data.into();
            Box::pin(async move { parts.lock().expect("lock").push(bytes); Ok(()) })
        }
        fn complete<'life0, 'async_trait>(
            &'life0 mut self,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<PutResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let mut merged = Vec::new();
                for c in std::mem::take(&mut *self.parts.lock().expect("lock")) { merged.extend_from_slice(&c); }
                self.store.put_opts(&self.location, PutPayload::from(merged), PutOptions::default()).await
            })
        }
        fn abort<'life0, 'async_trait>(
            &'life0 mut self,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { self.parts.lock().expect("lock").clear(); Ok(()) })
        }
    }

    impl ObjectStore for HttpS3ObjectStore {
        fn put_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<PutResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let body: Bytes = payload.into();
                let mut hdrs = Vec::new();
                let is_create = matches!(opts.mode, PutMode::Create);
                match opts.mode {
                    PutMode::Overwrite => {}
                    PutMode::Create => hdrs.push(("If-None-Match", "*".to_string())),
                    PutMode::Update(v) => hdrs.push(("If-Match", v.e_tag.ok_or_else(|| os_err("missing etag"))?)),
                }
                let resp = self.send("PUT", &self.key_target(location), &hdrs, &body).await?;
                match resp.status {
                    200..=299 => Ok(PutResult { e_tag: resp.header("etag").map(ToString::to_string), version: None, extensions: Default::default() }),
                    412 | 409 if is_create => Err(OsError::AlreadyExists { path: location.to_string(), source: Box::new(std::io::Error::other("412")) }),
                    code => Err(os_err(format!("S3 PUT {location} HTTP {code}"))),
                }
            })
        }
        fn put_multipart_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            _opts: PutMultipartOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<Box<dyn MultipartUpload>>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(Box::new(BufferedMultipart { store: self.clone(), location: location.clone(), parts: Arc::new(Mutex::new(Vec::new())) }) as Box<dyn MultipartUpload>) })
        }
        fn get_opts<'life0, 'life1, 'async_trait>(
            &'life0 self,
            location: &'life1 ObjectPath,
            options: GetOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<GetResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let method = if options.head { "HEAD" } else { "GET" };
                let resp = self.send(method, &self.key_target(location), &[], &[]).await?;
                if resp.status == 404 {
                    return Err(OsError::NotFound { path: location.to_string(), source: Box::new(std::io::Error::other("404")) });
                }
                if resp.status != 200 { return Err(os_err(format!("S3 {method} {location} HTTP {}", resp.status))); }
                let e_tag = resp.header("etag").map(ToString::to_string);
                let full = Bytes::from(resp.body);
                let total = full.len() as u64;
                let (range, slice) = if let Some(ref r) = options.range {
                    let b = r.as_range(total).map_err(|e| os_err(e.to_string()))?;
                    (b.clone(), full.slice(b.start as usize..b.end as usize))
                } else { (0..total, full) };
                let meta = ObjectMeta { location: location.clone(), last_modified: Default::default(), size: total, e_tag, version: None };
                Ok(GetResult { payload: GetResultPayload::Stream(stream::once(async move { Ok(slice) }).boxed()), meta, range, attributes: Default::default(), extensions: Default::default() })
            })
        }
        fn delete_stream(&self, locations: BoxStream<'static, object_store::Result<ObjectPath>>) -> BoxStream<'static, object_store::Result<ObjectPath>> {
            let store = self.clone();
            locations.then(move |res| {
                let store = store.clone();
                async move {
                    let loc = res?;
                    let _ = store.send("DELETE", &store.key_target(&loc), &[], &[]).await?;
                    Ok(loc)
                }
            }).boxed()
        }
        fn list(&self, _prefix: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            stream::empty().boxed()
        }
        fn list_with_delimiter<'life0, 'life1, 'async_trait>(
            &'life0 self,
            _prefix: Option<&'life1 ObjectPath>,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<ListResult>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { Ok(ListResult { common_prefixes: vec![], objects: vec![], extensions: Default::default() }) })
        }
        fn copy_opts<'life0, 'life1, 'life2, 'async_trait>(
            &'life0 self,
            from: &'life1 ObjectPath,
            to: &'life2 ObjectPath,
            options: CopyOptions,
        ) -> Pin<Box<dyn Future<Output = object_store::Result<()>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            'life1: 'async_trait,
            'life2: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                let b = self.get(from).await?.bytes().await?;
                let mode = match options.mode { CopyMode::Overwrite => PutMode::Overwrite, CopyMode::Create => PutMode::Create };
                let _ = self.put_opts(to, PutPayload::from(b), PutOptions::from(mode)).await?;
                Ok(())
            })
        }
    }

    #[test]
    #[ignore = "requires local Docker daemon (postgres:16-alpine then chrislusf/seaweedfs:latest) and uv"]
    fn real_pg16_complex_multistage_pipeline_to_s3_iceberg() {
        // Phase A: Live PostgreSQL 16 CDC -> 4-stage chained cartridges in DeterministicRingRuntime
        let pg = EphemeralPg16::start();
        pg.psql(
            "CREATE TABLE public.events (
                id BIGINT PRIMARY KEY,
                payload JSONB,
                amount NUMERIC(18,4),
                created_at TIMESTAMPTZ
            );
            ALTER TABLE public.events REPLICA IDENTITY FULL;
            CREATE PUBLICATION pub_events FOR TABLE public.events;",
        );
        pg.psql("SELECT pg_create_logical_replication_slot('slot_events', 'pgoutput');");

        let mut qclient = PgQueryClient::connect(&pg.repl_config()).expect("qclient");
        let tables = discover_database_tables(&mut qclient, Some(&["public"])).expect("discover");
        let events_tbl = tables.iter().find(|t| t.name == "events").expect("events table");
        let events_schema = events_tbl.to_arrow_schema();
        assert_eq!(events_schema.field_with_name("amount").unwrap().data_type(), &DataType::Decimal128(18, 4));
        qclient.close().expect("close qclient");

        let mut bridge = make_ready_bridge(200, 1, "public", "events", Arc::clone(&events_schema), vec!["id".into()]);
        let mut repl = PgReplicationClient::connect(&pg.repl_config()).expect("repl connect");
        repl.start_logical_replication("slot_events", 0, &["pub_events"]).expect("start repl");

        // Build 4 chained cartridges: JsonExtract -> VectorProjectFilter -> PkDeduplicateUpsert -> ScdType2
        let op_json = StringViewJsonExtractCartridge::new(StringViewJsonExtractConfig {
            source_column: "payload".into(),
            fields: vec![
                JsonExtractField { path: "sym".into(), alias: "sym".into(), redact: false, redact_replacement: None },
                JsonExtractField { path: "tier".into(), alias: "tier".into(), redact: false, redact_replacement: None },
                JsonExtractField { path: "score".into(), alias: "score_raw".into(), redact: false, redact_replacement: None },
                JsonExtractField { path: "secret".into(), alias: "secret".into(), redact: true, redact_replacement: Some("[REDACTED]".into()) },
            ],
            drop_source: false,
        })
        .expect("json op");

        let op_filter = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec![],
            predicate: Some(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Cast {
                    expr: Box::new(DlqSafeExpr::Column("amount".into())),
                    target: CastTargetType::Float64,
                }),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
            }),
            projections: vec![
                NamedExpr { expr: DlqSafeExpr::Column("id".into()), alias: "id".into() },
                NamedExpr { expr: DlqSafeExpr::Column("sym".into()), alias: "sym".into() },
                NamedExpr { expr: DlqSafeExpr::Column("tier".into()), alias: "tier".into() },
                NamedExpr { expr: DlqSafeExpr::Column("secret".into()), alias: "secret".into() },
                NamedExpr { expr: DlqSafeExpr::Column("amount".into()), alias: "amount".into() },
                NamedExpr { expr: DlqSafeExpr::Column("created_at".into()), alias: "created_at".into() },
                NamedExpr {
                    expr: DlqSafeExpr::Cast {
                        expr: Box::new(DlqSafeExpr::Column("score_raw".into())),
                        target: CastTargetType::Float64,
                    },
                    alias: "score_f64".into(),
                },
            ],
            table_id_filter: None,
        })
        .expect("filter op");

        let op_dedup = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec![],
            weight_column: None,
            order_by_column: None,
            order_desc: false,
            state_ttl: None,
        })
        .expect("dedup op");

        let op_scd2 = ScdType2Cartridge::new(ScdType2Config {
            key_columns: vec!["id".into()],
            tracked_columns: vec!["sym".into(), "tier".into(), "amount".into()],
            valid_from_column: "valid_from".into(),
            valid_to_column: "valid_to".into(),
            is_current_column: "is_current".into(),
        })
        .expect("scd2 op");

        let mut rt = DeterministicRingRuntime::new(
            Some(SchemaEvolutionAligner::new(Arc::clone(&events_schema), 1).expect("aligner")),
            vec![Box::new(op_json), Box::new(op_filter), Box::new(op_dedup), Box::new(op_scd2)],
            None,
        );

        // Commit 1: valid rows + 3 distinct DLQ fault classes + 1 filtered low-amount row
        pg.psql(
            "INSERT INTO public.events VALUES
                (1, '{\"sym\":\"AAPL\",\"tier\":\"gold\",\"score\":\"9.5\",\"secret\":\"tok_aapl\"}'::jsonb, 100.5000, '2026-01-01 00:00:00+00'),
                (2, '[1, 2]'::jsonb, 80.0000, '2026-01-01 00:01:00+00'),
                (3, '{\"sym\":\"TSLA\",\"tier\":\"gold\",\"score\":\"7.0\",\"secret\":\"tok_tsla\"}'::jsonb, 'NaN'::numeric(18,4), '2026-01-01 00:02:00+00'),
                (4, '{\"sym\":\"BAD\",\"tier\":\"silver\",\"score\":\"not_a_float\",\"secret\":\"tok_bad\"}'::jsonb, 50.0000, '2026-01-01 00:03:00+00'),
                (5, '{\"sym\":\"SMALL\",\"tier\":\"bronze\",\"score\":\"5.0\",\"secret\":\"tok_sm\"}'::jsonb, 5.0000, '2026-01-01 00:04:00+00'),
                (6, '{\"sym\":\"NVDA\",\"tier\":\"gold\",\"score\":\"88.5\",\"secret\":\"tok_nvda\"}'::jsonb, 999.1234, '2026-01-01 00:05:00+00');",
        );
        // Ensure strictly advancing PG commit timestamp for SCD Type-2 interval ordering
        pg.psql("SELECT pg_sleep(0.05);");
        // Commit 2: UPDATE id=1 (triggers SCD Type-2 close of gold + open of platinum)
        pg.psql(
            "UPDATE public.events
             SET payload = '{\"sym\":\"AAPL\",\"tier\":\"platinum\",\"score\":\"9.9\",\"secret\":\"tok_aapl_v2\"}'::jsonb,
                 amount = 250.7500
             WHERE id = 1;",
        );

        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline && rt.committed_batches().iter().map(|b| b.num_rows()).sum::<usize>() < 4 {
            let Some(raw) = repl.read_copy_data(Duration::from_millis(400)).expect("read") else {
                continue;
            };
            let step = bridge.on_copy_data(&raw).expect("bridge step");
            if let Some(reply) = step.status_reply {
                repl.send_standby_status_update(&reply).expect("status reply");
            }
            for frame in step.frames {
                rt.step_frame(frame).expect("rt step_frame");
            }
        }

        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 200, 1, 0, 1, rt.watermark_ts(), 1),
            Arc::clone(&events_schema),
        );
        rt.step_frame(barrier).expect("epoch barrier");
        assert_eq!(rt.sealed_ledgers().len(), 1);
        let ledger = &rt.sealed_ledgers()[0];
        ledger.verify().expect("Four Iron Ledgers must balance on 4-stage pipeline");
        assert_eq!(ledger.aux_dlq_rows, 3, "expected 3 DLQ rows (JSON non-object + NUMERIC NaN + bad float cast); got {ledger:?}");
        assert_eq!(ledger.filtered_rows, 1, "expected 1 filtered low-amount row (id=5); got {ledger:?}");
        assert_eq!(ledger.sink_committed_rows, 4, "expected 4 SCD2 output rows (id=1 open, id=6 open, id=1 close, id=1 v2 open); got {ledger:?}");

        // Verify redaction, Decimal128/TIMESTAMPTZ preservation, and SCD2 valid_from < valid_to
        let mut saw_id1_closed = false;
        let mut saw_id1_platinum_cur = false;
        let mut saw_id6_cur = false;
        for rb in rt.committed_batches() {
            let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let tiers = rb.column_by_name("tier").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let secrets = rb.column_by_name("secret").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let amts = rb.column_by_name("amount").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
            let vfs = rb.column_by_name("valid_from").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let vts = rb.column_by_name("valid_to").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let curs = rb.column_by_name("is_current").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..rb.num_rows() {
                assert_eq!(secrets.value(i), "[REDACTED]", "secret field must be redacted");
                match (ids.value(i), tiers.value(i), curs.value(i)) {
                    (1, "gold", false) => {
                        assert!(!vts.is_null(i) && vfs.value(i) < vts.value(i), "closed SCD2 interval must satisfy valid_from < valid_to");
                        assert_eq!(amts.value(i), 1_005_000);
                        saw_id1_closed = true;
                    }
                    (1, "platinum", true) => {
                        assert!(vts.is_null(i));
                        assert_eq!(amts.value(i), 2_507_500);
                        saw_id1_platinum_cur = true;
                    }
                    (6, "gold", true) => {
                        assert!(vts.is_null(i));
                        assert_eq!(amts.value(i), 9_991_234);
                        saw_id6_cur = true;
                    }
                    _ => {}
                }
            }
        }
        assert!(saw_id1_closed && saw_id1_platinum_cur && saw_id6_cur);

        // Drop PG container FIRST before launching SeaweedFS S3 (strictly single Docker container at a time!)
        repl.close().expect("close repl");
        drop(pg);

        // Phase B: Live SeaweedFS S3 -> CloudIcebergV2Committer + 3-layer Avro & PyIceberg S3 readback
        let s3 = EphemeralSeaweedS3::start("deltaring-lakehouse");
        let store = s3.object_store();
        let tokio_rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("tokio rt");

        let receipt = tokio_rt.block_on(async {
            let prefix = "warehouse/events_scd2";
            let loc = "s3://deltaring-lakehouse/warehouse/events_scd2";
            let mut committer = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), prefix, "events_scd2", loc)
                .await
                .expect("open CloudIcebergV2Committer");
            let r = committer
                .commit_epoch(&IcebergCommitRequest {
                    epoch_id: 1,
                    committed_at_ms: 1_750_000_001_000,
                    batches: rt.committed_batches(),
                })
                .await
                .expect("commit SCD2 batches to SeaweedFS S3");
            assert_eq!(r.metadata_version, 1);
            assert_eq!(r.added_records, 4);

            // Verify 3-layer Iceberg v2 Avro + Parquet readback directly from live S3
            let ml_bytes = store.get(&ObjectPath::parse(format!("{prefix}/{}", r.manifest_list_path)).unwrap()).await.unwrap().bytes().await.unwrap();
            let ml = decode_manifest_list(&ml_bytes).expect("decode manifest list");
            assert_eq!(ml.len(), 1);
            let mf_bytes = store.get(&ObjectPath::parse(format!("{prefix}/{}", r.manifest_file_path)).unwrap()).await.unwrap().bytes().await.unwrap();
            let (_mf_hdr, mf) = decode_manifest_file(&mf_bytes).expect("decode manifest file");
            assert_eq!(mf.len(), 1);
            assert_eq!(mf[0].data_file.record_count, 4);
            let pq_bytes = store.get(&ObjectPath::parse(format!("{prefix}/{}", r.data_file_path)).unwrap()).await.unwrap().bytes().await.unwrap();
            let pq_rows: usize = ParquetRecordBatchReaderBuilder::try_new(pq_bytes).unwrap().build().unwrap().map(|b| b.unwrap().num_rows()).sum();
            assert_eq!(pq_rows, 4);
            r
        });

        // External PyIceberg direct read from live SeaweedFS S3 (with path-style + dummy creds to avoid IMDS hang)
        let work = ScopedTempDir::new("s2_pyiceberg_s3");
        let uv_cache = std::env::var("DELTARING_UV_CACHE_DIR")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(|_| work.path().join("uv_cache"));
        let s3_endpoint = format!("http://127.0.0.1:{}", s3.host_port);
        let py_script = r#"
import decimal, sys
import pyarrow as pa
from pyiceberg.table import StaticTable

endpoint = sys.argv[1]
meta_uri = "s3://deltaring-lakehouse/warehouse/events_scd2/metadata/v1.metadata.json"
props = {
    "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    "s3.endpoint": endpoint,
    "s3.path-style-access": "true",
    "s3.region": "us-east-1",
    "s3.access-key-id": "ephemeral-local-key",
    "s3.secret-access-key": "ephemeral-local-val",
}
tbl = StaticTable.from_metadata(meta_uri, properties=props)
arr = tbl.scan().to_arrow()
assert arr.num_rows == 4, f"expected 4 rows from S3 Iceberg, got {arr.num_rows}"
assert arr.schema.field("amount").type == pa.decimal128(18, 4)
assert all(s == "[REDACTED]" for s in arr.column("secret").to_pylist())
tiers = arr.column("tier").to_pylist()
assert "platinum" in tiers and "gold" in tiers
closed = [
    (vf, vt)
    for rid, t, cur, vf, vt in zip(
        arr.column("id").to_pylist(),
        tiers,
        arr.column("is_current").to_pylist(),
        arr.column("valid_from").to_pylist(),
        arr.column("valid_to").to_pylist(),
    )
    if rid == 1 and t == "gold" and not cur
]
assert len(closed) == 1 and closed[0][0] < closed[0][1], f"bad SCD2 closed row: {closed}"
print("SCENARIO_2_S3_PYICEBERG_PASS=OK")
"#;
        let out = Command::new("uv")
            .args([
                "run",
                "--cache-dir",
                uv_cache.to_str().unwrap(),
                "--with",
                "pyarrow",
                "--with",
                "pyiceberg",
                "python",
                "-c",
                py_script,
                &s3_endpoint,
            ])
            .output()
            .expect("uv run pyiceberg S3");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        println!("S2 receipt={receipt:?}\n{stdout}");
        assert!(out.status.success(), "PyIceberg S3 failed:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
        assert!(stdout.contains("SCENARIO_2_S3_PYICEBERG_PASS=OK"));
    }
}

// ============================================================================
// Scenario 3: 2-Table & 3-Table Chained StreamJoin on Real On-Disk Fjall Reconciled vs Live PG SQL
// ============================================================================

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine)"]
fn real_pg16_multitable_stream_join_2table_and_3table_on_fjall_reconciled_with_sql() {
    let pg = EphemeralPg16::start();
    // No DB-level FK constraints so out-of-order item-before-order inserts execute cleanly on PG 16.
    pg.psql(
        "CREATE TABLE public.users (
            user_id BIGINT PRIMARY KEY,
            uname TEXT,
            tier TEXT
        );
        CREATE TABLE public.orders (
            order_id BIGINT PRIMARY KEY,
            user_id BIGINT,
            total_amt DOUBLE PRECISION
        );
        CREATE TABLE public.order_items (
            item_id BIGINT PRIMARY KEY,
            order_id BIGINT,
            sku TEXT,
            qty INTEGER
        );
        ALTER TABLE public.users REPLICA IDENTITY FULL;
        ALTER TABLE public.orders REPLICA IDENTITY FULL;
        ALTER TABLE public.order_items REPLICA IDENTITY FULL;
        CREATE PUBLICATION pub_join FOR TABLE public.users, public.orders, public.order_items;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_join', 'pgoutput');");

    let mut qclient = PgQueryClient::connect(&pg.repl_config()).expect("qclient");
    let discovered = discover_database_tables(&mut qclient, Some(&["public"])).expect("discover");
    let users_tbl = discovered.iter().find(|t| t.name == "users").unwrap();
    let orders_tbl = discovered.iter().find(|t| t.name == "orders").unwrap();
    let items_tbl = discovered.iter().find(|t| t.name == "order_items").unwrap();

    // MultiTableWalMultiplexer across all 3 tables (table_id: 1=users, 2=orders, 3=order_items)
    let (ring_tx, mut ring_rx) = create_spsc_ring(1024);
    let quota = Arc::new(AtomicQuotaTracker::new(64 * 1024 * 1024));
    let bp = CreditBackpressureController::new(quota, Some(Arc::new(MemStateStore::new())), 512);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS);
    for (tid, tbl) in [(1u32, users_tbl), (2u32, orders_tbl), (3u32, items_tbl)] {
        let bridge = make_ready_bridge(300, tid, "public", &tbl.name, tbl.to_arrow_schema(), tbl.pk_columns.clone());
        mux.register_table(
            TableRegistration { table_id: tid, namespace: "public".into(), name: tbl.name.clone(), rel_id: None, bridge },
            0,
        )
        .expect("register table");
    }

    // 3 separate FjallStateStore directories + 3 separate DeterministicRingRuntimes
    let work = ScopedTempDir::new("s3_multitable_stream_join_fjall");
    let store_ou: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(work.path().join("fjall_ou"), 8 * 1024 * 1024).expect("fjall_ou"));
    let store_oi: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(work.path().join("fjall_oi"), 8 * 1024 * 1024).expect("fjall_oi"));
    let store_3w: Arc<dyn StateStore> = Arc::new(FjallStateStore::open(work.path().join("fjall_3w"), 8 * 1024 * 1024).expect("fjall_3w"));

    // Stage 1: orders (Left, tid=2) ⋈ users (Right, tid=1) ON user_id (order_id stays unprefixed!)
    let join_ou = StreamJoinCartridge::new(StreamJoinConfig {
        key_columns: vec!["user_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["user_id".into()],
        right_value_columns: vec!["uname".into(), "tier".into()],
        right_value_types: vec!["Utf8View".into(), "Utf8View".into()],
        output_prefix: "u_".into(),
        right_table_id: Some(1),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    })
    .expect("join_ou");
    let mut rt_ou = DeterministicRingRuntime::new(None, vec![Box::new(join_ou)], None).with_mode_b(store_ou);

    // Direct 2-table: orders (Left, tid=2) ⋈ order_items (Right, tid=3) ON order_id
    let join_oi = StreamJoinCartridge::new(StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into()],
        right_pk_columns: vec!["item_id".into()],
        right_value_columns: vec!["item_id".into(), "sku".into(), "qty".into()],
        right_value_types: vec!["Int64".into(), "Utf8View".into(), "Int32".into()],
        output_prefix: "item_".into(),
        right_table_id: Some(3),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    })
    .expect("join_oi");
    let mut rt_oi = DeterministicRingRuntime::new(None, vec![Box::new(join_oi)], None).with_mode_b(store_oi);

    // Stage 2: stage1_out (Left, tid=10, left_pk=["order_id","user_id"]) ⋈ order_items (Right, tid=3) ON order_id
    let join_3w = StreamJoinCartridge::new(StreamJoinConfig {
        key_columns: vec!["order_id".into()],
        left_pk_columns: vec!["order_id".into(), "user_id".into()],
        right_pk_columns: vec!["item_id".into()],
        right_value_columns: vec!["item_id".into(), "sku".into(), "qty".into()],
        right_value_types: vec!["Int64".into(), "Utf8View".into(), "Int32".into()],
        output_prefix: "item_".into(),
        right_table_id: Some(3),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: deltaring_plan::StreamJoinType::Inner,
        state_ttl: None,
    })
    .expect("join_3w");
    let mut rt_3w = DeterministicRingRuntime::new(None, vec![Box::new(join_3w)], None).with_mode_b(store_3w);

    let mut repl = PgReplicationClient::connect(&pg.repl_config()).expect("repl connect");
    repl.start_logical_replication("slot_join", 0, &["pub_join"]).expect("start repl");

    // Interleaved real PG mutations: out-of-order item before order, user tier UPDATE, order amount UPDATE,
    // item qty UPDATE, item DELETE, order FK reassignment (order 102 moved user 2 -> user 1), plus sentinel user 99.
    pg.psql("INSERT INTO public.users VALUES (1, 'Alice', 'free'), (2, 'Bob', 'gold'), (3, 'Carol', 'silver');");
    pg.psql("INSERT INTO public.order_items VALUES (1003, 103, 'GPU', 1);"); // Out-of-order BEFORE order 103!
    pg.psql("INSERT INTO public.orders VALUES (101, 1, 120.5), (102, 2, 250.0);");
    pg.psql("INSERT INTO public.order_items VALUES (1001, 101, 'CPU', 2), (1002, 101, 'RAM', 4), (1004, 102, 'SSD', 3);");
    pg.psql("INSERT INTO public.orders VALUES (103, 3, 999.0);"); // Joins with buffered item 1003!
    pg.psql("UPDATE public.users SET tier = 'vip' WHERE user_id = 1;");
    pg.psql("UPDATE public.orders SET total_amt = 199.75 WHERE order_id = 101;");
    pg.psql("UPDATE public.order_items SET qty = 8 WHERE item_id = 1002;");
    pg.psql("DELETE FROM public.order_items WHERE item_id = 1001;");
    pg.psql("UPDATE public.orders SET user_id = 1 WHERE order_id = 102;");
    pg.psql("INSERT INTO public.users VALUES (99, 'Sentinel', 'done');");

    let mut saw_sentinel = false;
    let mut now_ms = 10u64;
    let mut stage1_forwarded = 0usize;
    let deadline = Instant::now() + Duration::from_secs(20);

    let forward_stage1 = |rt_ou: &DeterministicRingRuntime,
                          rt_3w: &mut DeterministicRingRuntime,
                          forwarded: &mut usize,
                          wm: i64| {
        while *forwarded < rt_ou.committed_batches().len() {
            let rb = rt_ou.committed_batches()[*forwarded].clone();
            let zw = rt_ou.committed_z_weights()[*forwarded].clone();
            let env = FrameEnvelope::new_data(300, 10, 0, 1, wm, 1, rb.num_rows() as u32);
            let qb = DeltaBatch::try_new(env, rb, None, zw).expect("stage1 qb");
            for sub in scatter_batch_by_key_columns(qb, &["order_id"], 10).expect("scatter stage1->stage2") {
                rt_3w.step_frame(sub).expect("rt_3w step stage1");
            }
            *forwarded += 1;
        }
    };

    while Instant::now() < deadline && !saw_sentinel {
        let Some(raw) = repl.read_copy_data(Duration::from_millis(400)).expect("read") else {
            continue;
        };
        now_ms += 10;
        loop {
            match mux.on_copy_data(&raw, now_ms).expect("mux ingest") {
                IngestOutcome::Keepalive { status_reply: Some(reply), .. } => {
                    repl.send_standby_status_update(&reply).expect("status reply");
                    break;
                }
                IngestOutcome::Keepalive { status_reply: None, .. } | IngestOutcome::Ingested { .. } => break,
                IngestOutcome::BackpressurePaused { .. } => {
                    mux.flush_pending();
                    while let Some(frame) = ring_rx.try_pop() {
                        mux.backpressure_mut().release_credit();
                        route_join_frame(frame, &mut rt_ou, &mut rt_oi, &mut rt_3w, &mut stage1_forwarded, &mut saw_sentinel, &forward_stage1);
                    }
                    mux.flush_pending();
                }
            }
        }
        loop {
            while let Some(frame) = ring_rx.try_pop() {
                mux.backpressure_mut().release_credit();
                route_join_frame(frame, &mut rt_ou, &mut rt_oi, &mut rt_3w, &mut stage1_forwarded, &mut saw_sentinel, &forward_stage1);
            }
            if mux.flush_pending() == 0 {
                break;
            }
        }
    }
    assert!(saw_sentinel, "did not observe sentinel commit from PG 16");

    // Seal EpochBarrier on all 3 Fjall-backed runtimes & verify Four Iron Ledgers!
    let empty_s = Arc::new(Schema::empty());
    for (label, rt) in [("rt_ou", &mut rt_ou), ("rt_oi", &mut rt_oi), ("rt_3w", &mut rt_3w)] {
        let barrier = DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 300, 0, 0, 1, rt.watermark_ts(), 1),
            Arc::clone(&empty_s),
        );
        rt.step_frame(barrier).unwrap_or_else(|e| panic!("{label} barrier failed: {e}"));
        rt.sealed_ledgers()[0].verify().unwrap_or_else(|e| panic!("{label} ledger failed: {e}"));
    }

    // Reconcile 2-table (orders x users) Z-set multiset vs live PG 16 SQL
    let mut ou_net: BTreeMap<(i64, i64, u64, String, String), i64> = BTreeMap::new();
    for (rb, zw) in rt_ou.committed_batches().iter().zip(rt_ou.committed_z_weights().iter()) {
        let oids = rb.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let uids = rb.column_by_name("user_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amts = rb.column_by_name("total_amt").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let unames = rb.column_by_name("u_uname").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let tiers = rb.column_by_name("u_tier").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        for i in 0..rb.num_rows() {
            let w = i64::from(zw.as_ref().map_or(1, |s| s[i]));
            let k = (oids.value(i), uids.value(i), amts.value(i).to_bits(), unames.value(i).to_string(), tiers.value(i).to_string());
            *ou_net.entry(k).or_insert(0) += w;
        }
    }
    ou_net.retain(|_, w| *w != 0);
    assert!(ou_net.values().all(|&w| w == 1), "ou_net weights must all be +1: {ou_net:?}");
    let pg_ou = qclient
        .query_rows("SELECT o.order_id, o.user_id, o.total_amt, u.uname, u.tier FROM public.orders o JOIN public.users u ON o.user_id = u.user_id ORDER BY o.order_id")
        .expect("pg_ou");
    let exp_ou: Vec<(i64, i64, u64, String, String)> = pg_ou.rows.iter().map(|r| {
        (
            std::str::from_utf8(r[0].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[1].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[2].as_deref().unwrap()).unwrap().parse::<f64>().unwrap().to_bits(),
            std::str::from_utf8(r[3].as_deref().unwrap()).unwrap().to_string(),
            std::str::from_utf8(r[4].as_deref().unwrap()).unwrap().to_string(),
        )
    }).collect();
    assert_eq!(ou_net.keys().cloned().collect::<Vec<_>>(), exp_ou, "2-table orders x users mismatch vs live PG SQL");

    // Reconcile direct 2-table (orders x order_items) Z-set multiset vs live PG 16 SQL
    let mut oi_net: BTreeMap<(i64, i64, u64, i64, String, i32), i64> = BTreeMap::new();
    for (rb, zw) in rt_oi.committed_batches().iter().zip(rt_oi.committed_z_weights().iter()) {
        let oids = rb.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let uids = rb.column_by_name("user_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amts = rb.column_by_name("total_amt").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let iids = rb.column_by_name("item_item_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let skus = rb.column_by_name("item_sku").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let qtys = rb.column_by_name("item_qty").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
        for i in 0..rb.num_rows() {
            let w = i64::from(zw.as_ref().map_or(1, |s| s[i]));
            let k = (oids.value(i), uids.value(i), amts.value(i).to_bits(), iids.value(i), skus.value(i).to_string(), qtys.value(i));
            *oi_net.entry(k).or_insert(0) += w;
        }
    }
    oi_net.retain(|_, w| *w != 0);
    assert!(oi_net.values().all(|&w| w == 1), "oi_net weights must all be +1: {oi_net:?}");
    let pg_oi = qclient
        .query_rows("SELECT o.order_id, o.user_id, o.total_amt, i.item_id, i.sku, i.qty FROM public.orders o JOIN public.order_items i ON o.order_id = i.order_id ORDER BY o.order_id, i.item_id")
        .expect("pg_oi");
    let exp_oi: Vec<(i64, i64, u64, i64, String, i32)> = pg_oi.rows.iter().map(|r| {
        (
            std::str::from_utf8(r[0].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[1].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[2].as_deref().unwrap()).unwrap().parse::<f64>().unwrap().to_bits(),
            std::str::from_utf8(r[3].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[4].as_deref().unwrap()).unwrap().to_string(),
            std::str::from_utf8(r[5].as_deref().unwrap()).unwrap().parse().unwrap(),
        )
    }).collect();
    assert_eq!(oi_net.keys().cloned().collect::<Vec<_>>(), exp_oi, "2-table orders x order_items mismatch vs live PG SQL");

    // Reconcile 3-table ((orders x users) x order_items) Z-set multiset vs live PG 16 SQL
    type Row3 = (i64, i64, u64, String, String, i64, String, i32);
    let mut w3_net: BTreeMap<Row3, i64> = BTreeMap::new();
    for (rb, zw) in rt_3w.committed_batches().iter().zip(rt_3w.committed_z_weights().iter()) {
        let oids = rb.column_by_name("order_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let uids = rb.column_by_name("user_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let amts = rb.column_by_name("total_amt").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let unames = rb.column_by_name("u_uname").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let tiers = rb.column_by_name("u_tier").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let iids = rb.column_by_name("item_item_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
        let skus = rb.column_by_name("item_sku").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let qtys = rb.column_by_name("item_qty").unwrap().as_any().downcast_ref::<Int32Array>().unwrap();
        for i in 0..rb.num_rows() {
            let w = i64::from(zw.as_ref().map_or(1, |s| s[i]));
            let k = (oids.value(i), uids.value(i), amts.value(i).to_bits(), unames.value(i).to_string(), tiers.value(i).to_string(), iids.value(i), skus.value(i).to_string(), qtys.value(i));
            *w3_net.entry(k).or_insert(0) += w;
        }
    }
    w3_net.retain(|_, w| *w != 0);
    assert!(w3_net.values().all(|&w| w == 1), "3-table net weights must all be +1: {w3_net:?}");
    let pg_3w = qclient
        .query_rows("SELECT o.order_id, o.user_id, o.total_amt, u.uname, u.tier, i.item_id, i.sku, i.qty FROM public.orders o JOIN public.users u ON o.user_id = u.user_id JOIN public.order_items i ON o.order_id = i.order_id ORDER BY o.order_id, i.item_id")
        .expect("pg_3w");
    let exp_3w: Vec<Row3> = pg_3w.rows.iter().map(|r| {
        (
            std::str::from_utf8(r[0].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[1].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[2].as_deref().unwrap()).unwrap().parse::<f64>().unwrap().to_bits(),
            std::str::from_utf8(r[3].as_deref().unwrap()).unwrap().to_string(),
            std::str::from_utf8(r[4].as_deref().unwrap()).unwrap().to_string(),
            std::str::from_utf8(r[5].as_deref().unwrap()).unwrap().parse().unwrap(),
            std::str::from_utf8(r[6].as_deref().unwrap()).unwrap().to_string(),
            std::str::from_utf8(r[7].as_deref().unwrap()).unwrap().parse().unwrap(),
        )
    }).collect();
    let got_3w: Vec<Row3> = w3_net.keys().cloned().collect();
    assert_eq!(got_3w, exp_3w, "3-table wide join mismatch vs live PG 16 SQL");
    assert_eq!(got_3w.len(), 3, "expected 3 surviving joined line-items (1002 on 101/Alice/vip, 1004 on 102/Alice/vip, 1003 on 103/Carol/silver)");

    // Commit net 3-table wide result into LocalIcebergV2Committer and verify Parquet readback
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
        Field::new("total_amt", DataType::Float64, false),
        Field::new("u_uname", DataType::Utf8View, false),
        Field::new("u_tier", DataType::Utf8View, false),
        Field::new("item_id", DataType::Int64, false),
        Field::new("item_sku", DataType::Utf8View, false),
        Field::new("item_qty", DataType::Int32, false),
    ]));
    let wide_batch = RecordBatch::try_new(
        wide_schema,
        vec![
            Arc::new(Int64Array::from(got_3w.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(got_3w.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(Float64Array::from(got_3w.iter().map(|r| f64::from_bits(r.2)).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(got_3w.iter().map(|r| r.3.as_str()).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(got_3w.iter().map(|r| r.4.as_str()).collect::<Vec<_>>())),
            Arc::new(Int64Array::from(got_3w.iter().map(|r| r.5).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(got_3w.iter().map(|r| r.6.as_str()).collect::<Vec<_>>())),
            Arc::new(Int32Array::from(got_3w.iter().map(|r| r.7).collect::<Vec<_>>())),
        ],
    )
    .expect("wide batch");
    let ice_dir = work.path().join("wide_3way_iceberg");
    let mut committer = LocalIcebergV2Committer::open_or_create(&ice_dir, "orders_users_items").expect("open iceberg");
    let receipt = committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_750_000_002_000, batches: &[wide_batch] })
        .expect("commit wide iceberg");
    assert_eq!(receipt.added_records, 3);
    let pq_rows: usize = read_parquet_file(&ice_dir.join(&receipt.data_file_path)).iter().map(|b| b.num_rows()).sum();
    assert_eq!(pq_rows, 3);

    repl.close().expect("close repl");
    qclient.close().expect("close qclient");
    println!("SCENARIO_3_MULTITABLE_JOIN_PASS=OK (2-table OU={}, 2-table OI={}, 3-table={})", exp_ou.len(), exp_oi.len(), got_3w.len());
}

fn route_join_frame(
    frame: DeltaBatch,
    rt_ou: &mut DeterministicRingRuntime,
    rt_oi: &mut DeterministicRingRuntime,
    rt_3w: &mut DeterministicRingRuntime,
    stage1_forwarded: &mut usize,
    saw_sentinel: &mut bool,
    forward_stage1: &impl Fn(&DeterministicRingRuntime, &mut DeterministicRingRuntime, &mut usize, i64),
) {
    if frame.envelope.kind != FrameKind::Data {
        return;
    }
    let wm = frame.envelope.watermark_ts;
    match frame.envelope.table_id {
        1 => {
            let uids = frame.payload.column_by_name("user_id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            if (0..uids.len()).any(|i| !uids.is_null(i) && uids.value(i) == 99) {
                *saw_sentinel = true;
                return;
            }
            for sub in scatter_batch_by_key_columns(frame, &["user_id"], 1).expect("scatter users") {
                rt_ou.step_frame(sub).expect("rt_ou users");
            }
            forward_stage1(rt_ou, rt_3w, stage1_forwarded, wm);
        }
        2 => {
            for sub in scatter_batch_by_key_columns(frame.clone(), &["user_id"], 2).expect("scatter orders by user_id") {
                rt_ou.step_frame(sub).expect("rt_ou orders");
            }
            forward_stage1(rt_ou, rt_3w, stage1_forwarded, wm);
            for sub in scatter_batch_by_key_columns(frame, &["order_id"], 2).expect("scatter orders by order_id") {
                rt_oi.step_frame(sub).expect("rt_oi orders");
            }
        }
        3 => {
            for sub in scatter_batch_by_key_columns(frame.clone(), &["order_id"], 3).expect("scatter items for oi") {
                rt_oi.step_frame(sub).expect("rt_oi items");
            }
            for sub in scatter_batch_by_key_columns(frame, &["order_id"], 3).expect("scatter items for 3w") {
                rt_3w.step_frame(sub).expect("rt_3w items");
            }
        }
        other => panic!("unexpected table_id {other}"),
    }
}

// ============================================================================
// Scenario 4: Slot-Free Offline Sharded PG Pull, Offline-vs-CDC Parity, & Parquet Historical Backfill
// ============================================================================

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine) and uv for PyIceberg"]
fn real_pg16_offline_batch_pull_cdc_parity_and_parquet_historical_backfill() {
    let pg = EphemeralPg16::start();
    pg.psql(
        "CREATE TABLE public.ledger (
            id BIGINT PRIMARY KEY,
            account TEXT,
            amount NUMERIC(14,2),
            updated_at TIMESTAMPTZ
        );
        INSERT INTO public.ledger VALUES
            (1, 'acct_a', 120.50, '2026-05-01 10:00:00+00'),
            (2, 'acct_b', 25.00,  '2026-05-15 10:00:00+00'),
            (3, 'acct_c', 'NaN'::numeric(14,2), '2026-06-01 00:00:00+00'),
            (4, 'acct_d', 500.75, '2026-06-05 12:30:00+00'),
            (5, 'acct_e', 88.25,  '2026-06-10 15:45:00+00'),
            (6, 'acct_f', 1000.00,'2026-06-20 08:00:00+00');",
    );
    // Verify ZERO logical replication slots exist for offline pull!
    assert_eq!(pg.psql("SELECT count(*) FROM pg_replication_slots;"), "0");

    let mut qclient = PgQueryClient::connect(&pg.repl_config()).expect("qclient");
    let tables = discover_database_tables(&mut qclient, Some(&["public"])).expect("discover");
    let ledger_tbl = tables.iter().find(|t| t.name == "ledger").expect("ledger table").clone();
    let ledger_schema = ledger_tbl.to_arrow_schema();
    assert_eq!(ledger_tbl.pk_columns, vec!["id"]);

    const ALIGNED_WM: i64 = 1_750_000_000_000_000;
    // Full sharded offline pull (chunk_rows=2 -> 3 chunks)
    let offline_qbs = fetch_table_deltaring_batches_offline(&mut qclient, &ledger_tbl, None, 2, 400, 1, 1, ALIGNED_WM)
        .expect("offline pull");
    assert_eq!(offline_qbs.len(), 3, "6 rows / chunk_rows=2 must yield 3 chunks");
    assert_eq!(offline_qbs.iter().map(|b| b.dlq_count()).sum::<usize>(), 1, "bounded NUMERIC 'NaN' must flag 1 ParseError DLQ row");

    // Incremental WHERE pull (updated_at >= 2026-06-01 -> ids 3, 4, 5, 6)
    let inc_batches = fetch_table_batches_offline(&mut qclient, &ledger_tbl, Some("updated_at >= '2026-06-01 00:00:00+00'"), 2)
        .expect("incremental offline pull");
    let inc_rows: usize = inc_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(inc_rows, 4, "expected 4 rows with updated_at >= 2026-06-01");

    let build_pipeline = || -> DeterministicRingRuntime {
        let filter = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec![],
            predicate: Some(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Cast {
                    expr: Box::new(DlqSafeExpr::Column("amount".into())),
                    target: CastTargetType::Float64,
                }),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(50.0))),
            }),
            projections: vec![
                NamedExpr { expr: DlqSafeExpr::Column("id".into()), alias: "id".into() },
                NamedExpr { expr: DlqSafeExpr::Column("account".into()), alias: "account".into() },
                NamedExpr { expr: DlqSafeExpr::Column("amount".into()), alias: "amount".into() },
                NamedExpr { expr: DlqSafeExpr::Column("updated_at".into()), alias: "updated_at".into() },
            ],
            table_id_filter: None,
        })
        .expect("filter");
        let dedup = PkDeduplicateUpsertCartridge::new(PkDeduplicateUpsertConfig {
            key_columns: vec!["id".into()],
            value_columns: vec![],
            weight_column: None,
            order_by_column: None,
            order_desc: false,
            state_ttl: None,
        })
        .expect("dedup");
        DeterministicRingRuntime::new(
            Some(SchemaEvolutionAligner::new(Arc::clone(&ledger_schema), 1).expect("aligner")),
            vec![Box::new(filter), Box::new(dedup)],
            None,
        )
    };

    // Execute Offline Pipeline
    let mut rt_offline = build_pipeline();
    for qb in offline_qbs {
        for sub in scatter_batch_by_key_columns(qb, &["id"], 1).expect("scatter offline") {
            rt_offline.step_frame(sub).expect("rt_offline step");
        }
    }
    rt_offline
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 400, 1, 0, 1, ALIGNED_WM, 1),
            Arc::clone(&ledger_schema),
        ))
        .expect("offline barrier");
    rt_offline.sealed_ledgers()[0].verify().expect("offline Four Iron Ledgers");
    assert_eq!(rt_offline.sealed_ledgers()[0].sink_committed_rows, 4);
    assert_eq!(rt_offline.sealed_ledgers()[0].filtered_rows, 1);
    assert_eq!(rt_offline.sealed_ledgers()[0].aux_dlq_rows, 1);

    // Now run equivalent CDC pipeline over the exact same data on mirror table public.ledger_cdc
    pg.psql(
        "CREATE TABLE public.ledger_cdc (
            id BIGINT PRIMARY KEY,
            account TEXT,
            amount NUMERIC(14,2),
            updated_at TIMESTAMPTZ
        );
        CREATE PUBLICATION pub_ledger_cdc FOR TABLE public.ledger_cdc;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_ledger_cdc', 'pgoutput');");
    let mut cdc_bridge = make_ready_bridge(400, 1, "public", "ledger_cdc", Arc::clone(&ledger_schema), vec!["id".into()]);
    let mut repl = PgReplicationClient::connect(&pg.repl_config()).expect("repl");
    repl.start_logical_replication("slot_ledger_cdc", 0, &["pub_ledger_cdc"]).expect("start repl");
    pg.psql(
        "INSERT INTO public.ledger_cdc VALUES
            (1, 'acct_a', 120.50, '2026-05-01 10:00:00+00'),
            (2, 'acct_b', 25.00,  '2026-05-15 10:00:00+00'),
            (3, 'acct_c', 'NaN'::numeric(14,2), '2026-06-01 00:00:00+00'),
            (4, 'acct_d', 500.75, '2026-06-05 12:30:00+00'),
            (5, 'acct_e', 88.25,  '2026-06-10 15:45:00+00'),
            (6, 'acct_f', 1000.00,'2026-06-20 08:00:00+00');",
    );

    let mut rt_cdc = build_pipeline();
    let deadline = Instant::now() + Duration::from_secs(12);
    while Instant::now() < deadline
        && (rt_cdc.committed_batches().iter().map(|b| b.num_rows()).sum::<usize>() < 4
            || rt_cdc.aux_dlq_batches().iter().map(|b| b.num_rows()).sum::<usize>() < 1)
    {
        let Some(raw) = repl.read_copy_data(Duration::from_millis(400)).expect("read") else {
            continue;
        };
        let step = cdc_bridge.on_copy_data(&raw).expect("cdc step");
        if let Some(reply) = step.status_reply {
            repl.send_standby_status_update(&reply).expect("status reply");
        }
        for mut frame in step.frames {
            frame.envelope.watermark_ts = ALIGNED_WM;
            if frame.envelope.kind == FrameKind::Data {
                for sub in scatter_batch_by_key_columns(frame, &["id"], 1).expect("scatter cdc") {
                    rt_cdc.step_frame(sub).expect("rt_cdc step");
                }
            }
        }
    }
    rt_cdc
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 400, 1, 0, 1, ALIGNED_WM, 1),
            Arc::clone(&ledger_schema),
        ))
        .expect("cdc barrier");
    rt_cdc.sealed_ledgers()[0].verify().expect("cdc Four Iron Ledgers");

    // Prove 100% exact Offline-vs-CDC parity!
    let extract_ledger_rows = |batches: &[RecordBatch]| -> Vec<(i64, String, i128, i64)> {
        let mut out = Vec::new();
        for rb in batches {
            let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            let accts = rb.column_by_name("account").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            let amts = rb.column_by_name("amount").unwrap().as_any().downcast_ref::<Decimal128Array>().unwrap();
            let ts = rb.column_by_name("updated_at").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
            for i in 0..rb.num_rows() {
                out.push((ids.value(i), accts.value(i).to_string(), amts.value(i), ts.value(i)));
            }
        }
        out.sort_by_key(|r| r.0);
        out
    };
    let offline_rows = extract_ledger_rows(rt_offline.committed_batches());
    let cdc_rows = extract_ledger_rows(rt_cdc.committed_batches());
    assert_eq!(offline_rows, cdc_rows, "Offline SQL pull vs PG WAL CDC must be 100% identical!");
    assert_eq!(rt_offline.sealed_ledgers()[0].aux_dlq_rows, rt_cdc.sealed_ledgers()[0].aux_dlq_rows);
    assert_eq!(rt_offline.sealed_ledgers()[0].filtered_rows, rt_cdc.sealed_ledgers()[0].filtered_rows);

    // Tear down PG container before local Parquet historical backfill & PyIceberg check
    repl.close().expect("close repl");
    qclient.close().expect("close qclient");
    drop(pg);

    // Commit Snapshot v1 to LocalIcebergV2Committer
    let work = ScopedTempDir::new("s4_offline_backfill_iceberg");
    let ice_dir = work.path().join("ledger_iceberg");
    let mut committer = LocalIcebergV2Committer::open_or_create(&ice_dir, "ledger").expect("open iceberg");
    let r1 = committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 1,
            committed_at_ms: 1_750_000_010_000,
            batches: rt_offline.committed_batches(),
        })
        .expect("commit snapshot v1");
    assert_eq!(r1.metadata_version, 1);
    assert_eq!(r1.added_records, 4);

    // Offline Parquet Historical Backfill: read v1 Parquet from disk -> recompute in DeterministicRingRuntime -> commit v2!
    let hist_batches = read_parquet_file(&ice_dir.join(&r1.data_file_path));
    let recompute_op = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
        pruned_columns: vec![],
        predicate: None,
        projections: vec![
            NamedExpr { expr: DlqSafeExpr::Column("id".into()), alias: "id".into() },
            NamedExpr { expr: DlqSafeExpr::Column("account".into()), alias: "account".into() },
            NamedExpr { expr: DlqSafeExpr::Column("amount".into()), alias: "amount".into() },
            NamedExpr { expr: DlqSafeExpr::Column("updated_at".into()), alias: "updated_at".into() },
            NamedExpr {
                expr: DlqSafeExpr::Binary {
                    left: Box::new(DlqSafeExpr::Cast {
                        expr: Box::new(DlqSafeExpr::Column("amount".into())),
                        target: CastTargetType::Float64,
                    }),
                    op: BinaryOp::Mul,
                    right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(1.1))),
                },
                alias: "recomputed_usd".into(),
            },
        ],
        table_id_filter: None,
    })
    .expect("recompute op");
    let mut rt_backfill = DeterministicRingRuntime::new(None, vec![Box::new(recompute_op)], None);
    for rb in hist_batches {
        let env = FrameEnvelope::new_data(401, 1, 0, 2, ALIGNED_WM + 1000, 1, rb.num_rows() as u32);
        let qb = DeltaBatch::try_new(env, rb, None, None).expect("hist qb");
        rt_backfill.step_frame(qb).expect("backfill step");
    }
    rt_backfill
        .step_frame(DeltaBatch::new_control(
            FrameEnvelope::new_control(FrameKind::EpochBarrier, 401, 1, 0, 2, ALIGNED_WM + 1000, 1),
            Arc::clone(&ledger_schema),
        ))
        .expect("backfill barrier");
    rt_backfill.sealed_ledgers()[0].verify().expect("backfill Four Iron Ledgers");

    let r2 = committer
        .commit_epoch(&IcebergCommitRequest {
            epoch_id: 2,
            committed_at_ms: 1_750_000_020_000,
            batches: rt_backfill.committed_batches(),
        })
        .expect("commit snapshot v2");
    assert_eq!(r2.metadata_version, 2);
    assert_eq!(r2.added_records, 4);

    // Verify Snapshot v2 via PyIceberg (including schema evolution adding recomputed_usd!)
    let uv_cache = std::env::var("DELTARING_UV_CACHE_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| work.path().join("uv_cache"));
    let py_script = r#"
import pathlib, sys
import pyarrow as pa
from pyiceberg.table import StaticTable

v2_meta = pathlib.Path(sys.argv[1]) / "metadata" / "v2.metadata.json"
try:
    tbl = StaticTable.from_metadata(v2_meta.as_uri())
    arr = tbl.scan().to_arrow()
except OSError as e:
    if sys.platform == "win32" and (getattr(e, "winerror", None) == 123 or "WinError 123" in str(e)):
        tbl = StaticTable.from_metadata(v2_meta.as_uri(), properties={"py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO"})
        arr = tbl.scan().to_arrow()
    else:
        raise

assert len(tbl.metadata.snapshots) == 2
assert arr.num_rows == 8, f"expected 8 total rows across v1+v2, got {arr.num_rows}"
recomp = [v for v in arr.column("recomputed_usd").to_pylist() if v is not None]
assert len(recomp) == 4 and abs(max(recomp) - 1100.0) < 1e-6, f"unexpected recomputed_usd={recomp}"
print("SCENARIO_4_OFFLINE_PARITY_AND_BACKFILL_PASS=OK")
"#;
    let out = Command::new("uv")
        .args([
            "run",
            "--cache-dir",
            uv_cache.to_str().unwrap(),
            "--with",
            "pyarrow",
            "--with",
            "pyiceberg",
            "python",
            "-c",
            py_script,
            ice_dir.to_str().unwrap(),
        ])
        .output()
        .expect("uv run scenario 4");
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    println!("{stdout}");
    assert!(out.status.success(), "Scenario 4 PyIceberg failed:\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
    assert!(stdout.contains("SCENARIO_4_OFFLINE_PARITY_AND_BACKFILL_PASS=OK"));
}

// ============================================================================
// Scenario 5: Whole-DB Sync (FOR ALL TABLES, public + biz, 10+ Tables, Live CREATE TABLE, Per-Table Iceberg)
// ============================================================================

#[test]
#[ignore = "requires local Docker daemon (postgres:16-alpine)"]
fn real_pg16_whole_database_sync_for_all_tables_multishema_dynamic_ddl_and_per_table_iceberg() {
    let pg = EphemeralPg16::start();
    pg.psql(
        "CREATE SCHEMA biz;

        CREATE TABLE public.t01_customers (id BIGINT PRIMARY KEY, name TEXT, active BOOLEAN);
        CREATE TABLE public.t02_invoices  (id BIGINT PRIMARY KEY, amt NUMERIC(12,2), issued_on DATE);
        CREATE TABLE public.t03_sessions  (id BIGINT PRIMARY KEY, token UUID, created_at TIMESTAMPTZ);
        CREATE TABLE public.t04_metrics   (id BIGINT PRIMARY KEY, small_v SMALLINT, val DOUBLE PRECISION);
        CREATE TABLE public.t05_blobs     (id BIGINT PRIMARY KEY, raw BYTEA, note TEXT);

        CREATE TABLE biz.t06_events       (id BIGINT PRIMARY KEY, payload JSONB, ts TIMESTAMPTZ);
        CREATE TABLE biz.t07_schedules    (id BIGINT PRIMARY KEY, start_at TIME, label TEXT);
        CREATE TABLE biz.t08_tags         (id BIGINT PRIMARY KEY, scores INT4[], tags TEXT[]);
        CREATE TABLE biz.t09_composite    (tenant TEXT NOT NULL, seq BIGINT NOT NULL, val NUMERIC(10,4), PRIMARY KEY (tenant, seq));
        CREATE TABLE biz.t10_audit        (id BIGINT PRIMARY KEY, actor TEXT, detail TEXT);

        CREATE PUBLICATION pub_all FOR ALL TABLES;",
    );
    pg.psql("SELECT pg_create_logical_replication_slot('slot_all', 'pgoutput');");

    let mut qclient = PgQueryClient::connect(&pg.repl_config()).expect("qclient");
    let discovered = discover_database_tables(&mut qclient, Some(&["public", "biz"])).expect("discover 10 tables");
    assert_eq!(discovered.len(), 10, "expected 10 discovered tables across public + biz");
    let comp = discovered.iter().find(|t| t.name == "t09_composite").unwrap();
    assert_eq!(comp.pk_columns, vec!["tenant", "seq"]);

    let (ring_tx, mut ring_rx) = create_spsc_ring(1024);
    let quota = Arc::new(AtomicQuotaTracker::new(64 * 1024 * 1024));
    let bp = CreditBackpressureController::new(quota, Some(Arc::new(MemStateStore::new())), 512);
    let mut mux = MultiTableWalMultiplexer::new(bp, ring_tx, IDLE_SOURCE_LEASE_MS)
        .with_auto_register(AutoRegisterPolicy::new(500, 100).with_schema_filter(vec!["public".into(), "biz".into()]));

    for (idx, tbl) in discovered.iter().enumerate() {
        let tid = (idx + 1) as u32;
        let bridge = make_ready_bridge(500, tid, &tbl.namespace, &tbl.name, tbl.to_arrow_schema(), tbl.pk_columns.clone());
        mux.register_table(
            TableRegistration {
                table_id: tid,
                namespace: tbl.namespace.clone(),
                name: tbl.name.clone(),
                rel_id: Some(tbl.rel_oid),
                bridge,
            },
            0,
        )
        .expect("register table");
    }
    assert_eq!(mux.table_count(), 10);

    let mut repl = PgReplicationClient::connect(&pg.repl_config()).expect("repl");
    repl.start_logical_replication("slot_all", 0, &["pub_all"]).expect("start repl");

    // 1. Writes across all 10 tables (2 rows each = 20 rows)
    pg.psql(
        "INSERT INTO public.t01_customers VALUES (1, 'Alice', true), (2, 'Bob', false);
         INSERT INTO public.t02_invoices  VALUES (1, 100.25, '2026-01-15'), (2, 250.00, '2026-02-20');
         INSERT INTO public.t03_sessions  VALUES (1, '550e8400-e29b-41d4-a716-446655440001'::uuid, '2026-03-01 01:00:00+00'), (2, '550e8400-e29b-41d4-a716-446655440002'::uuid, '2026-03-01 02:00:00+00');
         INSERT INTO public.t04_metrics   VALUES (1, 12, 1.5), (2, -7, 99.25);
         INSERT INTO public.t05_blobs     VALUES (1, E'\\\\xdeadbeef', 'b1'), (2, E'\\\\x00ff', 'b2');
         INSERT INTO biz.t06_events       VALUES (1, '{\"k\":\"v1\"}'::jsonb, '2026-04-01 10:00:00+00'), (2, '{\"k\":\"v2\"}'::jsonb, '2026-04-01 11:00:00+00');
         INSERT INTO biz.t07_schedules    VALUES (1, '09:30:00', 'open'), (2, '16:00:00.5', 'close');
         INSERT INTO biz.t08_tags         VALUES (1, ARRAY[10,20], ARRAY['alpha','beta']), (2, ARRAY[30], ARRAY['gamma']);
         INSERT INTO biz.t09_composite    VALUES ('t1', 1, 12.3456), ('t1', 2, 99.0001);
         INSERT INTO biz.t10_audit        VALUES (1, 'sys', 'boot'), (2, 'ops', 'check');",
    );

    // 2. Single cross-schema atomic transaction touching 4 tables across public & biz (+4 rows)
    pg.psql(
        "BEGIN;
         INSERT INTO public.t01_customers VALUES (3, 'Carol', true);
         INSERT INTO public.t02_invoices  VALUES (3, 777.77, '2026-05-05');
         INSERT INTO biz.t06_events       VALUES (3, '{\"atomic\":true}'::jsonb, '2026-05-05 12:00:00+00');
         INSERT INTO biz.t10_audit        VALUES (3, 'tx_coord', 'cross_schema_atomic');
         COMMIT;",
    );

    // 3. Mid-stream live CREATE TABLE + INSERT in biz schema -> MUST auto-register with zero restart! (+2 rows)
    pg.psql(
        "CREATE TABLE biz.dynamic_events (
            id BIGINT PRIMARY KEY,
            kind TEXT,
            payload JSONB,
            ts TIMESTAMPTZ
        );
        INSERT INTO biz.dynamic_events VALUES
            (1, 'launch', '{\"v\": 1}'::jsonb, '2026-07-01 12:00:00+00'),
            (2, 'scale',  '{\"v\": 2}'::jsonb, '2026-07-01 12:05:00+00');",
    );

    // Expected total rows across all 11 tables = 20 + 4 + 2 = 26 rows
    let mut batches_by_tid: BTreeMap<u32, Vec<RecordBatch>> = BTreeMap::new();
    let mut total_rows = 0usize;
    let mut now_ms = 10u64;
    let deadline = Instant::now() + Duration::from_secs(20);

    let drain_ring = |ring_rx: &mut deltaring_ring::RingConsumer,
                          mux: &mut MultiTableWalMultiplexer,
                          batches_by_tid: &mut BTreeMap<u32, Vec<RecordBatch>>,
                          total_rows: &mut usize| {
        loop {
            while let Some(frame) = ring_rx.try_pop() {
                mux.backpressure_mut().release_credit();
                if frame.envelope.kind == FrameKind::Data && frame.num_rows() > 0 {
                    *total_rows += frame.num_rows();
                    batches_by_tid.entry(frame.envelope.table_id).or_default().push(frame.payload);
                }
            }
            if mux.flush_pending() == 0 {
                break;
            }
        }
    };

    while Instant::now() < deadline && total_rows < 26 {
        let Some(raw) = repl.read_copy_data(Duration::from_millis(400)).expect("read") else {
            continue;
        };
        now_ms += 10;
        loop {
            match mux.on_copy_data(&raw, now_ms).expect("mux ingest") {
                IngestOutcome::Keepalive { status_reply: Some(reply), .. } => {
                    repl.send_standby_status_update(&reply).expect("status reply");
                    break;
                }
                IngestOutcome::Keepalive { status_reply: None, .. } | IngestOutcome::Ingested { .. } => break,
                IngestOutcome::BackpressurePaused { .. } => {
                    drain_ring(&mut ring_rx, &mut mux, &mut batches_by_tid, &mut total_rows);
                }
            }
        }
        drain_ring(&mut ring_rx, &mut mux, &mut batches_by_tid, &mut total_rows);
    }

    assert_eq!(mux.table_count(), 11, "expected 10 pre-registered + 1 dynamically auto-registered table");
    assert_eq!(mux.table_name(100), Some(("biz", "dynamic_events")), "biz.dynamic_events must auto-register at tid=100");
    assert_eq!(batches_by_tid.len(), 11, "every one of the 11 tables must have captured batches");
    assert_eq!(total_rows, 26, "expected exact 26 total rows across all 11 tables");

    // Commit each of the 11 tables into its own LocalIcebergV2Committer & reconcile 100% against live PG 16!
    let work = ScopedTempDir::new("s5_wholedb_11_iceberg_tables");
    let mut all_tables = mux.registered_tables();
    all_tables.sort_by_key(|t| t.0);
    assert_eq!(all_tables.len(), 11);

    for (tid, ns, name) in &all_tables {
        let tbl_batches = batches_by_tid.get(tid).unwrap_or_else(|| panic!("missing batches for {ns}.{name}"));
        let ice_dir = work.path().join(format!("{ns}__{name}"));
        let mut committer = LocalIcebergV2Committer::open_or_create(&ice_dir, format!("{ns}_{name}")).expect("open iceberg");
        let receipt = committer
            .commit_epoch(&IcebergCommitRequest {
                epoch_id: 1,
                committed_at_ms: 1_750_000_030_000,
                batches: tbl_batches,
            })
            .unwrap_or_else(|e| panic!("Iceberg commit failed for {ns}.{name}: {e}"));

        // Read back committed Parquet and reconcile row counts & PKs against live PG 16!
        let pq_batches = read_parquet_file(&ice_dir.join(&receipt.data_file_path));
        let pq_count: usize = pq_batches.iter().map(|b| b.num_rows()).sum();

        if name == "t09_composite" {
            let mut ice_keys: Vec<(String, i64)> = Vec::new();
            for b in &pq_batches {
                let col = b.column_by_name("tenant").unwrap();
                let seqs = b.column_by_name("seq").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..b.num_rows() {
                    let tenant_str = if let Some(sv) = col.as_any().downcast_ref::<StringViewArray>() {
                        sv.value(i).to_string()
                    } else {
                        col.as_any().downcast_ref::<StringArray>().expect("tenant Utf8/Utf8View").value(i).to_string()
                    };
                    ice_keys.push((tenant_str, seqs.value(i)));
                }
            }
            ice_keys.sort();
            let pg_res = qclient.query_rows("SELECT tenant, seq FROM biz.t09_composite ORDER BY tenant, seq").unwrap();
            let pg_keys: Vec<(String, i64)> = pg_res.rows.iter().map(|r| {
                (
                    std::str::from_utf8(r[0].as_deref().unwrap()).unwrap().to_string(),
                    std::str::from_utf8(r[1].as_deref().unwrap()).unwrap().parse().unwrap(),
                )
            }).collect();
            assert_eq!(ice_keys, pg_keys, "PK reconciliation mismatch on biz.t09_composite");
        } else {
            let mut ice_ids: Vec<i64> = Vec::new();
            for b in &pq_batches {
                let ids = b.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
                for i in 0..b.num_rows() {
                    ice_ids.push(ids.value(i));
                }
            }
            ice_ids.sort_unstable();
            let pg_res = qclient.query_rows(&format!("SELECT id FROM \"{ns}\".\"{name}\" ORDER BY id")).unwrap();
            let pg_ids: Vec<i64> = pg_res.rows.iter().map(|r| {
                std::str::from_utf8(r[0].as_deref().unwrap()).unwrap().parse().unwrap()
            }).collect();
            assert_eq!(pq_count, pg_ids.len(), "row count mismatch on {ns}.{name}");
            assert_eq!(ice_ids, pg_ids, "PK reconciliation mismatch on {ns}.{name}");
        }
    }

    repl.close().expect("close repl");
    qclient.close().expect("close qclient");
    println!("SCENARIO_5_WHOLEDB_11_TABLES_PASS=OK");
}
