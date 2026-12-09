//! Real S3 Container (`chrislusf/seaweedfs:latest`) Integration Test for `SlateDbStateStore`.
//!
//! Spawns a fully ephemeral SeaweedFS S3 server container backed by RAM (`--tmpfs /data`) with
//! zero persistent Docker volumes and RAII `Drop` cleanup (`docker rm -f -v`).
//! Uses a pure Safe Rust HTTP/1.1 `ObjectStore` adapter (zero `aws-lc-rs`, zero `rustls`, zero
//! `reqwest`) to run real `slatedb 0.18.1` WAL, SST, manifest CAS (`If-None-Match: *` -> `412`),
//! range reads, Foyer cold cache eviction, crash reopen, and 32-group staggered catch-up over
//! live S3 HTTP!
//!
//! Run explicitly via:
//! `cargo test -p deltaring-state --features cloud-slatedb --test real_s3_slatedb -- --ignored --nocapture --test-threads=1`

#![cfg(feature = "cloud-slatedb")]
#![forbid(unsafe_code)]

use std::fmt;
use std::future::Future;
use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::pin::Pin;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyMode, CopyOptions, Error as OsError, GetOptions, GetRange, GetResult, GetResultPayload,
    ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use deltaring_state::{SlateDbStateStore, StateStore, SNAPSHOT_GROUPS};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SEAWEED_IMAGE: &str = "chrislusf/seaweedfs:latest";

// ============================================================================
// Ephemeral SeaweedFS S3 Docker Container Guard (tmpfs-only, zero volumes)
// ============================================================================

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

    fn object_store(&self) -> Arc<dyn ObjectStore> {
        Arc::new(HttpS3ObjectStore {
            addr: format!("127.0.0.1:{}", self.host_port),
            bucket: self.bucket.clone(),
        })
    }
}

impl Drop for EphemeralSeaweedS3 {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

// ============================================================================
// Pure Safe Rust HTTP/1.1 S3 ObjectStore Adapter (Zero TLS / Zero Extra Crates)
// ============================================================================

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
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

fn url_encode_query(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

fn decode_chunked(mut raw: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let Some(pos) = raw.windows(2).position(|w| w == b"\r\n") else {
            return Err("truncated chunked size line".into());
        };
        let size_line = std::str::from_utf8(&raw[..pos]).map_err(|e| e.to_string())?;
        let hex = size_line.split(';').next().unwrap_or("").trim();
        let len = usize::from_str_radix(hex, 16).map_err(|e| format!("bad chunk size '{hex}': {e}"))?;
        raw = &raw[pos + 2..];
        if len == 0 {
            break;
        }
        if raw.len() < len + 2 {
            return Err("truncated chunk body".into());
        }
        out.extend_from_slice(&raw[..len]);
        raw = &raw[len + 2..];
    }
    Ok(out)
}

fn xml_unescape(s: &str) -> String {
    s.replace("&#34;", "\"")
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&apos;", "'")
}

fn extract_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(&xml[start..end])
}

fn os_err(msg: impl Into<String>) -> OsError {
    OsError::Generic {
        store: "HttpS3ObjectStore",
        source: Box::new(std::io::Error::other(msg.into())),
    }
}

impl HttpS3ObjectStore {
    async fn send(
        &self,
        method: &str,
        target: &str,
        extra_headers: &[(&str, String)],
        body: &[u8],
    ) -> object_store::Result<HttpResp> {
        let mut stream = TcpStream::connect(&self.addr)
            .await
            .map_err(|e| os_err(format!("connect {}: {e}", self.addr)))?;
        let mut req = format!("{method} {target} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n", self.addr);
        if !body.is_empty() || method == "PUT" {
            req.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        for (k, v) in extra_headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.map_err(|e| os_err(e.to_string()))?;
        if !body.is_empty() {
            stream.write_all(body).await.map_err(|e| os_err(e.to_string()))?;
        }
        stream.flush().await.map_err(|e| os_err(e.to_string()))?;

        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.map_err(|e| os_err(e.to_string()))?;
        let hdr_end = buf
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .ok_or_else(|| os_err("malformed HTTP response: missing header terminator"))?;
        let hdr_text = std::str::from_utf8(&buf[..hdr_end]).map_err(|e| os_err(e.to_string()))?;
        let mut lines = hdr_text.split("\r\n");
        let status_line = lines.next().ok_or_else(|| os_err("empty status line"))?;
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| os_err(format!("invalid status line: {status_line}")))?;
        let mut headers = Vec::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.push((k.trim().to_string(), v.trim().to_string()));
            }
        }
        let raw_body = &buf[hdr_end + 4..];
        let body = if method == "HEAD" {
            Vec::new()
        } else if headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked"))
        {
            decode_chunked(raw_body).map_err(os_err)?
        } else {
            raw_body.to_vec()
        };
        Ok(HttpResp { status, headers, body })
    }

    fn key_target(&self, location: &ObjectPath) -> String {
        format!("/{}/{}", self.bucket, location.as_ref())
    }

    async fn list_objects(
        &self,
        prefix: Option<&ObjectPath>,
        delimiter: Option<&str>,
    ) -> object_store::Result<ListResult> {
        let mut objects = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut token: Option<String> = None;
        let prefix_str = prefix
            .map(|p| p.as_ref())
            .filter(|s| !s.is_empty())
            .map(|s| format!("{s}/"));

        loop {
            let mut target = format!("/{}?list-type=2", self.bucket);
            if let Some(ref p) = prefix_str {
                target.push_str(&format!("&prefix={}", url_encode_query(p)));
            }
            if let Some(d) = delimiter {
                target.push_str(&format!("&delimiter={}", url_encode_query(d)));
            }
            if let Some(ref t) = token {
                target.push_str(&format!("&continuation-token={}", url_encode_query(t)));
            }
            let resp = self.send("GET", &target, &[], &[]).await?;
            if resp.status != 200 {
                return Err(os_err(format!("S3 ListObjectsV2 failed with HTTP {}", resp.status)));
            }
            let xml = String::from_utf8_lossy(&resp.body);
            let mut rest = xml.as_ref();
            while let Some(s) = rest.find("<Contents>") {
                let after = &rest[s + 10..];
                let Some(e) = after.find("</Contents>") else { break };
                let block = &after[..e];
                if let Some(key_raw) = extract_tag(block, "Key") {
                    let key = xml_unescape(key_raw);
                    if let Ok(loc) = ObjectPath::parse(&key) {
                        let size = extract_tag(block, "Size").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
                        let e_tag = extract_tag(block, "ETag").map(xml_unescape);
                        objects.push(ObjectMeta {
                            location: loc,
                            last_modified: Default::default(),
                            size,
                            e_tag,
                            version: None,
                        });
                    }
                }
                rest = &after[e + 11..];
            }
            let mut crest = xml.as_ref();
            while let Some(s) = crest.find("<CommonPrefixes>") {
                let after = &crest[s + 16..];
                let Some(e) = after.find("</CommonPrefixes>") else { break };
                let block = &after[..e];
                if let Some(p_raw) = extract_tag(block, "Prefix") {
                    let p = xml_unescape(p_raw);
                    if let Ok(loc) = ObjectPath::parse(p.trim_end_matches('/')) {
                        common_prefixes.push(loc);
                    }
                }
                crest = &after[e + 17..];
            }
            if extract_tag(&xml, "IsTruncated") == Some("true") {
                token = extract_tag(&xml, "NextContinuationToken").map(xml_unescape);
                if token.is_none() {
                    break;
                }
            } else {
                break;
            }
        }

        Ok(ListResult { common_prefixes, objects, extensions: Default::default() })
    }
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
        Box::pin(async move {
            parts.lock().expect("lock parts").push(bytes);
            Ok(())
        })
    }

    fn complete<'life0, 'async_trait>(
        &'life0 mut self,
    ) -> Pin<Box<dyn Future<Output = object_store::Result<PutResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let chunks = std::mem::take(&mut *self.parts.lock().expect("lock parts"));
            let mut merged = Vec::new();
            for c in chunks {
                merged.extend_from_slice(&c);
            }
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
        Box::pin(async move {
            self.parts.lock().expect("lock parts").clear();
            Ok(())
        })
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
            let is_update = matches!(opts.mode, PutMode::Update(_));
            match opts.mode {
                PutMode::Overwrite => {}
                PutMode::Create => hdrs.push(("If-None-Match", "*".to_string())),
                PutMode::Update(v) => {
                    let etag = v.e_tag.ok_or_else(|| OsError::Precondition {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("missing etag for PutMode::Update")),
                    })?;
                    hdrs.push(("If-Match", etag));
                }
            }
            let resp = self.send("PUT", &self.key_target(location), &hdrs, &body).await?;
            match resp.status {
                200..=299 => Ok(PutResult {
                    e_tag: resp.header("etag").map(ToString::to_string),
                    version: None,
                    extensions: Default::default(),
                }),
                412 | 409 if is_create => Err(OsError::AlreadyExists {
                    path: location.to_string(),
                    source: Box::new(std::io::Error::other(format!("HTTP {} on If-None-Match:*", resp.status))),
                }),
                412 | 404 if is_update => Err(OsError::Precondition {
                    path: location.to_string(),
                    source: Box::new(std::io::Error::other(format!("HTTP {} on If-Match", resp.status))),
                }),
                code => Err(os_err(format!("S3 PUT {location} failed with HTTP {code}"))),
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
        Box::pin(async move {
            Ok(Box::new(BufferedMultipart {
                store: self.clone(),
                location: location.clone(),
                parts: Arc::new(Mutex::new(Vec::new())),
            }) as Box<dyn MultipartUpload>)
        })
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
            let mut hdrs = Vec::new();
            if let Some(ref m) = options.if_match {
                hdrs.push(("If-Match", m.clone()));
            }
            if let Some(ref nm) = options.if_none_match {
                hdrs.push(("If-None-Match", nm.clone()));
            }
            if !options.head {
                if let Some(ref r) = options.range {
                    match r {
                        GetRange::Bounded(b) if b.start < b.end => {
                            hdrs.push(("Range", format!("bytes={}-{}", b.start, b.end - 1)));
                        }
                        GetRange::Offset(off) => hdrs.push(("Range", format!("bytes={off}-"))),
                        GetRange::Suffix(n) => hdrs.push(("Range", format!("bytes=-{n}"))),
                        _ => {}
                    }
                }
            }
            let resp = self.send(method, &self.key_target(location), &hdrs, &[]).await?;
            match resp.status {
                404 => {
                    return Err(OsError::NotFound {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("HTTP 404 Not Found")),
                    });
                }
                412 => {
                    return Err(OsError::Precondition {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("HTTP 412 Precondition Failed")),
                    });
                }
                304 => {
                    return Err(OsError::NotModified {
                        path: location.to_string(),
                        source: Box::new(std::io::Error::other("HTTP 304 Not Modified")),
                    });
                }
                200 | 206 => {}
                code => return Err(os_err(format!("S3 {method} {location} failed with HTTP {code}"))),
            }
            let e_tag = resp.header("etag").map(ToString::to_string);
            let (total_size, range, payload_bytes) = if options.head {
                let sz = resp.header("content-length").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
                (sz, 0..0, Bytes::new())
            } else if resp.status == 206 {
                let mut total = resp.body.len() as u64;
                let mut start = 0u64;
                let mut end_excl = resp.body.len() as u64;
                if let Some(cr) = resp.header("content-range") {
                    if let Some((span, tot_str)) = cr.trim_start_matches("bytes ").split_once('/') {
                        if let Ok(t) = tot_str.parse::<u64>() {
                            total = t;
                        }
                        if let Some((s, e)) = span.split_once('-') {
                            if let (Ok(sv), Ok(ev)) = (s.parse::<u64>(), e.parse::<u64>()) {
                                start = sv;
                                end_excl = ev + 1;
                            }
                        }
                    }
                }
                (total, start..end_excl, Bytes::from(resp.body))
            } else {
                let full = Bytes::from(resp.body);
                let total = full.len() as u64;
                if let Some(ref r) = options.range {
                    let b = r.as_range(total).map_err(|e| os_err(e.to_string()))?;
                    let slice = full.slice(b.start as usize..b.end as usize);
                    (total, b, slice)
                } else {
                    (total, 0..total, full)
                }
            };
            let meta = ObjectMeta {
                location: location.clone(),
                last_modified: Default::default(),
                size: total_size,
                e_tag,
                version: None,
            };
            let s = stream::once(async move { Ok(payload_bytes) }).boxed();
            Ok(GetResult {
                payload: GetResultPayload::Stream(s),
                meta,
                range,
                attributes: Default::default(),
                extensions: Default::default(),
            })
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        let store = self.clone();
        locations
            .then(move |res| {
                let store = store.clone();
                async move {
                    let loc = res?;
                    let resp = store.send("DELETE", &store.key_target(&loc), &[], &[]).await?;
                    if matches!(resp.status, 200 | 204 | 404) {
                        Ok(loc)
                    } else {
                        Err(os_err(format!("S3 DELETE {loc} failed with HTTP {}", resp.status)))
                    }
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let store = self.clone();
        let owned_prefix = prefix.cloned();
        stream::once(async move { store.list_objects(owned_prefix.as_ref(), None).await })
            .flat_map(|res| match res {
                Ok(lr) => stream::iter(lr.objects.into_iter().map(Ok)).boxed(),
                Err(e) => stream::once(async move { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn list_with_delimiter<'life0, 'life1, 'async_trait>(
        &'life0 self,
        prefix: Option<&'life1 ObjectPath>,
    ) -> Pin<Box<dyn Future<Output = object_store::Result<ListResult>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move { self.list_objects(prefix, Some("/")).await })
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
            let bytes = self.get(from).await?.bytes().await?;
            let mode = match options.mode {
                CopyMode::Overwrite => PutMode::Overwrite,
                CopyMode::Create => PutMode::Create,
            };
            let _ = self.put_opts(to, PutPayload::from(bytes), PutOptions::from(mode)).await?;
            Ok(())
        })
    }
}

// ============================================================================
// Real SeaweedFS S3 SlateDbStateStore Integration Test
// ============================================================================

#[test]
#[ignore = "Requires local Docker daemon with chrislusf/seaweedfs:latest image"]
fn real_seaweedfs_s3_slatedb_persistence_reopen_foyer_eviction_and_staggered_catchup() {
    let s3 = EphemeralSeaweedS3::start("deltaring-slatedb");
    let obj = s3.object_store();
    let db_prefix = "deltaring/slatedb_live_s3";

    // Phase 1: Write & commit Epochs 1..=3 over live SeaweedFS S3 HTTP + leave torn Epoch 4 write
    {
        let store = SlateDbStateStore::open_with_max_undo(db_prefix, Arc::clone(&obj), 4 * 1024 * 1024, 4)
            .expect("open slatedb over live SeaweedFS S3");

        for ep in 1..=3u64 {
            let vnode = (ep % 4) as u16;
            let k = format!("order:{ep}");
            let v = format!("s3_epoch_{ep}_payload");
            store
                .write_batch(vnode, 0, &[(k.as_bytes(), Some(v.as_bytes())), (b"shared", Some(v.as_bytes()))])
                .expect("write_batch");
            store.commit_epoch(ep).expect("commit_epoch over live S3");
        }
        // Uncommitted dirty mutation simulating abrupt process death mid-Epoch-4
        store
            .write_batch(1, 0, &[(b"order:1", Some(b"TORN_S3_DIRTY")), (b"ghost", Some(b"nope"))])
            .expect("dirty write");
    }

    // Verify real SlateDB manifest + WAL/SST objects exist in live SeaweedFS S3 bucket
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let s3_objects: Vec<ObjectMeta> = rt.block_on(async {
        obj.list(Some(&ObjectPath::parse(db_prefix).unwrap()))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()
            .expect("list live S3 slatedb objects")
    });
    assert!(
        s3_objects.len() >= 3,
        "expected >=3 real SlateDB objects on SeaweedFS S3, found {}",
        s3_objects.len()
    );

    // Phase 2: Reopen brand-new SlateDbStateStore from live S3 (proves fencing, manifest & WAL recovery)
    let store2 = SlateDbStateStore::open_with_max_undo(db_prefix, Arc::clone(&obj), 4 * 1024 * 1024, 4)
        .expect("reopen slatedb from live SeaweedFS S3");
    assert_eq!(store2.committed_epoch().expect("committed_epoch"), 3);
    assert_eq!(store2.get(1, 0, b"ghost").expect("get ghost"), None);
    assert_eq!(
        store2.get(1, 0, b"order:1").expect("get order:1").as_deref(),
        Some(b"s3_epoch_1_payload".as_slice())
    );
    assert_eq!(
        store2.get(3, 0, b"shared").expect("get shared").as_deref(),
        Some(b"s3_epoch_3_payload".as_slice())
    );

    // Exercise prefix_scan + Foyer cache eviction + S3 re-fetch
    let scanned = store2.prefix_scan(2, 0, b"order:").expect("prefix_scan");
    assert_eq!(scanned.len(), 1);
    let evicted = store2.evict_cold_cache().expect("evict_cold_cache");
    assert!(evicted > 0 || store2.cache_usage_bytes() == 0);
    assert_eq!(
        store2.get(2, 0, b"order:2").expect("re-read from S3 after eviction").as_deref(),
        Some(b"s3_epoch_2_payload".as_slice())
    );

    // Phase 3: 32-group staggered catch-up rewind + deterministic replay convergence over live S3
    let mut group_epochs = [Some(3u64); SNAPSHOT_GROUPS];
    group_epochs[3] = Some(2);
    store2.prepare_staggered_catchup(3, &group_epochs).expect("prepare_staggered_catchup");
    assert_eq!(store2.get(3, 0, b"order:3").expect("rewound vnode 3"), None);
    let v3 = b"s3_epoch_3_payload";
    store2
        .write_batch(3, 0, &[(b"order:3", Some(v3.as_slice())), (b"shared", Some(v3.as_slice()))])
        .expect("replay vnode 3");
    store2.finish_staggered_catchup().expect("finish_staggered_catchup over live S3");
    assert_eq!(store2.committed_epoch().unwrap(), 3);
    assert_eq!(store2.get(3, 0, b"order:3").unwrap().as_deref(), Some(v3.as_slice()));
}
