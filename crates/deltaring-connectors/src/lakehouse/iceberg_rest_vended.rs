//! Iceberg REST Vended-Credentials S3 Storage & Auto-Refresh Backend
//! (`deltaring-connectors::lakehouse::iceberg_rest_vended`).
//!
//! Tracks `s3.session-token-expires-at-ms`, proactively reloads table credentials inside 60s skew,
//! and transparently reloads via `IcebergRestClient::load_table` on `403 ExpiredToken`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use deltaring_connector::{S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3EndpointSpec, TlsConfigSpec};

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_rest_client::IcebergRestClient;
use crate::lakehouse::s3_sync::{S3SyncBackend, S3SyncConfig};
use crate::lakehouse::storage::{ObjectMetaInfo, SyncObjectBackend};

const VENDED_REFRESH_SKEW_MS: i64 = 60_000;

/// Optional base storage settings inherited when dynamically constructing a vended S3 backend.
#[derive(Clone, Debug)]
pub struct VendedStorageOpts {
    pub fallback_s3: Option<S3EndpointSpec>,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl Default for VendedStorageOpts {
    fn default() -> Self {
        Self {
            fallback_s3: None,
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            tls: None,
        }
    }
}

impl VendedStorageOpts {
    pub(crate) fn from_parts(
        s3: Option<&S3EndpointSpec>,
        conn_ms: u64,
        io_ms: u64,
        tls: Option<&TlsConfigSpec>,
    ) -> Self {
        Self {
            fallback_s3: s3.cloned(),
            connect_timeout: Duration::from_millis(conn_ms.max(100)),
            io_timeout: Duration::from_millis(io_ms.max(100)),
            tls: tls.cloned(),
        }
    }
}

/// Parses `s3://bucket/prefix` (also `s3a://`, `s3n://`) into `(bucket, prefix)`.
pub fn parse_s3_location(location: &str) -> Option<(String, String)> {
    let t = location.trim();
    let rest = t
        .strip_prefix("s3://")
        .or_else(|| t.strip_prefix("s3a://"))
        .or_else(|| t.strip_prefix("s3n://"))?;
    let (bucket, prefix) = match rest.split_once('/') {
        Some((b, p)) => (b.trim(), p.trim_matches('/')),
        None => (rest.trim(), ""),
    };
    (!bucket.is_empty()).then(|| (bucket.to_string(), prefix.to_string()))
}

pub(crate) fn parse_vended_expires_at_ms(config: &BTreeMap<String, String>) -> Option<i64> {
    config
        .get("s3.session-token-expires-at-ms")
        .or_else(|| config.get("expiration-time"))
        .and_then(|s| s.trim().parse::<i64>().ok())
        .filter(|&ms| ms > 0)
}

fn build_raw_vended_s3(
    location: &str,
    config: &BTreeMap<String, String>,
    opts: &VendedStorageOpts,
) -> Result<Option<S3SyncBackend>, LakehouseError> {
    let Some(ak) = config.get("s3.access-key-id").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let Some(sk) = config.get("s3.secret-access-key").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let (bucket, prefix) = match parse_s3_location(location) {
        Some(bp) => bp,
        None => match opts.fallback_s3.as_ref() {
            Some(fb) => (fb.bucket.clone(), fb.prefix.clone()),
            None => {
                return Err(LakehouseError::InvalidInput(format!(
                    "vended S3 credentials require s3:// location, got '{location}'"
                )));
            }
        },
    };
    let region = config
        .get("client.region")
        .or_else(|| config.get("s3.region"))
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| opts.fallback_s3.as_ref().map(|s| s.region.clone()))
        .unwrap_or_else(|| "us-east-1".into());
    let endpoint = config
        .get("s3.endpoint")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| opts.fallback_s3.as_ref().map(|s| s.endpoint.clone()))
        .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
    let addressing_style = match config
        .get("s3.path-style-access")
        .map(|s| s.trim().to_ascii_lowercase())
        .as_deref()
    {
        Some("true" | "1") => S3AddressingStyle::Path,
        Some("false" | "0") => S3AddressingStyle::VirtualHosted,
        _ => opts.fallback_s3.as_ref().map_or(S3AddressingStyle::Auto, |s| s.addressing_style),
    };
    let mut cfg = S3SyncConfig::new(endpoint, bucket)
        .with_prefix(prefix)
        .with_credentials(ak, sk, region)
        .with_addressing_style(addressing_style)
        .with_auth_mode(S3AuthMode::Static)
        .with_cas_header_mode(
            opts.fallback_s3.as_ref().map_or(S3CasHeaderMode::Auto, |s| s.cas_header_mode),
        );
    if let Some(tok) = config.get("s3.session-token").map(|s| s.trim()).filter(|s| !s.is_empty()) {
        cfg.session_token = Some(tok.to_string());
    }
    cfg.connect_timeout = opts.connect_timeout;
    cfg.io_timeout = opts.io_timeout;
    cfg.tls = opts.fallback_s3.as_ref().and_then(|s| s.tls.clone()).or_else(|| opts.tls.clone());
    Ok(Some(S3SyncBackend::new(cfg)?))
}

/// Builds a fresh [`S3SyncBackend`] from Iceberg REST vended table `config` properties
/// (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`, `client.region`,
/// `s3.endpoint`, `s3.path-style-access`) with zero static `s3:` keys required.
pub fn build_vended_s3_backend(
    location: &str,
    config: &BTreeMap<String, String>,
    opts: &VendedStorageOpts,
) -> Result<Option<Arc<dyn SyncObjectBackend>>, LakehouseError> {
    Ok(build_raw_vended_s3(location, config, opts)?.map(|be| Arc::new(be) as Arc<dyn SyncObjectBackend>))
}

#[derive(Debug)]
struct VendedState {
    inner: Arc<S3SyncBackend>,
    expires_at_ms: Option<i64>,
    generation: u64,
}

/// Self-refreshing vended-credentials S3 backend that tracks `s3.session-token-expires-at-ms`
/// and reloads fresh credentials via `IcebergRestClient::load_table` on expiry or `403 ExpiredToken`.
#[derive(Debug)]
pub(crate) struct VendedS3Backend {
    client: IcebergRestClient,
    namespace: String,
    table: String,
    opts: VendedStorageOpts,
    root_uri: String,
    state: Mutex<VendedState>,
    refresh_lock: Mutex<()>,
}

impl VendedS3Backend {
    pub(crate) fn try_new(
        client: IcebergRestClient,
        namespace: impl Into<String>,
        table: impl Into<String>,
        location: &str,
        config: &BTreeMap<String, String>,
        opts: VendedStorageOpts,
    ) -> Result<Option<Arc<Self>>, LakehouseError> {
        let Some(be) = build_raw_vended_s3(location, config, &opts)? else {
            return Ok(None);
        };
        let root_uri = be.root_uri().to_string();
        let expires_at_ms = parse_vended_expires_at_ms(config);
        Ok(Some(Arc::new(Self {
            client,
            namespace: namespace.into(),
            table: table.into(),
            opts,
            root_uri,
            state: Mutex::new(VendedState { inner: Arc::new(be), expires_at_ms, generation: 0 }),
            refresh_lock: Mutex::new(()),
        })))
    }

    pub(crate) fn update_from_config(
        &self,
        location: &str,
        config: &BTreeMap<String, String>,
    ) -> Result<(), LakehouseError> {
        if let Some(be) = build_raw_vended_s3(location, config, &self.opts)? {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.inner = Arc::new(be);
            st.expires_at_ms = parse_vended_expires_at_ms(config);
            st.generation = st.generation.wrapping_add(1);
        }
        Ok(())
    }

    fn reload_from_catalog(
        &self,
        failed_gen: u64,
        for_expiry: bool,
    ) -> Result<(Arc<S3SyncBackend>, u64), LakehouseError> {
        let _guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let fresh_exp = st
                .expires_at_ms
                .is_none_or(|e| now_epoch_ms() + VENDED_REFRESH_SKEW_MS < e);
            if st.generation != failed_gen && (!for_expiry || fresh_exp) {
                return Ok((Arc::clone(&st.inner), st.generation));
            }
        }
        let loaded = self
            .client
            .load_table(&self.namespace, &self.table)?
            .ok_or_else(|| {
                LakehouseError::Transport(format!(
                    "vended cred refresh: table '{}.{}' not found",
                    self.namespace, self.table
                ))
            })?;
        let eff = loaded.effective_storage_config();
        let Some(be) = build_raw_vended_s3(&loaded.metadata.location, &eff, &self.opts)? else {
            return Err(LakehouseError::Transport(
                "vended cred refresh: load_table returned no S3 credentials".into(),
            ));
        };
        let arc = Arc::new(be);
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.inner = Arc::clone(&arc);
        st.expires_at_ms = parse_vended_expires_at_ms(&eff);
        st.generation = st.generation.wrapping_add(1);
        Ok((arc, st.generation))
    }

    fn current_or_refresh(&self) -> Result<(Arc<S3SyncBackend>, u64), LakehouseError> {
        let (inner, exp, generation) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (Arc::clone(&st.inner), st.expires_at_ms, st.generation)
        };
        if exp.is_some_and(|e| now_epoch_ms() + VENDED_REFRESH_SKEW_MS >= e) {
            return self.reload_from_catalog(generation, true);
        }
        Ok((inner, generation))
    }

    fn exec<T>(&self, op: impl Fn(&S3SyncBackend) -> Result<T, LakehouseError>) -> Result<T, LakehouseError> {
        let (be, generation) = self.current_or_refresh()?;
        match op(be.as_ref()) {
            Ok(v) => Ok(v),
            Err(e) if is_vended_expired_err(&e) => {
                let (refreshed, _) = self.reload_from_catalog(generation, false)?;
                op(refreshed.as_ref())
            }
            Err(e) => Err(e),
        }
    }
}

fn is_vended_expired_err(e: &LakehouseError) -> bool {
    let LakehouseError::Transport(msg) = e else { return false; };
    msg.contains("ExpiredToken")
        || msg.contains("TokenRefreshRequired")
        || msg.contains("InvalidToken")
        || msg.contains("SecurityToken.Expired")
        || ((msg.contains("HTTP 401") || msg.contains("HTTP 403")) && msg.contains("S3 "))
}

fn now_epoch_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64
}

impl SyncObjectBackend for VendedS3Backend {
    fn root_uri(&self) -> &str { &self.root_uri }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> { self.exec(|b| b.get(rel)) }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.exec(|b| b.get_if_exists(rel)) }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.exec(|b| b.head(rel)) }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.exec(|b| b.put(rel, bytes)) }
    fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
        self.exec(|b| b.put_if_absent(rel, bytes, ev, nv))
    }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.exec(|b| b.delete(rel)) }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> {
        self.exec(|b| b.list_prefix(prefix))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Barrier;
    use std::thread;

    use crate::lakehouse::iceberg_model::{IcebergField, IcebergPartitionSpec, IcebergSchema, TableMetadataV2};
    use crate::lakehouse::iceberg_rest_client::IcebergRestClientConfig;

    fn spawn_mock(handler: impl Fn(&str, &str) -> (u16, String) + Send + Sync + 'static) -> (String, Arc<AtomicBool>, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let sb = Arc::clone(&stop);
        let h = Arc::new(handler);
        let jh = thread::spawn(move || {
            while !sb.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut s, _)) => {
                        let _ = s.set_nonblocking(false);
                        let mut buf = [0u8; 4096];
                        let n = s.read(&mut buf).unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let target = req.lines().next().and_then(|l| l.split_whitespace().nth(1)).unwrap_or("/");
                        let tok = req.lines().find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.trim().eq_ignore_ascii_case("x-amz-security-token").then(|| v.trim().to_string())
                        }).unwrap_or_default();
                        let (st, body) = h(target, &tok);
                        let resp = format!("HTTP/1.1 {st} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                        let _ = s.write_all(resp.as_bytes());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => thread::sleep(Duration::from_millis(2)),
                    Err(_) => break,
                }
            }
        });
        (format!("http://{addr}"), stop, jh)
    }

    #[test]
    fn vended_creds_coalesce_4_thread_stampede_and_refresh_on_401() {
        let load_calls = Arc::new(AtomicUsize::new(0));
        let s3_srv = spawn_mock(|_, tok| {
            if tok == "TOK_FRESH" { (200, "ok-bytes".into()) }
            else { (401, "<Error><Code>Unauthorized</Code></Error>".into()) }
        });
        let s3_url = s3_srv.0.clone();
        let lc = Arc::clone(&load_calls);
        let rest_srv = spawn_mock(move |target, _| {
            if target == "/v1/config" { return (200, r#"{"defaults":{},"overrides":{}}"#.into()); }
            lc.fetch_add(1, Ordering::SeqCst);
            thread::sleep(Duration::from_millis(30));
            let exp = now_epoch_ms() + 600_000;
            let meta = TableMetadataV2 {
                format_version: 2, table_uuid: "11111111-1111-4111-8111-111111111111".into(),
                location: "s3://vbkt/wh".into(), last_sequence_number: 0, last_updated_ms: 1,
                last_column_id: 1, current_schema_id: 0,
                schemas: vec![IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: vec![IcebergField { id: 1, name: "id".into(), required: false, field_type: "long".into() }] }],
                default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
                last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(),
                properties: BTreeMap::new(), current_snapshot_id: None, refs: BTreeMap::new(),
                snapshots: Vec::new(), snapshot_log: Vec::new(), metadata_log: Vec::new(),
            };
            let payload = serde_json::json!({
                "metadata": meta,
                "config": {
                    "s3.access-key-id": "AK_FRESH", "s3.secret-access-key": "SK_FRESH",
                    "s3.session-token": "TOK_FRESH", "s3.endpoint": s3_url,
                    "s3.path-style-access": "true", "s3.session-token-expires-at-ms": exp.to_string()
                }
            });
            (200, serde_json::to_string(&payload).unwrap())
        });
        let client = IcebergRestClient::connect(IcebergRestClientConfig::new(&rest_srv.0).with_vended_credentials(true)).unwrap();
        let init_cfg = BTreeMap::from([
            ("s3.access-key-id".into(), "AK_OLD".into()), ("s3.secret-access-key".into(), "SK_OLD".into()),
            ("s3.session-token".into(), "TOK_OLD".into()), ("s3.endpoint".into(), s3_srv.0.clone()),
            ("s3.path-style-access".into(), "true".into()),
            ("s3.session-token-expires-at-ms".into(), (now_epoch_ms() + 600_000).to_string()),
        ]);
        let vended = VendedS3Backend::try_new(client, "ns", "t", "s3://vbkt/wh", &init_cfg, VendedStorageOpts::default()).unwrap().unwrap();
        let barrier = Arc::new(Barrier::new(4));
        thread::scope(|s| {
            for _ in 0..4 {
                let b = Arc::clone(&barrier);
                let v = Arc::clone(&vended);
                s.spawn(move || {
                    b.wait();
                    assert_eq!(v.get("k.parquet").unwrap(), b"ok-bytes");
                });
            }
        });
        assert_eq!(load_calls.load(Ordering::SeqCst), 1, "4-thread 401 stampede must coalesce into 1 load_table call");
        rest_srv.1.store(true, Ordering::Relaxed);
        s3_srv.1.store(true, Ordering::Relaxed);
        let _ = std::net::TcpStream::connect(rest_srv.0.strip_prefix("http://").unwrap());
        let _ = std::net::TcpStream::connect(s3_srv.0.strip_prefix("http://").unwrap());
        let _ = rest_srv.2.join();
        let _ = s3_srv.2.join();
    }
}
