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
            state: Mutex::new(VendedState { inner: Arc::new(be), expires_at_ms }),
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
        }
        Ok(())
    }

    fn reload_from_catalog(&self) -> Result<Arc<S3SyncBackend>, LakehouseError> {
        let _guard = self.refresh_lock.lock().unwrap_or_else(|e| e.into_inner());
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
        Ok(arc)
    }

    fn current_or_refresh(&self) -> Result<Arc<S3SyncBackend>, LakehouseError> {
        let (inner, exp) = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (Arc::clone(&st.inner), st.expires_at_ms)
        };
        if exp.is_some_and(|e| now_epoch_ms() + VENDED_REFRESH_SKEW_MS >= e) {
            return self.reload_from_catalog();
        }
        Ok(inner)
    }

    fn exec<T>(&self, op: impl Fn(&S3SyncBackend) -> Result<T, LakehouseError>) -> Result<T, LakehouseError> {
        let be = self.current_or_refresh()?;
        match op(be.as_ref()) {
            Ok(v) => Ok(v),
            Err(e) if is_vended_expired_err(&e) => {
                let refreshed = self.reload_from_catalog()?;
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
        || (msg.contains("HTTP 403") && msg.contains("S3 "))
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
