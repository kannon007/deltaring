//! Extended JobSpec Configuration Blocks (`ObservabilityConfig` & `ReconcileConfig`).

use serde::{Deserialize, Serialize};

use crate::job::endpoints::RedactedString;
use crate::model::ConnectorError;

fn d_webhook_cooldown_ms() -> u64 { 60_000 }
fn d_webhook_timeout_ms() -> u64 { 3_000 }
fn d_vnode_buckets() -> u32 { 65_536 }

/// Optional lightweight observability settings (sync `/metrics` + anomaly HTTP Webhook).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservabilityConfig {
    #[serde(default)]
    pub metrics_bind: Option<String>,
    #[serde(default)]
    pub webhook_url: Option<String>,
    #[serde(default)]
    pub webhook_auth_header: Option<RedactedString>,
    #[serde(default)]
    pub webhook_dlq_threshold: Option<u64>,
    #[serde(default)]
    pub webhook_lag_ms_threshold: Option<u64>,
    #[serde(default = "d_webhook_cooldown_ms")]
    pub webhook_cooldown_ms: u64,
    #[serde(default = "d_webhook_timeout_ms")]
    pub webhook_timeout_ms: u64,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            metrics_bind: None,
            webhook_url: None,
            webhook_auth_header: None,
            webhook_dlq_threshold: None,
            webhook_lag_ms_threshold: None,
            webhook_cooldown_ms: d_webhook_cooldown_ms(),
            webhook_timeout_ms: d_webhook_timeout_ms(),
        }
    }
}

impl ObservabilityConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if let Some(ref bind) = self.metrics_bind {
            if bind.trim().is_empty() || !bind.contains(':') {
                return Err(ConnectorError::InvalidInput(format!(
                    "observability.metrics_bind '{bind}' must be '<host>:<port>'"
                )));
            }
        }
        if let Some(ref url) = self.webhook_url {
            let trimmed = url.trim();
            if trimmed.starts_with("https://") {
                return Err(ConnectorError::InvalidInput(
                    "observability.webhook_url only supports plain 'http://' in zero-TLS edge builds (terminate TLS via local reverse proxy)".into(),
                ));
            }
            if !trimmed.starts_with("http://") || trimmed.len() <= 7 {
                return Err(ConnectorError::InvalidInput(format!(
                    "observability.webhook_url '{trimmed}' must start with 'http://'"
                )));
            }
        }
        if self.webhook_dlq_threshold == Some(0) || self.webhook_lag_ms_threshold == Some(0) {
            return Err(ConnectorError::InvalidInput(
                "observability webhook thresholds must be >= 1 when set".into(),
            ));
        }
        if self.webhook_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(
                "observability.webhook_timeout_ms must be > 0".into(),
            ));
        }
        Ok(())
    }
}

/// Optional C1 reconciliation & homomorphic VNode fingerprint tracking configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcileConfig {
    #[serde(default)]
    pub track_fingerprints: bool,
    #[serde(default = "d_vnode_buckets")]
    pub vnode_buckets: u32,
    #[serde(default)]
    pub key_tracked_fingerprints: bool,
    #[serde(default)]
    pub checksum_columns: Vec<String>,
}

impl Default for ReconcileConfig {
    fn default() -> Self {
        Self {
            track_fingerprints: false,
            vnode_buckets: d_vnode_buckets(),
            key_tracked_fingerprints: false,
            checksum_columns: Vec::new(),
        }
    }
}

impl ReconcileConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.vnode_buckets == 0 || self.vnode_buckets > 65_536 {
            return Err(ConnectorError::InvalidInput(format!(
                "reconcile.vnode_buckets must be in 1..=65536, got {}",
                self.vnode_buckets
            )));
        }
        Ok(())
    }
}
