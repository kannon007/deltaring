//! Confluent / Redpanda / Karapace Schema Registry Config (`job::endpoints_m4_sr`).

#![forbid(unsafe_code)]

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::RedactedString;
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaRegistryAuthMode {
    #[default]
    None,
    Basic,
    Bearer,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaRegistrySubjectStrategy {
    #[default]
    TopicName,
    RecordName,
    TopicRecordName,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaRegistryType {
    #[default]
    Auto,
    Avro,
    Protobuf,
    JsonSchema,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchemaRegistryConfig {
    pub urls: Vec<String>,
    #[serde(default)]
    pub auth_mode: SchemaRegistryAuthMode,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<RedactedString>,
    #[serde(default)]
    pub token: Option<RedactedString>,
    #[serde(default)]
    pub subject_strategy: SchemaRegistrySubjectStrategy,
    #[serde(default)]
    pub auto_register: bool,
    #[serde(default)]
    pub record_name: Option<String>,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

impl SchemaRegistryConfig {
    pub fn validate(&self, ctx: &str) -> Result<(), ConnectorError> {
        if self.urls.is_empty() || self.urls.iter().any(|u| u.trim().is_empty()) {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.schema_registry requires non-empty urls")));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(format!("{ctx}.schema_registry timeouts must be > 0")));
        }
        match self.auth_mode {
            SchemaRegistryAuthMode::None => {}
            SchemaRegistryAuthMode::Basic => {
                if self.user.as_deref().unwrap_or("").trim().is_empty() {
                    return Err(ConnectorError::InvalidInput(format!(
                        "{ctx}.schema_registry auth_mode=basic requires non-empty user"
                    )));
                }
            }
            SchemaRegistryAuthMode::Bearer => {
                if self.token.as_ref().map(|t| t.as_str()).unwrap_or("").trim().is_empty() {
                    return Err(ConnectorError::InvalidInput(format!(
                        "{ctx}.schema_registry auth_mode=bearer requires non-empty token"
                    )));
                }
            }
        }
        if matches!(
            self.subject_strategy,
            SchemaRegistrySubjectStrategy::RecordName | SchemaRegistrySubjectStrategy::TopicRecordName
        ) && self.record_name.as_deref().unwrap_or("").trim().is_empty()
        {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.schema_registry record_name strategy requires non-empty record_name"
            )));
        }
        for u in &self.urls {
            validate_opt_tls_http_url(self.tls.as_ref(), &format!("{ctx}.schema_registry"), u)?;
        }
        Ok(())
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        if let Some(ref p) = self.password {
            if !p.as_str().is_empty() { out.push(p.as_str()); }
        }
        if let Some(ref t) = self.token {
            if !t.as_str().is_empty() { out.push(t.as_str()); }
        }
    }
}
