//! Unified S3 / Object-Store Endpoint Specification (`deltaring-connector::job::s3_spec`).
//!
//! Covers AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, and SeaweedFS with
//! virtual-hosted vs path-style addressing, IAM/IMDSv2/EKS IRSA/ECS/profile auth chain,
//! and atomic CAS header selection.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::endpoints_common::{DropPolicySpec, RedactedString};
use crate::job::tls_config::{validate_opt_tls_http_url, TlsConfigSpec};
use crate::model::ConnectorError;

fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 30_000 }
fn d_s3_region() -> String { "us-east-1".into() }
fn d_default_ns() -> String { "default".into() }
fn d_batch_size() -> usize { 4_096 }
fn d_identity() -> String { "identity".into() }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S3AddressingStyle {
    #[default]
    Auto,
    Path,
    VirtualHosted,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S3AuthMode {
    #[default]
    Auto,
    Static,
    Env,
    WebIdentity,
    Ecs,
    Imdsv2,
    Profile,
    Anonymous,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum S3CasHeaderMode {
    #[default]
    Auto,
    IfNoneMatch,
    OssForbidOverwrite,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3EndpointSpec {
    pub endpoint: String,
    pub bucket: String,
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "d_s3_region")]
    pub region: String,
    #[serde(default)]
    pub addressing_style: S3AddressingStyle,
    #[serde(default)]
    pub auth_mode: S3AuthMode,
    #[serde(default)]
    pub access_key: Option<String>,
    #[serde(default)]
    pub secret_key: Option<RedactedString>,
    #[serde(default)]
    pub session_token: Option<RedactedString>,
    #[serde(default)]
    pub role_arn: Option<String>,
    #[serde(default)]
    pub web_identity_token_file: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub cas_header_mode: S3CasHeaderMode,
    #[serde(default = "d_conn_ms")]
    pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")]
    pub io_timeout_ms: u64,
    #[serde(default)]
    pub tls: Option<TlsConfigSpec>,
}

/// Backward-compatible alias for [`S3EndpointSpec`].
pub type S3Config = S3EndpointSpec;

impl S3EndpointSpec {
    pub fn validate(&self, ctx: &str) -> Result<(), ConnectorError> {
        if self.endpoint.trim().is_empty() || self.bucket.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.s3 requires non-empty endpoint and bucket"
            )));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx}.s3 timeouts must be > 0"
            )));
        }
        if self.auth_mode == S3AuthMode::Static {
            let ak_ok = self.access_key.as_deref().is_some_and(|s| !s.trim().is_empty());
            let sk_ok = self.secret_key.as_ref().is_some_and(|s| !s.as_str().trim().is_empty());
            if !ak_ok || !sk_ok {
                return Err(ConnectorError::InvalidInput(format!(
                    "{ctx}.s3 with auth_mode=static requires non-empty access_key and secret_key"
                )));
            }
        }
        validate_opt_tls_http_url(self.tls.as_ref(), &format!("{ctx}.s3"), &self.endpoint)
    }

    pub fn push_secrets<'a>(&'a self, out: &mut Vec<&'a str>) {
        if let Some(ref s) = self.secret_key {
            if !s.as_str().is_empty() {
                out.push(s.as_str());
            }
        }
        if let Some(ref t) = self.session_token {
            if !t.as_str().is_empty() {
                out.push(t.as_str());
            }
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IcebergRestAuthMode { None, Bearer, Basic, Oauth2, Sigv4 }

/// Declarative Iceberg v2 hidden partition field (`identity`, `bucket[N]`, `truncate[W]`, `year`/`month`/`day`/`hour`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergPartitionFieldSpec {
    pub column: String,
    #[serde(default = "d_identity")] pub transform: String,
    #[serde(default)] pub name: Option<String>,
}

/// Iceberg REST Catalog Source config (`kind: iceberg_rest`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestSourceConfig {
    pub uri: String,
    #[serde(default)] pub warehouse: Option<String>,
    #[serde(default)] pub prefix: Option<String>,
    #[serde(default)] pub auth_mode: Option<IcebergRestAuthMode>,
    #[serde(default)] pub token: Option<RedactedString>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub oauth2_token_uri: Option<String>,
    #[serde(default)] pub oauth2_client_id: Option<String>,
    #[serde(default)] pub oauth2_client_secret: Option<RedactedString>,
    #[serde(default)] pub oauth2_scope: Option<String>,
    #[serde(default)] pub sigv4_service: Option<String>,
    #[serde(default)] pub sigv4_region: Option<String>,
    #[serde(default)] pub vended_credentials: bool,
    #[serde(default = "d_default_ns")] pub namespace: String,
    pub table: String,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub local_warehouse_dir: Option<PathBuf>,
    #[serde(default)] pub pk_columns: Vec<String>,
    #[serde(default)] pub from_snapshot_id: Option<i64>,
    #[serde(default = "d_batch_size")] pub batch_size: usize,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

impl IcebergRestSourceConfig {
    pub fn resolved_auth_mode(&self) -> IcebergRestAuthMode {
        resolve_rest_auth_mode(
            self.auth_mode,
            self.oauth2_client_id.is_some() || self.oauth2_client_secret.is_some(),
            self.sigv4_service.is_some(),
            self.token.is_some(),
            self.user.is_some(),
        )
    }

    pub fn resolved_sigv4_service(&self) -> &str {
        self.sigv4_service.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("glue")
    }

    pub fn resolved_sigv4_region(&self) -> &str {
        self.sigv4_region
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.s3.as_ref().map(|s| s.region.as_str()).filter(|s| !s.trim().is_empty()))
            .unwrap_or("us-east-1")
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.uri.trim().is_empty() || self.table.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("iceberg_rest source requires non-empty uri and table".into()));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("source.iceberg_rest timeouts must be > 0".into()));
        }
        validate_rest_auth_and_storage(
            "source.iceberg_rest", self.resolved_auth_mode(), &self.uri,
            self.oauth2_token_uri.as_deref(), self.oauth2_client_id.as_deref(),
            self.oauth2_client_secret.as_ref(), self.s3.as_ref(), self.tls.as_ref(),
        )
    }
}

/// Iceberg REST Catalog Sink config (`kind: iceberg_rest`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IcebergRestSinkConfig {
    pub uri: String,
    #[serde(default)] pub warehouse: Option<String>,
    #[serde(default)] pub prefix: Option<String>,
    #[serde(default)] pub auth_mode: Option<IcebergRestAuthMode>,
    #[serde(default)] pub token: Option<RedactedString>,
    #[serde(default)] pub user: Option<String>,
    #[serde(default)] pub password: Option<RedactedString>,
    #[serde(default)] pub oauth2_token_uri: Option<String>,
    #[serde(default)] pub oauth2_client_id: Option<String>,
    #[serde(default)] pub oauth2_client_secret: Option<RedactedString>,
    #[serde(default)] pub oauth2_scope: Option<String>,
    #[serde(default)] pub sigv4_service: Option<String>,
    #[serde(default)] pub sigv4_region: Option<String>,
    #[serde(default)] pub vended_credentials: bool,
    #[serde(default)] pub target_namespace: Option<String>,
    #[serde(default)] pub table_name: Option<String>,
    #[serde(default)] pub s3: Option<S3EndpointSpec>,
    #[serde(default)] pub local_warehouse_dir: Option<PathBuf>,
    #[serde(default)] pub partition_by: Vec<IcebergPartitionFieldSpec>,
    #[serde(default)] pub drop_column_policy: DropPolicySpec,
    #[serde(default)] pub require_exact_once: bool,
    #[serde(default = "d_conn_ms")] pub connect_timeout_ms: u64,
    #[serde(default = "d_io_ms")] pub io_timeout_ms: u64,
    #[serde(default)] pub tls: Option<TlsConfigSpec>,
}

impl IcebergRestSinkConfig {
    pub fn resolved_auth_mode(&self) -> IcebergRestAuthMode {
        resolve_rest_auth_mode(
            self.auth_mode,
            self.oauth2_client_id.is_some() || self.oauth2_client_secret.is_some(),
            self.sigv4_service.is_some(),
            self.token.is_some(),
            self.user.is_some(),
        )
    }

    pub fn resolved_sigv4_service(&self) -> &str {
        self.sigv4_service.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("glue")
    }

    pub fn resolved_sigv4_region(&self) -> &str {
        self.sigv4_region
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| self.s3.as_ref().map(|s| s.region.as_str()).filter(|s| !s.trim().is_empty()))
            .unwrap_or("us-east-1")
    }

    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.uri.trim().is_empty() {
            return Err(ConnectorError::InvalidInput("iceberg_rest sink requires non-empty uri".into()));
        }
        if self.connect_timeout_ms == 0 || self.io_timeout_ms == 0 {
            return Err(ConnectorError::InvalidInput("sink.iceberg_rest timeouts must be > 0".into()));
        }
        validate_rest_auth_and_storage(
            "sink.iceberg_rest", self.resolved_auth_mode(), &self.uri,
            self.oauth2_token_uri.as_deref(), self.oauth2_client_id.as_deref(),
            self.oauth2_client_secret.as_ref(), self.s3.as_ref(), self.tls.as_ref(),
        )
    }
}

fn resolve_rest_auth_mode(
    explicit: Option<IcebergRestAuthMode>, has_oauth2: bool, has_sigv4: bool, has_token: bool, has_user: bool,
) -> IcebergRestAuthMode {
    if let Some(m) = explicit { return m; }
    if has_oauth2 { IcebergRestAuthMode::Oauth2 }
    else if has_sigv4 { IcebergRestAuthMode::Sigv4 }
    else if has_token { IcebergRestAuthMode::Bearer }
    else if has_user { IcebergRestAuthMode::Basic }
    else { IcebergRestAuthMode::None }
}

#[allow(clippy::too_many_arguments)]
fn validate_rest_auth_and_storage(
    ctx: &str, mode: IcebergRestAuthMode, uri: &str, oauth_uri: Option<&str>,
    client_id: Option<&str>, client_secret: Option<&RedactedString>,
    s3: Option<&S3EndpointSpec>, tls: Option<&TlsConfigSpec>,
) -> Result<(), ConnectorError> {
    validate_opt_tls_http_url(tls, ctx, uri)?;
    if let Some(u) = oauth_uri {
        validate_opt_tls_http_url(tls, &format!("{ctx}.oauth2"), u)?;
    }
    if mode == IcebergRestAuthMode::Oauth2 {
        let id_ok = client_id.is_some_and(|s| !s.trim().is_empty());
        let sec_ok = client_secret.is_some_and(|s| !s.as_str().trim().is_empty());
        if !id_ok || !sec_ok {
            return Err(ConnectorError::InvalidInput(format!(
                "{ctx} with auth_mode=oauth2 requires oauth2_client_id and oauth2_client_secret"
            )));
        }
    }
    if let Some(s) = s3 { s.validate(ctx)?; }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::{parse_job_yaml_expanded, FilesCompressionSpec, FilesFormatSpec, PgFlavorSpec, SinkConfig, SourceConfig};

    #[test]
    fn wave_a_yaml_new_fields_parse_with_defaults_and_register_secrets() {
        let yaml = r#"
version: 1
name: wave_a_scaffold_test
read_mode: full_snapshot
write_mode: append
source:
  kind: postgres
  host: ep-cool.us-east-1.aws.neon.tech
  user: neondb_owner
  database: neondb
  startup_options: "endpoint=ep-cool"
  flavor: neon
sink:
  kind: iceberg_rest
  uri: https://catalog.example.com
  auth_mode: oauth2
  oauth2_client_id: client1
  oauth2_client_secret: secret_oauth2_tok
  oauth2_scope: "PRINCIPAL_ROLE:ALL"
  vended_credentials: true
state:
  checkpoint_dir: /tmp/ckpt
"#;
        let spec = parse_job_yaml_expanded(yaml).expect("parse wave A yaml");
        spec.validate().expect("validate wave A yaml");
        assert!(spec.secret_values().contains(&"secret_oauth2_tok"));
        match &spec.source {
            SourceConfig::Postgres { startup_options, flavor, .. } => {
                assert_eq!(startup_options.as_deref(), Some("endpoint=ep-cool"));
                assert_eq!(*flavor, PgFlavorSpec::Neon);
            }
            _ => panic!("expected postgres source"),
        }
        match &spec.sink {
            SinkConfig::IcebergRest(c) => {
                assert_eq!(c.resolved_auth_mode(), IcebergRestAuthMode::Oauth2);
                assert!(c.vended_credentials);
                assert!(c.s3.is_none());
            }
            _ => panic!("expected iceberg_rest sink"),
        }

        let files_yaml = r#"
version: 1
name: wave_a_files_test
read_mode: full_snapshot
write_mode: append
source:
  kind: files
  s3:
    endpoint: https://oss-cn-hangzhou.aliyuncs.com
    bucket: lake-bkt
    addressing_style: virtual_hosted
    auth_mode: imdsv2
    cas_header_mode: oss_forbid_overwrite
    session_token: sess_tok_123
  format: jsonl
  infer_hive_partitions: true
sink:
  kind: files
  path: /tmp/out_files
  format: parquet
  compression: snappy
  partition_by: [dt]
  exclude_partition_cols: true
state:
  checkpoint_dir: /tmp/ckpt2
"#;
        let fspec = parse_job_yaml_expanded(files_yaml).expect("parse files yaml");
        fspec.validate().expect("validate files yaml");
        assert!(fspec.secret_values().contains(&"sess_tok_123"));
        match &fspec.source {
            SourceConfig::Files(c) => {
                assert_eq!(c.format, FilesFormatSpec::Jsonl);
                assert!(c.infer_hive_partitions);
                let s3 = c.s3.as_ref().unwrap();
                assert_eq!(s3.addressing_style, S3AddressingStyle::VirtualHosted);
                assert_eq!(s3.auth_mode, S3AuthMode::Imdsv2);
                assert_eq!(s3.cas_header_mode, S3CasHeaderMode::OssForbidOverwrite);
            }
            _ => panic!("expected files source"),
        }
        match &fspec.sink {
            SinkConfig::Files(c) => {
                assert_eq!(c.compression, FilesCompressionSpec::Snappy);
                assert!(c.exclude_partition_cols);
            }
            _ => panic!("expected files sink"),
        }
    }
}
