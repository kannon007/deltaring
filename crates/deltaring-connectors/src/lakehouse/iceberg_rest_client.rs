//! Pure Safe-Rust Apache Iceberg REST Catalog OpenAPI v1 HTTP Client
//! (`deltaring-connectors::lakehouse::iceberg_rest_client`).

use std::collections::BTreeMap;
use std::time::Duration;

use deltaring_connector::TlsConfigSpec;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::error::LakehouseError;
use crate::http_sync::{
    uri_encode_component, HttpAuth, HttpClientConfig, HttpMethod, SyncHttpClient,
};
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergSchema, TableMetadataV2};

#[derive(Clone, Debug)]
pub struct IcebergRestClientConfig {
    pub uri: String,
    pub warehouse: Option<String>,
    pub prefix: Option<String>,
    pub auth: HttpAuth,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub max_commit_retries: usize,
    pub tls: Option<TlsConfigSpec>,
}

impl IcebergRestClientConfig {
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            warehouse: None,
            prefix: None,
            auth: HttpAuth::None,
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
            max_commit_retries: 4,
            tls: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct RestCatalogConfigResponse {
    #[serde(default)]
    pub defaults: BTreeMap<String, String>,
    #[serde(default)]
    pub overrides: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize)]
pub struct RestLoadTableResponse {
    #[serde(rename = "metadata-location", default)]
    pub metadata_location: Option<String>,
    pub metadata: TableMetadataV2,
    #[serde(default)]
    pub config: BTreeMap<String, String>,
}

#[derive(Clone, Debug)]
pub struct IcebergRestClient {
    base_uri: String,
    prefix: Option<String>,
    auth: HttpAuth,
    http: SyncHttpClient,
    max_commit_retries: usize,
}

impl IcebergRestClient {
    pub fn connect(cfg: IcebergRestClientConfig) -> Result<Self, LakehouseError> {
        let base_uri = cfg.uri.trim().trim_end_matches('/').to_string();
        if base_uri.is_empty() {
            return Err(LakehouseError::InvalidInput("Iceberg REST uri must be non-empty".into()));
        }
        let http = SyncHttpClient::new(HttpClientConfig {
            connect_timeout: cfg.connect_timeout,
            io_timeout: cfg.io_timeout,
            tls: cfg.tls.clone(),
            ..HttpClientConfig::default()
        })?;
        let mut client = Self {
            base_uri,
            prefix: cfg.prefix.clone(),
            auth: cfg.auth,
            http,
            max_commit_retries: cfg.max_commit_retries.max(1),
        };
        if let Ok(cat_cfg) = client.fetch_config(cfg.warehouse.as_deref()) {
            if client.prefix.is_none() {
                client.prefix = cat_cfg
                    .overrides
                    .get("prefix")
                    .or_else(|| cat_cfg.defaults.get("prefix"))
                    .cloned();
            }
        }
        Ok(client)
    }

    pub fn max_commit_retries(&self) -> usize {
        self.max_commit_retries
    }

    fn api_url(&self, suffix: &str) -> String {
        match self.prefix.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
            Some(p) => format!("{}/v1/{}/{}", self.base_uri, p.trim_matches('/'), suffix.trim_start_matches('/')),
            None => format!("{}/v1/{}", self.base_uri, suffix.trim_start_matches('/')),
        }
    }

    pub fn fetch_config(&self, warehouse: Option<&str>) -> Result<RestCatalogConfigResponse, LakehouseError> {
        let url = match warehouse.filter(|w| !w.trim().is_empty()) {
            Some(w) => format!("{}/v1/config?warehouse={}", self.base_uri, uri_encode_component(w)),
            None => format!("{}/v1/config", self.base_uri),
        };
        let resp = self.http.send(HttpMethod::Get, &url, &self.auth, &[("Accept", "application/json")], b"")?;
        if resp.status != 200 {
            return Err(LakehouseError::Transport(format!("Iceberg REST /v1/config HTTP {}: {}", resp.status, resp.body_lossy())));
        }
        Ok(serde_json::from_slice(&resp.body)?)
    }

    pub fn ensure_namespace(&self, namespace: &str) -> Result<(), LakehouseError> {
        let url = self.api_url("namespaces");
        let body = serde_json::to_vec(&json!({ "namespace": [namespace], "properties": {} }))?;
        let resp = self.http.send(
            HttpMethod::Post, &url, &self.auth,
            &[("Content-Type", "application/json"), ("Accept", "application/json")], &body,
        )?;
        if matches!(resp.status, 200 | 201 | 409) {
            return Ok(());
        }
        Err(LakehouseError::Transport(format!("Iceberg REST create namespace '{namespace}' HTTP {}: {}", resp.status, resp.body_lossy())))
    }

    pub fn load_table(&self, namespace: &str, table: &str) -> Result<Option<RestLoadTableResponse>, LakehouseError> {
        let url = self.api_url(&format!("namespaces/{}/tables/{}", uri_encode_component(namespace), uri_encode_component(table)));
        let resp = self.http.send(HttpMethod::Get, &url, &self.auth, &[("Accept", "application/json")], b"")?;
        match resp.status {
            200 => Ok(Some(serde_json::from_slice(&resp.body)?)),
            404 => Ok(None),
            st => Err(LakehouseError::Transport(format!("Iceberg REST load table HTTP {st}: {}", resp.body_lossy()))),
        }
    }

    pub fn create_table(
        &self,
        namespace: &str,
        table: &str,
        schema: &IcebergSchema,
        partition_spec: Option<&IcebergPartitionSpec>,
        location: Option<&str>,
    ) -> Result<RestLoadTableResponse, LakehouseError> {
        let _ = self.ensure_namespace(namespace);
        let url = self.api_url(&format!("namespaces/{}/tables", uri_encode_component(namespace)));
        let mut payload = json!({ "name": table, "schema": schema });
        if let Some(ps) = partition_spec { payload["partition-spec"] = serde_json::to_value(ps)?; }
        if let Some(loc) = location { payload["location"] = Value::String(loc.to_string()); }
        let body = serde_json::to_vec(&payload)?;
        let resp = self.http.send(
            HttpMethod::Post, &url, &self.auth,
            &[("Content-Type", "application/json"), ("Accept", "application/json")], &body,
        )?;
        if matches!(resp.status, 200 | 201) {
            return Ok(serde_json::from_slice(&resp.body)?);
        }
        Err(LakehouseError::Transport(format!("Iceberg REST create table HTTP {}: {}", resp.status, resp.body_lossy())))
    }

    pub fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        requirements: &[Value],
        updates: &[Value],
    ) -> Result<RestLoadTableResponse, LakehouseError> {
        let url = self.api_url(&format!("namespaces/{}/tables/{}", uri_encode_component(namespace), uri_encode_component(table)));
        let body = serde_json::to_vec(&json!({ "requirements": requirements, "updates": updates }))?;
        let resp = self.http.send(
            HttpMethod::Post, &url, &self.auth,
            &[("Content-Type", "application/json"), ("Accept", "application/json")], &body,
        )?;
        match resp.status {
            200 | 201 => Ok(serde_json::from_slice(&resp.body)?),
            409 | 412 => Err(LakehouseError::OptimisticLockConflict { expected_version: 0, next_version: 1 }),
            st => Err(LakehouseError::Transport(format!("Iceberg REST commit HTTP {st}: {}", resp.body_lossy()))),
        }
    }
}
