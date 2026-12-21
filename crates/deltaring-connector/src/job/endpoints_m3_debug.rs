//! Credential-Redacting `fmt::Debug` Implementations for M3 Enterprise Endpoint Configs
//! (`Oracle*Config`, `Mssql*Config`, `Mongo*Config`).
//!
//! Strictly `#![forbid(unsafe_code)]`: ensures embedded URI credentials in `uri`/`host`
//! (`mongodb+srv://user:<pass>@host`, `oracle://user:<pass>@host`, `mssql://user:<pass>@host`)
//! never leak via `{:?}`.

#![forbid(unsafe_code)]

use std::fmt;

use crate::job::endpoints_m3::{
    MongoSinkConfig, MongoSourceConfig, MssqlSinkConfig, MssqlSourceConfig, OracleSinkConfig,
    OracleSourceConfig,
};
use crate::job::env_expand::redact_uri_userinfo;

impl fmt::Debug for OracleSourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OracleSourceConfig")
            .field("uri", &redact_uri_userinfo(&self.uri))
            .field("driver_path", &self.driver_path)
            .field("entrypoint", &self.entrypoint)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("service_name", &self.service_name)
            .field("session_timezone", &self.session_timezone)
            .field("snapshot_scn", &self.snapshot_scn)
            .field("stmt_cache_cap", &self.stmt_cache_cap)
            .field("lob_chunk_bytes", &self.lob_chunk_bytes)
            .field("max_lob_bytes", &self.max_lob_bytes)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("sidecar_args", &self.sidecar_args)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("options", &self.options)
            .finish()
    }
}

impl fmt::Debug for OracleSinkConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OracleSinkConfig")
            .field("uri", &redact_uri_userinfo(&self.uri))
            .field("driver_path", &self.driver_path)
            .field("entrypoint", &self.entrypoint)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("target_namespace", &self.target_namespace)
            .field("table_name", &self.table_name)
            .field("session_timezone", &self.session_timezone)
            .field("stmt_cache_cap", &self.stmt_cache_cap)
            .field("lob_chunk_bytes", &self.lob_chunk_bytes)
            .field("max_lob_bytes", &self.max_lob_bytes)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("sidecar_args", &self.sidecar_args)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("options", &self.options)
            .field("drop_column_policy", &self.drop_column_policy)
            .field("require_exact_once", &self.require_exact_once)
            .finish()
    }
}

impl fmt::Debug for MssqlSourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MssqlSourceConfig")
            .field("uri", &redact_uri_userinfo(&self.uri))
            .field("driver_path", &self.driver_path)
            .field("entrypoint", &self.entrypoint)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("database", &self.database)
            .field("session_timezone", &self.session_timezone)
            .field("snapshot_isolation", &self.snapshot_isolation)
            .field("rowversion_column", &self.rowversion_column)
            .field("stmt_cache_cap", &self.stmt_cache_cap)
            .field("lob_chunk_bytes", &self.lob_chunk_bytes)
            .field("max_lob_bytes", &self.max_lob_bytes)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("sidecar_args", &self.sidecar_args)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("options", &self.options)
            .finish()
    }
}

impl fmt::Debug for MssqlSinkConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MssqlSinkConfig")
            .field("uri", &redact_uri_userinfo(&self.uri))
            .field("driver_path", &self.driver_path)
            .field("entrypoint", &self.entrypoint)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("database", &self.database)
            .field("target_namespace", &self.target_namespace)
            .field("table_name", &self.table_name)
            .field("session_timezone", &self.session_timezone)
            .field("stmt_cache_cap", &self.stmt_cache_cap)
            .field("lob_chunk_bytes", &self.lob_chunk_bytes)
            .field("max_lob_bytes", &self.max_lob_bytes)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("sidecar_args", &self.sidecar_args)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("options", &self.options)
            .field("drop_column_policy", &self.drop_column_policy)
            .field("require_exact_once", &self.require_exact_once)
            .finish()
    }
}

impl fmt::Debug for MongoSourceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MongoSourceConfig")
            .field("host", &redact_uri_userinfo(&self.host))
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("auth_source", &self.auth_source)
            .field("database", &self.database)
            .field("schema_mode", &self.schema_mode)
            .field("max_expanded_columns", &self.max_expanded_columns)
            .field("full_document_update_lookup", &self.full_document_update_lookup)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("io_timeout_ms", &self.io_timeout_ms)
            .field("change_stream_max_await_ms", &self.change_stream_max_await_ms)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("tls", &self.tls)
            .finish()
    }
}

impl fmt::Debug for MongoSinkConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MongoSinkConfig")
            .field("host", &redact_uri_userinfo(&self.host))
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &self.password)
            .field("auth_source", &self.auth_source)
            .field("database", &self.database)
            .field("collection_name", &self.collection_name)
            .field("schema_mode", &self.schema_mode)
            .field("max_expanded_columns", &self.max_expanded_columns)
            .field("sidecar_bin", &self.sidecar_bin)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("io_timeout_ms", &self.io_timeout_ms)
            .field("drop_column_policy", &self.drop_column_policy)
            .field("require_exact_once", &self.require_exact_once)
            .field("sidecar_limits", &self.sidecar_limits)
            .field("tls", &self.tls)
            .finish()
    }
}
