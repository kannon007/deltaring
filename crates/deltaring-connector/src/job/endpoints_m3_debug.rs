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

macro_rules! impl_redacted_uri_debug {
    ($ty:ident, $uri_field:ident, [$($field:ident),* $(,)?]) => {
        impl fmt::Debug for $ty {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.debug_struct(stringify!($ty))
                    .field(stringify!($uri_field), &redact_uri_userinfo(&self.$uri_field))
                    $(.field(stringify!($field), &self.$field))*
                    .finish()
            }
        }
    };
}

impl_redacted_uri_debug!(OracleSourceConfig, uri, [
    driver_path, entrypoint, user, password, service_name, session_timezone, snapshot_scn,
    stmt_cache_cap, lob_chunk_bytes, max_lob_bytes, sidecar_bin, sidecar_args, sidecar_limits,
    options,
]);
impl_redacted_uri_debug!(OracleSinkConfig, uri, [
    driver_path, entrypoint, user, password, target_namespace, table_name, session_timezone,
    stmt_cache_cap, lob_chunk_bytes, max_lob_bytes, sidecar_bin, sidecar_args, sidecar_limits,
    options, drop_column_policy, require_exact_once,
]);
impl_redacted_uri_debug!(MssqlSourceConfig, uri, [
    driver_path, entrypoint, user, password, database, session_timezone, snapshot_isolation,
    rowversion_column, stmt_cache_cap, lob_chunk_bytes, max_lob_bytes, sidecar_bin, sidecar_args,
    sidecar_limits, options,
]);
impl_redacted_uri_debug!(MssqlSinkConfig, uri, [
    driver_path, entrypoint, user, password, database, target_namespace, table_name,
    session_timezone, stmt_cache_cap, lob_chunk_bytes, max_lob_bytes, sidecar_bin, sidecar_args,
    sidecar_limits, options, drop_column_policy, require_exact_once,
]);
impl_redacted_uri_debug!(MongoSourceConfig, host, [
    port, user, password, auth_source, database, schema_mode, max_expanded_columns,
    full_document_update_lookup, sidecar_bin, connect_timeout_ms, io_timeout_ms,
    change_stream_max_await_ms, sidecar_limits, tls,
]);
impl_redacted_uri_debug!(MongoSinkConfig, host, [
    port, user, password, auth_source, database, collection_name, schema_mode,
    max_expanded_columns, sidecar_bin, connect_timeout_ms, io_timeout_ms, drop_column_policy,
    require_exact_once, sidecar_limits, tls,
]);
