//! Safe Config-Driven ADBC Isolation (`AdbcSessionConfig`, `AdbcIsolationMode`).
//!
//! Untrusted C ADBC/OCI/ODBC drivers default to out-of-process execution behind
//! [`IpcSidecarBridge`] (`ChildProcessSidecarTransport` with `env_clear()`, env allowlist,
//! `50ms`-sliced timeout kill, stderr ring cap, RSS cap, and `max_respawns`) so the core
//! `deltaringd` host keeps **zero `unsafe`** and **zero C linkage**.

use std::collections::BTreeMap;

use crate::bridges::sidecar_bridge::IpcSidecarBridge;
use crate::bridges::sidecar_transport::SidecarLimits;
use crate::model::{ConnectorError, SinkCapabilities, SourceCapabilities, TableId};

pub const DEFAULT_ADBC_TIMEZONE: &str = "UTC";
pub const DEFAULT_ADBC_STMT_CACHE_CAP: usize = 32;
pub const DEFAULT_ADBC_LOB_CHUNK_BYTES: usize = 65_536;
pub const DEFAULT_ADBC_MAX_LOB_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_ADBC_STMT_CACHE_CAP: usize = 1024;

/// Execution isolation boundary for ADBC database connections.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdbcIsolationMode {
    /// Default for any C ADBC driver: run out-of-process behind [`IpcSidecarBridge`].
    SubprocessSidecar {
        program: String,
        args: Vec<String>,
        limits: SidecarLimits,
    },
    /// Pure-Rust `adbc_core::Connection` bound directly in-process with zero FFI.
    InProcess,
}

impl AdbcIsolationMode {
    pub fn subprocess(program: impl Into<String>, args: Vec<String>, limits: SidecarLimits) -> Self {
        Self::SubprocessSidecar { program: program.into(), args, limits }
    }
}

/// Safe, validated configuration for an ADBC session (Oracle / SQL Server / generic RDBMS).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdbcSessionConfig {
    pub uri: String,
    pub driver_path: Option<String>,
    pub entrypoint: Option<String>,
    pub options: BTreeMap<String, String>,
    pub session_timezone: String,
    pub isolation_level: Option<String>,
    pub stmt_cache_cap: usize,
    pub lob_chunk_bytes: usize,
    pub max_lob_bytes: usize,
    pub isolation: AdbcIsolationMode,
}

impl Default for AdbcSessionConfig {
    fn default() -> Self {
        Self {
            uri: String::new(),
            driver_path: None,
            entrypoint: None,
            options: BTreeMap::new(),
            session_timezone: DEFAULT_ADBC_TIMEZONE.to_string(),
            isolation_level: None,
            stmt_cache_cap: DEFAULT_ADBC_STMT_CACHE_CAP,
            lob_chunk_bytes: DEFAULT_ADBC_LOB_CHUNK_BYTES,
            max_lob_bytes: DEFAULT_ADBC_MAX_LOB_BYTES,
            isolation: AdbcIsolationMode::InProcess,
        }
    }
}

impl AdbcSessionConfig {
    /// Builds a config for a C ADBC driver, defaulting strictly to out-of-process `SubprocessSidecar`.
    pub fn for_c_driver(
        uri: impl Into<String>,
        driver_path: impl Into<String>,
        sidecar_program: impl Into<String>,
    ) -> Self {
        Self {
            uri: uri.into(),
            driver_path: Some(driver_path.into()),
            isolation: AdbcIsolationMode::SubprocessSidecar {
                program: sidecar_program.into(),
                args: Vec::new(),
                limits: SidecarLimits::default(),
            },
            ..Self::default()
        }
    }

    /// Builds a config for a pure-Rust in-process `adbc_core::Connection` (zero C FFI).
    pub fn in_process(uri: impl Into<String>) -> Self {
        Self {
            uri: uri.into(),
            driver_path: None,
            isolation: AdbcIsolationMode::InProcess,
            ..Self::default()
        }
    }

    pub fn with_timezone(mut self, tz: impl Into<String>) -> Self {
        self.session_timezone = tz.into();
        self
    }

    pub fn with_isolation_level(mut self, level: impl Into<String>) -> Self {
        self.isolation_level = Some(level.into());
        self
    }

    pub fn with_stmt_cache_cap(mut self, cap: usize) -> Self {
        self.stmt_cache_cap = cap;
        self
    }

    pub fn with_lob_bounds(mut self, chunk_bytes: usize, max_lob_bytes: usize) -> Self {
        self.lob_chunk_bytes = chunk_bytes;
        self.max_lob_bytes = max_lob_bytes;
        self
    }

    pub fn with_sidecar_limits(mut self, limits: SidecarLimits) -> Self {
        if let AdbcIsolationMode::SubprocessSidecar { limits: ref mut l, .. } = self.isolation {
            *l = limits;
        }
        self
    }

    /// Validates all session invariants and enforces subprocess isolation for C ADBC drivers.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        let _ = validate_adbc_timezone(&self.session_timezone)?;
        if let Some(ref lvl) = self.isolation_level {
            let _ = validate_adbc_isolation_level(lvl)?;
        }
        if self.stmt_cache_cap == 0 || self.stmt_cache_cap > MAX_ADBC_STMT_CACHE_CAP {
            return Err(ConnectorError::InvalidInput(format!(
                "ADBC stmt_cache_cap {} must be in 1..={MAX_ADBC_STMT_CACHE_CAP}",
                self.stmt_cache_cap
            )));
        }
        if self.lob_chunk_bytes < 1024 {
            return Err(ConnectorError::InvalidInput(format!(
                "ADBC lob_chunk_bytes {} must be >= 1024",
                self.lob_chunk_bytes
            )));
        }
        if self.max_lob_bytes < self.lob_chunk_bytes {
            return Err(ConnectorError::InvalidInput(format!(
                "ADBC max_lob_bytes ({}) must be >= lob_chunk_bytes ({})",
                self.max_lob_bytes, self.lob_chunk_bytes
            )));
        }
        for k in self.options.keys() {
            if k.is_empty() || k.len() > 128 || k.bytes().any(|b| b == 0 || b == b'=') {
                return Err(ConnectorError::InvalidInput(format!(
                    "invalid ADBC option key '{k}'"
                )));
            }
        }
        match &self.isolation {
            AdbcIsolationMode::InProcess => {
                if self.driver_path.as_deref().is_some_and(|p| !p.trim().is_empty()) {
                    return Err(ConnectorError::PreflightRejected(
                        "C ADBC drivers (driver_path) must use AdbcIsolationMode::SubprocessSidecar; in-process FFI is forbidden".into(),
                    ));
                }
            }
            AdbcIsolationMode::SubprocessSidecar { program, limits, .. } => {
                if program.trim().is_empty() {
                    return Err(ConnectorError::InvalidInput(
                        "ADBC SubprocessSidecar requires non-empty sidecar program".into(),
                    ));
                }
                if limits.rpc_timeout.is_zero() || limits.max_frame_bytes < 4096 {
                    return Err(ConnectorError::InvalidInput(
                        "ADBC SubprocessSidecar limits require rpc_timeout > 0 and max_frame_bytes >= 4096".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    /// Spawns a bounded out-of-process [`IpcSidecarBridge`] passing session options strictly via
    /// isolated `extra_envs` (applied after `env_clear()` + allowlist, never on CLI argv).
    pub fn build_sidecar_bridge(
        &self,
        sink_kind: &'static str,
        sink_table: TableId,
        source_caps: SourceCapabilities,
        sink_caps: SinkCapabilities,
        extra_secret_envs: Vec<(String, String)>,
    ) -> Result<IpcSidecarBridge, ConnectorError> {
        self.validate()?;
        let AdbcIsolationMode::SubprocessSidecar { program, args, limits } = &self.isolation else {
            return Err(ConnectorError::InvalidInput(
                "build_sidecar_bridge requires AdbcIsolationMode::SubprocessSidecar".into(),
            ));
        };
        let mut bounded = limits.clone();
        bounded.extra_envs.push(("DELTARING_ADBC_URI".into(), self.uri.clone()));
        if let Some(ref dp) = self.driver_path {
            bounded.extra_envs.push(("DELTARING_ADBC_DRIVER_PATH".into(), dp.clone()));
        }
        if let Some(ref ep) = self.entrypoint {
            bounded.extra_envs.push(("DELTARING_ADBC_ENTRYPOINT".into(), ep.clone()));
        }
        bounded.extra_envs.push(("DELTARING_ADBC_TZ".into(), self.session_timezone.clone()));
        if let Some(ref lvl) = self.isolation_level {
            bounded.extra_envs.push((
                "DELTARING_ADBC_ISOLATION".into(),
                validate_adbc_isolation_level(lvl)?.to_string(),
            ));
        }
        bounded.extra_envs.push(("DELTARING_ADBC_STMT_CACHE_CAP".into(), self.stmt_cache_cap.to_string()));
        bounded.extra_envs.push(("DELTARING_ADBC_LOB_CHUNK_BYTES".into(), self.lob_chunk_bytes.to_string()));
        bounded.extra_envs.push(("DELTARING_ADBC_MAX_LOB_BYTES".into(), self.max_lob_bytes.to_string()));
        for (k, v) in &self.options {
            bounded.extra_envs.push((format!("DELTARING_ADBC_OPT_{k}"), v.clone()));
        }
        bounded.extra_envs.extend(extra_secret_envs);
        Ok(IpcSidecarBridge::from_command_bounded(
            program.clone(),
            args.clone(),
            bounded,
            sink_kind,
            sink_table,
            source_caps,
            sink_caps,
        ))
    }
}

/// Strict whitelist validation for SQL session timezone literals (`[A-Za-z0-9_/:+-]{1,64}`).
pub fn validate_adbc_timezone(tz: &str) -> Result<&str, ConnectorError> {
    if tz.is_empty()
        || tz.len() > 64
        || !tz
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'/' | b':' | b'+' | b'-'))
        || tz.contains("--")
        || tz.contains("/*")
        || tz.contains("*/")
    {
        return Err(ConnectorError::InvalidInput(format!(
            "unsafe ADBC session_timezone '{tz}' (expected [A-Za-z0-9_/:+-]{{1,64}})"
        )));
    }
    Ok(tz)
}

/// Strict whitelist validation for SQL transaction isolation levels.
pub fn validate_adbc_isolation_level(level: &str) -> Result<&'static str, ConnectorError> {
    match level.trim().to_ascii_uppercase().as_str() {
        "READ UNCOMMITTED" | "READ_UNCOMMITTED" => Ok("READ UNCOMMITTED"),
        "READ COMMITTED" | "READ_COMMITTED" => Ok("READ COMMITTED"),
        "REPEATABLE READ" | "REPEATABLE_READ" => Ok("REPEATABLE READ"),
        "SNAPSHOT" => Ok("SNAPSHOT"),
        "SERIALIZABLE" => Ok("SERIALIZABLE"),
        other => Err(ConnectorError::InvalidInput(format!(
            "unsupported ADBC isolation_level '{other}'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn c_driver_requires_subprocess_sidecar_and_blocks_tz_injection() {
        let mut cfg = AdbcSessionConfig::in_process("oracle://host/orcl");
        cfg.driver_path = Some("/opt/adbc/libadbc_driver_oracle.so".into());
        assert!(matches!(cfg.validate(), Err(ConnectorError::PreflightRejected(_))));

        let safe = AdbcSessionConfig::for_c_driver(
            "oracle://host/orcl",
            "/opt/adbc/libadbc_driver_oracle.so",
            "deltaring-adbc-sidecar",
        );
        safe.validate().unwrap();

        assert!(validate_adbc_timezone("UTC").is_ok());
        assert!(validate_adbc_timezone("Asia/Shanghai").is_ok());
        assert!(validate_adbc_timezone("+08:00").is_ok());
        assert!(validate_adbc_timezone("UTC'; DROP TABLE t;--").is_err());
        assert!(validate_adbc_timezone("UTC--comment").is_err());
        assert_eq!(validate_adbc_isolation_level("snapshot").unwrap(), "SNAPSHOT");
        assert!(validate_adbc_isolation_level("SNAPSHOT; DROP TABLE x").is_err());
    }
}
