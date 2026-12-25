//! ClickHouse Server Version Parsing, Capability Matrix & Doctor Checks (`clickhouse::compat`).
//!
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`). Detects ClickHouse server version
//! once per [`ClickHouseHttpClient`] via `SELECT version()` and caches capabilities across
//! `Clone` with zero per-batch overhead.

#![forbid(unsafe_code)]

use deltaring_connector::{ClickHouseEngineSpec, DoctorCheck};

use crate::clickhouse::ClickHouseHttpClient;
use crate::error::LakehouseError;

/// Version-derived ClickHouse server capability matrix.
///
/// [`Default`] represents the modern T1 ClickHouse `24+` baseline so existing callers and
/// modern clusters pay zero overhead.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ClickHouseCapabilities {
    pub version: (u32, u32, u32),
    pub supports_non_replicated_dedup_window: bool,
    pub supports_insert_dedup_token: bool,
    pub supports_replacing_is_deleted: bool,
}

impl Default for ClickHouseCapabilities {
    fn default() -> Self {
        Self {
            version: (24, 0, 0),
            supports_non_replicated_dedup_window: true,
            supports_insert_dedup_token: true,
            supports_replacing_is_deleted: true,
        }
    }
}

/// Parses ClickHouse `SELECT version()` strings such as `"22.8.21.38"`, `"23.8.14.6"`,
/// `"24.8.3.59"`, or `"25.1.1"` into `(major, minor, patch)`.
pub fn parse_clickhouse_version(raw: &str) -> Option<(u32, u32, u32)> {
    let token = raw.split_whitespace().next()?;
    if token.is_empty() {
        return None;
    }
    let mut parts = token.split('.');
    let parse_leading = |seg: &str| -> Option<u32> {
        let digits: String = seg.chars().take_while(char::is_ascii_digit).collect();
        if digits.is_empty() { None } else { digits.parse().ok() }
    };
    let major = parse_leading(parts.next()?)?;
    let minor = parse_leading(parts.next()?)?;
    let patch = match parts.next() {
        Some(seg) => parse_leading(seg).unwrap_or(0),
        None => 0,
    };
    Some((major, minor, patch))
}

impl ClickHouseCapabilities {
    /// Derives capability flags from a parsed `(major, minor, patch)` ClickHouse version tuple.
    pub const fn from_version(version: (u32, u32, u32)) -> Self {
        let (maj, min, _patch) = version;
        Self {
            version,
            supports_non_replicated_dedup_window: maj > 22 || (maj == 22 && min >= 10),
            supports_insert_dedup_token: maj > 22 || (maj == 22 && min >= 12),
            supports_replacing_is_deleted: maj > 23 || (maj == 23 && min >= 2),
        }
    }

    /// Parses a ClickHouse `SELECT version()` string into [`ClickHouseCapabilities`].
    /// Falls back to [`Self::default`] if the string cannot be parsed.
    pub fn from_version_str(raw: &str) -> Self {
        match parse_clickhouse_version(raw) {
            Some(v) => Self::from_version(v),
            None => Self::default(),
        }
    }

    /// `output_format_arrow_compression_method` HTTP setting was added in ClickHouse `23.3`.
    pub const fn supports_arrow_compression_setting(&self) -> bool {
        self.version.0 > 23 || (self.version.0 == 23 && self.version.1 >= 3)
    }

    pub fn version_display(&self) -> String {
        format!("{}.{}.{}", self.version.0, self.version.1, self.version.2)
    }
}

impl ClickHouseHttpClient {
    /// Returns cached capabilities if [`Self::server_capabilities`] has already been probed.
    pub fn cached_capabilities(&self) -> Option<ClickHouseCapabilities> {
        self.cached_caps
    }

    /// Pre-populates cached capabilities (propagated across `Clone`).
    pub fn set_cached_capabilities(&mut self, caps: ClickHouseCapabilities) {
        self.cached_caps = Some(caps);
        if !caps.supports_arrow_compression_setting() {
            self.arrow_compression_unsupported = true;
        }
    }

    /// Queries `SELECT version()` once per client instance, caches the derived
    /// [`ClickHouseCapabilities`] (preserved across `Clone`), and returns it with zero
    /// per-batch overhead on subsequent calls.
    pub fn server_capabilities(&mut self) -> Result<ClickHouseCapabilities, LakehouseError> {
        if let Some(caps) = self.cached_caps {
            return Ok(caps);
        }
        let rows = self.query_tsv("SELECT version()")?;
        let raw = rows
            .first()
            .and_then(|r| r.first())
            .map(String::as_str)
            .unwrap_or("");
        let caps = ClickHouseCapabilities::from_version_str(raw);
        self.set_cached_capabilities(caps);
        Ok(caps)
    }
}

/// Evaluates ClickHouse version/capability compatibility checks for `deltaring doctor`.
pub(crate) fn evaluate_clickhouse_doctor_caps(
    caps: ClickHouseCapabilities,
    engine: ClickHouseEngineSpec,
    require_exact_once: bool,
    checks: &mut Vec<DoctorCheck>,
) {
    let ver = caps.version_display();
    checks.push(DoctorCheck::pass(
        "sink.clickhouse.version",
        format!("detected ClickHouse server version {ver}"),
    ));
    if !caps.supports_non_replicated_dedup_window {
        checks.push(DoctorCheck::warn(
            "sink.clickhouse.compat.dedup_window",
            format!(
                "ClickHouse {ver} (< 22.10) lacks non_replicated_deduplication_window; DDL omits this setting and non-replicated MergeTree tables cannot deduplicate replays"
            ),
            Some("Upgrade to ClickHouse >= 22.12 (recommended 24+) or use Replicated*MergeTree".into()),
        ));
    }
    if !caps.supports_insert_dedup_token {
        if require_exact_once {
            checks.push(DoctorCheck::fail(
                "sink.clickhouse.compat.dedup_token",
                format!(
                    "ClickHouse {ver} (< 22.12) lacks insert_deduplication_token; cannot satisfy require_exact_once = true"
                ),
                Some("Upgrade to ClickHouse >= 22.12 or set require_exact_once: false".into()),
            ));
        } else {
            checks.push(DoctorCheck::warn(
                "sink.clickhouse.compat.dedup_token",
                format!(
                    "ClickHouse {ver} (< 22.12) lacks insert_deduplication_token; sink omits token header and reports AtLeastOnce commit guarantee"
                ),
                Some("Upgrade to ClickHouse >= 22.12 (recommended 24+) for IdempotentReplay".into()),
            ));
        }
    }
    if !caps.supports_replacing_is_deleted && matches!(engine, ClickHouseEngineSpec::ReplacingMergeTree) {
        checks.push(DoctorCheck::fail(
            "sink.clickhouse.compat.replacing_is_deleted",
            format!(
                "ClickHouse {ver} (< 23.2) does not support ReplacingMergeTree with is_deleted column"
            ),
            Some("Upgrade to ClickHouse >= 23.2 or set engine: collapsing_merge_tree".into()),
        ));
    }
}

/// Probes `SELECT version()` on a live ClickHouse client and appends doctor checks.
pub(crate) fn check_clickhouse_doctor_version(
    client: &mut ClickHouseHttpClient,
    engine: ClickHouseEngineSpec,
    require_exact_once: bool,
    checks: &mut Vec<DoctorCheck>,
    scrub_ep: &dyn Fn(String) -> String,
) -> ClickHouseCapabilities {
    match client.server_capabilities() {
        Ok(caps) => {
            evaluate_clickhouse_doctor_caps(caps, engine, require_exact_once, checks);
            caps
        }
        Err(e) => {
            checks.push(DoctorCheck::warn(
                "sink.clickhouse.version",
                scrub_ep(format!("failed to detect ClickHouse version: {e}")),
                None,
            ));
            ClickHouseCapabilities::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;

    use deltaring_connector::DoctorStatus;

    use super::*;
    use crate::clickhouse::ClickHouseClientConfig;

    #[test]
    fn parse_version_and_capability_matrix_boundaries() {
        assert_eq!(parse_clickhouse_version("22.8.21.38"), Some((22, 8, 21)));
        assert_eq!(parse_clickhouse_version("23.8.14.6\n"), Some((23, 8, 14)));
        assert_eq!(parse_clickhouse_version("24.8.3.59"), Some((24, 8, 3)));
        assert_eq!(parse_clickhouse_version("25.1.1"), Some((25, 1, 1)));
        assert_eq!(parse_clickhouse_version("22.10"), Some((22, 10, 0)));
        assert_eq!(parse_clickhouse_version("23.2.1-alpine"), Some((23, 2, 1)));
        assert_eq!(parse_clickhouse_version(""), None);
        assert_eq!(parse_clickhouse_version("unknown"), None);
        assert_eq!(ClickHouseCapabilities::from_version_str("unparseable"), ClickHouseCapabilities::default());

        let matrix = [
            ("22.8.21.38", (22, 8, 21), false, false, false, false),
            ("22.10.1.1", (22, 10, 1), true, false, false, false),
            ("22.12.3.5", (22, 12, 3), true, true, false, false),
            ("23.1.9.10", (23, 1, 9), true, true, false, false),
            ("23.2.1.2537", (23, 2, 1), true, true, true, false),
            ("23.3.1.2823", (23, 3, 1), true, true, true, true),
            ("23.8.14.6", (23, 8, 14), true, true, true, true),
            ("24.8.3.59", (24, 8, 3), true, true, true, true),
            ("25.1.1", (25, 1, 1), true, true, true, true),
        ];
        for (raw, ver, non_rep, dedup_tok, rep_del, arrow_comp) in matrix {
            let caps = ClickHouseCapabilities::from_version_str(raw);
            assert_eq!(caps.version, ver, "raw={raw}");
            assert_eq!(caps.supports_non_replicated_dedup_window, non_rep, "raw={raw}");
            assert_eq!(caps.supports_insert_dedup_token, dedup_tok, "raw={raw}");
            assert_eq!(caps.supports_replacing_is_deleted, rep_del, "raw={raw}");
            assert_eq!(caps.supports_arrow_compression_setting(), arrow_comp, "raw={raw}");
        }
    }

    #[test]
    fn client_server_capabilities_queries_once_and_preserves_cache_across_clone() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut raw = Vec::new();
            let mut hdr_end = None;
            let mut buf = [0u8; 2048];
            while hdr_end.is_none() {
                let n = s.read(&mut buf).unwrap();
                raw.extend_from_slice(&buf[..n]);
                hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
            }
            let end = hdr_end.unwrap();
            let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
            let clen: usize = hdr
                .lines()
                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok()))
                .unwrap_or(0);
            while raw.len() < end + clen {
                let n = s.read(&mut buf).unwrap();
                raw.extend_from_slice(&buf[..n]);
            }
            let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
            assert_eq!(q, "SELECT version() FORMAT TabSeparated");
            let body = b"22.8.21.38\n";
            write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
            s.write_all(body).unwrap();
        });

        let mut cli = ClickHouseHttpClient::new(
            ClickHouseClientConfig::new(vec![format!("http://{addr}")], "default"),
        )
        .unwrap();
        assert!(cli.cached_capabilities().is_none());
        let caps1 = cli.server_capabilities().unwrap();
        assert_eq!(caps1.version, (22, 8, 21));
        assert!(!caps1.supports_non_replicated_dedup_window);
        assert!(!caps1.supports_insert_dedup_token);
        assert!(!caps1.supports_replacing_is_deleted);

        // Second call and cloned client must NOT hit the server again!
        let caps2 = cli.server_capabilities().unwrap();
        assert_eq!(caps2, caps1);
        let mut cloned = cli.clone();
        assert_eq!(cloned.cached_capabilities(), Some(caps1));
        assert_eq!(cloned.server_capabilities().unwrap(), caps1);
        srv.join().unwrap();
    }

    #[test]
    fn doctor_caps_matrix_emits_expected_pass_warn_and_fail_statuses() {
        let mut c24 = Vec::new();
        evaluate_clickhouse_doctor_caps(
            ClickHouseCapabilities::from_version_str("24.8.3.59"),
            ClickHouseEngineSpec::ReplacingMergeTree,
            true,
            &mut c24,
        );
        assert_eq!(c24.len(), 1);
        assert_eq!(c24[0].status, DoctorStatus::Pass);
        assert!(c24[0].detail.contains("24.8.3"));

        let mut c22_col = Vec::new();
        evaluate_clickhouse_doctor_caps(
            ClickHouseCapabilities::from_version_str("22.8.21.38"),
            ClickHouseEngineSpec::CollapsingMergeTree,
            false,
            &mut c22_col,
        );
        assert!(c22_col.iter().any(|c| c.name == "sink.clickhouse.version" && c.status == DoctorStatus::Pass));
        assert!(c22_col.iter().any(|c| c.name == "sink.clickhouse.compat.dedup_window" && c.status == DoctorStatus::Warn));
        assert!(c22_col.iter().any(|c| c.name == "sink.clickhouse.compat.dedup_token" && c.status == DoctorStatus::Warn));
        assert!(!c22_col.iter().any(|c| c.status == DoctorStatus::Fail));

        let mut c22_rep = Vec::new();
        evaluate_clickhouse_doctor_caps(
            ClickHouseCapabilities::from_version_str("22.8.21.38"),
            ClickHouseEngineSpec::ReplacingMergeTree,
            true,
            &mut c22_rep,
        );
        assert!(c22_rep.iter().any(|c| c.name == "sink.clickhouse.compat.replacing_is_deleted" && c.status == DoctorStatus::Fail));
        assert!(c22_rep.iter().any(|c| c.name == "sink.clickhouse.compat.dedup_token" && c.status == DoctorStatus::Fail));

        let mut c23_1_rep = Vec::new();
        evaluate_clickhouse_doctor_caps(
            ClickHouseCapabilities::from_version_str("23.1.9.10"),
            ClickHouseEngineSpec::ReplacingMergeTree,
            false,
            &mut c23_1_rep,
        );
        assert!(c23_1_rep.iter().any(|c| c.name == "sink.clickhouse.compat.replacing_is_deleted" && c.status == DoctorStatus::Fail));
        assert!(!c23_1_rep.iter().any(|c| c.status == DoctorStatus::Warn));
    }
}
