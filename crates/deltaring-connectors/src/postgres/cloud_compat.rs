//! PostgreSQL Cloud & Derivative Compatibility Layer (`postgres::cloud_compat`).
//!
//! Handles server version & cloud/derivative flavor detection (`PG < 12`, `openGauss`/`GaussDB`,
//! AWS RDS/Aurora, Aliyun PolarDB, Supabase, Neon) from `ParameterStatus ('S')` + config,
//! pooler endpoint detection, and transaction-safe soft SQL probing (`SAVEPOINT`).

#![forbid(unsafe_code)]

use deltaring_connector::PgFlavorSpec;

use crate::pg_wal::query_wire::{PgQueryClient, PgQueryResult};
pub use crate::pg_wal::sink_ddl::{
    canonical_long_tail_pg_type_name, long_tail_pg_oid_type, long_tail_pg_type,
    PG_TYPE_NAME_META_KEY,
};
use crate::pg_wal::wire::PgWalError;

/// Runtime PostgreSQL server capabilities detected from `ParameterStatus` & config flavor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgServerCapabilities {
    pub flavor: PgFlavorSpec,
    pub server_version: String,
    pub server_version_num: u32,
    pub supports_attgenerated: bool,
    pub supports_indnkeyatts: bool,
    pub supports_relispartition: bool,
    pub supports_pgoutput_v2: bool,
    pub supports_pgoutput_binary: bool,
    pub supports_pgoutput_messages: bool,
    pub supports_pubviaroot: bool,
}

impl Default for PgServerCapabilities {
    fn default() -> Self {
        Self {
            flavor: PgFlavorSpec::Auto,
            server_version: String::new(),
            server_version_num: 160_000,
            supports_attgenerated: true,
            supports_indnkeyatts: true,
            supports_relispartition: true,
            supports_pgoutput_v2: true,
            supports_pgoutput_binary: true,
            supports_pgoutput_messages: true,
            supports_pubviaroot: true,
        }
    }
}

impl PgServerCapabilities {
    /// Builds server capabilities from startup `ParameterStatus` values, host, and configured flavor.
    pub fn detect(
        configured: PgFlavorSpec,
        host: &str,
        server_version: Option<&str>,
        server_version_num: Option<u32>,
        startup_options: Option<&str>,
    ) -> Self {
        let ver_str = server_version.unwrap_or("").trim().to_string();
        let flavor = detect_pg_flavor(configured, host, &ver_str, startup_options);
        let version_num = server_version_num
            .filter(|&n| n > 0)
            .or_else(|| parse_pg_server_version_num(&ver_str))
            .unwrap_or(if flavor == PgFlavorSpec::Opengauss { 90_204 } else { 160_000 });
        let not_og = flavor != PgFlavorSpec::Opengauss;
        Self {
            flavor,
            server_version: ver_str,
            server_version_num: version_num,
            supports_attgenerated: not_og && version_num >= 120_000,
            supports_indnkeyatts: not_og && version_num >= 110_000,
            supports_relispartition: not_og && version_num >= 100_000,
            supports_pgoutput_v2: not_og && version_num >= 140_000,
            supports_pgoutput_binary: not_og && version_num >= 140_000,
            supports_pgoutput_messages: not_og && version_num >= 140_000,
            supports_pubviaroot: not_og && version_num >= 130_000,
        }
    }

    /// Returns `true` iff PG 12+ catalog columns (`attgenerated`, `relispartition`, `indnkeyatts`)
    /// are safe to reference (false on PG < 12 and `openGauss`/`GaussDB`).
    #[inline]
    pub fn supports_pg12_catalog(&self) -> bool {
        self.flavor != PgFlavorSpec::Opengauss
            && self.server_version_num >= 120_000
            && self.supports_attgenerated
            && self.supports_indnkeyatts
            && self.supports_relispartition
    }

    /// Returns `true` when connected to an `openGauss`/`GaussDB` derivative.
    #[inline]
    pub fn is_opengauss(&self) -> bool {
        self.flavor == PgFlavorSpec::Opengauss
    }

    /// Returns `true` when the server supports `pgoutput` logical replication CDC
    /// (PostgreSQL 10+ or `openGauss`/`GaussDB` derivatives).
    #[inline]
    pub fn supports_pgoutput_cdc(&self) -> bool {
        self.is_opengauss() || self.server_version_num >= 100_000
    }
}

/// Parses a PostgreSQL `server_version` banner (e.g. `"16.4 (Ubuntu ...)"`, `"11.22"`,
/// `"9.2.4 (openGauss 5.0.0 ...)"`, `"17beta2"`) into PostgreSQL's `PG_VERSION_NUM` integer.
pub fn parse_pg_server_version_num(version: &str) -> Option<u32> {
    let bytes = version.as_bytes();
    let mut i = bytes.iter().position(|b| b.is_ascii_digit())?;
    let (mut nums, mut count) = ([0u32; 3], 0usize);
    while i < bytes.len() && count < 3 {
        let d_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == d_start {
            break;
        }
        nums[count] = std::str::from_utf8(&bytes[d_start..i]).ok()?.parse::<u32>().ok()?;
        count += 1;
        if i < bytes.len() && bytes[i] == b'.' {
            i += 1;
        } else {
            break;
        }
    }
    if count == 0 {
        return None;
    }
    let major = nums[0];
    if major >= 10 {
        major.checked_mul(10_000)?.checked_add(nums[1])
    } else {
        major
            .checked_mul(10_000)?
            .checked_add(nums[1].checked_mul(100)?)?
            .checked_add(nums[2])
    }
}

/// Resolves PostgreSQL cloud/derivative flavor from explicit config, host, `server_version`, and options.
pub fn detect_pg_flavor(
    configured: PgFlavorSpec,
    host: &str,
    server_version: &str,
    startup_options: Option<&str>,
) -> PgFlavorSpec {
    if configured != PgFlavorSpec::Auto {
        return configured;
    }
    let ver = server_version.to_ascii_lowercase();
    let h = host.trim().to_ascii_lowercase();
    let opts = startup_options.unwrap_or("").to_ascii_lowercase();

    if ver.contains("opengauss") || ver.contains("gaussdb") || ver.contains("mogdb") {
        PgFlavorSpec::Opengauss
    } else if ver.contains("polardb")
        || h.contains(".polardb.")
        || h.contains(".polar.")
        || h.contains(".pg.rds.aliyuncs.com")
        || h.contains(".rwlb.rds.aliyuncs.com")
    {
        PgFlavorSpec::Polardb
    } else if h.contains(".rds.amazonaws.com") || ver.contains("aurora") {
        PgFlavorSpec::Rds
    } else if h.contains(".supabase.co") || h.contains(".supabase.com") {
        PgFlavorSpec::Supabase
    } else if h.contains(".neon.tech") || opts.contains("endpoint=ep-") {
        PgFlavorSpec::Neon
    } else {
        PgFlavorSpec::Postgres
    }
}

/// Detects Supabase / Neon / PgBouncer transaction pooler endpoints where logical replication CDC
/// should use the direct session host/port (`5432`) instead.
pub fn detect_pooler_endpoint(host: &str, port: u16, flavor: PgFlavorSpec) -> Option<&'static str> {
    let h = host.trim().to_ascii_lowercase();
    if h.contains("-pooler.") {
        return Some("Neon/PgBouncer '-pooler.' hostname detected");
    }
    if h.contains(".pooler.supabase.") {
        return Some("Supabase Supavisor pooler hostname detected");
    }
    if port == 6543 {
        return Some(if flavor == PgFlavorSpec::Supabase {
            "Supabase transaction pooler port 6543 detected"
        } else {
            "transaction pooler port 6543 detected"
        });
    }
    None
}

/// Builds the multi-table `pg_index` PK query, omitting `indnkeyatts` (and `WITH ORDINALITY`)
/// when `!caps.supports_indnkeyatts` (PG < 11 / openGauss).
pub(crate) fn build_pg_catalog_pk_sql(filter: &str, caps: &PgServerCapabilities) -> String {
    if caps.supports_indnkeyatts {
        format!(
            "SELECT c.oid, a.attname FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary \
             CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.attnum \
             WHERE {filter} AND k.ord <= i.indnkeyatts AND a.attnum > 0 AND NOT a.attisdropped ORDER BY c.oid, k.ord"
        )
    } else {
        format!(
            "SELECT c.oid, a.attname FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             JOIN pg_catalog.pg_index i ON i.indrelid = c.oid AND i.indisprimary \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) \
             WHERE {filter} AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY c.oid, pg_catalog.strpos(' ' || i.indkey::text || ' ', ' ' || a.attnum::text || ' ')"
        )
    }
}

/// Builds the single-table `pg_index` PK query, omitting `indnkeyatts` (and `WITH ORDINALITY`)
/// when `!caps.supports_indnkeyatts` (PG < 11 / openGauss).
pub(crate) fn build_pg_single_table_pk_sql(rel_oid: u32, caps: &PgServerCapabilities) -> String {
    if caps.supports_indnkeyatts {
        format!(
            "SELECT a.attname FROM pg_catalog.pg_index i \
             CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum \
             WHERE i.indrelid = {rel_oid} AND i.indisprimary AND k.ord <= i.indnkeyatts \
               AND a.attnum > 0 AND NOT a.attisdropped ORDER BY k.ord"
        )
    } else {
        format!(
            "SELECT a.attname FROM pg_catalog.pg_index i \
             JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
             WHERE i.indrelid = {rel_oid} AND i.indisprimary AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY pg_catalog.strpos(' ' || i.indkey::text || ' ', ' ' || a.attnum::text || ' ')"
        )
    }
}

/// Executes an optional probe query without aborting an active PostgreSQL transaction.
///
/// - When `tx_status == b'I'` (idle), executes directly with zero extra round-trips.
/// - When `tx_status == b'T'` (open transaction), wraps in `SAVEPOINT _dr_soft_probe` and rolls
///   back to the savepoint on SQL `ErrorResponse` so outer snapshot transactions remain healthy.
/// - Always propagates transport/EOF errors (`client.is_closed()`).
pub(crate) fn query_rows_soft(
    client: &mut PgQueryClient,
    sql: &str,
) -> Result<Option<PgQueryResult>, PgWalError> {
    if client.tx_status() == b'E' {
        return Err(PgWalError::Protocol(
            "cannot run soft probe in already-aborted PostgreSQL transaction".into(),
        ));
    }
    let in_tx = client.tx_status() == b'T';
    if in_tx {
        client.execute("SAVEPOINT _dr_soft_probe")?;
    }
    match client.query_rows(sql) {
        Ok(res) => {
            if in_tx {
                client.execute("RELEASE SAVEPOINT _dr_soft_probe")?;
            }
            Ok(Some(res))
        }
        Err(err) => {
            if client.is_closed() {
                return Err(err);
            }
            if in_tx {
                client.execute("ROLLBACK TO SAVEPOINT _dr_soft_probe")?;
                client.execute("RELEASE SAVEPOINT _dr_soft_probe")?;
            }
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_matrix_covers_pg96_through_pg17_and_opengauss() {
        // Default baseline is PG 16 modern T1.
        let def = PgServerCapabilities::default();
        assert_eq!(def.server_version_num, 160_000);
        assert!(def.supports_pg12_catalog() && def.supports_pgoutput_cdc());
        assert!(def.supports_pgoutput_v2 && def.supports_pgoutput_binary && def.supports_pgoutput_messages && def.supports_pubviaroot);

        // (banner, expected_num, cdc, relispart, indnkey, attgen, pubviaroot, v2/bin/msg, is_og)
        let cases = [
            ("9.6.24", 90_624, false, false, false, false, false, false, false),
            ("10.23", 100_023, true, true, false, false, false, false, false),
            ("11.22", 110_022, true, true, true, false, false, false, false),
            ("12.22 (Debian 12.22-1)", 120_022, true, true, true, true, false, false, false),
            ("13.18", 130_018, true, true, true, true, true, false, false),
            ("14.15", 140_015, true, true, true, true, true, true, false),
            ("16.4 (Ubuntu 16.4-1)", 160_004, true, true, true, true, true, true, false),
            ("17.2", 170_002, true, true, true, true, true, true, false),
            ("9.2.4 (openGauss 5.0.0 build a07d57c3)", 90_204, true, false, false, false, false, false, true),
        ];

        for (ver, exp_num, exp_cdc, exp_part, exp_key, exp_gen, exp_pvr, exp_v2, exp_og) in cases {
            let c = PgServerCapabilities::detect(PgFlavorSpec::Auto, "127.0.0.1", Some(ver), None, None);
            assert_eq!(c.server_version_num, exp_num, "version={ver}");
            assert_eq!(c.is_opengauss(), exp_og, "is_opengauss version={ver}");
            assert_eq!(c.supports_pgoutput_cdc(), exp_cdc, "cdc version={ver}");
            assert_eq!(c.supports_relispartition, exp_part, "relispartition version={ver}");
            assert_eq!(c.supports_indnkeyatts, exp_key, "indnkeyatts version={ver}");
            assert_eq!(c.supports_attgenerated, exp_gen, "attgenerated version={ver}");
            assert_eq!(c.supports_pubviaroot, exp_pvr, "pubviaroot version={ver}");
            assert_eq!(c.supports_pgoutput_v2, exp_v2, "pgoutput_v2 version={ver}");
            assert_eq!(c.supports_pgoutput_binary, exp_v2, "pgoutput_binary version={ver}");
            assert_eq!(c.supports_pgoutput_messages, exp_v2, "pgoutput_messages version={ver}");
        }

        // GaussDB with spoofed PG 14 version_num still stays gated as openGauss.
        let gauss = PgServerCapabilities::detect(
            PgFlavorSpec::Auto, "10.0.0.5", Some("GaussDB Kernel 505.1"), Some(140_005), None,
        );
        assert!(gauss.is_opengauss() && gauss.supports_pgoutput_cdc());
        assert!(!gauss.supports_pgoutput_v2 && !gauss.supports_pgoutput_binary && !gauss.supports_pgoutput_messages && !gauss.supports_pubviaroot);
    }
}
