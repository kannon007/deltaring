//! PostgreSQL Cloud-Aware Doctor Checks (`postgres::doctor_cloud`).
//!
//! Covers AWS RDS/Aurora `rds_replication` & `rds.logical_replication = 1`, Supabase/Neon
//! transaction pooler port/host warnings (`6543` / `-pooler.`), `max_replication_slots` headroom,
//! cloud-specific `wal_level` & `REPLICA IDENTITY` diagnostics, and read-only sink detection.

#![forbid(unsafe_code)]

use deltaring_connector::{
    DoctorCheck, JobSpec, PgFlavorSpec, PgSinkCommitMode, SourceConfig, TableId,
};

use crate::pg_wal::cloud_compat::{
    detect_pg_flavor, detect_pooler_endpoint, query_rows_soft, PgServerCapabilities,
};
use crate::postgres::PgQueryClient;

fn cell_str(rows: &[Vec<Option<Vec<u8>>>], r: usize, c: usize) -> Option<String> {
    rows.get(r)
        .and_then(|row| row.get(c))
        .and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok())
        .map(str::to_string)
}

#[inline]
fn is_pg_true(v: Option<&str>) -> bool {
    matches!(v.map(str::trim), Some("t" | "true" | "TRUE" | "1" | "on" | "ON"))
}

#[inline]
fn esc_ident(s: &str) -> String { s.replace('"', "\"\"") }

fn resolve_flavor(
    client: &PgQueryClient,
    configured: PgFlavorSpec,
    host: &str,
    startup_options: Option<&str>,
) -> PgFlavorSpec {
    let caps = client.capabilities();
    if configured != PgFlavorSpec::Auto {
        configured
    } else if !matches!(caps.flavor, PgFlavorSpec::Auto | PgFlavorSpec::Postgres) {
        caps.flavor
    } else {
        detect_pg_flavor(PgFlavorSpec::Auto, host, &caps.server_version, startup_options)
    }
}

fn cloud_wal_level_fix_sql(flavor: PgFlavorSpec, user: &str) -> String {
    let q_user = esc_ident(user);
    match flavor {
        PgFlavorSpec::Rds => format!(
            "-- AWS RDS/Aurora: set DB parameter group rds.logical_replication = 1, reboot, and run: GRANT rds_replication TO \"{q_user}\";"
        ),
        PgFlavorSpec::Polardb => "-- Aliyun PolarDB: set wal_level = logical (polar_logical_replication) in PolarDB console and restart.".into(),
        PgFlavorSpec::Supabase => "-- Supabase: enable logical replication and connect directly on session port 5432 (db.<project>.supabase.co).".into(),
        PgFlavorSpec::Neon => "-- Neon: enable Logical Replication in Neon Console -> Settings and use the direct (non-pooler) endpoint.".into(),
        PgFlavorSpec::Opengauss => "-- openGauss/GaussDB: gs_guc set -N all -I all -c \"wal_level=logical\" && gs_om -t restart".into(),
        PgFlavorSpec::Auto | PgFlavorSpec::Postgres => "ALTER SYSTEM SET wal_level = 'logical'; -- restart PostgreSQL".into(),
    }
}

fn cloud_slot_fix_sql(flavor: PgFlavorSpec) -> String {
    match flavor {
        PgFlavorSpec::Rds => "-- AWS RDS/Aurora: raise max_replication_slots in DB parameter group (rds.logical_replication = 1) or SELECT pg_drop_replication_slot('<slot>');".into(),
        PgFlavorSpec::Polardb => "-- Aliyun PolarDB: raise max_replication_slots in PolarDB console or SELECT pg_drop_replication_slot('<slot>');".into(),
        _ => "ALTER SYSTEM SET max_replication_slots = 16; -- restart PostgreSQL, or SELECT pg_drop_replication_slot('<slot>');".into(),
    }
}

fn pooler_fix_hint(host: &str, port: u16, flavor: PgFlavorSpec) -> String {
    let direct_host = host.replace("-pooler.", ".");
    if host.to_ascii_lowercase().contains("-pooler.") || flavor == PgFlavorSpec::Neon {
        format!("-- Neon/PgBouncer: switch from '{host}:{port}' to direct session endpoint '{direct_host}:5432' (removing '-pooler.').")
    } else if flavor == PgFlavorSpec::Supabase || host.to_ascii_lowercase().contains(".supabase.") {
        "-- Supabase: switch from Supavisor transaction pooler (port 6543) to direct connection 'db.<project-ref>.supabase.co:5432'.".into()
    } else {
        format!("-- Switch from transaction pooler '{host}:{port}' to direct PostgreSQL session port 5432.")
    }
}

fn check_compat_banner(
    prefix: &str,
    caps: &PgServerCapabilities,
    flavor: PgFlavorSpec,
    is_streaming: bool,
    checks: &mut Vec<DoctorCheck>,
) {
    if !caps.supports_pg12_catalog() {
        let mut msg = format!(
            "detected {:?} (server_version_num={}); using PG<12/openGauss legacy catalog compatibility (omitting attgenerated/relispartition/indnkeyatts)",
            flavor, caps.server_version_num
        );
        if is_streaming && flavor == PgFlavorSpec::Opengauss {
            msg.push_str("; verify logical decoding plugin compatibility for CDC");
        }
        checks.push(DoctorCheck::warn(format!("{prefix}.pg.compat"), msg, None));
    } else if !matches!(flavor, PgFlavorSpec::Auto | PgFlavorSpec::Postgres) {
        checks.push(DoctorCheck::pass(
            format!("{prefix}.pg.flavor"),
            format!("detected cloud flavor {:?} (server_version_num={})", flavor, caps.server_version_num),
        ));
    }
}

/// Verifies logical replication privilege, accepting `rolreplication`, `rolsuper`, or AWS RDS
/// `pg_has_role(current_user, 'rds_replication', 'MEMBER')`, with actionable cloud SQL fixes.
pub fn check_pg_replication_priv(
    client: &mut PgQueryClient,
    user: &str,
    flavor: PgFlavorSpec,
    checks: &mut Vec<DoctorCheck>,
) {
    let eff_flavor = resolve_flavor(client, flavor, "", None);
    let Ok(Some(r)) = query_rows_soft(
        client,
        "SELECT rolreplication, rolsuper FROM pg_roles WHERE rolname = current_user",
    ) else {
        checks.push(DoctorCheck::warn(
            "source.pg.replication_priv",
            format!("could not inspect pg_roles privileges for role '{user}'"),
            None,
        ));
        return;
    };

    if is_pg_true(cell_str(&r.rows, 0, 0).as_deref()) || is_pg_true(cell_str(&r.rows, 0, 1).as_deref()) {
        checks.push(DoctorCheck::pass(
            "source.pg.replication_priv",
            format!("role '{user}' has REPLICATION privilege"),
        ));
        return;
    }

    let rds_sql = "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rds_replication') \
                   THEN pg_has_role(current_user, 'rds_replication', 'MEMBER') ELSE false END, \
                   EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'rds_replication')";
    let mut rds_role_exists = eff_flavor == PgFlavorSpec::Rds;
    if let Ok(Some(rds)) = query_rows_soft(client, rds_sql) {
        if is_pg_true(cell_str(&rds.rows, 0, 1).as_deref()) {
            rds_role_exists = true;
        }
        if is_pg_true(cell_str(&rds.rows, 0, 0).as_deref()) {
            checks.push(DoctorCheck::pass(
                "source.pg.replication_priv",
                format!("role '{user}' inherits AWS RDS 'rds_replication' privilege"),
            ));
            return;
        }
    }

    let q_user = esc_ident(user);
    let (detail, fix) = if rds_role_exists {
        (
            format!("role '{user}' lacks REPLICATION / AWS RDS 'rds_replication' privilege"),
            format!("GRANT rds_replication TO \"{q_user}\"; -- and ensure RDS parameter group has rds.logical_replication = 1"),
        )
    } else {
        let hint = match eff_flavor {
            PgFlavorSpec::Polardb => " -- PolarDB: enable logical replication in console",
            PgFlavorSpec::Supabase => " -- Supabase: use direct database connection on port 5432",
            PgFlavorSpec::Neon => " -- Neon: enable Logical Replication in project settings",
            _ => "",
        };
        (
            format!("role '{user}' lacks REPLICATION privilege"),
            format!("ALTER ROLE \"{q_user}\" WITH REPLICATION;{hint}"),
        )
    };
    checks.push(DoctorCheck::fail("source.pg.replication_priv", detail, Some(fix)));
}

fn check_slot_headroom(
    client: &mut PgQueryClient,
    slot_name: Option<&str>,
    eff_flavor: PgFlavorSpec,
    checks: &mut Vec<DoctorCheck>,
) {
    let slot_sql = match slot_name {
        Some(slot) => {
            let esc = slot.replace('\'', "''");
            format!(
                "SELECT current_setting('max_replication_slots')::bigint, COUNT(*)::bigint, \
                 COALESCE(SUM(CASE WHEN slot_name = '{esc}' THEN 1 ELSE 0 END), 0)::bigint \
                 FROM pg_catalog.pg_replication_slots"
            )
        }
        None => "SELECT current_setting('max_replication_slots')::bigint, COUNT(*)::bigint, 0::bigint FROM pg_catalog.pg_replication_slots".into(),
    };
    let Ok(Some(r)) = query_rows_soft(client, &slot_sql) else { return };
    let max_slots = cell_str(&r.rows, 0, 0).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let used_slots = cell_str(&r.rows, 0, 1).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
    let has_slot = cell_str(&r.rows, 0, 2).and_then(|s| s.parse::<u64>().ok()).unwrap_or(0) > 0;
    let free = max_slots.saturating_sub(used_slots);
    if max_slots == 0 {
        checks.push(DoctorCheck::fail("source.pg.slot_headroom", "max_replication_slots is 0; logical replication cannot create slots", Some(cloud_slot_fix_sql(eff_flavor))));
    } else if used_slots >= max_slots && !has_slot {
        checks.push(DoctorCheck::fail("source.pg.slot_headroom", format!("no free replication slots ({used_slots}/{max_slots} in use, 0 free)"), Some(cloud_slot_fix_sql(eff_flavor))));
    } else if free <= 1 && !has_slot {
        checks.push(DoctorCheck::warn("source.pg.slot_headroom", format!("low replication slot headroom ({used_slots}/{max_slots} in use, {free} free)"), Some(cloud_slot_fix_sql(eff_flavor))));
    } else {
        checks.push(DoctorCheck::pass("source.pg.slot_headroom", format!("replication slot headroom OK ({used_slots}/{max_slots} in use, {free} free)")));
    }
}

fn check_replica_identity_cloud(
    spec: &JobSpec,
    client: &mut PgQueryClient,
    checks: &mut Vec<DoctorCheck>,
) {
    let ri_sql = "SELECT n.nspname, c.relname, c.relreplident::text, \
                  EXISTS (SELECT 1 FROM pg_catalog.pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) \
                  FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
                  WHERE c.relkind IN ('r', 'p') AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
                    AND n.nspname NOT LIKE 'pg_toast%'";
    let Ok(Some(r)) = query_rows_soft(client, ri_sql) else { return };
    for idx in 0..r.rows.len() {
        let (Some(ns), Some(tbl), Some(ri)) = (
            cell_str(&r.rows, idx, 0), cell_str(&r.rows, idx, 1), cell_str(&r.rows, idx, 2),
        ) else { continue };
        if !spec.tables.matches(&TableId::new(&ns, &tbl)) {
            continue;
        }
        let has_pk = cell_str(&r.rows, idx, 3).map(|v| is_pg_true(Some(&v))).unwrap_or(true);
        let fix = format!("ALTER TABLE \"{}\".\"{}\" REPLICA IDENTITY FULL;", esc_ident(&ns), esc_ident(&tbl));
        if ri == "n" {
            checks.push(DoctorCheck::fail(
                format!("source.pg.cloud.replica_identity.{ns}.{tbl}"),
                format!("table '{ns}.{tbl}' has REPLICA IDENTITY NOTHING (CDC updates/deletes will fail)"),
                Some(fix),
            ));
        } else if ri == "d" && !has_pk {
            checks.push(DoctorCheck::fail(
                format!("source.pg.cloud.replica_identity.{ns}.{tbl}"),
                format!("table '{ns}.{tbl}' has REPLICA IDENTITY DEFAULT without a primary key (CDC updates/deletes will fail)"),
                Some(fix),
            ));
        }
    }
}

/// Cloud-specific source doctor checks: flavor/PG<12 compat, Supabase/Neon pooler warnings,
/// cloud-aware `wal_level`, `max_replication_slots` headroom, and `REPLICA IDENTITY` readiness.
pub fn check_pg_source_cloud(
    spec: &JobSpec,
    client: &mut PgQueryClient,
    host: &str,
    port: u16,
    user: &str,
    flavor: PgFlavorSpec,
    checks: &mut Vec<DoctorCheck>,
) {
    let (startup_options, slot_name) = match &spec.source {
        SourceConfig::Postgres { startup_options, slot_name, .. } => (startup_options.as_deref(), slot_name.as_deref()),
        _ => (None, None),
    };
    let eff_flavor = resolve_flavor(client, flavor, host, startup_options);
    let caps = client.capabilities().clone();
    let streaming = spec.read_mode.is_streaming();
    check_compat_banner("source", &caps, eff_flavor, streaming, checks);

    if let Some(reason) = detect_pooler_endpoint(host, port, eff_flavor) {
        let detail = if streaming {
            format!("{reason} ({host}:{port}); PostgreSQL logical replication CDC requires a direct session connection on port 5432")
        } else {
            format!("{reason} ({host}:{port}); repeatable-read snapshots work best on direct session port 5432")
        };
        checks.push(DoctorCheck::warn("source.pg.pooler", detail, Some(pooler_fix_hint(host, port, eff_flavor))));
    }

    if !streaming {
        return;
    }

    if let Ok(Some(r)) = query_rows_soft(client, "SHOW wal_level") {
        let lvl = cell_str(&r.rows, 0, 0).unwrap_or_default();
        if lvl.eq_ignore_ascii_case("logical") {
            checks.push(DoctorCheck::pass("source.pg.cloud.wal_level", "wal_level = logical"));
        } else {
            checks.push(DoctorCheck::fail(
                "source.pg.cloud.wal_level",
                format!("wal_level is '{lvl}', expected 'logical'"),
                Some(cloud_wal_level_fix_sql(eff_flavor, user)),
            ));
        }
    }
    check_slot_headroom(client, slot_name, eff_flavor, checks);
    check_replica_identity_cloud(spec, client, checks);
}

/// Cloud-specific sink doctor checks: pooler/2PC warnings, primary read-write verification, and compat.
pub fn check_pg_sink_cloud(
    client: &mut PgQueryClient,
    host: &str,
    port: u16,
    flavor: PgFlavorSpec,
    commit_mode: PgSinkCommitMode,
    checks: &mut Vec<DoctorCheck>,
) {
    let eff_flavor = resolve_flavor(client, flavor, host, None);
    let caps = client.capabilities().clone();
    check_compat_banner("sink", &caps, eff_flavor, false, checks);

    if let Some(reason) = detect_pooler_endpoint(host, port, eff_flavor) {
        let note = if commit_mode == PgSinkCommitMode::Prepared2Pc {
            "prepared_2pc and session staging tables require a direct session connection on port 5432"
        } else {
            "TEMP TABLE staging works best on a direct session connection on port 5432"
        };
        checks.push(DoctorCheck::warn("sink.pg.pooler", format!("{reason} ({host}:{port}); {note}"), Some(pooler_fix_hint(host, port, eff_flavor))));
    }

    if commit_mode == PgSinkCommitMode::Prepared2Pc
        && matches!(eff_flavor, PgFlavorSpec::Neon | PgFlavorSpec::Supabase)
    {
        checks.push(DoctorCheck::warn(
            "sink.pg.cloud.prepared_2pc",
            format!("{eff_flavor:?} managed tiers typically disable max_prepared_transactions (0)"),
            Some("-- Set sink.commit_mode: single_txn_ledger for managed serverless PostgreSQL.".into()),
        ));
    }

    if let Ok(Some(r)) = query_rows_soft(client, "SELECT pg_catalog.pg_is_in_recovery(), current_setting('transaction_read_only')") {
        let in_recovery = is_pg_true(cell_str(&r.rows, 0, 0).as_deref());
        let tx_ro = is_pg_true(cell_str(&r.rows, 0, 1).as_deref());
        if in_recovery || tx_ro {
            checks.push(DoctorCheck::fail(
                "sink.pg.read_only",
                format!("target PostgreSQL {host}:{port} is in read-only / recovery mode"),
                Some("-- Point sink.host to the primary read-write endpoint (not a read replica).".into()),
            ));
        } else {
            checks.push(DoctorCheck::pass("sink.pg.read_only", format!("target PostgreSQL {host}:{port} is primary read-write")));
        }
    }
}
