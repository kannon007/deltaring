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

    if !caps.supports_pgoutput_cdc() {
        checks.push(DoctorCheck::fail(
            "source.pg.pgoutput_cdc",
            format!(
                "PostgreSQL server_version_num={} (< 10) does not support pgoutput logical replication CDC",
                caps.server_version_num
            ),
            Some("-- Upgrade source to PostgreSQL 10+ for pgoutput CDC, or set read_mode: full_snapshot.".into()),
        ));
        return;
    } else if !caps.is_opengauss() && !caps.supports_pgoutput_v2 {
        checks.push(DoctorCheck::pass(
            "source.pg.pgoutput_cdc",
            format!(
                "PostgreSQL server_version_num={} uses pgoutput v1 text mode (streaming/binary/messages require PG 14+)",
                caps.server_version_num
            ),
        ));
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use deltaring_connector::{parse_job_yaml_expanded, DoctorStatus};
    use crate::postgres::PgReplicationClientConfig;

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
    }

    fn read_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
        let mut body = vec![0u8; len];
        if !body.is_empty() { s.read_exact(&mut body).unwrap(); }
        (hdr[0], body)
    }

    fn send_rows(s: &mut TcpStream, rows: &[&[&str]]) {
        let ncols = rows.first().map_or(1, |r| r.len());
        let mut td = Vec::new();
        td.extend_from_slice(&(ncols as i16).to_be_bytes());
        for i in 0..ncols {
            td.extend_from_slice(format!("c{i}\0").as_bytes());
            td.extend_from_slice(&[0; 4]);
            td.extend_from_slice(&[0; 2]);
            td.extend_from_slice(&25u32.to_be_bytes());
            td.extend_from_slice(&(-1i16).to_be_bytes());
            td.extend_from_slice(&(-1i32).to_be_bytes());
            td.extend_from_slice(&[0; 2]);
        }
        write_frame(s, b'T', &td);
        for row in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in *row {
                dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
                dr.extend_from_slice(cell.as_bytes());
            }
            write_frame(s, b'D', &dr);
        }
        write_frame(s, b'C', b"SELECT\0");
        write_frame(s, b'Z', b"I");
    }

    fn make_spec(port: u16, mode: &str) -> JobSpec {
        let yaml = format!(
            "version: 1\nname: doc_pg_ver\nread_mode: {mode}\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: {port}\n  user: postgres\n  database: db\n  slot_name: s1\n  publication: p1\n\
             tables:\n  namespaces: [\"public\"]\n  include: [\"public.*\"]\n\
             sink:\n  kind: postgres\n  host: 127.0.0.1\n  port: {port}\n  user: postgres\n  database: db\n\
             state:\n  checkpoint_dir: \"./scratch/unused_doc\"\n"
        );
        parse_job_yaml_expanded(&yaml).unwrap()
    }

    #[test]
    fn doctor_cloud_rejects_pg96_streaming_and_notes_pg12_v1_mode() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            for &(ver, serve_stream_probes) in &[("9.6.24", false), ("9.6.24", false), ("12.22", true)] {
                let (mut s, _) = listener.accept().unwrap();
                let mut len_buf = [0u8; 4];
                s.read_exact(&mut len_buf).unwrap();
                let mut sbody = vec![0u8; i32::from_be_bytes(len_buf) as usize - 4];
                s.read_exact(&mut sbody).unwrap();
                write_frame(&mut s, b'R', &0i32.to_be_bytes());
                let mut ps = b"server_version\0".to_vec();
                ps.extend_from_slice(ver.as_bytes());
                ps.push(0);
                write_frame(&mut s, b'S', &ps);
                write_frame(&mut s, b'Z', b"I");
                assert_eq!(read_frame(&mut s).0, b'Q');
                write_frame(&mut s, b'C', b"SET\0");
                write_frame(&mut s, b'Z', b"I");
                if serve_stream_probes {
                    assert_eq!(read_frame(&mut s).0, b'Q'); // SHOW wal_level
                    send_rows(&mut s, &[&["logical"]]);
                    assert_eq!(read_frame(&mut s).0, b'Q'); // slot headroom
                    send_rows(&mut s, &[&["8", "1", "0"]]);
                    assert_eq!(read_frame(&mut s).0, b'Q'); // replica identity
                    send_rows(&mut s, &[]);
                }
                assert_eq!(read_frame(&mut s).0, b'X');
            }
        });
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "db");

        // 1. PG 9.6 streaming -> fail-closed DoctorCheck::fail
        let mut c96_stream = PgQueryClient::connect(&cfg).unwrap();
        let mut ch_fail = Vec::new();
        check_pg_source_cloud(&make_spec(port, "snapshot_then_cdc"), &mut c96_stream, "127.0.0.1", port, "postgres", PgFlavorSpec::Auto, &mut ch_fail);
        let cdc_fail = ch_fail.iter().find(|c| c.name == "source.pg.pgoutput_cdc").expect("missing pgoutput_cdc fail");
        assert_eq!(cdc_fail.status, DoctorStatus::Fail);
        assert!(cdc_fail.detail.contains("< 10"));
        c96_stream.close().unwrap();

        // 2. PG 9.6 full_snapshot -> no failure (legacy catalog warn only)
        let mut c96_snap = PgQueryClient::connect(&cfg).unwrap();
        let mut ch_snap = Vec::new();
        check_pg_source_cloud(&make_spec(port, "full_snapshot"), &mut c96_snap, "127.0.0.1", port, "postgres", PgFlavorSpec::Auto, &mut ch_snap);
        assert!(!ch_snap.iter().any(|c| c.status == DoctorStatus::Fail), "full_snapshot on PG 9.6 must not fail: {ch_snap:#?}");
        c96_snap.close().unwrap();

        // 3. PG 12.22 streaming -> Pass note mentioning pgoutput v1 text mode + PG 14+
        let mut c12 = PgQueryClient::connect(&cfg).unwrap();
        let mut ch12 = Vec::new();
        check_pg_source_cloud(&make_spec(port, "snapshot_then_cdc"), &mut c12, "127.0.0.1", port, "postgres", PgFlavorSpec::Auto, &mut ch12);
        let cdc12 = ch12.iter().find(|c| c.name == "source.pg.pgoutput_cdc").expect("missing PG 12 pgoutput_cdc note");
        assert_eq!(cdc12.status, DoctorStatus::Pass);
        assert!(cdc12.detail.contains("pgoutput v1") && cdc12.detail.contains("PG 14+"));
        assert!(!ch12.iter().any(|c| c.status == DoctorStatus::Fail), "healthy PG 12 must have 0 Fail: {ch12:#?}");
        c12.close().unwrap();

        srv.join().unwrap();
    }
}
