//! Live Preflight Doctor Probes for Snowflake Endpoints (`snowflake::doctor`).
//!
//! Verifies RS256 Key-Pair JWT signing & authentication, live session context
//! (`SELECT CURRENT_WAREHOUSE(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA()`),
//! optional source table reflection, and (`load_mode == ExternalS3Stage`) `LIST @external_stage`
//! plus signed S3 bucket `HEAD` + `ListObjectsV2` probes with strict secret scrubbing.

#![forbid(unsafe_code)]

use deltaring_connector::{
    DoctorCheck, S3EndpointSpec, SnowflakeLoadMode, SnowflakeSinkConfig, SnowflakeSourceConfig,
};

use crate::lakehouse::S3SyncBackend;
use crate::snowflake::client::SnowflakeClient;
use crate::snowflake::sql::{build_inspect_columns_sql, parse_info_schema_columns, render_list_stage_sql};

pub fn check_snowflake_source(
    cfg: &SnowflakeSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let Some(client) = probe_auth_and_context(
        "source.snowflake",
        SnowflakeClient::from_source_config(cfg),
        checks,
        scrub,
    ) else {
        return;
    };
    if let Some(ref tbl) = cfg.table.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let sql = build_inspect_columns_sql(&cfg.database, &cfg.schema, tbl);
        match client.execute_sql(&sql, None) {
            Ok(res) => match parse_info_schema_columns(&res.data) {
                Some(sc) => checks.push(DoctorCheck::pass(
                    "source.snowflake.table",
                    scrub(format!(
                        "table '{}.{}.{tbl}' accessible ({} column(s))",
                        cfg.database,
                        cfg.schema,
                        sc.fields().len()
                    )),
                )),
                None => checks.push(DoctorCheck::fail(
                    "source.snowflake.table",
                    scrub(format!("table '{}.{}.{tbl}' not found in INFORMATION_SCHEMA.COLUMNS", cfg.database, cfg.schema)),
                    Some(format!("Verify database/schema/table names and GRANT SELECT ON TABLE {tbl}.")),
                )),
            },
            Err(e) => checks.push(DoctorCheck::fail(
                "source.snowflake.table",
                scrub(e.to_string()),
                Some("Grant USAGE on database/schema and SELECT on the source table.".into()),
            )),
        }
    }
}

pub fn check_snowflake_sink(
    cfg: &SnowflakeSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let Some(client) = probe_auth_and_context(
        "sink.snowflake",
        SnowflakeClient::from_sink_config(cfg),
        checks,
        scrub,
    ) else {
        return;
    };
    if cfg.load_mode == SnowflakeLoadMode::ExternalS3Stage {
        let stage = cfg.external_stage.as_deref().unwrap_or("").trim().trim_start_matches('@');
        if stage.is_empty() {
            checks.push(DoctorCheck::fail(
                "sink.snowflake.external_stage",
                "load_mode=external_s3_stage requires non-empty external_stage",
                Some("Set sink.snowflake.external_stage to a Snowflake S3 external stage name.".into()),
            ));
        } else {
            match render_list_stage_sql(stage) {
                Ok(list_sql) => match client.execute_sql(&list_sql, None) {
                    Ok(res) => checks.push(DoctorCheck::pass(
                        "sink.snowflake.external_stage",
                        scrub(format!("{list_sql} succeeded ({} object(s) visible)", res.data.len())),
                    )),
                    Err(e) => checks.push(DoctorCheck::fail(
                        "sink.snowflake.external_stage",
                        scrub(e.to_string()),
                        Some(format!("GRANT USAGE ON STAGE {stage} TO ROLE <role>;")),
                    )),
                },
                Err(e) => checks.push(DoctorCheck::fail(
                    "sink.snowflake.external_stage",
                    scrub(e.to_string()),
                    Some("Set sink.snowflake.external_stage to a valid Snowflake stage identifier.".into()),
                )),
            }
        }
        if let Some(ref s3_spec) = cfg.s3 {
            probe_stage_s3("sink.snowflake", s3_spec, checks, scrub);
        } else {
            checks.push(DoctorCheck::fail(
                "sink.snowflake.s3",
                "load_mode=external_s3_stage requires 's3' configuration",
                None,
            ));
        }
    }
}

fn probe_auth_and_context(
    prefix: &str,
    client_res: Result<SnowflakeClient, deltaring_connector::ConnectorError>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) -> Option<SnowflakeClient> {
    let client = match client_res {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.auth"),
                scrub(e.to_string()),
                Some("Verify private_key_path/private_key_pem is a valid RSA PKCS#8 or PKCS#1 PEM key.".into()),
            ));
            return None;
        }
    };
    match client.mint_jwt() {
        Ok(_) => checks.push(DoctorCheck::pass(
            format!("{prefix}.auth"),
            scrub(format!(
                "RS256 KEYPAIR_JWT signed (account={}, user={}, fp={})",
                client.normalized_account(),
                client.normalized_user(),
                client.public_key_fingerprint()
            )),
        )),
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.auth"),
                scrub(e.to_string()),
                Some("Verify RSA private key PEM syntax and permissions.".into()),
            ));
            return None;
        }
    }

    let ctx_sql = "SELECT CURRENT_WAREHOUSE(), CURRENT_ROLE(), CURRENT_DATABASE(), CURRENT_SCHEMA()";
    match client.execute_sql(ctx_sql, None) {
        Ok(res) => {
            let row = res.data.first();
            let wh = row.and_then(|r| r.first()).and_then(|c| c.as_deref()).unwrap_or("");
            let role = row.and_then(|r| r.get(1)).and_then(|c| c.as_deref()).unwrap_or("");
            let db = row.and_then(|r| r.get(2)).and_then(|c| c.as_deref()).unwrap_or("");
            let sch = row.and_then(|r| r.get(3)).and_then(|c| c.as_deref()).unwrap_or("");
            let detail = scrub(format!(
                "session active (warehouse='{}', role='{}', database='{}', schema='{}')",
                if wh.is_empty() { "<none>" } else { wh },
                if role.is_empty() { "<none>" } else { role },
                if db.is_empty() { "<none>" } else { db },
                if sch.is_empty() { "<none>" } else { sch },
            ));
            if wh.is_empty() {
                checks.push(DoctorCheck::warn(
                    format!("{prefix}.context"),
                    detail,
                    Some("Configure warehouse or run GRANT USAGE ON WAREHOUSE <wh> TO ROLE <role>;".into()),
                ));
            } else {
                checks.push(DoctorCheck::pass(format!("{prefix}.context"), detail));
            }
            Some(client)
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.context"),
                scrub(e.to_string()),
                Some("Verify ALTER USER <user> SET RSA_PUBLIC_KEY='<pubkey>' and Snowflake SQL REST API v2 reachability.".into()),
            ));
            None
        }
    }
}

fn probe_stage_s3(
    prefix: &str,
    spec: &S3EndpointSpec,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let backend = match S3SyncBackend::from_endpoint_spec(spec) {
        Ok(b) => b,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.s3.config"),
                scrub(e.to_string()),
                Some("Verify S3 stage endpoint URL, bucket, region, and TLS configuration.".into()),
            ));
            return;
        }
    };
    match backend.head_bucket() {
        Ok(()) => checks.push(DoctorCheck::pass(
            format!("{prefix}.s3.head"),
            scrub(format!("S3 stage bucket '{}' reachable (host={})", spec.bucket, backend.host_header())),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.s3.head"),
            scrub(e.to_string()),
            Some("Verify S3 bucket exists and IAM credentials grant s3:ListBucket / s3:PutObject.".into()),
        )),
    }
    match backend.probe_list_one("") {
        Ok(n) => checks.push(DoctorCheck::pass(
            format!("{prefix}.s3.list"),
            scrub(format!("S3 stage ListObjectsV2(max-keys=1) succeeded ({n} object(s) sampled)")),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.s3.list"),
            scrub(e.to_string()),
            Some("Grant s3:ListBucket on the Snowflake external stage S3 bucket/prefix.".into()),
        )),
    }
}
