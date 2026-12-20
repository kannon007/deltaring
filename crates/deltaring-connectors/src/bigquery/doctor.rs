//! Live Doctor Preflight Probes for Google BigQuery Endpoints (`bigquery::doctor`).
//!
//! Verifies OAuth2 / RS256 JWT / GCE metadata token acquisition, dataset accessibility,
//! and source table existence or sink writable target readiness with strict secret scrubbing.

#![forbid(unsafe_code)]

use deltaring_connector::{BigQuerySinkConfig, BigQuerySourceConfig, DoctorCheck};

use crate::bigquery::client::BigQueryClient;

pub fn check_bigquery_source(
    cfg: &BigQuerySourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client = match BigQueryClient::from_source_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "source.bigquery.config",
                scrub(e.to_string()),
                Some("Verify source.bigquery project_id, dataset, table, auth_mode credentials, and TLS settings.".into()),
            ));
            return;
        }
    };
    probe_bigquery_client("source.bigquery", &client, &cfg.dataset, Some(&cfg.table), false, checks, scrub);
}

pub fn check_bigquery_sink(
    cfg: &BigQuerySinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client = match BigQueryClient::from_sink_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.bigquery.config",
                scrub(e.to_string()),
                Some("Verify sink.bigquery project_id, dataset, auth_mode credentials, and TLS settings.".into()),
            ));
            return;
        }
    };
    let table = cfg.table_name.as_deref().map(str::trim).filter(|s| !s.is_empty());
    probe_bigquery_client("sink.bigquery", &client, &cfg.dataset, table, true, checks, scrub);
}

/// Runs live OAuth2 token, dataset, and table probes against an initialized [`BigQueryClient`].
pub fn probe_bigquery_client(
    prefix: &str,
    client: &BigQueryClient,
    dataset: &str,
    table: Option<&str>,
    is_sink: bool,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    // 1. OAuth2 / JWT / GCE Metadata token acquisition (never log raw token material)
    match client.acquire_token() {
        Ok(_) => checks.push(DoctorCheck::pass(
            format!("{prefix}.auth"),
            scrub(format!(
                "acquired BigQuery bearer token via auth_mode={} for project '{}'",
                client.auth_mode_name(),
                client.project_id()
            )),
        )),
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.auth"),
                scrub(e.to_string()),
                Some("Verify service account JSON key, GCE metadata server access, or bearer_token validity.".into()),
            ));
            return;
        }
    }

    // 2. Dataset metadata probe (`GET /bigquery/v2/projects/{p}/datasets/{d}`)
    match client.get_dataset(dataset) {
        Ok(Some(ds)) => {
            let loc = ds.location.as_deref().unwrap_or(client.location());
            checks.push(DoctorCheck::pass(
                format!("{prefix}.dataset"),
                scrub(format!(
                    "dataset '{}.{}' accessible (location={loc})",
                    client.project_id(),
                    ds.dataset_id
                )),
            ));
        }
        Ok(None) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.dataset"),
                scrub(format!("dataset '{}.{}' not found (HTTP 404)", client.project_id(), dataset)),
                Some(format!("Create BigQuery dataset '{dataset}' in project '{}' or verify configuration.", client.project_id())),
            ));
            return;
        }
        Err(e) => {
            let msg = scrub(e.to_string());
            let hint = if msg.contains("HTTP 401") || msg.contains("HTTP 403") {
                Some(if is_sink {
                    "Grant roles/bigquery.dataEditor and roles/bigquery.jobUser on the target dataset/project.".into()
                } else {
                    "Grant roles/bigquery.dataViewer and roles/bigquery.jobUser on the source dataset/project.".into()
                })
            } else {
                Some("Verify network connectivity, endpoint_override, and TLS CA configuration.".into())
            };
            checks.push(DoctorCheck::fail(format!("{prefix}.dataset"), msg, hint));
            return;
        }
    }

    // 3. Table metadata probe (`GET /bigquery/v2/projects/{p}/datasets/{d}/tables/{t}`)
    let Some(tbl) = table else {
        checks.push(DoctorCheck::pass(
            format!("{prefix}.table"),
            scrub(format!(
                "dynamic target table in dataset '{}.{}' (auto-created on first sync)",
                client.project_id(),
                dataset
            )),
        ));
        return;
    };

    match client.get_table(dataset, tbl) {
        Ok(Some(meta)) => checks.push(DoctorCheck::pass(
            format!("{prefix}.table"),
            scrub(format!(
                "table '{}.{}.{}' accessible ({} column(s), numRows={})",
                client.project_id(),
                dataset,
                meta.table_id,
                meta.fields.len(),
                meta.num_rows
            )),
        )),
        Ok(None) => {
            if is_sink {
                checks.push(DoctorCheck::pass(
                    format!("{prefix}.table"),
                    scrub(format!(
                        "target table '{}.{}.{tbl}' absent; will be auto-created on first sync",
                        client.project_id(),
                        dataset
                    )),
                ));
            } else {
                checks.push(DoctorCheck::fail(
                    format!("{prefix}.table"),
                    scrub(format!(
                        "source table '{}.{}.{tbl}' not found (HTTP 404)",
                        client.project_id(),
                        dataset
                    )),
                    Some(format!("Create table '{dataset}.{tbl}' or verify source.bigquery.table.")),
                ));
            }
        }
        Err(e) => {
            let msg = scrub(e.to_string());
            let hint = if msg.contains("HTTP 401") || msg.contains("HTTP 403") {
                Some(if is_sink {
                    "Grant roles/bigquery.dataEditor and roles/bigquery.jobUser on the target table/dataset.".into()
                } else {
                    "Grant roles/bigquery.dataViewer and roles/bigquery.jobUser on the source table/dataset.".into()
                })
            } else {
                None
            };
            checks.push(DoctorCheck::fail(format!("{prefix}.table"), msg, hint));
        }
    }
}
