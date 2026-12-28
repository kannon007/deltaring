//! Live Doctor Preflight Probes for Elasticsearch / OpenSearch Endpoints (`search::doctor`).
//!
//! Verifies `GET /` (distribution + version), `GET /_cluster/health` (`green` pass, `yellow` warn,
//! `red` fail), and index existence/mapping/permissions with strict secret scrubbing.

#![forbid(unsafe_code)]

use deltaring_connector::{DoctorCheck, SearchSinkConfig, SearchSourceConfig};
use serde_json::Value;

use crate::http_sync::HttpMethod;
use crate::search::client::SearchHttpClient;
use crate::search::mapping::count_mapping_properties;

pub fn check_search_source(
    cfg: &SearchSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client = match SearchHttpClient::from_source_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "source.elasticsearch.config",
                scrub(e.to_string()),
                Some("Verify source.elasticsearch endpoints, auth_mode credentials, and TLS settings.".into()),
            ));
            return;
        }
    };
    probe_search_endpoint("source.elasticsearch", &client, Some(&cfg.index), false, checks, scrub);
}

pub fn check_search_sink(
    cfg: &SearchSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client = match SearchHttpClient::from_sink_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.elasticsearch.config",
                scrub(e.to_string()),
                Some("Verify sink.elasticsearch endpoints, auth_mode credentials, and TLS settings.".into()),
            ));
            return;
        }
    };
    let idx = cfg.index.as_deref().map(str::trim).filter(|s| !s.is_empty());
    probe_search_endpoint("sink.elasticsearch", &client, idx, true, checks, scrub);
}

fn probe_search_endpoint(
    prefix: &str,
    client: &SearchHttpClient,
    index: Option<&str>,
    is_sink: bool,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    // 1. Root handshake: auto-detect Elasticsearch vs OpenSearch + cluster version
    match client.probe_root() {
        Ok(info) => checks.push(DoctorCheck::pass(
            format!("{prefix}.cluster"),
            scrub(format!(
                "connected to {} {} (cluster='{}', auth={})",
                info.distribution.as_str(),
                info.version,
                info.cluster_name,
                client.auth_mode_name()
            )),
        )),
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.cluster"),
                scrub(e.to_string()),
                Some("Verify cluster endpoints, authentication credentials, and TLS CA configuration.".into()),
            ));
            return;
        }
    }

    // 2. Cluster health probe: green=pass, yellow=warn, red=fail
    match client.request(HttpMethod::Get, "/_cluster/health", None, b"") {
        Ok(resp) if (200..300).contains(&resp.status) => {
            let parsed: Value = serde_json::from_slice(&resp.body).unwrap_or(Value::Null);
            let status = parsed.get("status").and_then(Value::as_str).unwrap_or("unknown");
            let nodes = parsed.get("number_of_nodes").and_then(Value::as_u64).unwrap_or(0);
            let unassigned = parsed.get("unassigned_shards").and_then(Value::as_u64).unwrap_or(0);
            let detail = scrub(format!(
                "cluster health={status} (nodes={nodes}, unassigned_shards={unassigned})"
            ));
            match status.to_ascii_lowercase().as_str() {
                "green" => checks.push(DoctorCheck::pass(format!("{prefix}.health"), detail)),
                "yellow" => checks.push(DoctorCheck::warn(
                    format!("{prefix}.health"),
                    detail,
                    Some("Replica shards are unassigned; check cluster replica count or node capacity.".into()),
                )),
                "red" => checks.push(DoctorCheck::fail(
                    format!("{prefix}.health"),
                    detail,
                    Some("Cluster health is RED (primary shards unassigned); recover cluster before syncing.".into()),
                )),
                _ => checks.push(DoctorCheck::warn(format!("{prefix}.health"), detail, None)),
            }
        }
        Ok(resp) if matches!(resp.status, 401 | 403) => checks.push(DoctorCheck::warn(
            format!("{prefix}.health"),
            scrub(format!("cluster health check unauthorized (HTTP {})", resp.status)),
            Some("Grant cluster:monitor/health privilege for full cluster health visibility.".into()),
        )),
        Ok(resp) => checks.push(DoctorCheck::fail(
            format!("{prefix}.health"),
            scrub(format!("GET /_cluster/health returned HTTP {}: {}", resp.status, client.sanitize_body(&resp.body))),
            None,
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.health"),
            scrub(e.to_string()),
            None,
        )),
    }

    // 3. Index existence, mapping inspection & permissions
    let Some(idx) = index else {
        checks.push(DoctorCheck::pass(
            format!("{prefix}.index"),
            "dynamic target index (derived from source table name; auto-created on first sync)",
        ));
        return;
    };
    let map_path = SearchHttpClient::index_path(idx, "/_mapping");
    match client.request(HttpMethod::Get, &map_path, None, b"") {
        Ok(resp) if (200..300).contains(&resp.status) => {
            let prop_count = count_mapping_properties(&resp.body, idx).unwrap_or(0);
            checks.push(DoctorCheck::pass(
                format!("{prefix}.index"),
                scrub(format!("index '{idx}' accessible ({prop_count} mapped field(s))")),
            ));
        }
        Ok(resp) if resp.status == 404 => {
            if is_sink {
                checks.push(DoctorCheck::pass(
                    format!("{prefix}.index"),
                    scrub(format!("target index '{idx}' absent; will be auto-created on first sync")),
                ));
            } else {
                checks.push(DoctorCheck::fail(
                    format!("{prefix}.index"),
                    scrub(format!("source index '{idx}' not found (HTTP 404)")),
                    Some(format!("Create index '{idx}' or verify source.elasticsearch.index.")),
                ));
            }
        }
        Ok(resp) if matches!(resp.status, 401 | 403) => checks.push(DoctorCheck::fail(
            format!("{prefix}.index"),
            scrub(format!("permission denied inspecting index '{idx}' (HTTP {})", resp.status)),
            Some(if is_sink {
                "Grant create_index, manage, and write privileges on the target index.".into()
            } else {
                "Grant read and view_index_metadata privileges on the source index.".into()
            }),
        )),
        Ok(resp) => checks.push(DoctorCheck::fail(
            format!("{prefix}.index"),
            scrub(format!("GET {map_path} returned HTTP {}: {}", resp.status, client.sanitize_body(&resp.body))),
            None,
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.index"),
            scrub(e.to_string()),
            None,
        )),
    }
}
