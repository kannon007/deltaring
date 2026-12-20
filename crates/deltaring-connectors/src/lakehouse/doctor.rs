//! Live Preflight Doctor Probes for Iceberg, Iceberg REST, S3 & Files (`lakehouse::doctor`).
//!
//! Performs real signed S3 `HEAD` + `ListObjectsV2?max-keys=1`, Iceberg REST `/v1/config` +
//! auth handshake + namespace/table checks, and local FS readability/writability verification.

#![forbid(unsafe_code)]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use deltaring_connector::{
    DoctorCheck, FilesSinkConfig, FilesSourceConfig, IcebergRestSinkConfig,
    IcebergRestSourceConfig, S3EndpointSpec,
};

use crate::lakehouse::iceberg_rest_client::{IcebergRestClient, IcebergRestClientConfig};
use crate::lakehouse::s3_sync::S3SyncBackend;

static PROBE_SEQ: AtomicU64 = AtomicU64::new(1);

fn probe_s3_endpoint(
    prefix: &str,
    spec: &S3EndpointSpec,
    list_subprefix: &str,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let backend = match S3SyncBackend::from_endpoint_spec(spec) {
        Ok(b) => b,
        Err(e) => {
            checks.push(DoctorCheck::fail(
                format!("{prefix}.s3.config"),
                scrub(e.to_string()),
                Some("Verify S3 endpoint URL, bucket name, region, and TLS configuration.".into()),
            ));
            return;
        }
    };
    match backend.head_bucket() {
        Ok(()) => checks.push(DoctorCheck::pass(
            format!("{prefix}.s3.head"),
            format!(
                "S3 bucket '{}' reachable ({:?} addressing, host={})",
                spec.bucket,
                backend.effective_addressing_style(),
                backend.host_header()
            ),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.s3.head"),
            scrub(e.to_string()),
            Some("Verify bucket exists, addressing_style, and IAM credentials grant s3:ListBucket.".into()),
        )),
    }
    match backend.probe_list_one(list_subprefix) {
        Ok(n) => checks.push(DoctorCheck::pass(
            format!("{prefix}.s3.list"),
            format!("S3 ListObjectsV2(max-keys=1) succeeded ({n} object(s) sampled)"),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            format!("{prefix}.s3.list"),
            scrub(e.to_string()),
            Some("Grant s3:ListBucket on the target bucket/prefix.".into()),
        )),
    }
}

fn probe_local_dir_readable(
    name: &str,
    path: &Path,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if !path.is_dir() {
        checks.push(DoctorCheck::fail(
            name,
            format!("directory missing: {}", path.display()),
            Some(format!("Ensure directory '{}' exists and is readable.", path.display())),
        ));
        return;
    }
    match fs::read_dir(path) {
        Ok(_) => checks.push(DoctorCheck::pass(name, format!("readable: {}", path.display()))),
        Err(e) => checks.push(DoctorCheck::fail(name, scrub(e.to_string()), None)),
    }
}

fn probe_local_dir_writable(
    name: &str,
    path: &Path,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Err(e) = fs::create_dir_all(path) {
        checks.push(DoctorCheck::fail(name, scrub(e.to_string()), None));
        return;
    }
    let seq = PROBE_SEQ.fetch_add(1, Ordering::Relaxed);
    let probe = path.join(format!(".deltaring_doctor_probe_{}_{seq}", std::process::id()));
    let write_res = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
        .and_then(|mut f| f.write_all(b"ok"));
    let _ = fs::remove_file(&probe);
    match write_res {
        Ok(()) => checks.push(DoctorCheck::pass(name, format!("writable: {}", path.display()))),
        Err(e) => checks.push(DoctorCheck::fail(
            name,
            scrub(e.to_string()),
            Some(format!("Grant write/delete permissions on '{}'.", path.display())),
        )),
    }
}

pub fn check_iceberg_source(
    path: &Path,
    s3: Option<&S3EndpointSpec>,
    namespace: &str,
    table: &str,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Some(s3_spec) = s3 {
        probe_s3_endpoint("source.iceberg", s3_spec, "metadata", checks, scrub);
    } else {
        let meta_dir = path.join("metadata");
        if meta_dir.is_dir() && fs::read_dir(&meta_dir).is_ok() {
            checks.push(DoctorCheck::pass(
                "source.iceberg",
                format!("Iceberg table '{namespace}.{table}' metadata readable at {}", meta_dir.display()),
            ));
        } else {
            checks.push(DoctorCheck::fail(
                "source.iceberg",
                format!("missing or unreadable Iceberg metadata/ directory at {}", path.display()),
                None,
            ));
        }
    }
}

pub fn check_iceberg_sink(
    path: &Path,
    s3: Option<&S3EndpointSpec>,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Some(s3_spec) = s3 {
        probe_s3_endpoint("sink.iceberg", s3_spec, "", checks, scrub);
    } else {
        probe_local_dir_writable("sink.iceberg.path", path, checks, scrub);
    }
}

pub fn check_iceberg_rest_source(
    cfg: &IcebergRestSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client_cfg = match IcebergRestClientConfig::from_source_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail("source.iceberg_rest.auth", scrub(e.to_string()), None));
            return;
        }
    };
    let mut client = match IcebergRestClient::connect_without_config_probe(client_cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail("source.iceberg_rest.connect", scrub(e.to_string()), None));
            return;
        }
    };
    match client.fetch_config(cfg.warehouse.as_deref()) {
        Ok(cat_cfg) => {
            client.apply_discovered_config(&cat_cfg);
            checks.push(DoctorCheck::pass(
                "source.iceberg_rest.config",
                format!(
                    "REST /v1/config ok (auth={}, prefix={})",
                    client.auth_mode_name(),
                    client.discovered_prefix().unwrap_or("<none>")
                ),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "source.iceberg_rest.config",
                scrub(e.to_string()),
                Some("Verify Iceberg REST uri, auth credentials (OAuth2/SigV4/Bearer), and TLS config.".into()),
            ));
            return;
        }
    }
    match client.namespace_exists(&cfg.namespace) {
        Ok(true) => checks.push(DoctorCheck::pass(
            "source.iceberg_rest.namespace",
            format!("namespace '{}' accessible", cfg.namespace),
        )),
        Ok(false) => checks.push(DoctorCheck::fail(
            "source.iceberg_rest.namespace",
            format!("namespace '{}' not found in catalog", cfg.namespace),
            None,
        )),
        Err(e) => checks.push(DoctorCheck::fail("source.iceberg_rest.namespace", scrub(e.to_string()), None)),
    }
    match client.load_table(&cfg.namespace, &cfg.table) {
        Ok(Some(loaded)) => {
            let vended = loaded.effective_storage_config().contains_key("s3.access-key-id");
            checks.push(DoctorCheck::pass(
                "source.iceberg_rest.table",
                format!("table '{}.{}' loaded (location={}, vended_creds={vended})", cfg.namespace, cfg.table, loaded.metadata.location),
            ));
        }
        Ok(None) => checks.push(DoctorCheck::fail(
            "source.iceberg_rest.table",
            format!("table '{}.{}' not found", cfg.namespace, cfg.table),
            None,
        )),
        Err(e) => checks.push(DoctorCheck::fail("source.iceberg_rest.table", scrub(e.to_string()), None)),
    }
    if let Some(ref s3_spec) = cfg.s3 {
        probe_s3_endpoint("source.iceberg_rest", s3_spec, "", checks, scrub);
    } else if let Some(ref local_dir) = cfg.local_warehouse_dir {
        probe_local_dir_readable("source.iceberg_rest.path", local_dir, checks, scrub);
    }
}

pub fn check_iceberg_rest_sink(
    cfg: &IcebergRestSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    let client_cfg = match IcebergRestClientConfig::from_sink_config(cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail("sink.iceberg_rest.auth", scrub(e.to_string()), None));
            return;
        }
    };
    let mut client = match IcebergRestClient::connect_without_config_probe(client_cfg) {
        Ok(c) => c,
        Err(e) => {
            checks.push(DoctorCheck::fail("sink.iceberg_rest.connect", scrub(e.to_string()), None));
            return;
        }
    };
    match client.fetch_config(cfg.warehouse.as_deref()) {
        Ok(cat_cfg) => {
            client.apply_discovered_config(&cat_cfg);
            checks.push(DoctorCheck::pass(
                "sink.iceberg_rest.config",
                format!(
                    "REST /v1/config ok (auth={}, prefix={})",
                    client.auth_mode_name(),
                    client.discovered_prefix().unwrap_or("<none>")
                ),
            ));
        }
        Err(e) => {
            checks.push(DoctorCheck::fail(
                "sink.iceberg_rest.config",
                scrub(e.to_string()),
                Some("Verify Iceberg REST uri, auth credentials (OAuth2/SigV4/Bearer), and TLS config.".into()),
            ));
            return;
        }
    }
    if let Some(ref ns) = cfg.target_namespace {
        match client.namespace_exists(ns) {
            Ok(true) => checks.push(DoctorCheck::pass("sink.iceberg_rest.namespace", format!("namespace '{ns}' exists"))),
            Ok(false) => checks.push(DoctorCheck::pass(
                "sink.iceberg_rest.namespace",
                format!("namespace '{ns}' absent; will be auto-created on first commit"),
            )),
            Err(e) => checks.push(DoctorCheck::fail("sink.iceberg_rest.namespace", scrub(e.to_string()), None)),
        }
    } else {
        match client.list_namespaces() {
            Ok(list) => checks.push(DoctorCheck::pass(
                "sink.iceberg_rest.namespace",
                format!("catalog namespaces accessible ({} listed)", list.len()),
            )),
            Err(e) => checks.push(DoctorCheck::fail("sink.iceberg_rest.namespace", scrub(e.to_string()), None)),
        }
    }
    if let Some(ref s3_spec) = cfg.s3 {
        probe_s3_endpoint("sink.iceberg_rest", s3_spec, "", checks, scrub);
    } else if let Some(ref local_dir) = cfg.local_warehouse_dir {
        probe_local_dir_writable("sink.iceberg_rest.path", local_dir, checks, scrub);
    } else if cfg.vended_credentials {
        checks.push(DoctorCheck::pass(
            "sink.iceberg_rest.storage",
            "vended-credentials enabled (table S3 credentials delegated by catalog)",
        ));
    } else {
        checks.push(DoctorCheck::fail(
            "sink.iceberg_rest.storage",
            "no s3, local_warehouse_dir, or vended_credentials configured",
            None,
        ));
    }
}

pub fn check_files_source(
    cfg: &FilesSourceConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Some(ref s3_spec) = cfg.s3 {
        probe_s3_endpoint("source.files", s3_spec, &cfg.prefix, checks, scrub);
    } else if let Some(ref p) = cfg.path {
        probe_local_dir_readable("source.files.path", p, checks, scrub);
    } else {
        checks.push(DoctorCheck::fail("source.files.path", "files source requires path or s3", None));
    }
}

pub fn check_files_sink(
    cfg: &FilesSinkConfig,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    if let Some(ref s3_spec) = cfg.s3 {
        probe_s3_endpoint("sink.files", s3_spec, &cfg.prefix, checks, scrub);
    } else if let Some(ref p) = cfg.path {
        probe_local_dir_writable("sink.files.path", p, checks, scrub);
    } else {
        checks.push(DoctorCheck::fail("sink.files.path", "files sink requires path or s3", None));
    }
}
