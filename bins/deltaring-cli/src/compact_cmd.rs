//! CLI Handler for Commercial C4 JVM-Free Single-Binary Iceberg Small-File Compactor
//! (`deltaring compact <JOB.yaml> [--table <ns.name>] [--target-file-mb 128] [--sort-by c1,c2]
//!   [--keep-snapshots 5] [--gc-orphans] [--dry-run] [--json]`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use deltaring_connector::{ConnectorError, SinkConfig};
use deltaring_connectors::{
    build_s3_backend, compact_iceberg_table, IcebergCompactionConfig, IcebergCompactionReport,
    LocalFsBackend, SyncObjectBackend,
};
use deltaringd::{load_job_bundle, map_connector_err};

use crate::cli::{next_flag_val, next_val, Command};

#[derive(Debug)]
pub struct CompactArgs {
    pub job: PathBuf,
    pub table: Option<String>,
    pub target_file_mb: Option<u64>,
    pub small_file_mb: Option<u64>,
    pub min_files: Option<usize>,
    pub sort_by: Vec<String>,
    pub keep_snapshots: Option<usize>,
    pub gc_orphans: bool,
    pub orphan_min_age_ms: Option<u64>,
    pub dry_run: bool,
    pub json: bool,
}

fn parse_u64_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<u64, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<u64>().map_err(|_| format!("invalid u64 for {flag}: '{raw}'"))
}

fn parse_usize_flag(iter: &mut impl Iterator<Item = String>, flag: &str) -> Result<usize, String> {
    let raw = next_val(iter, flag)?;
    raw.parse::<usize>().map_err(|_| format!("invalid integer for {flag}: '{raw}'"))
}

pub fn parse_compact(mut iter: impl Iterator<Item = String>) -> Result<Command, String> {
    let mut args = CompactArgs {
        job: PathBuf::new(),
        table: None,
        target_file_mb: None,
        small_file_mb: None,
        min_files: None,
        sort_by: Vec::new(),
        keep_snapshots: None,
        gc_orphans: false,
        orphan_min_age_ms: None,
        dry_run: false,
        json: false,
    };
    let mut got_job = false;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--table" => args.table = Some(next_flag_val(&mut iter, "--table")?),
            "--target-file-mb" | "--target-mb" => {
                args.target_file_mb = Some(parse_u64_flag(&mut iter, &arg)?);
            }
            "--small-file-mb" => args.small_file_mb = Some(parse_u64_flag(&mut iter, &arg)?),
            "--min-files" => args.min_files = Some(parse_usize_flag(&mut iter, &arg)?),
            "--sort-by" => {
                let raw = next_flag_val(&mut iter, "--sort-by")?;
                for col in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    args.sort_by.push(col.to_string());
                }
            }
            "--keep-snapshots" => args.keep_snapshots = Some(parse_usize_flag(&mut iter, &arg)?),
            "--gc-orphans" => args.gc_orphans = true,
            "--orphan-min-age-ms" => {
                args.orphan_min_age_ms = Some(parse_u64_flag(&mut iter, &arg)?);
            }
            "--dry-run" => args.dry_run = true,
            "--json" => args.json = true,
            "-h" | "--help" => return Ok(Command::Help),
            other if !other.starts_with('-') && !got_job => {
                args.job = PathBuf::from(other);
                got_job = true;
            }
            other => return Err(format!("unexpected argument for `compact`: '{other}'")),
        }
    }
    if !got_job {
        return Err("`compact` requires `<JOB.yaml|JOB.pb>`".into());
    }
    Ok(Command::Compact(args))
}

fn discover_local_iceberg_roots(base: &Path, filter: Option<&str>) -> Vec<(String, PathBuf)> {
    if base.join("metadata").is_dir() {
        let name = filter
            .map(str::to_string)
            .or_else(|| base.file_name().and_then(|s| s.to_str()).map(str::to_string))
            .unwrap_or_else(|| "table".into());
        return vec![(name, base.to_path_buf())];
    }
    let mut found = Vec::new();
    let Ok(ns_rd) = fs::read_dir(base) else { return found; };
    for ns_ent in ns_rd.flatten() {
        if !ns_ent.path().is_dir() { continue; }
        let ns = ns_ent.file_name().to_string_lossy().into_owned();
        let Ok(tbl_rd) = fs::read_dir(ns_ent.path()) else { continue; };
        for tbl_ent in tbl_rd.flatten() {
            let p = tbl_ent.path();
            if p.join("metadata").is_dir() {
                let tbl = tbl_ent.file_name().to_string_lossy().into_owned();
                let full = format!("{ns}.{tbl}");
                if filter.is_none_or(|f| f == full || f == tbl) {
                    found.push((full, p));
                }
            }
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    found
}

type CompactTarget = (String, Arc<dyn SyncObjectBackend>);

fn resolve_compact_targets(
    sink: &SinkConfig,
    table_filter: Option<&str>,
) -> Result<Vec<CompactTarget>, ConnectorError> {
    match sink {
        SinkConfig::Iceberg { path, s3, target_namespace, table_name, .. } => {
            if let Some(ref s3_spec) = s3 {
                let mut scoped = s3_spec.clone();
                let name = if let Some(tf) = table_filter {
                    if let Some((ns, tb)) = tf.split_once('.') {
                        if table_name.is_none() {
                            scoped.prefix = if scoped.prefix.is_empty() {
                                format!("{ns}/{tb}")
                            } else {
                                format!("{}/{ns}/{tb}", scoped.prefix.trim_end_matches('/'))
                            };
                        }
                    }
                    tf.to_string()
                } else {
                    let ns = target_namespace.as_deref().unwrap_or("default");
                    let tb = table_name.as_deref().unwrap_or("table");
                    format!("{ns}.{tb}")
                };
                return Ok(vec![(name, build_s3_backend(&scoped)?)]);
            }
            if let Some(tf) = table_filter {
                if let Some((ns, tb)) = tf.split_once('.') {
                    let cand = path.join(ns).join(tb);
                    if cand.join("metadata").is_dir() {
                        return Ok(vec![(tf.to_string(), Arc::new(LocalFsBackend::open_or_create(cand)?))]);
                    }
                }
            }
            let roots = discover_local_iceberg_roots(path, table_filter);
            if roots.is_empty() {
                return Err(ConnectorError::InvalidInput(format!(
                    "no Iceberg v2 table found under '{}'", path.display()
                )));
            }
            let mut out: Vec<(String, Arc<dyn SyncObjectBackend>)> = Vec::with_capacity(roots.len());
            for (name, p) in roots {
                out.push((name, Arc::new(LocalFsBackend::open_or_create(p)?)));
            }
            Ok(out)
        }
        SinkConfig::IcebergRest(c) => {
            let tbl = table_filter
                .map(str::to_string)
                .or_else(|| c.table_name.clone())
                .unwrap_or_else(|| "default.table".into());
            let backend: Arc<dyn SyncObjectBackend> = if let Some(ref s3) = c.s3 {
                build_s3_backend(s3)?
            } else if let Some(ref dir) = c.local_warehouse_dir {
                let target_dir = if let Some((ns, t)) = tbl.split_once('.') {
                    dir.join(ns).join(t)
                } else {
                    dir.clone()
                };
                Arc::new(LocalFsBackend::open_or_create(target_dir)?)
            } else {
                return Err(ConnectorError::InvalidInput(
                    "iceberg_rest compact requires s3 or local_warehouse_dir".into(),
                ));
            };
            Ok(vec![(tbl, backend)])
        }
        _ => Err(ConnectorError::InvalidInput(
            "`deltaring compact` requires an Iceberg or Iceberg REST sink in job.yaml".into(),
        )),
    }
}

pub fn cmd_compact(args: &CompactArgs) -> ExitCode {
    let bundle = match load_job_bundle(&args.job) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::from(e.exit_code);
        }
    };
    let targets = match resolve_compact_targets(&bundle.spec.sink, args.table.as_deref()) {
        Ok(t) => t,
        Err(e) => {
            let je = map_connector_err(&bundle.spec, e);
            eprintln!("error: {je}");
            return ExitCode::from(je.exit_code);
        }
    };
    let jc = bundle.spec.compact.clone().unwrap_or_default();
    let target_mb = args.target_file_mb.unwrap_or(jc.target_file_mb).max(1);
    let small_mb = args.small_file_mb.unwrap_or(jc.small_file_mb).max(1);
    let sort_by = if args.sort_by.is_empty() { jc.sort_by } else { args.sort_by.clone() };
    let cfg = IcebergCompactionConfig {
        target_file_size_bytes: target_mb.saturating_mul(1024 * 1024),
        small_file_threshold_bytes: small_mb.saturating_mul(1024 * 1024),
        min_input_files: args.min_files.unwrap_or(jc.min_input_files).max(1),
        sort_by,
        keep_snapshots: args.keep_snapshots.unwrap_or(jc.keep_snapshots).max(1),
        gc_orphans: args.gc_orphans || jc.gc_orphans,
        orphan_min_age_ms: args.orphan_min_age_ms.unwrap_or(jc.orphan_min_age_ms),
        dry_run: args.dry_run,
        ..IcebergCompactionConfig::default()
    };

    let mut reports: Vec<IcebergCompactionReport> = Vec::with_capacity(targets.len());
    for (tbl_name, backend) in targets {
        match compact_iceberg_table(&backend, &tbl_name, &cfg) {
            Ok(rep) => reports.push(rep),
            Err(e) => {
                let je = map_connector_err(&bundle.spec, e.into());
                eprintln!("error: {je}");
                return ExitCode::from(je.exit_code);
            }
        }
    }

    if args.json {
        match serde_json::to_string_pretty(&reports) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("error: serialize compact report: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        for r in &reports {
            println!(
                "compact '{}' (dry_run={}): files {} -> {}, deletes dropped={} retained={}, rows {} -> {}, expired_snapshots={}, deleted_orphans={}, cas_retries={}",
                r.table, r.dry_run, r.input_data_files, r.output_data_files,
                r.input_delete_files_dropped, r.input_delete_files_retained,
                r.input_rows, r.output_rows, r.expired_snapshots, r.deleted_orphan_files, r.cas_retries
            );
        }
    }
    ExitCode::SUCCESS
}
