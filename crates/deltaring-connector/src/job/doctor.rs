//! Neutral `deltaring doctor` Preflight Report & Safe Local Environment Checks (`B6.2`).

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::process::Command;

use serde::Serialize;

use crate::job::spec::JobSpec;

const MIN_RECOMMENDED_FREE_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DoctorStatus {
    Pass,
    Warn,
    Fail,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DoctorCheck {
    pub name: String,
    pub status: DoctorStatus,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fix_sql: Option<String>,
}

impl DoctorCheck {
    pub fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self { name: name.into(), status: DoctorStatus::Pass, detail: detail.into(), fix_sql: None }
    }
    pub fn warn(name: impl Into<String>, detail: impl Into<String>, fix_sql: Option<String>) -> Self {
        Self { name: name.into(), status: DoctorStatus::Warn, detail: detail.into(), fix_sql }
    }
    pub fn fail(name: impl Into<String>, detail: impl Into<String>, fix_sql: Option<String>) -> Self {
        Self { name: name.into(), status: DoctorStatus::Fail, detail: detail.into(), fix_sql }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DoctorReport {
    pub job_name: String,
    pub healthy: bool,
    pub checks: Vec<DoctorCheck>,
}

impl DoctorReport {
    pub fn from_checks(job_name: String, checks: Vec<DoctorCheck>) -> Self {
        let healthy = !checks.iter().any(|c| c.status == DoctorStatus::Fail);
        Self { job_name, healthy, checks }
    }
}

/// Runs local filesystem & static spec checks (writable checkpoint dir, disk headroom, wasm path).
pub fn run_local_doctor_checks(spec: &JobSpec) -> Vec<DoctorCheck> {
    let mut checks = Vec::new();
    let ckpt_dir = &spec.state.checkpoint_dir;
    match fs::create_dir_all(ckpt_dir).and_then(|()| {
        let probe = ckpt_dir.join(format!(".doctor_probe_{}", std::process::id()));
        let mut f = File::create(&probe)?;
        f.write_all(b"ok")?;
        f.sync_all()?;
        fs::remove_file(&probe)
    }) {
        Ok(()) => checks.push(DoctorCheck::pass(
            "local.checkpoint_dir",
            format!("writable & fsync-verified: {}", ckpt_dir.display()),
        )),
        Err(e) => checks.push(DoctorCheck::fail(
            "local.checkpoint_dir",
            format!("cannot write/fsync '{}': {e}", ckpt_dir.display()),
            None,
        )),
    }

    match query_available_disk_bytes(ckpt_dir) {
        Some(avail) if avail >= MIN_RECOMMENDED_FREE_BYTES => checks.push(DoctorCheck::pass(
            "local.disk_headroom",
            format!("{} MiB available on checkpoint volume", avail / (1024 * 1024)),
        )),
        Some(avail) => checks.push(DoctorCheck::warn(
            "local.disk_headroom",
            format!("low disk headroom: {} MiB available (recommended >= 512 MiB)", avail / (1024 * 1024)),
            None,
        )),
        None => checks.push(DoctorCheck::warn(
            "local.disk_headroom",
            "could not determine available disk bytes on this platform",
            None,
        )),
    }

    if let Some(ref tr) = spec.transform {
        if let Some(ref w) = tr.wasm {
            if w.path.is_file() {
                checks.push(DoctorCheck::pass("local.transform_wasm", format!("found {}", w.path.display())));
            } else {
                checks.push(DoctorCheck::fail(
                    "local.transform_wasm",
                    format!("missing wasm file '{}'", w.path.display()),
                    None,
                ));
            }
        }
        if let Some(ref pb) = tr.topology_pb {
            if pb.is_file() {
                checks.push(DoctorCheck::pass("local.topology_pb", format!("found {}", pb.display())));
            } else {
                checks.push(DoctorCheck::fail(
                    "local.topology_pb",
                    format!("missing topology_pb '{}'", pb.display()),
                    None,
                ));
            }
        }
    }
    checks
}

/// Safe `#![forbid(unsafe_code)]` available disk space probe for preflight `doctor`.
pub fn query_available_disk_bytes(path: &Path) -> Option<u64> {
    let probe = if path.exists() { path } else { path.parent().unwrap_or(Path::new(".")) };
    #[cfg(unix)]
    {
        let out = Command::new("df").arg("-Pk").arg(probe).output().ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().nth(1)?;
        let kb: u64 = line.split_whitespace().nth(3)?.parse().ok()?;
        Some(kb.saturating_mul(1024))
    }
    #[cfg(windows)]
    {
        let abs = fs::canonicalize(probe).unwrap_or_else(|_| probe.to_path_buf());
        let s = abs.to_string_lossy();
        let trimmed = s.strip_prefix(r"\\?\").unwrap_or(&s);
        let drive = trimmed.get(..2)?;
        if !drive.ends_with(':') {
            return None;
        }
        let ps = format!("[System.IO.DriveInfo]::new('{drive}\\').AvailableFreeSpace");
        let out = Command::new("powershell")
            .args(["-NoProfile", "-NonInteractive", "-Command", &ps])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        String::from_utf8_lossy(&out.stdout).trim().parse::<u64>().ok()
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = probe;
        None
    }
}
