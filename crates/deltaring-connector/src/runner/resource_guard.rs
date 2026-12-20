//! Real Zero-`unsafe` OS Physical RSS Sampler, `75%/88%` Memory Backpressure Bridge &
//! Local Disk-Full Safety Guard with 10% Hysteresis (`B5.2`).
//!
//! Strictly `#![forbid(unsafe_code)]`, clean `Condvar`-driven shutdown in `Drop::join()`.

#![forbid(unsafe_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const MIN_SYNC_DISK_RECHECK_INTERVAL: Duration = Duration::from_secs(1);

use deltaring_ring::{
    AtomicQuotaTracker, BackpressureAction, CreditBackpressureController, MemoryQuotaMonitor,
};
use deltaring_state::StateStore;

use crate::job::config_m2::ResourceGuardConfig;
use crate::job::doctor::query_available_disk_bytes;
use crate::model::ConnectorError;

/// Snapshot of live process RSS, effective limit, and checkpoint-volume free bytes.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ResourceSnapshot {
    pub rss_bytes: u64,
    pub rss_limit_bytes: u64,
    pub disk_free_bytes: Option<u64>,
    pub disk_paused: bool,
    pub mem_action: BackpressureAction,
}

impl Default for ResourceSnapshot {
    fn default() -> Self {
        Self {
            rss_bytes: 0,
            rss_limit_bytes: 0,
            disk_free_bytes: None,
            disk_paused: false,
            mem_action: BackpressureAction::Normal,
        }
    }
}

/// Samples current process physical RSS and container/cgroup memory limit (if any) in pure Safe Rust.
///
/// - Linux: cgroup v2 `/sys/fs/cgroup/memory.current` + `memory.max`, falling back to
///   `/proc/self/status` (`VmRSS:`) and `/proc/self/statm`.
/// - Windows: `tasklist /FI "PID eq <pid>" /FO CSV /NH` with PowerShell `WorkingSet64` fallback.
/// - macOS: `ps -o rss= -p <pid>`.
pub fn sample_process_rss_and_limit() -> (Option<u64>, Option<u64>) {
    #[cfg(target_os = "linux")]
    {
        let cgroup_rss = std::fs::read_to_string("/sys/fs/cgroup/memory.current")
            .ok()
            .and_then(|s| s.trim().parse::<u64>().ok())
            .filter(|&v| v > 0);
        let rss = cgroup_rss.or_else(read_linux_proc_rss_bytes);
        let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
            .ok()
            .and_then(|s| {
                let t = s.trim();
                if t == "max" { None } else { t.parse::<u64>().ok() }
            })
            .filter(|&v| v > 0);
        (rss, limit)
    }
    #[cfg(windows)]
    {
        (read_windows_rss_bytes(), None)
    }
    #[cfg(target_os = "macos")]
    {
        let pid = std::process::id().to_string();
        let rss = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()
            .filter(|o| o.status.success())
            .and_then(|o| String::from_utf8_lossy(&o.stdout).trim().parse::<u64>().ok())
            .map(|kb| kb.saturating_mul(1024));
        (rss, None)
    }
    #[cfg(not(any(target_os = "linux", windows, target_os = "macos")))]
    {
        (None, None)
    }
}

#[cfg(target_os = "linux")]
fn read_linux_proc_rss_bytes() -> Option<u64> {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                if let Some(kb) = rest.split_whitespace().next().and_then(|v| v.parse::<u64>().ok()) {
                    return Some(kb.saturating_mul(1024));
                }
            }
        }
    }
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages = statm.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    Some(pages.saturating_mul(4096))
}

#[cfg(windows)]
fn read_windows_rss_bytes() -> Option<u64> {
    let pid = std::process::id();
    if let Ok(out) = std::process::Command::new("tasklist")
        .args(["/FI", &format!("PID eq {pid}"), "/FO", "CSV", "/NH"])
        .output()
    {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                if let Some(kb) = parse_tasklist_csv_kb(line) {
                    if kb > 0 {
                        return Some(kb.saturating_mul(1024));
                    }
                }
            }
        }
    }
    let cmd = format!("(Get-Process -Id {pid}).WorkingSet64");
    let out = std::process::Command::new("powershell")
        .args(["-NoProfile", "-NonInteractive", "-Command", &cmd])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|&v| v > 0)
}

#[cfg(any(windows, test))]
fn parse_tasklist_csv_kb(line: &str) -> Option<u64> {
    let trimmed = line.trim();
    if !trimmed.starts_with('"') || !trimmed.ends_with('"') {
        return None;
    }
    let last_field = trimmed.rsplit("\",\"").next()?;
    let digits: String = last_field.chars().filter(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse::<u64>().ok()
}

/// Evaluates disk-full pause/resume with `10%` hysteresis to prevent oscillation near threshold.
#[inline]
pub fn evaluate_disk_hysteresis(
    currently_paused: bool,
    free_bytes: u64,
    min_free_bytes: u64,
) -> bool {
    if min_free_bytes == 0 {
        return false;
    }
    if currently_paused {
        let resume_threshold = min_free_bytes.saturating_add((min_free_bytes / 10).max(1));
        free_bytes < resume_threshold
    } else {
        free_bytes < min_free_bytes
    }
}

struct GuardShared {
    config: ResourceGuardConfig,
    checkpoint_dir: PathBuf,
    quota: Arc<AtomicQuotaTracker>,
    disk_free_bytes: AtomicU64,
    disk_known: AtomicBool,
    disk_paused: AtomicBool,
    stop_pair: (Mutex<bool>, Condvar),
}

impl GuardShared {
    fn apply_samples(&self, rss_opt: Option<u64>, cgroup_limit: Option<u64>, disk_opt: Option<u64>) {
        if let Some(rss) = rss_opt {
            self.quota.set_used_bytes(rss);
        }
        let eff_limit = match (self.config.max_rss_bytes, cgroup_limit) {
            (Some(cfg_lim), Some(cg_lim)) => cfg_lim.min(cg_lim),
            (Some(cfg_lim), None) => cfg_lim,
            (None, Some(cg_lim)) => cg_lim,
            (None, None) => 0,
        };
        self.quota.set_limit_bytes(eff_limit);
        if let Some(free) = disk_opt {
            self.apply_disk_sample(free);
        }
    }

    fn apply_disk_sample(&self, free: u64) {
        self.disk_free_bytes.store(free, Ordering::Relaxed);
        self.disk_known.store(true, Ordering::Release);
        let prev = self.disk_paused.load(Ordering::Acquire);
        let next = evaluate_disk_hysteresis(prev, free, self.config.min_free_disk_bytes);
        self.disk_paused.store(next, Ordering::Release);
    }

    fn sample_live_once(&self) {
        let (rss, cg_lim) = sample_process_rss_and_limit();
        let disk = query_available_disk_bytes(&self.checkpoint_dir);
        self.apply_samples(rss, cg_lim, disk);
    }
}

/// Live OS physical RSS & disk-full guard driving [`CreditBackpressureController`].
pub struct ResourceGuard {
    shared: Arc<GuardShared>,
    controller: CreditBackpressureController,
    handle: Option<JoinHandle<()>>,
    last_sync_disk_check: Option<Instant>,
}

impl ResourceGuard {
    /// Starts the background zero-`unsafe` OS RSS & disk headroom sampler thread.
    pub fn start(
        config: ResourceGuardConfig,
        checkpoint_dir: impl Into<PathBuf>,
        state_store: Option<Arc<dyn StateStore>>,
        max_credits: usize,
    ) -> Self {
        let quota = Arc::new(AtomicQuotaTracker::new(config.max_rss_bytes.unwrap_or(0)));
        let controller = CreditBackpressureController::new(
            Arc::clone(&quota) as Arc<dyn MemoryQuotaMonitor>,
            state_store,
            max_credits,
        );
        let shared = Arc::new(GuardShared {
            config: config.clone(),
            checkpoint_dir: checkpoint_dir.into(),
            quota,
            disk_free_bytes: AtomicU64::new(0),
            disk_known: AtomicBool::new(false),
            disk_paused: AtomicBool::new(false),
            stop_pair: (Mutex::new(false), Condvar::new()),
        });
        shared.sample_live_once();

        let bg = Arc::clone(&shared);
        let interval = Duration::from_millis(config.sample_interval_ms.max(50));
        let handle = thread::Builder::new()
            .name("deltaring-resource-guard".into())
            .spawn(move || {
                let (lock, cvar) = &bg.stop_pair;
                let mut stopped = lock.lock().unwrap_or_else(|p| p.into_inner());
                while !*stopped {
                    let (guard, _) = cvar
                        .wait_timeout(stopped, interval)
                        .unwrap_or_else(|p| p.into_inner());
                    stopped = guard;
                    if *stopped {
                        break;
                    }
                    drop(stopped);
                    bg.sample_live_once();
                    stopped = lock.lock().unwrap_or_else(|p| p.into_inner());
                }
            })
            .ok();

        Self {
            shared,
            controller,
            handle,
            last_sync_disk_check: None,
        }
    }

    /// Synchronously refreshes live OS RSS & disk headroom immediately.
    pub fn sample_now(&self) {
        self.shared.sample_live_once();
    }

    /// Injects synthetic RSS / disk readings (for deterministic threshold/hysteresis testing).
    pub fn apply_observed_samples(
        &self,
        rss_bytes: Option<u64>,
        limit_bytes: Option<u64>,
        disk_free_bytes: Option<u64>,
    ) {
        self.shared.apply_samples(rss_bytes, limit_bytes, disk_free_bytes);
    }

    /// Evaluates memory backpressure (`75%` cold-cache eviction / `88%` credit freeze) and
    /// disk-full safety guard. Performs an immediate synchronous disk re-check whenever cached
    /// free space drops below `2 * min_free_disk_bytes` so burst writes never hit ENOSPC.
    pub fn poll(&mut self) -> Result<ResourceSnapshot, ConnectorError> {
        let min_free = self.shared.config.min_free_disk_bytes;
        if min_free > 0 && self.shared.disk_known.load(Ordering::Acquire) {
            let cached = self.shared.disk_free_bytes.load(Ordering::Relaxed);
            if cached < min_free.saturating_mul(2) {
                let now = Instant::now();
                let due = self.last_sync_disk_check.is_none_or(|prev| {
                    now.duration_since(prev) >= MIN_SYNC_DISK_RECHECK_INTERVAL
                });
                if due {
                    self.last_sync_disk_check = Some(now);
                    if let Some(fresh) = query_available_disk_bytes(&self.shared.checkpoint_dir) {
                        self.shared.apply_disk_sample(fresh);
                    }
                }
            }
        }
        let mem_action = self.controller.poll_on_ingest()?;
        Ok(self.snapshot_with_action(mem_action))
    }

    /// Returns `true` when upstream ingestion must pause (either `>= 88%` RSS freeze or disk-full).
    pub fn should_pause_ingestion(&self) -> bool {
        self.controller.is_frozen() || self.shared.disk_paused.load(Ordering::Acquire)
    }

    pub fn snapshot(&self) -> ResourceSnapshot {
        self.snapshot_with_action(self.controller.last_action())
    }

    pub fn quota_tracker(&self) -> Arc<AtomicQuotaTracker> {
        Arc::clone(&self.shared.quota)
    }

    pub fn controller(&self) -> &CreditBackpressureController {
        &self.controller
    }

    pub fn checkpoint_dir(&self) -> &Path {
        &self.shared.checkpoint_dir
    }

    fn snapshot_with_action(&self, mem_action: BackpressureAction) -> ResourceSnapshot {
        let disk_free_bytes = self
            .shared
            .disk_known
            .load(Ordering::Acquire)
            .then(|| self.shared.disk_free_bytes.load(Ordering::Relaxed));
        ResourceSnapshot {
            rss_bytes: self.shared.quota.used_bytes(),
            rss_limit_bytes: self.shared.quota.limit_bytes(),
            disk_free_bytes,
            disk_paused: self.shared.disk_paused.load(Ordering::Acquire),
            mem_action,
        }
    }

    fn stop_inner(&mut self) {
        let (lock, cvar) = &self.shared.stop_pair;
        if let Ok(mut stopped) = lock.lock() {
            *stopped = true;
            cvar.notify_all();
        }
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for ResourceGuard {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_windows_tasklist_csv_line_and_disk_hysteresis() {
        let line = "\"deltaringd.exe\",\"12345\",\"Console\",\"1\",\"42,512 K\"";
        assert_eq!(parse_tasklist_csv_kb(line), Some(42_512));
        // Hysteresis: min=1000 -> pause <1000, resume >=1100.
        assert!(!evaluate_disk_hysteresis(false, 1000, 1000));
        assert!(evaluate_disk_hysteresis(false, 999, 1000));
        assert!(evaluate_disk_hysteresis(true, 1050, 1000));
        assert!(!evaluate_disk_hysteresis(true, 1100, 1000));
    }
}
