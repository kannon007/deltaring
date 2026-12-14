//! Cross-Platform OS Signal Registration for Single-Job Execution (`SIGTERM`/`SIGINT`/`SIGHUP`).
//!
//! Strictly `#![forbid(unsafe_code)]`:
//! - Unix: `signal-hook` registers `SIGTERM`/`SIGINT` (1st signal triggers clean EpochBarrier drain;
//!   2nd signal falls back to OS default immediate exit) and `SIGHUP` (triggers `< 5ms` live reload).
//! - Windows: `ctrlc` installs a single process-wide `SetConsoleCtrlHandler` handling `CTRL_C` &
//!   `CTRL_BREAK` (1st sets `stop_flag`; 2nd exits `130`), swapping the active target cleanly across
//!   repeated in-process invocations.

use deltaring_connector::JobControlSignals;

#[cfg(unix)]
pub fn install_os_signals(signals: &JobControlSignals) -> Result<(), String> {
    use signal_hook::consts::signal::{SIGHUP, SIGINT, SIGTERM};
    use signal_hook::flag;

    let stop = signals.shutdown_flag();
    for sig in [SIGTERM, SIGINT] {
        flag::register_conditional_default(sig, stop.clone())
            .map_err(|e| format!("register conditional default for signal {sig} failed: {e}"))?;
        flag::register(sig, stop.clone())
            .map_err(|e| format!("register stop handler for signal {sig} failed: {e}"))?;
    }
    flag::register(SIGHUP, signals.reload_flag())
        .map_err(|e| format!("register SIGHUP handler failed: {e}"))?;
    Ok(())
}

#[cfg(windows)]
pub fn install_os_signals(signals: &JobControlSignals) -> Result<(), String> {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, OnceLock};

    static ACTIVE_STOP: OnceLock<Mutex<Option<Arc<AtomicBool>>>> = OnceLock::new();
    static INSTALLED: OnceLock<Result<(), String>> = OnceLock::new();

    let slot = ACTIVE_STOP.get_or_init(|| Mutex::new(None));
    *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(signals.shutdown_flag());

    let res = INSTALLED.get_or_init(|| {
        ctrlc::set_handler(move || {
            let active = ACTIVE_STOP
                .get()
                .and_then(|m| m.lock().unwrap_or_else(|p| p.into_inner()).clone());
            if let Some(stop) = active {
                if stop.swap(true, Ordering::SeqCst) {
                    std::process::exit(130);
                }
            } else {
                std::process::exit(130);
            }
        })
        .map_err(|e| format!("install Windows console ctrl handler failed: {e}"))
    });
    res.clone()
}

#[cfg(not(any(unix, windows)))]
pub fn install_os_signals(_signals: &JobControlSignals) -> Result<(), String> {
    Ok(())
}
