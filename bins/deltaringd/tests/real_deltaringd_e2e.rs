//! Real OS subprocess CLI surface & self-check E2E tests for `deltaringd`.
//!
//! Verifies that obsolete multi-pipeline Session server flags (`--serve-pg` / `--serve-flight`)
//! are completely removed and that `deltaringd run <job.yaml|job.pb>` + `--self-check` succeed.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::Command;

fn deltaringd_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaringd"))
}

#[test]
fn deltaringd_subprocess_cli_help_version_self_check_and_stripped_session_flags() {
    // 1. Default banner
    let out = Command::new(deltaringd_bin()).output().expect("run default banner");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("FrameEnvelope=64B"), "unexpected banner: {stdout}");
    assert!(stdout.contains("run <job.yaml|job.pb>"), "unexpected banner: {stdout}");

    // 2. --help advertises single-job `run` and NEVER obsolete `--serve-pg` / `--serve-flight`
    let out = Command::new(deltaringd_bin()).arg("--help").output().expect("help");
    assert!(out.status.success());
    let help = String::from_utf8_lossy(&out.stdout);
    assert!(help.contains("run <job.yaml|job.pb>"), "help missing run: {help}");
    assert!(!help.contains("--serve-pg"), "obsolete --serve-pg still present: {help}");
    assert!(!help.contains("--serve-flight"), "obsolete --serve-flight still present: {help}");

    // 3. --version
    let out = Command::new(deltaringd_bin()).arg("--version").output().expect("version");
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("deltaringd v"));

    // 4. Real subprocess --self-check (exercises Phase 0-4 + JobSpec/CompiledJob DRJ1 roundtrip)
    let out = Command::new(deltaringd_bin()).arg("--self-check").output().expect("self-check");
    assert!(
        out.status.success(),
        "--self-check failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let sc = String::from_utf8_lossy(&out.stdout);
    assert!(sc.contains("self-check OK"), "unexpected self-check output: {sc}");
    assert!(sc.contains("recovered_epoch=1"), "expected recovered_epoch=1: {sc}");
    assert!(sc.contains("phase4_ok=true"), "expected phase4_ok=true: {sc}");

    // 5. Removed Session flags & unknown flags exit with config exit code 2
    for bad_args in [&["--serve-pg", "127.0.0.1:5432"][..], &["--serve-flight", "127.0.0.1:50051"][..], &["--definitely-unknown-flag"][..], &["run"][..]] {
        let bad = Command::new(deltaringd_bin()).args(bad_args).output().expect("bad flag");
        assert_eq!(bad.status.code(), Some(2), "expected exit 2 for {bad_args:?}");
    }
}
