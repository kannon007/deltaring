//! Real subprocess E2E tests for `deltaringd` + real `psql` (16.16) Docker client compatibility.
//!
//! - Offline subprocess tests run in normal `cargo test -p deltaringd`.
//! - Live PG Wire + Flight control-plane subprocess tests compile under `--features control-plane`.
//! - Real `psql` Docker client tests are marked `#[ignore]` and destroy their ephemeral container
//!   (`--rm`, zero volumes) automatically on exit.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::process::Command;

fn deltaringd_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_deltaringd"))
}

#[test]
fn deltaringd_subprocess_cli_help_version_self_check_and_errors() {
    // 1. Default banner
    let out = Command::new(deltaringd_bin()).output().expect("run default banner");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("FrameEnvelope=64B"), "unexpected banner: {stdout}");

    // 2. --help & --version
    let out = Command::new(deltaringd_bin()).arg("--help").output().expect("help");
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("--serve-pg"));

    let out = Command::new(deltaringd_bin()).arg("--version").output().expect("version");
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("deltaringd v"));

    // 3. Real subprocess --self-check (exercises Phase 0-4 end-to-end inside the real binary)
    let out = Command::new(deltaringd_bin())
        .arg("--self-check")
        .output()
        .expect("self-check");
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

    // 4. Unknown flag exits non-zero cleanly
    let bad = Command::new(deltaringd_bin())
        .arg("--definitely-unknown-flag")
        .output()
        .expect("unknown flag");
    assert!(!bad.status.success());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("unknown argument"));
}

#[cfg(feature = "control-plane")]
mod control_plane_subprocess_tests {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpStream;
    use std::process::{Child, Command, Stdio};
    use std::time::Duration;

    use super::deltaringd_bin;

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn spawn_deltaringd_pg(bind_addr: &str) -> (ChildGuard, u16) {
        let mut child = Command::new(deltaringd_bin())
            .args(["--serve-pg", bind_addr])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn deltaringd --serve-pg");

        let stdout = child.stdout.take().expect("piped stdout");
        let mut reader = BufReader::new(stdout);
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read listening banner");
        assert!(n > 0, "deltaringd exited before printing listening address");
        let port = line
            .trim()
            .rsplit_once(':')
            .and_then(|(_, p)| p.parse::<u16>().ok())
            .unwrap_or_else(|| panic!("unexpected listening line: '{line}'"));
        (ChildGuard(child), port)
    }

    #[test]
    fn deltaringd_subprocess_serve_pg_accepts_live_tcp_query() {
        let (_guard, port) = spawn_deltaringd_pg("127.0.0.1:0");

        let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect deltaringd PG");
        stream.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(3))).unwrap();

        // Send PG v3 startup packet
        let tail = b"user\0deltaring\0\0";
        let len = (8 + tail.len()) as u32;
        let mut startup = Vec::new();
        startup.extend_from_slice(&len.to_be_bytes());
        startup.extend_from_slice(&196_608u32.to_be_bytes());
        startup.extend_from_slice(tail);
        stream.write_all(&startup).unwrap();

        let mut buf = [0u8; 512];
        let n = stream.read(&mut buf).unwrap();
        assert!(n > 0 && buf[0] == b'R', "expected AuthenticationOk from deltaringd subprocess");

        // Send Simple Query: SELECT version()
        let sql = b"SELECT version()\0";
        let qlen = (4 + sql.len()) as u32;
        let mut q = vec![b'Q'];
        q.extend_from_slice(&qlen.to_be_bytes());
        q.extend_from_slice(sql);
        stream.write_all(&q).unwrap();

        let n2 = stream.read(&mut buf).unwrap();
        let resp = String::from_utf8_lossy(&buf[..n2]);
        assert!(resp.contains("DeltaRing"), "expected DeltaRing version, got {resp:?}");

        let _ = stream.write_all(&[b'X', 0, 0, 0, 4]);
    }

    #[test]
    #[ignore = "requires local Docker daemon with postgres:16-alpine"]
    fn real_psql16_client_connects_to_live_deltaringd_pgwire_subprocess() {
        // Bind 0.0.0.0:0 temporarily on an ephemeral port so Docker's `host.docker.internal`
        // can reach the real `deltaringd` subprocess running on the host.
        let (_guard, port) = spawn_deltaringd_pg("0.0.0.0:0");

        let run_psql = |sql: &str| {
            let out = Command::new("docker")
                .args([
                    "run",
                    "--rm",
                    "--label",
                    "deltaring.ephemeral=true",
                    "--add-host=host.docker.internal:host-gateway",
                    "-e",
                    "PGSSLMODE=prefer",
                    "postgres:16-alpine",
                    "psql",
                    "-h",
                    "host.docker.internal",
                    "-p",
                    &port.to_string(),
                    "-U",
                    "deltaring",
                    "-d",
                    "deltaring",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-tAc",
                    sql,
                ])
                .output()
                .expect("docker run psql");
            assert!(
                out.status.success(),
                "real psql 16 failed for `{sql}`:\nstdout={}\nstderr={}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        };

        // 1. Handshake (SSLRequest -> 'N' -> Startup -> ParameterStatus -> Ready) + SELECT version()
        let ver = run_psql("SELECT version()");
        assert!(ver.contains("DeltaRing"), "unexpected psql version(): {ver}");

        // 2. CREATE PIPELINE -> SHOW PIPELINES -> SELECT * FROM deltaring_sys.pipelines
        let _ = run_psql("CREATE PIPELINE live_psql_pipe AS SELECT symbol, price FROM ticks");
        let pipelines = run_psql("SHOW PIPELINES");
        assert!(pipelines.contains("live_psql_pipe"), "expected live_psql_pipe in SHOW PIPELINES: {pipelines}");

        let sys_rows = run_psql("SELECT * FROM deltaring_sys.pipelines");
        assert!(sys_rows.contains("live_psql_pipe"), "expected live_psql_pipe in deltaring_sys.pipelines: {sys_rows}");

        // 3. HOTSWAP PIPELINE + DROP PIPELINE + confirm empty
        let _ = run_psql("HOTSWAP PIPELINE live_psql_pipe");
        let _ = run_psql("DROP PIPELINE live_psql_pipe");
        let after_drop = run_psql("SHOW PIPELINES");
        assert!(after_drop.is_empty(), "expected empty pipelines after DROP, got: {after_drop}");

        // 4. Multi-statement single-session script via real psql
        let multi = Command::new("docker")
            .args([
                "run",
                "--rm",
                "--label",
                "deltaring.ephemeral=true",
                "--add-host=host.docker.internal:host-gateway",
                "-e",
                "PGSSLMODE=disable",
                "postgres:16-alpine",
                "psql",
                "-h",
                "host.docker.internal",
                "-p",
                &port.to_string(),
                "-U",
                "deltaring",
                "-d",
                "deltaring",
                "-v",
                "ON_ERROR_STOP=1",
                "-tA",
                "-c",
                "SELECT 1",
                "-c",
                "SHOW server_version",
                "-c",
                "SELECT * FROM deltaring_sys.iron_ledgers",
            ])
            .output()
            .expect("multi-command psql");
        assert!(
            multi.status.success(),
            "multi-command real psql failed:\nstdout={}\nstderr={}",
            String::from_utf8_lossy(&multi.stdout),
            String::from_utf8_lossy(&multi.stderr)
        );
        let multi_out = String::from_utf8_lossy(&multi.stdout);
        assert!(multi_out.contains("16.0-DeltaRing-v0.1.0"), "unexpected multi_out: {multi_out}");
    }
}
