//! Standalone Pure Safe-Rust MongoDB Out-of-Process Arrow IPC Sidecar Binary
//! (`bins/deltaring-mongo-sidecar`).
//!
//! Powered by the official `mongodb = "=3.6.0"` (`rustls-tls`/`ring`, `bson 3.1`) driver
//! isolated inside a local single-threaded Tokio runtime. Reads all connection & TLS settings
//! exclusively from `DELTARING_MONGO_*` environment variables (never CLI argv) and speaks
//! either `--doctor` JSON preflight or the `DIPC` binary Arrow IPC protocol over `stdin`/`stdout`.

#![forbid(unsafe_code)]

use std::env;
use std::io::{self, BufReader, BufWriter};
use std::process::ExitCode;

use deltaring_connector::redact_secrets;
use deltaring_connectors::mongodb::worker::serve_mongo_sidecar_loop;
use deltaring_mongo_sidecar::config::{env_secret_values, load_config_from_env};
use deltaring_mongo_sidecar::doctor_mode::{run_doctor, MongoDoctorReport};
use deltaring_mongo_sidecar::driver_backend::OfficialMongoBackend;

fn main() -> ExitCode {
    if env::args().any(|a| a == "--version") {
        eprintln!("deltaring-mongo-sidecar {}", env!("CARGO_PKG_VERSION"));
        return ExitCode::SUCCESS;
    }

    if env::args().any(|a| a == "--doctor") {
        let report = match load_config_from_env() {
            Ok(cfg) => run_doctor(cfg),
            Err(e) => {
                let secrets = env_secret_values();
                let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
                MongoDoctorReport::failure(e, &refs)
            }
        };
        println!("{}", report.to_json_line());
        return if report.ok {
            ExitCode::SUCCESS
        } else {
            ExitCode::from(1)
        };
    }

    let cfg = match load_config_from_env() {
        Ok(c) => c,
        Err(e) => {
            let secrets = env_secret_values();
            let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
            eprintln!("deltaring-mongo-sidecar config error: {}", redact_secrets(&e, &refs));
            return ExitCode::from(2);
        }
    };
    let secrets = cfg.secret_values();
    let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();

    let mut backend = match OfficialMongoBackend::connect(cfg) {
        Ok(b) => b,
        Err(e) => {
            eprintln!(
                "deltaring-mongo-sidecar connect error: {}",
                redact_secrets(&e.to_string(), &secret_refs)
            );
            return ExitCode::from(1);
        }
    };

    let stdin = io::stdin();
    let stdout = io::stdout();
    if let Err(e) = serve_mongo_sidecar_loop(
        &mut backend,
        BufReader::new(stdin.lock()),
        BufWriter::new(stdout.lock()),
    ) {
        eprintln!(
            "deltaring-mongo-sidecar protocol error: {}",
            redact_secrets(&e.to_string(), &secret_refs)
        );
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
