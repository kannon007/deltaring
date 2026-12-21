//! L3 Single-Job Execution Library (`deltaringd`).
//!
//! Shared between `deltaringd run <job.yaml|job.pb>` and `deltaring run <job.yaml|job.pb>` so
//! there is zero duplicated orchestration logic across binaries.

#![forbid(unsafe_code)]

mod callout_host;
mod pk_derive;
mod privacy_host;
pub mod signals;
pub mod transform_host;
mod transform_m2;

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

use deltaring_connector::{
    parse_job_json_expanded, parse_job_yaml_expanded, redact_secrets, ConnectorError,
    JobControlSignals, JobExitSummary, JobRunner, JobSpec, EXIT_CODE_CONFIG, EXIT_CODE_FATAL,
};
use deltaring_plan::{decode_compiled_job, is_compiled_job_bytes, PipelineTopology};

pub use signals::install_os_signals;
pub use transform_host::DefaultJobHost;

/// Structured error returned by [`execute_job_file`] carrying a canonical process exit code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRunError {
    pub exit_code: u8,
    pub message: String,
}

impl JobRunError {
    pub fn config(msg: impl Into<String>) -> Self {
        Self { exit_code: EXIT_CODE_CONFIG, message: msg.into() }
    }

    pub fn fatal(msg: impl Into<String>) -> Self {
        Self { exit_code: EXIT_CODE_FATAL, message: msg.into() }
    }
}

impl fmt::Display for JobRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JobRunError {}

/// Loaded single-job bundle from either a declarative `.yaml` file or a `b"DRJ1"` `.pb` bundle.
pub struct LoadedJobBundle {
    pub spec: JobSpec,
    pub precompiled_topology: Option<PipelineTopology>,
    pub embedded_wasm: Option<Vec<u8>>,
    pub yaml_source_path: Option<PathBuf>,
}

/// Parses a declarative YAML job spec or decodes a `b"DRJ1"`-framed `CompiledJob` protobuf bundle,
/// expanding `${ENV:VAR}` references at runtime and validating all job invariants.
pub fn load_job_bundle(path: &Path) -> Result<LoadedJobBundle, JobRunError> {
    let bytes = fs::read(path)
        .map_err(|e| JobRunError::config(format!("failed to read job '{}': {e}", path.display())))?;
    if is_compiled_job_bytes(&bytes) {
        let compiled = decode_compiled_job(&bytes)
            .map_err(|e| JobRunError::config(format!("invalid compiled job '{}': {e}", path.display())))?;
        let spec = parse_job_json_expanded(&compiled.job_spec_json)
            .map_err(|e| JobRunError::config(format!("invalid job spec in '{}': {e}", path.display())))?;
        let precompiled_topology = compiled.topology;
        let embedded_wasm = compiled.wasm_module.filter(|w| !w.is_empty());
        Ok(LoadedJobBundle {
            spec,
            precompiled_topology,
            embedded_wasm,
            yaml_source_path: None,
        })
    } else {
        let raw = String::from_utf8(bytes)
            .map_err(|e| JobRunError::config(format!("job '{}' is not valid UTF-8: {e}", path.display())))?;
        let spec = parse_job_yaml_expanded(&raw)
            .map_err(|e| JobRunError::config(format!("invalid job YAML '{}': {e}", path.display())))?;
        Ok(LoadedJobBundle {
            spec,
            precompiled_topology: None,
            embedded_wasm: None,
            yaml_source_path: Some(path.to_path_buf()),
        })
    }
}

/// Maps a [`ConnectorError`] into a canonical secret-redacted [`JobRunError`].
pub fn map_connector_err(spec: &JobSpec, err: ConnectorError) -> JobRunError {
    let code = match err {
        ConnectorError::InvalidInput(_) | ConnectorError::PreflightRejected(_) => EXIT_CODE_CONFIG,
        _ => EXIT_CODE_FATAL,
    };
    let secrets = spec.secret_values();
    JobRunError {
        exit_code: code,
        message: redact_secrets(&err.to_string(), &secrets),
    }
}

/// Executes a single-job `.yaml` or `.pb` file end-to-end with OS signal handling, returning
/// the final [`JobExitSummary`] (with exit code `0` or `130`) or a [`JobRunError`] (`1` or `2`).
pub fn execute_job_file(path: &Path) -> Result<JobExitSummary, JobRunError> {
    let bundle = load_job_bundle(path)?;
    let signals = JobControlSignals::new(Some(bundle.spec.state.checkpoint_dir.clone()));
    install_os_signals(&signals).map_err(JobRunError::fatal)?;
    let mut host = DefaultJobHost::new(bundle.precompiled_topology, bundle.embedded_wasm);
    JobRunner::run(&bundle.spec, bundle.yaml_source_path.as_deref(), &mut host, &signals)
        .map_err(|err| map_connector_err(&bundle.spec, err))
}
