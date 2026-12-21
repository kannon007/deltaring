//! `--doctor` JSON Preflight Mode for `deltaring-mongo-sidecar` (`doctor_m3.rs` contract).
//!
//! Emits a single JSON line to stdout:
//! `{"ok":bool,"replica_set":string|null,"writable_primary":bool,"error":string|null}`
//! with all secret values scrubbed before serialization.

#![forbid(unsafe_code)]

use deltaring_connector::redact_secrets;
use serde_json::{json, Value};

use crate::config::SidecarMongoConfig;
use crate::driver_backend::OfficialMongoBackend;

/// JSON contract consumed by `deltaring-connectors::doctor_m3`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MongoDoctorReport {
    pub ok: bool,
    pub replica_set: Option<String>,
    pub writable_primary: bool,
    pub error: Option<String>,
}

impl MongoDoctorReport {
    pub fn failure(err: impl Into<String>, secrets: &[&str]) -> Self {
        Self {
            ok: false,
            replica_set: None,
            writable_primary: false,
            error: Some(redact_secrets(&err.into(), secrets)),
        }
    }

    pub fn to_json_line(&self) -> String {
        json!({
            "ok": self.ok,
            "replica_set": self.replica_set,
            "writable_primary": self.writable_primary,
            "error": self.error,
        })
        .to_string()
    }

    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let v: Value = serde_json::from_str(raw).map_err(|e| e.to_string())?;
        let obj = v.as_object().ok_or_else(|| "doctor JSON must be object".to_string())?;
        Ok(Self {
            ok: obj.get("ok").and_then(Value::as_bool).unwrap_or(false),
            replica_set: obj.get("replica_set").and_then(Value::as_str).map(str::to_string),
            writable_primary: obj
                .get("writable_primary")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            error: obj.get("error").and_then(Value::as_str).map(str::to_string),
        })
    }
}

/// Runs a live MongoDB connectivity + replica-set preflight using the official driver.
pub fn run_doctor(cfg: SidecarMongoConfig) -> MongoDoctorReport {
    let secrets = cfg.secret_values();
    let secret_refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
    match OfficialMongoBackend::connect(cfg) {
        Ok(backend) => MongoDoctorReport {
            ok: true,
            replica_set: backend.replica_set_name().map(str::to_string),
            writable_primary: backend.is_writable_primary(),
            error: None,
        },
        Err(e) => MongoDoctorReport::failure(e.to_string(), &secret_refs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doctor_json_contract_matches_schema_and_redacts_secrets() {
        let ok_rep = MongoDoctorReport {
            ok: true,
            replica_set: Some("rs0".into()),
            writable_primary: true,
            error: None,
        };
        let ok_line = ok_rep.to_json_line();
        let ok_json: Value = serde_json::from_str(&ok_line).unwrap();
        assert_eq!(ok_json["ok"], true);
        assert_eq!(ok_json["replica_set"], "rs0");
        assert_eq!(ok_json["writable_primary"], true);
        assert!(ok_json["error"].is_null());
        assert_eq!(MongoDoctorReport::from_json_str(&ok_line).unwrap(), ok_rep);

        let ephem = format!("ephem_doc_secret_{}", std::process::id());
        let fail_rep = MongoDoctorReport::failure(
            format!("auth failed for secret={ephem}"),
            &[ephem.as_str()],
        );
        let fail_line = fail_rep.to_json_line();
        assert!(!fail_line.contains(&ephem), "doctor error must never leak secret");
        let parsed = MongoDoctorReport::from_json_str(&fail_line).unwrap();
        assert!(!parsed.ok);
        assert!(parsed.replica_set.is_none());
        assert!(!parsed.writable_primary);
        assert!(parsed.error.as_deref().unwrap_or("").contains("***"));
    }
}
