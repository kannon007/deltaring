//! Post-parse AST `${ENV:VAR}` secret expansion, placeholder validation, and secret redaction.

use serde_json::Value;

use crate::job::spec::JobSpec;
use crate::job::yaml_strict::parse_yaml_or_json;
use crate::model::ConnectorError;

pub fn expand_env_in_value(val: &mut Value) -> Result<(), ConnectorError> {
    match val {
        Value::String(s) => *s = expand_env_str(s)?,
        Value::Array(arr) => {
            for item in arr {
                expand_env_in_value(item)?;
            }
        }
        Value::Object(map) => {
            for (_, v) in map.iter_mut() {
                expand_env_in_value(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn expand_env_str(s: &str) -> Result<String, ConnectorError> {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(idx) = rest.find("${ENV:") {
        out.push_str(&rest[..idx]);
        let after = &rest[idx + 6..];
        let end = after.find('}').ok_or_else(|| {
            ConnectorError::InvalidInput("unclosed '${ENV:...' placeholder in job spec".into())
        })?;
        let var = &after[..end];
        if var.is_empty() || !var.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(ConnectorError::InvalidInput(format!("invalid env var name '{var}'")));
        }
        let val = std::env::var(var).map_err(|_| {
            ConnectorError::InvalidInput(format!("required environment variable '{var}' is not set"))
        })?;
        if val.is_empty() {
            return Err(ConnectorError::InvalidInput(format!("required environment variable '{var}' is empty")));
        }
        out.push_str(&val);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn validate_env_placeholders(val: &Value) -> Result<(), ConnectorError> {
    match val {
        Value::String(s) => {
            let mut rest = s.as_str();
            while let Some(idx) = rest.find("${ENV:") {
                let after = &rest[idx + 6..];
                let end = after.find('}').ok_or_else(|| {
                    ConnectorError::InvalidInput("unclosed '${ENV:...' placeholder in job spec".into())
                })?;
                let var = &after[..end];
                if var.is_empty() || !var.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    return Err(ConnectorError::InvalidInput(format!("invalid env var name '{var}'")));
                }
                rest = &after[end + 1..];
            }
        }
        Value::Array(arr) => {
            for item in arr {
                validate_env_placeholders(item)?;
            }
        }
        Value::Object(map) => {
            for (_, v) in map {
                validate_env_placeholders(v)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn replace_placeholders_for_syntax_check(val: &mut Value) {
    match val {
        Value::Object(map) => {
            for (k, v) in map.iter_mut() {
                if matches!(k.as_str(), "port" | "fe_mysql_port") {
                    if let Value::String(s) = v {
                        if s.contains("${ENV:") {
                            *v = Value::String("5432".into());
                            continue;
                        }
                    }
                }
                replace_placeholders_for_syntax_check(v);
            }
        }
        Value::Array(arr) => {
            for item in arr {
                replace_placeholders_for_syntax_check(item);
            }
        }
        _ => {}
    }
}

pub fn parse_job_yaml_unexpanded(raw: &str) -> Result<(JobSpec, Vec<u8>), ConnectorError> {
    let val = parse_yaml_or_json(raw)?;
    validate_env_placeholders(&val)?;
    let canonical_json =
        serde_json::to_vec(&val).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let mut check_val = val;
    replace_placeholders_for_syntax_check(&mut check_val);
    let spec: JobSpec = serde_json::from_value(check_val)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid job spec: {e}")))?;
    spec.validate()?;
    Ok((spec, canonical_json))
}

pub fn parse_job_yaml_expanded(raw: &str) -> Result<JobSpec, ConnectorError> {
    let mut val = parse_yaml_or_json(raw)?;
    expand_env_in_value(&mut val)?;
    let spec: JobSpec = serde_json::from_value(val)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid job spec: {e}")))?;
    spec.validate()?;
    Ok(spec)
}

pub fn parse_job_json_expanded(json_bytes: &[u8]) -> Result<JobSpec, ConnectorError> {
    let mut val: Value = serde_json::from_slice(json_bytes)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid compiled job spec JSON: {e}")))?;
    expand_env_in_value(&mut val)?;
    let spec: JobSpec = serde_json::from_value(val)
        .map_err(|e| ConnectorError::InvalidInput(format!("invalid compiled job spec: {e}")))?;
    spec.validate()?;
    Ok(spec)
}

pub fn redact_secrets(msg: &str, secrets: &[&str]) -> String {
    let mut out = msg.to_string();
    for s in secrets {
        if !s.is_empty() {
            out = out.replace(s, "***");
        }
    }
    out
}
