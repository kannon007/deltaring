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

fn replace_env_spans(s: &str, replacement: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(idx) = rest.find("${ENV:") {
        out.push_str(&rest[..idx]);
        let after = &rest[idx + 6..];
        if let Some(end) = after.find('}') {
            out.push_str(replacement);
            rest = &after[end + 1..];
        } else {
            out.push_str(&rest[idx..]);
            return out;
        }
    }
    out.push_str(rest);
    out
}

fn replace_placeholders_for_syntax_check(val: &mut Value) {
    match val {
        Value::Object(map) => {
            let tls_disabled = map
                .get("tls")
                .and_then(|t| t.get("mode"))
                .and_then(Value::as_str)
                .is_some_and(|m| m.eq_ignore_ascii_case("disable"));
            let url_placeholder = if tls_disabled {
                "http://placeholder.example.invalid"
            } else {
                "https://placeholder.example.invalid"
            };
            for (k, v) in map.iter_mut() {
                match v {
                    Value::String(s) if s.contains("${ENV:") => match k.as_str() {
                        "port" | "fe_mysql_port" => *v = Value::String("5432".into()),
                        "account" => *v = Value::String(replace_env_spans(s, "placeholder_acct")),
                        "external_stage" => {
                            *v = Value::String(replace_env_spans(s, "PLACEHOLDER_STAGE"));
                        }
                        "stage_prefix" => {
                            *v = Value::String(replace_env_spans(s, "placeholder_prefix"));
                        }
                        "url" | "health_url" | "endpoint_override" | "api_base_url"
                        | "fe_http_addr" => {
                            let trimmed = s.trim();
                            let whole_env = trimmed.starts_with("${ENV:")
                                && trimmed.ends_with('}')
                                && trimmed.matches("${ENV:").count() == 1;
                            *v = Value::String(if whole_env {
                                url_placeholder.into()
                            } else {
                                replace_env_spans(s, "placeholder.invalid")
                            });
                        }
                        _ => {}
                    },
                    _ => replace_placeholders_for_syntax_check(v),
                }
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
    let mut ordered: Vec<&str> = secrets.iter().copied().filter(|s| !s.is_empty()).collect();
    if ordered.is_empty() {
        return msg.to_string();
    }
    ordered.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    ordered.dedup();
    let mut out = msg.to_string();
    for s in ordered {
        if out.contains(s) {
            out = out.replace(s, "***");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redact_secrets_sorts_longest_first_to_prevent_substring_leak() {
        let msg = "err token=v1_secret999 hdr=v1";
        let scrubbed = redact_secrets(msg, &["v1", "v1_secret999", "v1"]);
        assert_eq!(scrubbed, "err token=*** hdr=***");
        assert!(!scrubbed.contains("secret999"));
    }

    #[test]
    fn unexpanded_yaml_allows_snowflake_env_placeholders_but_rejects_bad_literals() {
        let yaml = r#"
version: 1
name: sf_env_test
pipeline_id: 11
read_mode: full_snapshot
write_mode: upsert
source:
  kind: snowflake
  account: "${ENV:SNOWFLAKE_ACCOUNT}"
  user: "${ENV:SNOWFLAKE_USER}"
  database: ANALYTICS
  schema: PUBLIC
  private_key_pem: "${ENV:SNOWFLAKE_KEY}"
tables:
  include:
    - PUBLIC.ORDERS
sink:
  kind: snowflake
  account: "${ENV:SNOWFLAKE_ACCOUNT}"
  user: "${ENV:SNOWFLAKE_USER}"
  database: ANALYTICS
  schema: PUBLIC
  private_key_pem: "${ENV:SNOWFLAKE_KEY}"
  load_mode: external_s3_stage
  external_stage: "@ANALYTICS.PUBLIC.${ENV:SNOWFLAKE_STAGE}"
  s3:
    endpoint: "https://s3.us-east-1.amazonaws.com"
    bucket: "${ENV:SF_BUCKET}"
    region: us-east-1
state:
  checkpoint_dir: /tmp/sf_env_test
"#;
        let (_spec, canonical) = parse_job_yaml_unexpanded(yaml).expect("env placeholders valid");
        let canonical_str = String::from_utf8(canonical).unwrap();
        assert!(canonical_str.contains("${ENV:SNOWFLAKE_ACCOUNT}"));
        assert!(canonical_str.contains("${ENV:SNOWFLAKE_STAGE}"));

        let bad_yaml = yaml.replace(
            "account: \"${ENV:SNOWFLAKE_ACCOUNT}\"",
            "account: \"evil@${ENV:SNOWFLAKE_ACCOUNT}\"",
        );
        assert!(parse_job_yaml_unexpanded(&bad_yaml).is_err());
    }
}
