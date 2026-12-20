//! Integration test verifying that every curated production job template in `examples/jobs/*.yaml`
//! parses cleanly under strict YAML 1.2 + `${ENV:...}` expansion, passes `JobSpec::validate()`,
//! carries zero hardcoded secrets, and compiles any embedded privacy rules / SQL transforms.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{parse_job_yaml_expanded, parse_job_yaml_unexpanded};
use deltaring_plan::{PrivacyColumnRule, PrivacyMaskCartridge, PrivacyMaskConfig, SqlCompiler};

struct EnvRestoreGuard {
    previous: BTreeMap<String, Option<String>>,
}

impl EnvRestoreGuard {
    fn set_ephemeral(vars: &BTreeSet<String>) -> Self {
        let mut previous = BTreeMap::new();
        for name in vars {
            previous.insert(name.clone(), std::env::var(name).ok());
            let val = if name.ends_with("_URL")
                || name.ends_with("_URI")
                || name.ends_with("_ENDPOINT")
            {
                format!("https://hooks.example.internal/{}", name.to_ascii_lowercase())
            } else if name.ends_with("_PORT") {
                "5432".to_string()
            } else {
                format!("ephemeral-test-{}", name.to_ascii_lowercase())
            };
            std::env::set_var(name, val);
        }
        Self { previous }
    }
}

impl Drop for EnvRestoreGuard {
    fn drop(&mut self) {
        for (name, old) in &self.previous {
            match old {
                Some(v) => std::env::set_var(name, v),
                None => std::env::remove_var(name),
            }
        }
    }
}

fn extract_env_placeholders(raw: &str, out: &mut BTreeSet<String>) {
    let mut rest = raw;
    while let Some(idx) = rest.find("${ENV:") {
        let after = &rest[idx + 6..];
        let Some(end) = after.find('}') else {
            break;
        };
        let var = after[..end].trim();
        if !var.is_empty() {
            out.insert(var.to_string());
        }
        rest = &after[end + 1..];
    }
}

#[test]
fn all_examples_jobs_yaml_parse_and_validate() {
    let examples_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("jobs");
    assert!(
        examples_dir.is_dir(),
        "examples/jobs directory missing: {}",
        examples_dir.display()
    );

    let mut yaml_files: Vec<PathBuf> = fs::read_dir(&examples_dir)
        .expect("read examples/jobs")
        .filter_map(|entry| {
            let path = entry.ok()?.path();
            if path.extension().and_then(|e| e.to_str()) == Some("yaml") {
                Some(path)
            } else {
                None
            }
        })
        .collect();
    yaml_files.sort();

    let expected = [
        "kafka_sr_to_http.yaml",
        "kafka_to_postgres.yaml",
        "mongo_to_iceberg.yaml",
        "mysql_to_clickhouse.yaml",
        "mysql_to_doris.yaml",
        "nats_to_iceberg_rest.yaml",
        "pg_reconcile_and_shadow.yaml",
        "pg_to_bigquery.yaml",
        "pg_to_elasticsearch.yaml",
        "pg_to_iceberg_tls.yaml",
        "pg_to_redis.yaml",
        "pg_to_snowflake.yaml",
    ];
    assert!(
        yaml_files.len() >= expected.len(),
        "expected at least {} templates in examples/jobs/, found {}",
        expected.len(),
        yaml_files.len()
    );
    let found_names: Vec<String> = yaml_files
        .iter()
        .filter_map(|p| p.file_name().and_then(|n| n.to_str()).map(str::to_string))
        .collect();
    for req in expected {
        assert!(
            found_names.iter().any(|n| n == req),
            "missing required example template '{req}' in {:?}",
            found_names
        );
    }

    let mut all_raw = Vec::with_capacity(yaml_files.len());
    let mut env_vars = BTreeSet::new();
    for path in &yaml_files {
        let raw = fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        extract_env_placeholders(&raw, &mut env_vars);
        all_raw.push((path.clone(), raw));
    }
    assert!(
        !env_vars.is_empty(),
        "example templates must parameterize secrets via ${{ENV:...}}"
    );

    let _env_guard = EnvRestoreGuard::set_ephemeral(&env_vars);

    for (path, raw) in &all_raw {
        let file_name = path.file_name().unwrap().to_string_lossy();

        // 1. Unexpanded strict YAML 1.2 parse must succeed (enforcing all 7 YAML safety guards).
        let (_unexpanded, _raw_json) = parse_job_yaml_unexpanded(raw)
            .unwrap_or_else(|e| panic!("{file_name}: parse_job_yaml_unexpanded failed: {e}"));

        // 2. Expanded parse + full JobSpec validation must succeed.
        let spec = parse_job_yaml_expanded(raw)
            .unwrap_or_else(|e| panic!("{file_name}: parse_job_yaml_expanded failed: {e}"));
        spec.validate()
            .unwrap_or_else(|e| panic!("{file_name}: JobSpec::validate() failed: {e}"));

        // 3. Zero hardcoded secrets: every secret value registered on the spec must come from
        //    our injected ephemeral `${ENV:...}` test values.
        let secrets = spec.secret_values();
        assert!(
            !secrets.is_empty(),
            "{file_name}: expected at least one ${{ENV:...}} secret credential"
        );
        for s in secrets {
            assert!(
                s.contains("ephemeral-test-") || s.starts_with("https://hooks.example.internal/"),
                "{file_name}: detected hardcoded non-ENV secret value"
            );
        }

        // 4. Validate embedded C2 privacy column rules against deltaring-plan cartridge parser.
        if let Some(privacy) = spec.transform.as_ref().and_then(|t| t.privacy.as_ref()) {
            let key = privacy
                .resolve_key()
                .expect("resolve privacy key")
                .expect("privacy key present");
            for (table_key, rule_vals) in &privacy.rules {
                let parsed_rules: Vec<PrivacyColumnRule> = rule_vals
                    .iter()
                    .map(|v| {
                        serde_json::from_value(v.clone()).unwrap_or_else(|e| {
                            panic!("{file_name}: invalid privacy rule for '{table_key}': {e}")
                        })
                    })
                    .collect();
                let cfg = PrivacyMaskConfig {
                    key: key.clone(),
                    default_domain: privacy.default_domain.clone(),
                    rules: parsed_rules,
                };
                PrivacyMaskCartridge::new(cfg).unwrap_or_else(|e| {
                    panic!("{file_name}: PrivacyMaskCartridge rejected rules for '{table_key}': {e}")
                });
            }
        }

        // 5. Validate embedded SQL transform compiles cleanly against sample table schema.
        if let Some(sql) = spec.transform.as_ref().and_then(|t| t.sql.as_ref()) {
            let mut compiler = SqlCompiler::new();
            compiler.register_table(
                "trades",
                Arc::new(Schema::new(vec![
                    Field::new("trade_id", DataType::Int64, false),
                    Field::new("symbol", DataType::Utf8View, false),
                    Field::new("price", DataType::Float64, false),
                    Field::new("volume", DataType::Float64, false),
                ])),
            );
            compiler
                .compile_sql(spec.resolved_pipeline_id(), &spec.name, 1, sql)
                .unwrap_or_else(|e| panic!("{file_name}: transform.sql failed to compile: {e}"));
        }
    }
}

#[test]
fn all_quickstart_job_yamls_parse_and_validate() {
    let qs_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("examples")
        .join("quickstart");
    for sub in ["pg-to-iceberg", "pg-to-clickhouse"] {
        let path = qs_dir.join(sub).join("job.yaml");
        let raw = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let (_unexpanded, _raw_json) = parse_job_yaml_unexpanded(&raw)
            .unwrap_or_else(|e| panic!("{sub}/job.yaml: parse_job_yaml_unexpanded failed: {e}"));
        let spec = parse_job_yaml_expanded(&raw)
            .unwrap_or_else(|e| panic!("{sub}/job.yaml: parse_job_yaml_expanded failed: {e}"));
        spec.validate()
            .unwrap_or_else(|e| panic!("{sub}/job.yaml: JobSpec::validate() failed: {e}"));
        assert!(
            spec.secret_values().is_empty(),
            "{sub}/job.yaml: local quickstart must not embed any hardcoded secret credentials"
        );
    }
}

#[test]
fn all_benchmark_job_yamls_parse_and_validate() {
    let bench_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("benchmarks")
        .join("configs");
    for name in [
        "pg_to_iceberg.yaml",
        "pg_to_clickhouse.yaml",
        "pg_to_iceberg_multi.yaml",
        "pg_to_clickhouse_multi.yaml",
        "mysql_to_clickhouse.yaml",
        "pg_to_iceberg_s3.yaml",
    ] {
        let path = bench_dir.join(name);
        let raw = fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", path.display()));
        let (_unexpanded, _raw_json) = parse_job_yaml_unexpanded(&raw)
            .unwrap_or_else(|e| panic!("{name}: parse_job_yaml_unexpanded failed: {e}"));
        let spec = parse_job_yaml_expanded(&raw)
            .unwrap_or_else(|e| panic!("{name}: parse_job_yaml_expanded failed: {e}"));
        spec.validate()
            .unwrap_or_else(|e| panic!("{name}: JobSpec::validate() failed: {e}"));
        assert!(
            spec.secret_values().is_empty(),
            "{name}: local benchmark config must not embed hardcoded secrets"
        );
    }
}
