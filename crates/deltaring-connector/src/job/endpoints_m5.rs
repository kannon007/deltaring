//! M5 Wave C Endpoint Hub Dispatcher (`job::endpoints_m5`).
//!
//! Dispatches validation, secret collection, capabilities, and target-table mapping for
//! `bigquery`, `snowflake`, and generic `http` bulk sinks.

#![forbid(unsafe_code)]

use crate::job::endpoints::{SinkConfig, SourceConfig};
use crate::job::endpoints_m5_bq::BigQueryWriteStrategy;
use crate::job::endpoints_m5_http::HttpSinkBodyFormat;
use crate::job::spec::JobReadMode;
use crate::model::{CommitGuarantee, ConnectorError, SinkCapabilities, TableId};
use crate::schema_planner::DropColumnPolicy;

pub(crate) fn validate_m5_source(src: &SourceConfig, read_mode: JobReadMode) -> Result<(), ConnectorError> {
    let is_streaming = read_mode.is_streaming();
    match src {
        SourceConfig::BigQuery(c) => {
            c.validate(is_streaming)?;
            if read_mode == JobReadMode::IncrementalBatch
                && c.watermark_column.as_deref().map(str::trim).unwrap_or("").is_empty()
            {
                return Err(ConnectorError::PreflightRejected(
                    "source.bigquery with read_mode=incremental_batch requires non-empty watermark_column".into(),
                ));
            }
            Ok(())
        }
        SourceConfig::Snowflake(c) => {
            c.validate(is_streaming)?;
            if read_mode == JobReadMode::IncrementalBatch
                && c.watermark_column.as_deref().map(str::trim).unwrap_or("").is_empty()
            {
                return Err(ConnectorError::PreflightRejected(
                    "source.snowflake with read_mode=incremental_batch requires non-empty watermark_column".into(),
                ));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_m5_sink(sink: &SinkConfig) -> Result<(), ConnectorError> {
    match sink {
        SinkConfig::BigQuery(c) => c.validate(),
        SinkConfig::Snowflake(c) => c.validate(),
        SinkConfig::Http(c) => c.validate(),
        _ => Ok(()),
    }
}

pub(crate) fn push_m5_secrets<'a>(src: &'a SourceConfig, sink: &'a SinkConfig, out: &mut Vec<&'a str>) {
    match src {
        SourceConfig::BigQuery(c) => c.push_secrets(out),
        SourceConfig::Snowflake(c) => c.push_secrets(out),
        _ => {}
    }
    match sink {
        SinkConfig::BigQuery(c) => c.push_secrets(out),
        SinkConfig::Snowflake(c) => c.push_secrets(out),
        SinkConfig::Http(c) => c.push_secrets(out),
        _ => {}
    }
}

pub(crate) fn sink_capabilities_m5(cfg: &SinkConfig, has_pk: bool) -> Option<SinkCapabilities> {
    match cfg {
        SinkConfig::BigQuery(c) => {
            let is_streaming = c.write_strategy == BigQueryWriteStrategy::StreamingInsert;
            Some(SinkCapabilities {
                commit_guarantee: if is_streaming {
                    CommitGuarantee::AtLeastOnce
                } else {
                    CommitGuarantee::IdempotentReplay
                },
                accepts_ordered_op_stream: false,
                supports_upsert: has_pk && !is_streaming,
                supports_delete_by_key: has_pk && !is_streaming,
                supports_exact_keyless_delete: false,
                supports_partial_column_update: false,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                case_sensitive_identifiers: false,
            })
        }
        SinkConfig::Snowflake(_) => Some(SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert: has_pk,
            supports_delete_by_key: has_pk,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }),
        SinkConfig::Http(c) => {
            let is_cdc = c.body_format == HttpSinkBodyFormat::CdcJson;
            let has_idemp = c
                .idempotency_header
                .as_deref()
                .is_some_and(|h| !h.trim().is_empty());
            Some(SinkCapabilities {
                commit_guarantee: if has_idemp {
                    CommitGuarantee::IdempotentReplay
                } else {
                    CommitGuarantee::AtLeastOnce
                },
                accepts_ordered_op_stream: is_cdc,
                supports_upsert: is_cdc,
                supports_delete_by_key: is_cdc,
                supports_exact_keyless_delete: false,
                supports_partial_column_update: false,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                case_sensitive_identifiers: true,
            })
        }
        _ => None,
    }
}

pub(crate) fn target_table_m5(cfg: &SinkConfig, src: &TableId) -> Option<TableId> {
    match cfg {
        SinkConfig::BigQuery(c) => Some(TableId::with_catalog(
            c.project_id.clone(),
            c.dataset.clone(),
            c.table_name.clone().unwrap_or_else(|| src.name.clone()),
        )),
        SinkConfig::Snowflake(c) => Some(TableId::with_catalog(
            c.database.clone(),
            c.schema.clone(),
            c.table_name.clone().unwrap_or_else(|| src.name.clone()),
        )),
        SinkConfig::Http(_) => Some(TableId::new("http", src.name.clone())),
        _ => None,
    }
}

pub(crate) fn drop_policy_m5(cfg: &SinkConfig) -> Option<DropColumnPolicy> {
    match cfg {
        SinkConfig::BigQuery(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Snowflake(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Http(c) => Some(c.drop_column_policy.into_policy()),
        _ => None,
    }
}

pub(crate) fn require_exact_once_m5(cfg: &SinkConfig) -> Option<bool> {
    match cfg {
        SinkConfig::BigQuery(c) => Some(c.require_exact_once),
        SinkConfig::Snowflake(c) => Some(c.require_exact_once),
        SinkConfig::Http(c) => Some(c.require_exact_once),
        _ => None,
    }
}

pub(crate) fn table_name_override_m5(cfg: &SinkConfig) -> Option<Option<&str>> {
    match cfg {
        SinkConfig::BigQuery(c) => Some(c.table_name.as_deref()),
        SinkConfig::Snowflake(c) => Some(c.table_name.as_deref()),
        SinkConfig::Http(_) => Some(None),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::job::{parse_job_yaml_expanded, SinkConfig, SourceConfig};

    #[test]
    fn wave_c_yaml_parses_bigquery_snowflake_http_and_redacts_all_secrets() {
        let bq_tok = ["ephem", "bq", "bearer", "1"].join("_");
        let sf_pem = ["ephem", "sf", "pem", "body"].join("_");
        let http_hmac = ["ephem", "hmac", "val", "1"].join("_");
        let hdr_val = ["ephem", "hdr", "val", "1"].join("_");

        let y1 = format!(
            concat!(
                "version: 1\nname: wave_c_bq_http\nread_mode: full_snapshot\nwrite_mode: append\n",
                "source:\n  kind: bigquery\n  project_id: proj1\n  dataset: ds1\n  table: orders\n",
                "  auth_mode: bearer_token\n  bearer_token: {0}\n",
                "sink:\n  kind: http\n  url: \"https://api.example.test/v1/ingest\"\n",
                "  body_format: cdc_json\n  auth_mode: hmac_sha256\n  hmac_secret: {1}\n",
                "  headers:\n    X-Custom-Auth: {2}\n",
                "state:\n  checkpoint_dir: /tmp/ckpt_wc1\n"
            ),
            bq_tok, http_hmac, hdr_val
        );
        let s1 = parse_job_yaml_expanded(&y1).expect("parse bq/http");
        s1.validate().expect("validate bq/http");
        assert!(matches!(s1.source, SourceConfig::BigQuery(_)));
        assert!(matches!(s1.sink, SinkConfig::Http(_)));
        let sec1 = s1.secret_values();
        assert!(sec1.contains(&bq_tok.as_str()));
        assert!(sec1.contains(&http_hmac.as_str()));
        assert!(sec1.contains(&hdr_val.as_str()));

        let y2 = format!(
            concat!(
                "version: 1\nname: wave_c_sf_bq\nread_mode: incremental_batch\nwrite_mode: upsert\n",
                "source:\n  kind: snowflake\n  account: xy12345.us-east-1\n  user: svc_dr\n",
                "  database: ANALYTICS\n  schema: PUBLIC\n  watermark_column: updated_at\n  private_key_pem: {0}\n",
                "sink:\n  kind: bigquery\n  project_id: proj2\n  dataset: ds2\n",
                "  auth_mode: gce_metadata\n",
                "state:\n  checkpoint_dir: /tmp/ckpt_wc2\n"
            ),
            sf_pem
        );
        let s2 = parse_job_yaml_expanded(&y2).expect("parse sf/bq");
        s2.validate().expect("validate sf/bq");
        assert!(matches!(s2.source, SourceConfig::Snowflake(_)));
        assert!(matches!(s2.sink, SinkConfig::BigQuery(_)));
        assert!(s2.secret_values().contains(&sf_pem.as_str()));

        // IncrementalBatch without watermark_column must be rejected for both BigQuery and Snowflake
        let y_no_wm = format!(
            concat!(
                "version: 1\nname: wave_c_sf_no_wm\nread_mode: incremental_batch\nwrite_mode: append\n",
                "source:\n  kind: snowflake\n  account: xy12345.us-east-1\n  user: svc_dr\n",
                "  database: ANALYTICS\n  schema: PUBLIC\n  private_key_pem: {0}\n",
                "sink:\n  kind: bigquery\n  project_id: proj2\n  dataset: ds2\n  auth_mode: gce_metadata\n",
                "state:\n  checkpoint_dir: /tmp/ckpt_wc3\n"
            ),
            sf_pem
        );
        assert!(parse_job_yaml_expanded(&y_no_wm).is_err(), "snowflake incremental_batch without watermark_column must fail");

        let y_bq_no_wm = concat!(
            "version: 1\nname: wave_c_bq_no_wm\nread_mode: incremental_batch\nwrite_mode: append\n",
            "source:\n  kind: bigquery\n  project_id: p1\n  dataset: d1\n  table: t1\n  auth_mode: gce_metadata\n",
            "sink:\n  kind: bigquery\n  project_id: p2\n  dataset: d2\n  auth_mode: gce_metadata\n",
            "state:\n  checkpoint_dir: /tmp/ckpt_wc4\n"
        );
        assert!(parse_job_yaml_expanded(y_bq_no_wm).is_err(), "bigquery incremental_batch without watermark_column must fail");
    }

    #[test]
    fn bigquery_streaming_insert_caps_disable_upsert_and_delete() {
        let y = concat!(
            "version: 1\nname: bq_stream_caps\nread_mode: full_snapshot\nwrite_mode: append\n",
            "source:\n  kind: bigquery\n  project_id: p1\n  dataset: d1\n  table: t1\n  auth_mode: gce_metadata\n",
            "sink:\n  kind: bigquery\n  project_id: p2\n  dataset: d2\n  auth_mode: gce_metadata\n",
            "  write_strategy: streaming_insert\n",
            "state:\n  checkpoint_dir: /tmp/ckpt_wc5\n"
        );
        let spec = parse_job_yaml_expanded(y).expect("parse streaming_insert");
        let caps = super::sink_capabilities_m5(&spec.sink, true).expect("bq caps");
        assert!(!caps.supports_upsert);
        assert!(!caps.supports_delete_by_key);
        assert_eq!(caps.commit_guarantee, crate::model::CommitGuarantee::AtLeastOnce);
    }
}
