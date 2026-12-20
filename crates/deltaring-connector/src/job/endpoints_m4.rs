//! M4 Wave B Endpoint Hub Dispatcher (`job::endpoints_m4`).
//!
//! Dispatches validation, secret collection, capabilities, and target-table mapping for
//! `elasticsearch`/`opensearch`, `redis`/`valkey`, `nats` JetStream, and Kafka Schema Registry.

#![forbid(unsafe_code)]

use crate::job::endpoints::{SinkConfig, SourceConfig};
use crate::job::endpoints_m4_redis::RedisSinkDataType;
use crate::job::kafka_spec::StreamFormatConfig;
use crate::model::{CommitGuarantee, ConnectorError, SinkCapabilities, TableId};
use crate::schema_planner::DropColumnPolicy;

pub(crate) fn validate_m4_source(src: &SourceConfig, is_streaming: bool) -> Result<(), ConnectorError> {
    match src {
        SourceConfig::Elasticsearch(c) => c.validate(is_streaming),
        SourceConfig::Redis(c) => c.validate(is_streaming),
        SourceConfig::Nats(c) => c.validate(),
        SourceConfig::Kafka { format, schema_registry, .. } => {
            if matches!(format, StreamFormatConfig::SchemaRegistry { .. }) && schema_registry.is_none() {
                return Err(ConnectorError::InvalidInput(
                    "source.kafka with format.type=schema_registry requires 'schema_registry' config".into(),
                ));
            }
            if let Some(ref sr) = schema_registry {
                sr.validate("source.kafka")?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn validate_m4_sink(sink: &SinkConfig) -> Result<(), ConnectorError> {
    match sink {
        SinkConfig::Elasticsearch(c) => c.validate(),
        SinkConfig::Redis(c) => c.validate(),
        SinkConfig::Nats(c) => c.validate(),
        SinkConfig::Kafka { format, schema_registry, .. } => {
            if matches!(format, StreamFormatConfig::SchemaRegistry { .. }) && schema_registry.is_none() {
                return Err(ConnectorError::InvalidInput(
                    "sink.kafka with format.type=schema_registry requires 'schema_registry' config".into(),
                ));
            }
            if let Some(ref sr) = schema_registry {
                sr.validate("sink.kafka")?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn push_m4_secrets<'a>(src: &'a SourceConfig, sink: &'a SinkConfig, out: &mut Vec<&'a str>) {
    match src {
        SourceConfig::Elasticsearch(c) => c.push_secrets(out),
        SourceConfig::Redis(c) => c.push_secrets(out),
        SourceConfig::Nats(c) => c.push_secrets(out),
        SourceConfig::Kafka { schema_registry: Some(sr), .. } => sr.push_secrets(out),
        _ => {}
    }
    match sink {
        SinkConfig::Elasticsearch(c) => c.push_secrets(out),
        SinkConfig::Redis(c) => c.push_secrets(out),
        SinkConfig::Nats(c) => c.push_secrets(out),
        SinkConfig::Kafka { schema_registry: Some(sr), .. } => sr.push_secrets(out),
        _ => {}
    }
}

pub(crate) fn sink_capabilities_m4(cfg: &SinkConfig, _has_pk: bool) -> Option<SinkCapabilities> {
    match cfg {
        SinkConfig::Elasticsearch(c) => Some(SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: c.partial_update,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }),
        SinkConfig::Redis(c) => {
            let is_stream = c.data_type == RedisSinkDataType::Stream;
            Some(SinkCapabilities {
                commit_guarantee: if is_stream { CommitGuarantee::AtLeastOnce } else { CommitGuarantee::IdempotentReplay },
                accepts_ordered_op_stream: false,
                supports_upsert: !is_stream,
                supports_delete_by_key: !is_stream,
                supports_exact_keyless_delete: false,
                supports_partial_column_update: c.data_type == RedisSinkDataType::Hash,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                case_sensitive_identifiers: true,
            })
        }
        SinkConfig::Nats(c) => Some(SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: matches!(c.format, StreamFormatConfig::CdcJson { .. }),
            supports_upsert: false,
            supports_delete_by_key: false,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }),
        _ => None,
    }
}

pub(crate) fn target_table_m4(cfg: &SinkConfig, src: &TableId) -> Option<TableId> {
    match cfg {
        SinkConfig::Elasticsearch(c) => Some(TableId::new(
            "elasticsearch",
            c.index.clone().unwrap_or_else(|| src.name.clone()),
        )),
        SinkConfig::Redis(c) => Some(TableId::new(
            "redis",
            c.stream_key.clone().unwrap_or_else(|| src.name.clone()),
        )),
        SinkConfig::Nats(c) => Some(TableId::new("nats", c.subject.clone())),
        _ => None,
    }
}

pub(crate) fn drop_policy_m4(cfg: &SinkConfig) -> Option<DropColumnPolicy> {
    match cfg {
        SinkConfig::Elasticsearch(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Redis(c) => Some(c.drop_column_policy.into_policy()),
        SinkConfig::Nats(c) => Some(c.drop_column_policy.into_policy()),
        _ => None,
    }
}

pub(crate) fn require_exact_once_m4(cfg: &SinkConfig) -> Option<bool> {
    match cfg {
        SinkConfig::Elasticsearch(c) => Some(c.require_exact_once),
        SinkConfig::Redis(c) => Some(c.require_exact_once),
        SinkConfig::Nats(c) => Some(c.require_exact_once),
        _ => None,
    }
}

pub(crate) fn table_name_override_m4(cfg: &SinkConfig) -> Option<Option<&str>> {
    match cfg {
        SinkConfig::Elasticsearch(c) => Some(c.index.as_deref()),
        SinkConfig::Redis(c) => Some(c.stream_key.as_deref()),
        SinkConfig::Nats(c) => Some(Some(c.subject.as_str())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::job::{parse_job_yaml_expanded, SinkConfig, SourceConfig};

    #[test]
    fn wave_b_yaml_parses_opensearch_alias_redis_nats_and_kafka_sr_and_redacts_secrets() {
        let ephem_os_key = ["ephem", "os", "key", "1"].join("_");
        let ephem_redis_cred = ["ephem", "redis", "pw", "1"].join("_");
        let es_yaml = format!(
            concat!(
                "version: 1\nname: wave_b_es\nread_mode: full_snapshot\nwrite_mode: upsert\n",
                "source:\n  kind: opensearch\n  endpoints: [\"https://os.internal:9200\"]\n",
                "  index: orders\n  auth_mode: api_key\n  api_key: {0}\n",
                "sink:\n  kind: redis\n  host: 127.0.0.1\n  password: {1}\n",
                "  data_type: hash\n  key_template: \"orders:{{id}}\"\n",
                "state:\n  checkpoint_dir: /tmp/ckpt_wb1\n"
            ),
            ephem_os_key, ephem_redis_cred
        );
        let s1 = parse_job_yaml_expanded(&es_yaml).expect("parse es/redis");
        s1.validate().expect("validate es/redis");
        assert!(matches!(s1.source, SourceConfig::Elasticsearch(_)));
        assert!(matches!(s1.sink, SinkConfig::Redis(_)));
        let sec1 = s1.secret_values();
        assert!(sec1.contains(&ephem_os_key.as_str()) && sec1.contains(&ephem_redis_cred.as_str()));

        let ksr_yaml = r#"
version: 1
name: wave_b_ksr
read_mode: snapshot_then_cdc
write_mode: append
source:
  kind: kafka
  brokers: ["127.0.0.1:9092"]
  topics: ["trades"]
  schema_registry:
    urls: ["https://sr.internal:8081"]
    auth_mode: bearer
    token: ephem_sr_tok_1
  format:
    type: schema_registry
    schema_type: avro
sink:
  kind: nats
  servers: ["127.0.0.1:4222"]
  subject: "trades.out"
  auth_mode: token
  token: ephem_nats_tok_1
  format:
    type: raw
state:
  checkpoint_dir: /tmp/ckpt_wb2
"#;
        let s2 = parse_job_yaml_expanded(ksr_yaml).expect("parse kafka-sr/nats");
        s2.validate().expect("validate kafka-sr/nats");
        let sec2 = s2.secret_values();
        assert!(sec2.contains(&"ephem_sr_tok_1") && sec2.contains(&"ephem_nats_tok_1"));
    }
}
