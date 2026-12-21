//! Unified declarative single-job schema, zero-dep strict YAML-1.2-subset parser,
//! runtime `${ENV:VAR}` secret expansion, signal control, atomic `status.json`,
//! sync `/metrics` + Webhook, offline `diff`, and neutral `doctor` types.

pub mod config_ext;
pub mod config_m2;
pub mod config_m3;
pub mod diff;
pub mod doctor;
pub mod endpoints;
mod endpoints_common;
pub mod endpoints_m2;
pub mod endpoints_m3;
mod endpoints_m3_debug;
pub mod endpoints_m4;
pub mod endpoints_m4_nats;
pub mod endpoints_m4_redis;
pub mod endpoints_m4_search;
pub mod endpoints_m4_sr;
pub mod endpoints_m5;
pub mod endpoints_m5_bq;
pub mod endpoints_m5_http;
pub mod endpoints_m5_sf;
pub mod env_expand;
pub mod http_agent;
pub mod kafka_spec;
pub mod metrics_http;
pub mod s3_spec;
pub mod spec;
pub mod status;
pub mod tls_config;
pub mod webhook;
pub mod yaml_strict;

pub use config_ext::{ObservabilityConfig, ReconcileConfig};
pub use config_m2::{
    CheckpointMirrorConfig, JoinRouteConfig, PrivacyJobConfig, ResourceGuardConfig,
    StateRetentionConfig, WasmV2ColumnConfig, WatermarkConfig,
};
pub use config_m3::{CalloutDegradePolicySpec, CalloutOutputTypeSpec, CalloutTransformConfig};
pub use diff::{diff_job_specs, parse_canonical_table_key, DiffEntry, DiffImpact, JobDiffReport, RingSnapshotCompat};
pub use doctor::{query_available_disk_bytes, run_local_doctor_checks, DoctorCheck, DoctorReport, DoctorStatus};
pub use endpoints::{
    DropPolicySpec, MysqlSinkCommitMode, PgFlavorSpec, PgSinkCommitMode, RedactedString,
    SinkConfig, SourceConfig,
};
pub use endpoints_m2::{
    ClickHouseEngineSpec, ClickHouseSinkConfig, ClickHouseSourceConfig, CompactJobConfig,
    FileFormat, FilesCompressionSpec, FilesFormatSpec, FilesSinkConfig, FilesSourceConfig,
    IcebergPartitionFieldSpec, IcebergRestAuthMode, IcebergRestSinkConfig, IcebergRestSourceConfig,
    OlapDateGranularitySpec, OlapDatePartitionSpec, OlapSourceConfig,
};
pub use s3_spec::{S3AddressingStyle, S3AuthMode, S3CasHeaderMode, S3Config, S3EndpointSpec};
pub use endpoints_m3::{
    MongoSchemaModeSpec, MongoSinkConfig, MongoSourceConfig, MssqlSinkConfig, MssqlSourceConfig,
    OracleSinkConfig, OracleSourceConfig, SidecarLimitsConfig, SidecarSinkConfig,
    SidecarSourceConfig,
};
pub use endpoints_m4_nats::{NatsAuthMode, NatsSinkConfig, NatsSourceConfig};
pub use endpoints_m4_redis::{RedisSinkConfig, RedisSinkDataType, RedisSourceConfig, RedisSourceMode};
pub use endpoints_m4_search::{SearchAuthMode, SearchSinkConfig, SearchSourceConfig};
pub use endpoints_m4_sr::{
    SchemaRegistryAuthMode, SchemaRegistryConfig, SchemaRegistrySubjectStrategy, SchemaRegistryType,
};
pub use endpoints_m5_bq::{
    BigQueryAuthMode, BigQueryLoadFormat, BigQuerySinkConfig, BigQuerySourceConfig,
    BigQueryWriteStrategy,
};
pub use endpoints_m5_http::{
    HttpSinkAuthMode, HttpSinkBodyFormat, HttpSinkConfig, HttpSinkMethod,
};
pub use endpoints_m5_sf::{SnowflakeLoadMode, SnowflakeSinkConfig, SnowflakeSourceConfig};
pub use env_expand::{
    expand_env_in_value, extract_uri_password, parse_job_json_expanded, parse_job_yaml_expanded,
    parse_job_yaml_unexpanded, percent_decode_uri_component, redact_secrets, redact_uri_userinfo,
};
pub use http_agent::{build_ureq_agent, ring_crypto_provider};
pub use kafka_spec::{
    columns_to_arrow_schema, parse_column_data_type, validate_kafka_sink, validate_kafka_source,
    validate_stream_format, ColumnSpec, KafkaCompressionSpec, KafkaSaslMechanism,
    KafkaSinkCommitMode, KafkaStartOffset, StreamFormatConfig, StreamFormatSpec,
};
pub use metrics_http::{render_prometheus_metrics, MetricsHttpServer};
pub use spec::{
    JobReadMode, JobSpec, JobWriteMode, LimitsConfig, StateConfig, TablesFilter, TransformSpec,
    WasmTransformConfig,
};
pub use status::{
    write_status_atomic, JobControlSignals, JobExitSummary, JobRunState, JobStatus,
    EXIT_CODE_CONFIG, EXIT_CODE_FATAL, EXIT_CODE_INTERRUPTED, EXIT_CODE_OK,
};
pub use tls_config::{TlsConfigSpec, TlsModeSpec};
pub use webhook::{WebhookDispatcher, WebhookEventKind};
pub use yaml_strict::parse_yaml_or_json;
