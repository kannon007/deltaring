//! Source & Sink endpoint configurations, credential redaction, and commit-mode enums for `JobSpec`.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

pub use crate::job::endpoints_common::{
    DropPolicySpec, MysqlSinkCommitMode, PgFlavorSpec, PgSinkCommitMode, RedactedString,
};
pub(crate) use crate::job::endpoints_common::{de_opt_u16_or_str, de_u16_or_str};
use crate::job::endpoints_m2::{
    target_table_m2, ClickHouseSinkConfig, ClickHouseSourceConfig, FilesSinkConfig,
    FilesSourceConfig, IcebergPartitionFieldSpec, IcebergRestSinkConfig, IcebergRestSourceConfig,
    OlapDatePartitionSpec, OlapSourceConfig, S3EndpointSpec,
};
use crate::job::endpoints_m3::{
    drop_policy_m3, require_exact_once_m3, table_name_override_m3, target_table_m3,
    MongoSinkConfig, MongoSourceConfig, MssqlSinkConfig, MssqlSourceConfig, OracleSinkConfig,
    OracleSourceConfig, SidecarSinkConfig, SidecarSourceConfig,
};
use crate::job::endpoints_m4::{
    drop_policy_m4, require_exact_once_m4, table_name_override_m4, target_table_m4,
};
use crate::job::endpoints_m4_nats::{NatsSinkConfig, NatsSourceConfig};
use crate::job::endpoints_m4_redis::{RedisSinkConfig, RedisSourceConfig};
use crate::job::endpoints_m4_search::{SearchSinkConfig, SearchSourceConfig};
use crate::job::endpoints_m4_sr::SchemaRegistryConfig;
use crate::job::endpoints_m5::{
    drop_policy_m5, require_exact_once_m5, table_name_override_m5, target_table_m5,
};
use crate::job::endpoints_m5_bq::{BigQuerySinkConfig, BigQuerySourceConfig};
use crate::job::endpoints_m5_http::HttpSinkConfig;
use crate::job::endpoints_m5_sf::{SnowflakeSinkConfig, SnowflakeSourceConfig};
use crate::job::kafka_spec::{
    d_kafka_client_id, d_kafka_fetch_max_bytes, d_kafka_fetch_max_wait_ms,
    d_kafka_metadata_refresh_ms, d_kafka_txn_timeout_ms, d_mysql_failover_attempts,
    d_mysql_failover_backoff_ms, d_mysql_shadow_patterns, d_pg_heartbeat_ms, d_true,
    KafkaCompressionSpec, KafkaSaslMechanism, KafkaSinkCommitMode, KafkaStartOffset,
    StreamFormatConfig,
};
use crate::job::tls_config::TlsConfigSpec;
use crate::model::TableId;
use crate::schema_planner::DropColumnPolicy;

fn d_pg_port() -> u16 { 5432 }
fn d_my_port() -> u16 { 3306 }
fn d_server_id() -> u32 { 1001 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }
fn d_default_ns() -> String { "default".into() }
fn d_batch_size() -> usize { 4_096 }

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceConfig {
    Postgres {
        host: String,
        #[serde(default = "d_pg_port", deserialize_with = "de_u16_or_str")]
        port: u16,
        user: String,
        #[serde(default)]
        password: Option<RedactedString>,
        database: String,
        #[serde(default)]
        slot_name: Option<String>,
        #[serde(default)]
        publication: Option<String>,
        #[serde(default)]
        create_slot: bool,
        #[serde(default = "d_conn_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")]
        io_timeout_ms: u64,
        #[serde(default = "d_true")]
        fold_partitioned_tables: bool,
        #[serde(default = "d_pg_heartbeat_ms")]
        heartbeat_interval_ms: u64,
        #[serde(default = "d_true")]
        streaming_v2: bool,
        #[serde(default)]
        startup_options: Option<String>,
        #[serde(default)]
        flavor: PgFlavorSpec,
        #[serde(default)]
        tls: Option<TlsConfigSpec>,
    },
    Mysql {
        host: String,
        #[serde(default = "d_my_port", deserialize_with = "de_u16_or_str")]
        port: u16,
        user: String,
        #[serde(default)]
        password: Option<RedactedString>,
        #[serde(default)]
        database: Option<String>,
        #[serde(default = "d_server_id")]
        server_id: u32,
        #[serde(default = "d_conn_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")]
        io_timeout_ms: u64,
        #[serde(default)]
        failover_endpoints: Vec<String>,
        #[serde(default = "d_true")]
        use_gtid: bool,
        #[serde(default = "d_mysql_shadow_patterns")]
        shadow_table_patterns: Vec<String>,
        #[serde(default = "d_mysql_failover_attempts")]
        max_failover_attempts: u32,
        #[serde(default = "d_mysql_failover_backoff_ms")]
        failover_backoff_ms: u64,
        #[serde(default)]
        tls: Option<TlsConfigSpec>,
    },
    Kafka {
        brokers: Vec<String>,
        topics: Vec<String>,
        #[serde(default = "d_kafka_client_id")]
        client_id: String,
        #[serde(default)]
        group_id: Option<String>,
        #[serde(default)]
        start_offset: KafkaStartOffset,
        #[serde(default = "d_true")]
        read_committed: bool,
        #[serde(default)]
        sasl_mechanism: Option<KafkaSaslMechanism>,
        #[serde(default)]
        sasl_username: Option<String>,
        #[serde(default)]
        sasl_password: Option<RedactedString>,
        #[serde(default)]
        format: StreamFormatConfig,
        #[serde(default)]
        schema_registry: Option<SchemaRegistryConfig>,
        #[serde(default)]
        pk_columns: Vec<String>,
        #[serde(default = "d_kafka_fetch_max_bytes")]
        fetch_max_bytes: u32,
        #[serde(default = "d_kafka_fetch_max_wait_ms")]
        fetch_max_wait_ms: u32,
        #[serde(default = "d_kafka_metadata_refresh_ms")]
        metadata_refresh_ms: u64,
        #[serde(default = "d_conn_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")]
        io_timeout_ms: u64,
        #[serde(default)]
        startup_options: Option<String>,
        #[serde(default)]
        flavor: PgFlavorSpec,
        #[serde(default)]
        tls: Option<TlsConfigSpec>,
    },
    Iceberg {
        #[serde(default)]
        path: PathBuf,
        #[serde(default)]
        s3: Option<S3EndpointSpec>,
        #[serde(default = "d_default_ns")]
        namespace: String,
        table: String,
        #[serde(default)]
        pk_columns: Vec<String>,
        #[serde(default)]
        from_snapshot_id: Option<i64>,
        #[serde(default = "d_batch_size")]
        batch_size: usize,
    },
    IcebergRest(IcebergRestSourceConfig),
    Files(FilesSourceConfig),
    Starrocks(OlapSourceConfig),
    Doris(OlapSourceConfig),
    Clickhouse(ClickHouseSourceConfig),
    Oracle(OracleSourceConfig),
    Mssql(MssqlSourceConfig),
    Mongodb(MongoSourceConfig),
    Sidecar(SidecarSourceConfig),
    #[serde(alias = "opensearch")] Elasticsearch(SearchSourceConfig),
    Redis(RedisSourceConfig),
    Nats(NatsSourceConfig),
    #[serde(rename = "bigquery")] BigQuery(BigQuerySourceConfig),
    #[serde(rename = "snowflake")] Snowflake(SnowflakeSourceConfig),
}

#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SinkConfig {
    Postgres {
        host: String,
        #[serde(default = "d_pg_port", deserialize_with = "de_u16_or_str")]
        port: u16,
        user: String,
        #[serde(default)]
        password: Option<RedactedString>,
        database: String,
        #[serde(default)]
        target_namespace: Option<String>,
        #[serde(default)]
        table_name: Option<String>,
        #[serde(default)]
        commit_mode: PgSinkCommitMode,
        #[serde(default)]
        drop_column_policy: DropPolicySpec,
        #[serde(default)]
        require_exact_once: bool,
        #[serde(default = "d_conn_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")]
        io_timeout_ms: u64,
        #[serde(default)]
        startup_options: Option<String>,
        #[serde(default)]
        flavor: PgFlavorSpec,
        #[serde(default)]
        tls: Option<TlsConfigSpec>,
    },
    Mysql {
        host: String,
        #[serde(default = "d_my_port", deserialize_with = "de_u16_or_str")]
        port: u16,
        user: String,
        #[serde(default)]
        password: Option<RedactedString>,
        #[serde(default)]
        database: Option<String>,
        #[serde(default)]
        target_namespace: Option<String>,
        #[serde(default)]
        table_name: Option<String>,
        #[serde(default)]
        commit_mode: MysqlSinkCommitMode,
        #[serde(default)]
        drop_column_policy: DropPolicySpec,
        #[serde(default)]
        require_exact_once: bool,
        #[serde(default = "d_conn_ms")]
        connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")]
        io_timeout_ms: u64,
        #[serde(default)]
        startup_options: Option<String>,
        #[serde(default)]
        flavor: PgFlavorSpec,
        #[serde(default)]
        tls: Option<TlsConfigSpec>,
    },
    Iceberg {
        #[serde(default)] path: PathBuf,
        #[serde(default)] s3: Option<S3EndpointSpec>,
        #[serde(default)] partition_by: Vec<IcebergPartitionFieldSpec>,
        #[serde(default)] target_namespace: Option<String>,
        #[serde(default)] table_name: Option<String>,
        #[serde(default)] drop_column_policy: DropPolicySpec,
        #[serde(default)] require_exact_once: bool,
    },
    IcebergRest(IcebergRestSinkConfig),
    Files(FilesSinkConfig),
    Starrocks {
        fe_http_addr: String,
        #[serde(default)] failover_fe_http_addrs: Vec<String>,
        #[serde(default)] be_host_allowlist: Vec<String>,
        #[serde(default, deserialize_with = "de_opt_u16_or_str")] fe_mysql_port: Option<u16>,
        #[serde(default)] failover_fe_mysql_addrs: Vec<String>,
        user: String,
        #[serde(default)] password: Option<RedactedString>,
        database: String,
        #[serde(default)] table_name: Option<String>,
        #[serde(default)] partition_by_date: Option<OlapDatePartitionSpec>,
        #[serde(default)] drop_column_policy: DropPolicySpec,
        #[serde(default)] require_exact_once: bool,
        #[serde(default = "d_conn_ms")] connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")] io_timeout_ms: u64,
        #[serde(default)] tls: Option<TlsConfigSpec>,
    },
    Doris {
        fe_http_addr: String,
        #[serde(default)] failover_fe_http_addrs: Vec<String>,
        #[serde(default)] be_host_allowlist: Vec<String>,
        #[serde(default, deserialize_with = "de_opt_u16_or_str")] fe_mysql_port: Option<u16>,
        #[serde(default)] failover_fe_mysql_addrs: Vec<String>,
        user: String,
        #[serde(default)] password: Option<RedactedString>,
        database: String,
        #[serde(default)] table_name: Option<String>,
        #[serde(default)] partition_by_date: Option<OlapDatePartitionSpec>,
        #[serde(default)] drop_column_policy: DropPolicySpec,
        #[serde(default)] require_exact_once: bool,
        #[serde(default = "d_conn_ms")] connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")] io_timeout_ms: u64,
        #[serde(default)] tls: Option<TlsConfigSpec>,
    },
    Clickhouse(ClickHouseSinkConfig),
    Kafka {
        brokers: Vec<String>, topic: String,
        #[serde(default = "d_kafka_client_id")] client_id: String,
        #[serde(default)] compression: KafkaCompressionSpec,
        #[serde(default)] commit_mode: KafkaSinkCommitMode,
        #[serde(default)] transactional_id: Option<String>,
        #[serde(default = "d_kafka_txn_timeout_ms")] transaction_timeout_ms: u32,
        #[serde(default)] sasl_mechanism: Option<KafkaSaslMechanism>,
        #[serde(default)] sasl_username: Option<String>,
        #[serde(default)] sasl_password: Option<RedactedString>,
        #[serde(default)] format: StreamFormatConfig,
        #[serde(default)] schema_registry: Option<SchemaRegistryConfig>,
        #[serde(default)] key_columns: Vec<String>,
        #[serde(default)] drop_column_policy: DropPolicySpec,
        #[serde(default)] require_exact_once: bool,
        #[serde(default = "d_conn_ms")] connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")] io_timeout_ms: u64,
        #[serde(default)] tls: Option<TlsConfigSpec>,
    },
    Oracle(OracleSinkConfig),
    Mssql(MssqlSinkConfig),
    Mongodb(MongoSinkConfig),
    Sidecar(SidecarSinkConfig),
    #[serde(alias = "opensearch")] Elasticsearch(SearchSinkConfig),
    Redis(RedisSinkConfig),
    Nats(NatsSinkConfig),
    #[serde(rename = "bigquery")] BigQuery(BigQuerySinkConfig),
    #[serde(rename = "snowflake")] Snowflake(SnowflakeSinkConfig),
    #[serde(rename = "http")] Http(HttpSinkConfig),
}

impl SinkConfig {
    pub fn drop_policy(&self) -> DropColumnPolicy {
        if let Some(p) = drop_policy_m3(self).or_else(|| drop_policy_m4(self)).or_else(|| drop_policy_m5(self)) { return p; }
        match self {
            Self::Postgres { drop_column_policy, .. } | Self::Mysql { drop_column_policy, .. }
            | Self::Iceberg { drop_column_policy, .. } | Self::Starrocks { drop_column_policy, .. }
            | Self::Doris { drop_column_policy, .. } | Self::Kafka { drop_column_policy, .. } => drop_column_policy.into_policy(),
            Self::IcebergRest(c) => c.drop_column_policy.into_policy(),
            Self::Files(c) => c.drop_column_policy.into_policy(),
            Self::Clickhouse(c) => c.drop_column_policy.into_policy(),
            _ => unreachable!(),
        }
    }
    pub fn require_exact_once(&self) -> bool {
        if let Some(v) = require_exact_once_m3(self).or_else(|| require_exact_once_m4(self)).or_else(|| require_exact_once_m5(self)) { return v; }
        match self {
            Self::Postgres { require_exact_once, .. } | Self::Mysql { require_exact_once, .. }
            | Self::Iceberg { require_exact_once, .. } | Self::Starrocks { require_exact_once, .. }
            | Self::Doris { require_exact_once, .. } | Self::Kafka { require_exact_once, .. } => *require_exact_once,
            Self::IcebergRest(c) => c.require_exact_once,
            Self::Files(c) => c.require_exact_once,
            Self::Clickhouse(c) => c.require_exact_once,
            _ => unreachable!(),
        }
    }
    pub fn target_table_for(&self, src: &TableId) -> TableId {
        if let Some(t) = target_table_m2(self, src)
            .or_else(|| target_table_m3(self, src))
            .or_else(|| target_table_m4(self, src))
            .or_else(|| target_table_m5(self, src))
        {
            return t;
        }
        match self {
            Self::Postgres { target_namespace, table_name, .. }
            | Self::Mysql { target_namespace, table_name, .. }
            | Self::Iceberg { target_namespace, table_name, .. } => TableId::new(
                target_namespace.clone().unwrap_or_else(|| src.namespace.clone()),
                table_name.clone().unwrap_or_else(|| src.name.clone()),
            ),
            Self::Starrocks { database, table_name, .. } | Self::Doris { database, table_name, .. } => {
                TableId::new(database.clone(), table_name.clone().unwrap_or_else(|| src.name.clone()))
            }
            Self::Kafka { topic, .. } => TableId::new("kafka", topic.clone()),
            _ => unreachable!(),
        }
    }
    pub fn table_name_override(&self) -> Option<&str> {
        if let Some(ov) = table_name_override_m3(self).or_else(|| table_name_override_m4(self)).or_else(|| table_name_override_m5(self)) { return ov; }
        match self {
            Self::Postgres { table_name, .. } | Self::Mysql { table_name, .. }
            | Self::Iceberg { table_name, .. } | Self::Starrocks { table_name, .. }
            | Self::Doris { table_name, .. } => table_name.as_deref(),
            Self::Kafka { topic, .. } => Some(topic.as_str()),
            Self::IcebergRest(c) => c.table_name.as_deref(),
            Self::Files(c) => c.table_name.as_deref(),
            Self::Clickhouse(c) => c.table_name.as_deref(),
            _ => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_mode_serde_uses_exact_2pc_snake_case() {
        assert_eq!(serde_json::to_string(&PgSinkCommitMode::Prepared2Pc).unwrap(), "\"prepared_2pc\"");
        assert_eq!(serde_json::from_str::<PgSinkCommitMode>("\"prepared_2pc\"").unwrap(), PgSinkCommitMode::Prepared2Pc);
        assert_eq!(serde_json::to_string(&PgSinkCommitMode::SingleTxnLedger).unwrap(), "\"single_txn_ledger\"");
        assert_eq!(serde_json::to_string(&MysqlSinkCommitMode::Xa2Pc).unwrap(), "\"xa_2pc\"");
        assert_eq!(serde_json::from_str::<MysqlSinkCommitMode>("\"xa_2pc\"").unwrap(), MysqlSinkCommitMode::Xa2Pc);
        assert_eq!(serde_json::to_string(&MysqlSinkCommitMode::SingleTxnLedger).unwrap(), "\"single_txn_ledger\"");
    }
}
