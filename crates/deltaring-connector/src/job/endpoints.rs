//! Source & Sink endpoint configurations, credential redaction, and commit-mode enums for `JobSpec`.

use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Deserializer, Serialize};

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
use crate::job::kafka_spec::{
    d_kafka_client_id, d_kafka_fetch_max_bytes, d_kafka_fetch_max_wait_ms,
    d_kafka_metadata_refresh_ms, d_kafka_txn_timeout_ms, d_mysql_failover_attempts,
    d_mysql_failover_backoff_ms, d_mysql_shadow_patterns, d_pg_heartbeat_ms, d_true,
    KafkaCompressionSpec, KafkaSaslMechanism, KafkaSinkCommitMode, KafkaStartOffset,
    StreamFormatConfig,
};
use crate::model::TableId;
use crate::schema_planner::DropColumnPolicy;

/// Credential wrapper that masks its inner secret in `Debug` and `Display`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RedactedString(String);

impl RedactedString {
    pub fn new(s: impl Into<String>) -> Self { Self(s.into()) }
    pub fn as_str(&self) -> &str { &self.0 }
}
impl fmt::Debug for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("\"***\"") }
}
impl fmt::Display for RedactedString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str("***") }
}

pub(crate) fn de_u16_or_str<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum U16OrStr { Num(u16), Str(String) }
    match U16OrStr::deserialize(d)? {
        U16OrStr::Num(v) => Ok(v),
        U16OrStr::Str(s) => s.trim().parse::<u16>().map_err(serde::de::Error::custom),
    }
}

fn de_opt_u16_or_str<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u16>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OptU16 { Null, Num(u16), Str(String) }
    match Option::<OptU16>::deserialize(d)? {
        None | Some(OptU16::Null) => Ok(None),
        Some(OptU16::Num(v)) => Ok(Some(v)),
        Some(OptU16::Str(s)) => s.trim().parse::<u16>().map(Some).map_err(serde::de::Error::custom),
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DropPolicySpec {
    #[default]
    KeepNullable,
    DropColumn,
    Fail,
}

impl DropPolicySpec {
    pub fn into_policy(self) -> DropColumnPolicy {
        match self {
            Self::KeepNullable => DropColumnPolicy::KeepNullable,
            Self::DropColumn => DropColumnPolicy::Apply,
            Self::Fail => DropColumnPolicy::Reject,
        }
    }
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PgSinkCommitMode {
    #[default]
    SingleTxnLedger,
    #[serde(rename = "prepared_2pc")]
    Prepared2Pc,
}

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MysqlSinkCommitMode {
    #[default]
    SingleTxnLedger,
    #[serde(rename = "xa_2pc")]
    Xa2Pc,
}

fn d_pg_port() -> u16 { 5432 }
fn d_my_port() -> u16 { 3306 }
fn d_server_id() -> u32 { 1001 }
fn d_conn_ms() -> u64 { 5_000 }
fn d_io_ms() -> u64 { 10_000 }
fn d_default_ns() -> String { "default".into() }
fn d_batch_size() -> usize { 4_096 }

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
}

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
    },
    Doris {
        fe_http_addr: String,
        #[serde(default)] failover_fe_http_addrs: Vec<String>,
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
        #[serde(default)] key_columns: Vec<String>,
        #[serde(default)] drop_column_policy: DropPolicySpec,
        #[serde(default)] require_exact_once: bool,
        #[serde(default = "d_conn_ms")] connect_timeout_ms: u64,
        #[serde(default = "d_io_ms")] io_timeout_ms: u64,
    },
    Oracle(OracleSinkConfig),
    Mssql(MssqlSinkConfig),
    Mongodb(MongoSinkConfig),
    Sidecar(SidecarSinkConfig),
}

impl SinkConfig {
    pub fn drop_policy(&self) -> DropColumnPolicy {
        if let Some(p) = drop_policy_m3(self) { return p; }
        match self {
            Self::Postgres { drop_column_policy, .. } | Self::Mysql { drop_column_policy, .. }
            | Self::Iceberg { drop_column_policy, .. } | Self::Starrocks { drop_column_policy, .. }
            | Self::Doris { drop_column_policy, .. } | Self::Kafka { drop_column_policy, .. } => drop_column_policy.into_policy(),
            Self::IcebergRest(c) => c.drop_column_policy.into_policy(),
            Self::Files(c) => c.drop_column_policy.into_policy(),
            Self::Clickhouse(c) => c.drop_column_policy.into_policy(),
            Self::Oracle(_) | Self::Mssql(_) | Self::Mongodb(_) | Self::Sidecar(_) => unreachable!(),
        }
    }
    pub fn require_exact_once(&self) -> bool {
        if let Some(v) = require_exact_once_m3(self) { return v; }
        match self {
            Self::Postgres { require_exact_once, .. } | Self::Mysql { require_exact_once, .. }
            | Self::Iceberg { require_exact_once, .. } | Self::Starrocks { require_exact_once, .. }
            | Self::Doris { require_exact_once, .. } | Self::Kafka { require_exact_once, .. } => *require_exact_once,
            Self::IcebergRest(c) => c.require_exact_once,
            Self::Files(c) => c.require_exact_once,
            Self::Clickhouse(c) => c.require_exact_once,
            Self::Oracle(_) | Self::Mssql(_) | Self::Mongodb(_) | Self::Sidecar(_) => unreachable!(),
        }
    }
    pub fn target_table_for(&self, src: &TableId) -> TableId {
        if let Some(t) = target_table_m2(self, src).or_else(|| target_table_m3(self, src)) { return t; }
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
        if let Some(ov) = table_name_override_m3(self) { return ov; }
        match self {
            Self::Postgres { table_name, .. } | Self::Mysql { table_name, .. }
            | Self::Iceberg { table_name, .. } | Self::Starrocks { table_name, .. }
            | Self::Doris { table_name, .. } => table_name.as_deref(),
            Self::Kafka { topic, .. } => Some(topic.as_str()),
            Self::IcebergRest(c) => c.table_name.as_deref(),
            Self::Files(c) => c.table_name.as_deref(),
            Self::Clickhouse(c) => c.table_name.as_deref(),
            Self::Oracle(_) | Self::Mssql(_) | Self::Mongodb(_) | Self::Sidecar(_) => unreachable!(),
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
