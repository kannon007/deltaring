//! StarRocks & Apache Doris OLAP thin sink plugin (`StarRocks2PcCommitter` + `OlapTableSink`).
//!
//! Strictly isolated from `lakehouse`, `postgres`, `kafka`, and `dialects`.

pub mod doctor;
pub mod http_json;
pub mod http_transport;
pub mod olap_ddl;
pub mod olap_reflect;
pub mod olap_sink;
pub mod olap_source;
pub mod starrocks;

pub use crate::error::LakehouseError;
#[cfg(feature = "mysql")]
pub use http_json::MysqlOlapDdlExecutor;
pub use http_json::{record_batch_to_json_lines, NoopOlapDdlExecutor};
pub use http_transport::{HttpStarRocksConfig, HttpStarRocksTransport};
pub use olap_ddl::{
    is_missing_partition_error, render_olap_add_date_partition_sql,
    render_olap_create_table_sql_with_partition,
};
pub use olap_reflect::{
    align_record_batch, build_delete_by_key_op_batch, build_ordered_op_batch,
    parse_olap_describe_table, parse_olap_describe_table_with_meta, parse_olap_sql_type,
    parse_olap_sql_type_for_dialect, OlapDescribeRow, OlapKeyModel,
};
pub use olap_sink::{
    arrow_type_to_olap_sql, field_to_olap_sql, render_olap_alter_table_sql,
    render_olap_create_table_sql, OlapDdlExecutor, OlapDialect, OlapTableSink,
};
pub use olap_source::extract_batch_date_days;
#[cfg(feature = "mysql")]
pub use olap_source::{
    connect_fe_mysql_with_failover, connect_fe_mysql_with_failover_tls, OlapParallelSource,
    OlapSplitCursor,
};
pub use starrocks::{
    starrocks_txn_label, BeginEpochOutcome, BeginTxnResponse, StarRocks2PcCommitter,
    StarRocksCommitReceipt, StarRocksTransport, StarRocksTxnState,
};
