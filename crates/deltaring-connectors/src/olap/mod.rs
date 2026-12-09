//! StarRocks & Apache Doris OLAP thin sink plugin (`StarRocks2PcCommitter` + `OlapTableSink`).
//!
//! Strictly isolated from `lakehouse`, `postgres`, `kafka`, and `dialects`.

pub mod olap_ddl;
pub mod olap_reflect;
pub mod olap_sink;
pub mod starrocks;

pub use crate::error::LakehouseError;
pub use olap_reflect::{
    align_record_batch, build_delete_by_key_op_batch, build_ordered_op_batch,
    parse_olap_describe_table, parse_olap_sql_type, OlapDescribeRow,
};
pub use olap_sink::{
    arrow_type_to_olap_sql, field_to_olap_sql, render_olap_alter_table_sql,
    render_olap_create_table_sql, OlapDdlExecutor, OlapDialect, OlapTableSink,
};
pub use starrocks::{
    starrocks_txn_label, BeginEpochOutcome, BeginTxnResponse, StarRocks2PcCommitter,
    StarRocksCommitReceipt, StarRocksTransport, StarRocksTxnState,
};
