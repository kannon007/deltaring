//! Pure Safe Rust Native MySQL 8.0 Bidirectional Connector (`deltaring-connectors::mysql`).

mod auth_codec;
pub mod binlog;
mod binlog_cell;
pub mod binlog_compress;
mod binlog_dispatch;
mod binlog_fence;
pub mod binlog_row;
pub mod binlog_sql;
pub mod binlog_stream;
mod binlog_xa;
pub mod gtid;
mod json_bin;
mod rsa_oaep;
pub mod sink;
pub mod sink_ddl;
pub mod sink_sql;
pub mod source;
pub mod split_cursor;
pub mod types;
pub mod wire;

pub use binlog::{DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder, MysqlBinlogStream};
pub use binlog_compress::StreamingPayloadEventReader;
pub use binlog_row::{MysqlTableMapEntry, RegisteredMysqlTable};
pub use binlog_sql::ShadowTableFilter;
pub use gtid::{
    decode_mariadb_gtid_event, decode_mariadb_gtid_list_event, is_binlog_purged_error,
    MariaDbGtidEvent, MariaDbGtidSet, MysqlGtidSet,
};
pub use sink::{MysqlCommitMode, MysqlTransactionalSink};
pub use sink_sql::{
    field_to_mysql_sql, render_mysql_alter_table_sql, render_mysql_create_table_sql,
};
pub use source::{
    discover_single_mysql_table, DiscoveredMysqlTable, MysqlCatalogSplitAdapter, MysqlPkToken,
    MysqlSplitBound, MysqlSplitCursor, MysqlSqlExecutor,
};
pub use types::{decode_mysql_text_rows, mysql_col_to_arrow_field, DiscoveredMysqlColumn};
pub use wire::{MysqlClientConfig, MysqlError, MysqlQueryColumn, MysqlQueryResult, MysqlWireClient};
