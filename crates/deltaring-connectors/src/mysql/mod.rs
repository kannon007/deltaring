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
mod binlog_table_map;
mod binlog_temporal;
mod binlog_xa;
pub mod compat;
mod decimal_bin;
pub mod doctor_cloud;
pub mod fast_snapshot;
pub mod flavor;
pub mod gtid;
mod json_bin;
mod parse_ascii;
mod rsa_oaep;
pub mod sink;
mod sink_cell;
pub mod sink_ddl;
pub mod sink_sql;
pub mod source;
pub mod source_stream;
pub mod split_cursor;
pub mod types;
pub mod wire;
pub mod wire_stream;

pub use binlog::{DecodedBinlogOutcome, MysqlBinlogCursor, MysqlBinlogDecoder, MysqlBinlogStream};
pub use binlog_compress::StreamingPayloadEventReader;
pub use binlog_row::{MysqlTableMapEntry, RegisteredMysqlTable};
pub use binlog_sql::ShadowTableFilter;
pub use binlog_table_map::TableMapOptionalMeta;
pub use compat::MysqlServerCapabilities;
pub use flavor::{detect_mysql_flavor, MysqlServerFlavor};
pub use gtid::{
    decode_mariadb_gtid_event, decode_mariadb_gtid_list_event, is_binlog_purged_error,
    MariaDbGtidEvent, MariaDbGtidSet, MysqlGtidSet,
};
pub use sink::{MysqlCommitMode, MysqlTransactionalSink};
pub use sink_sql::{
    field_to_mysql_sql, field_to_mysql_sql_with_caps, render_mysql_alter_table_sql,
    render_mysql_alter_table_sql_with_caps, render_mysql_create_table_sql,
    render_mysql_create_table_sql_with_caps,
};
pub use source::{
    discover_single_mysql_table, DiscoveredMysqlTable, MysqlCatalogSplitAdapter, MysqlPkToken,
    MysqlSplitBound, MysqlSplitCursor, MysqlSqlExecutor,
};
pub use source_stream::{MysqlSplitRowSource, MysqlSplitStreamIter};
pub use fast_snapshot::{
    build_numeric_pk_ranges_mysql, is_numeric_mysql_pk, plan_mysql_numeric_pk_ranges,
};
pub use types::{
    decode_mysql_text_rows, mysql_col_to_arrow_field, DiscoveredMysqlColumn,
    MysqlColumnarTextBuilder,
};
pub use wire::{
    MysqlClientConfig, MysqlColumnMeta, MysqlError, MysqlQueryColumn, MysqlQueryResult,
    MysqlWireClient,
};
pub use wire_stream::MysqlRowStreamIter;
