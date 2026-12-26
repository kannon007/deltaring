//! Pure Safe Rust PostgreSQL Logical Replication (`'w'`, `'k'`, `'r'`) + `pgoutput` v1 decoder
//! and DBLog watermark bridge (`deltaring-connectors::postgres`).

pub mod adapter;
mod adapter_keyless;
mod auth;
pub mod auto_reg;
pub mod bridge;
pub mod catalog;
pub mod cdc_stream;
mod cdc_stream_batch;
mod cdc_stream_ctrl;
mod cdc_stream_dml;
pub mod cdc_stream_meta;
pub mod client;
pub mod cloud_compat;
mod commit_tx;
mod copy_stream;
pub mod doctor_cloud;
mod egress_queue;
pub mod multiplexer;
pub mod pg_copy_binary;
mod pg_copy_text;
pub mod pg_fast_snapshot;
pub mod pg_types;
pub mod pgoutput;
mod pgoutput_encode;
mod pgoutput_scratch;
mod pk_codec;
pub mod query_wire;
pub mod sink;
mod sink_cell;
pub mod sink_copy;
mod sink_copy_codec;
pub mod sink_ddl;
mod sink_exec;
pub mod sink_sql;
mod toast_cache;
mod toast_partial;
mod toast_row;
pub mod tuple_codec;
mod tuple_text_builder;
pub mod vnode_scatter;
mod wal_columnar;
mod wal_flat_col;
pub mod wire;

pub use adapter::{PgCatalogSplitAdapter, PgSplitBound, PgSplitCursor};
pub use auto_reg::AutoRegisterPolicy;
pub use bridge::{PgWalDbLogBridge, PgWalStepOutput};
pub use catalog::{
    discover_database_tables, discover_database_tables_with_options, discover_single_pg_table,
    fetch_table_batches_offline, fetch_table_deltaring_batches_offline, query_to_record_batch,
    DiscoveredPgTable, PG_COL_FLAG_KEY, PG_COL_FLAG_NOT_NULL,
};
pub use crate::cdc_buffered::{BufferedCdcStream, DEFAULT_CDC_BUFFER_CAPACITY};
pub use cdc_stream::PgMultiplexedCdcStream;
pub use cdc_stream_meta::HEARTBEAT_MESSAGE_PREFIX;
pub use client::{
    format_pg_lsn, parse_pg_lsn, IdentifySystemInfo, PgReplicationClient, PgReplicationClientConfig,
};
pub use cloud_compat::PgServerCapabilities;
pub use multiplexer::{IngestOutcome, MultiTableWalMultiplexer, TableRegistration};
pub use pg_types::{
    days_from_civil, decode_numeric_typmod, parse_pg_bytea, parse_pg_date, parse_pg_decimal128,
    parse_pg_time_us, parse_pg_timestamp_us, parse_pg_timestamptz_us, pg_col_to_arrow_field,
    pg_col_to_arrow_type, pg_oid_to_arrow_type, PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY,
    US_PER_DAY,
};
pub use pgoutput::{
    decode_pgoutput, decode_pgoutput_v2, encode_dblog_watermark, encode_pgoutput,
    encode_pgoutput_v2, encode_table_dblog_watermark, parse_dblog_watermark,
    parse_dblog_watermark_scoped, OldTuple, PgColumn, PgOutputMessage, PgRelation, ScopedWatermark,
    TupleField, DBLOG_WATERMARK_PREFIX,
};
pub use query_wire::{PgQueryClient, PgQueryColumn, PgQueryResult};
pub use sink::{PgCommitMode, PgSqlExecutor, PgTransactionalSink};
pub use sink_sql::{field_to_pg_sql, render_pg_alter_table_sql, render_pg_create_table_sql};
pub use toast_cache::DEFAULT_TOAST_CACHE_MAX_BYTES;
pub use tuple_codec::decode_text_rows_to_deltaring_batch;
pub use vnode_scatter::{scatter_batch_by_key_columns, scatter_batch_by_vnode};
pub use wire::{
    decode_copy_data, decode_standby_status_update, encode_primary_keepalive,
    encode_standby_status_update, encode_xlog_data, pg_ts_us_to_unix_us, unix_us_to_pg_ts_us,
    CopyDataMessage, PgWalError, PrimaryKeepalive, StandbyStatusUpdate, XLogData,
    PG_EPOCH_UNIX_OFFSET_US,
};
