//! Snowflake SQL REST API v2 Source, Sink & Doctor Connector (`deltaring-connectors::snowflake`).

#![forbid(unsafe_code)]

pub mod client;
pub(crate) mod client_wire;
pub(crate) mod decode;
pub mod doctor;
pub(crate) mod gzip;
pub mod sink;
pub mod source;
pub mod sql;
pub(crate) mod stage_upload;

pub use client::{
    deterministic_request_id, normalize_snowflake_account, SnowflakeClient, SnowflakeClientConfig,
    SnowflakeColumnMeta, StatementResult, StatementStats,
};
pub use sink::SnowflakeSink;
pub use source::{SnowflakeSource, SnowflakeWatermarkCursor, StatementPartition};
pub use sql::{
    arrow_field_to_snowflake_sql, arrow_type_to_snowflake_sql, decode_sf_rows_to_delta_batch,
    quote_snowflake_ident, snowflake_type_to_arrow_field, SF_STAGING_OP_COLUMN,
    SF_STAGING_SEQ_COLUMN,
};
