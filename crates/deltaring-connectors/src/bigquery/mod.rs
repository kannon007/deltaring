//! Google BigQuery Pure-HTTPS Source, Sink & Doctor Connector (`deltaring-connectors::bigquery`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `tokio`, zero gRPC/C-FFI:
//! - `client`: OAuth2 Service-Account RS256 JWT (`auth_jwt`), GCE Metadata, Bearer, REST v2,
//!   multipart & resumable Load Jobs (`409` idempotent poll), Query Jobs, `insertAll`, `tabledata.list`.
//! - `types`: Bidirectional Arrow `<->` BigQuery type translation, `1-bit dlq_mask` row decoder,
//!   streaming Zstd Parquet (`parquet 60.2`) & zero-DOM NDJSON encoders.
//! - `sink`: Free Parquet/NDJSON Load Job + ephemeral staging table + atomic `MERGE INTO` / `insertAll`.
//! - `source`: Zero-scan-cost `tabledata.list` O(1) splits + parameterized `IncrementalBatch` + reconcile.
//! - `doctor`: Live OAuth2/JWT, dataset, and table preflight probes with secret scrubbing.

#![forbid(unsafe_code)]

pub(crate) mod auth;
pub mod client;
pub mod doctor;
pub(crate) mod encode;
pub(crate) mod inc_cursor;
pub mod sink;
pub mod source;
pub(crate) mod sql;
pub mod types;

pub use client::{
    BigQueryClient, BqDatasetMeta, BqJobOutcome, BqQueryParam, BqQueryResultsPage,
    BqTableDataPage, BqTableMeta,
};
pub use doctor::{check_bigquery_sink, check_bigquery_source, probe_bigquery_client};
pub use inc_cursor::{render_lex_gt_disjunction, BqWatermarkCursor};
pub use sink::BigQuerySink;
pub use source::BigQuerySource;
pub use types::{
    arrow_field_to_bq_field, arrow_schema_to_bq_fields, arrow_type_to_bq_type,
    bq_field_to_arrow_field, bq_schema_to_arrow_schema, decode_bq_rows_to_delta_batch,
    parse_bq_timestamp, BqFieldSpec, BQ_STAGING_OP_COLUMN, BQ_STAGING_SEQ_COLUMN,
};
