//! Elasticsearch / OpenSearch Source & Sink Connector (`deltaring-connectors::search`).
//!
//! Pure Safe Rust pooled HTTP `_bulk` Sink, PIT/`search_after` Source, bidirectional mapping,
//! and live Doctor. Zero `tokio`, zero `serde_json::Value` per doc on hot paths.

#![forbid(unsafe_code)]

mod bulk;
pub mod client;
pub mod doctor;
pub mod mapping;
mod pit_query;
mod scroll;
mod sigv4;
pub mod sink;
pub mod source;

pub use client::{SearchClusterInfo, SearchDistribution, SearchHttpClient};
pub use sink::ElasticsearchSink;
pub use source::{ElasticsearchSource, SearchIncrementalCursor};
