//! L2 Bounded External Callout & L0 Deterministic Replay Cache (`deltaring-gateway`).
//!
//! Default build stays strictly free of `tokio`.

#![forbid(unsafe_code)]

pub mod async_batch;

pub use async_batch::{
    encode_arrow_row_to_json, AsyncBatchConfig, BudgetSnapshot, CacheStats, CachedResponse,
    DegradePolicy, DeterministicCacheEnrichCartridge, InputHash128, L0DeterministicCache,
    OutputColumnType, SessionBudgetGuard, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
    SyncCalloutMetricsSnapshot, DEFAULT_SYNC_CALLOUT_BATCH_SIZE, MAX_SYNC_CALLOUT_BATCH_SIZE,
};
#[cfg(feature = "async-callout")]
pub use async_batch::{
    AsyncBatchMetricsSnapshot, AsyncBatchOperator, AsyncBatchProvider, BoxFuture,
};
