//! Micro-batch external async callout executor, L0 deterministic recording/replay cache,
//! and 3D hard session budget guard (`deltaring-gateway::async_batch`).
//!
//! Architecture:
//! - Pure-synchronous deterministic core (`budget`, `cache`, `column`, `replay_cartridge`) is
//!   always compiled with zero `tokio`, zero `.await`, and zero physical wall-clock reads.
//! - Outer Tokio I/O ingress executor (`operator`) is gated behind `#[cfg(feature = "async-callout")]`.

pub mod budget;
pub mod cache;
pub(crate) mod cache_codec;
pub(crate) mod column;
mod json_row;
pub mod replay_cartridge;
pub mod sync_executor;

#[cfg(feature = "async-callout")]
pub(crate) mod inflight;
#[cfg(feature = "async-callout")]
pub mod operator;

pub use budget::{
    AsyncBatchConfig, BudgetSnapshot, DegradePolicy, OutputColumnType, SessionBudgetGuard,
};
pub use cache::{CacheStats, CachedResponse, InputHash128, L0DeterministicCache};
pub use replay_cartridge::DeterministicCacheEnrichCartridge;
pub use sync_executor::{
    encode_arrow_row_to_json, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
    SyncCalloutMetricsSnapshot, DEFAULT_SYNC_CALLOUT_BATCH_SIZE, MAX_SYNC_CALLOUT_BATCH_SIZE,
};

#[cfg(feature = "async-callout")]
pub use operator::{AsyncBatchMetricsSnapshot, AsyncBatchOperator, AsyncBatchProvider, BoxFuture};
