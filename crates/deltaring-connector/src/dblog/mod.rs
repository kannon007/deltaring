//! Pure-algorithm Netflix DBLog lock-free High/Low watermark state machine.
//!
//! Strictly synchronous, deterministic (zero `.await`, zero wall-clock reads),
//! and `#![forbid(unsafe_code)]`.

pub mod chunk_planner;
pub(crate) mod chunk_window;
pub(crate) mod reconcile;
pub(crate) mod routing;
pub mod schema_align;
pub mod types;
pub mod watermark_machine;

pub use chunk_planner::ChunkPlanner;
pub use types::{
    ChunkSpec, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics, WalMutation, WatermarkBound,
    DEFAULT_MAX_STAGED_OPS_PER_TXN,
};
pub use watermark_machine::DbLogWatermarkMachine;
