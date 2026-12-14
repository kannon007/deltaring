//! L1 Pinned Deterministic Compute Ring (`deltaring-ring`).
//!
//! Hard architectural invariants:
//! - `#![forbid(unsafe_code)]` across the entire crate.
//! - Compute loop is strictly synchronous and deterministic (`.await` and wall-clock forbidden).
//! - Adaptive batch sizing scales smoothly between `64` (sub-ms stream) and `16,384` (`1024 * 16` FastLanes batch).
//! - Enforces both per-operator local conservation and Epoch Iron Ledger conservation at every `EpochBarrier`.

#![forbid(unsafe_code)]

pub mod alp_export;
pub mod backpressure;
pub mod barriers;
pub mod builtins;
pub mod checkpoint;
pub mod checkpoint_gc;
mod checkpoint_io;
pub mod checkpoint_manifest;
pub mod checkpoint_staged;
pub mod executor;
mod executor_catchup;
mod export;
pub mod fugue;
pub mod operator;
pub mod quota;
pub mod skew_combiner;
pub mod spsc;

pub use alp_export::{
    export_batches_to_alp_parquet, export_batches_to_parquet_with_encoding,
    export_batches_to_parquet_with_metadata, ParquetFloatEncoding,
};
pub use backpressure::{
    BackpressureMetrics, CreditBackpressureController, DEFAULT_PERIODIC_EVICT_INTERVAL,
};
pub use barriers::{
    IdleSourceLeaseTracker, PartitionLeaseConfig, SchemaEvolutionAligner, IDLE_SOURCE_LEASE_MS,
};
pub use builtins::{CausalVwapCartridge, MinVolumeFilterCartridge};
pub use checkpoint::{
    CheckpointCoordinator, CheckpointManifest, EpochFileMeta, GroupCheckpointMeta,
    OperatorStateSchema, SchemaHistoryEntry, SerializableLedger, SkewCombinerSnapshot,
    SkewHistoryEntry,
};
pub use checkpoint_gc::{validate_manifest_upgrade_compat, validate_operator_fingerprints};
pub use checkpoint_staged::StagedRingEpoch;
pub use executor::{
    DeterministicRingRuntime, EpochBarrierMeta, EvalContext, OperatorCartridge,
    DEFAULT_MAX_RETAINED_SEALED_LEDGERS,
};
pub use fugue::{
    FugueMigrationCoordinator, ModeBEntry, TailFrame, VNodeMigrationPackage, VNodePartitionRouter,
    VNodeTailDelta,
};
pub use quota::{
    evaluate_quota_watermark, pin_compute_thread, AtomicQuotaTracker, BackpressureAction,
    MemoryQuotaMonitor,
};
pub use skew_combiner::{
    AutoSkewCombiner, HeavyHitterDetector, SkewCombinerConfig, DEFAULT_ACTIVATE_RATIO,
    DEFAULT_DEACTIVATE_RATIO, DEFAULT_MISRA_GRIES_SLOTS, DEFAULT_WINDOW_ROWS,
};
pub use spsc::{
    adaptive_target_batch_rows, create_spsc_ring, slice_into_deltaring_frames, RingConsumer,
    RingProducer, FASTLANES_VECTOR_STRIDE, MAX_BATCH_ROWS, MIN_STREAM_BATCH_ROWS,
};
