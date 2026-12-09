//! Unified End-to-End Heterogeneous Sync Orchestration (`deltaring-connector::runner`).

mod checkpoint_store;
mod coercion;
mod coercion_num;
mod epoch_writer;
mod partial_fold;
mod pipeline_runner;
mod snapshot_runner;
mod voq_driver;

pub use checkpoint_store::{
    FsSyncCheckpointStore, MemorySyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
    SyncIronLedger,
};
pub use coercion::{align_batch_to_sink_spec, scan_table_vnode_fingerprints};
pub use pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch, recover_table_crash_window, SyncFaultHook,
    SyncRunReport, SyncRunnerConfig,
};
pub use snapshot_runner::{reconcile_split_with_dblog_window, run_table_snapshot_sync};
pub use voq_driver::{ManagedTableSink, MultiTableVoqDriver, VoqRoundReport};
