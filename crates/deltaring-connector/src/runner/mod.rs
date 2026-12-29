//! Unified End-to-End Heterogeneous Sync Orchestration (`deltaring-connector::runner`).

mod backfill_bg;
mod backfill_driver;
mod batch_hash;
mod c2_guard;
pub mod checkpoint_gc;
mod checkpoint_store;
mod coercion;
mod coercion_num;
mod crash_recovery;
mod dlq_codec;
mod dlq_codec_decode;
mod dlq_codec_temporal;
mod dlq_store;
mod dry_run;
mod epoch_writer;
mod fingerprint_check;
mod fingerprint_delta;
mod fingerprint_io;
mod iron_ledger;
mod job_runner;
mod job_stream;
pub(crate) mod job_stream_backfill;
mod job_stream_backfill_prep;
mod job_stream_init;
mod job_stream_ops;
mod partial_fold;
mod pipeline_prepare;
mod pipeline_runner;
mod reconcile;
mod reconcile_fp_sync;
mod reconcile_parallel;
mod reconcile_pk_cast;
mod reconcile_repair;
mod recover;
pub mod resource_guard;
mod retry;
mod ring_stage;
mod ring_stage_api;
mod ring_stage_ckpt;
mod ring_stage_meta;
mod scoped_ckpt_store;
mod shadow_diff;
mod shadow_fork;
mod shadow_report;
mod shadow_sample;
mod shadow_sink;
mod snapshot_commit;
mod snapshot_runner;
mod split_pool;
mod split_pool_ctrl;
pub mod stage_timing;
pub mod table_executor;
mod voq_driver;
mod voq_fence_ops;
mod voq_group_commit;
mod voq_join_route;
mod voq_ops;
mod voq_parallel;

pub use backfill_bg::{BackgroundBackfillManager, BackfillMsg};
pub use c2_guard::{
    enforce_job_new_column_guard_on_ckpt, enforce_job_new_column_guard_readonly,
    enforce_job_new_column_guard_with_store, read_persisted_baselines_readonly,
};
pub use checkpoint_gc::{AsyncCheckpointReaper, SyncManifestRetention};
pub use checkpoint_store::{
    FsSyncCheckpointStore, MemorySyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
    SyncIronLedger,
};
pub use coercion::{
    align_batch_to_sink_spec, align_batch_to_sink_spec_with_meta, scan_table_vnode_fingerprints,
};
pub(crate) use coercion::lookup_source_col_index;
pub use dlq_codec::{
    arrow_cell_to_json, export_dlq_records_to_parquet, json_payloads_to_replay_batch,
    record_batch_row_to_json, wrap_plain_dlq_batch,
};
pub use dlq_codec_decode::json_payloads_to_typed_replay_batch;
pub use dlq_store::{
    canonical_dlq_schema, count_parquet_rows, dlq_error_code_name, dlq_parquet_filename,
    list_dlq_parquet_files, read_dlq_records, write_structured_dlq_parquet, DlqOriginStage,
    DlqRecordRow, DlqReplayIndex, StructuredDlqBatch,
};
pub use dry_run::{
    run_job_dry_run, sink_capabilities_for_config, slice_delta_batch, DryRunDlqPreview,
    DryRunOptions, DryRunReport, DryRunTableReport,
};
pub use epoch_writer::plan_sink_table_schema;
pub use fingerprint_delta::{
    decode_bucket_delta, encode_bucket_delta, fingerprint_bucket_delta_path, LoadedBucketDelta,
    FP_DELTA_MAGIC,
};
pub use fingerprint_io::{
    accumulate_batch_column_checksums, decode_fingerprint_file, decode_key_delta,
    decode_key_delta_framed, encode_fingerprint_file, encode_key_delta, encode_key_delta_framed,
    fingerprint_delta_path, fingerprint_file_path, fingerprint_staged_path,
    read_fingerprint_file_readonly, reconcile_staged_fingerprint_file, LoadedFingerprintFile,
    TableFingerprintSession, FP_MAGIC, KD_MAGIC,
};
pub use job_runner::{JobConnectorHost, JobRunner};
pub use job_stream_ops::table_needs_transform;
pub use pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch, commit_changelog_epoch_timed,
    commit_changelog_epoch_with_hooks, commit_changelog_epoch_with_stage,
    recover_table_crash_window, SyncFaultHook, SyncRunReport, SyncRunnerConfig,
};
pub use reconcile::{
    render_reconcile_csv, run_job_reconcile, ColumnChecksumDiff, ReconcileMode, ReconcileOptions,
    ReconcileReport, TableReconcileReport,
};
pub use reconcile_fp_sync::{invalidate_table_fingerprint_state, purge_table_fingerprint_keys};
pub use reconcile_repair::RepairSummary;
pub use recover::{
    acquire_daemon_lock, acquire_daemon_lock_and_probe_fjall, clear_table_fingerprint_files,
    ensure_no_live_daemon_lock, open_job_checkpoint_store, recover_quarantined_table,
    request_online_table_recovery, RecoverTableReport,
};
pub use resource_guard::{
    evaluate_disk_hysteresis, sample_process_rss_and_limit, ResourceGuard, ResourceSnapshot,
};
pub use retry::{is_transient_error, sleep_interruptible, RetryPolicy};
pub use ring_stage::{
    combine_ring_and_sink_ledgers, BatchTransformStage, PreRingBatchEnricher, RingTransformStage,
    SchemaProbeFn, TransformedEpoch, WasmReloadFn,
};
pub use shadow_diff::{run_shadow_diff, ShadowDiffOptions};
pub use shadow_fork::{
    probe_daemon_lock_non_mutating, resolve_callout_cache_path, ShadowForkEnv,
};
pub use shadow_report::{
    ChangedKeySample, NumericColumnDrift, NumericColumnStats, NumericStatsValue, ShadowDiffReport,
    ShadowGuarantees, ShadowPerfComparison, ShadowSchemaDiff,
};
pub use shadow_sample::load_shadow_samples;
pub use shadow_sink::{ShadowDiffSink, TrackedKeyState, DEFAULT_SHADOW_MAX_TRACKED_KEYS};
pub use snapshot_runner::{
    reconcile_split_with_dblog_window, run_table_snapshot_sync,
    run_table_snapshot_sync_with_options, SnapshotRunOptions,
};
pub use split_pool::{
    run_parallel_split_pool, AdaptiveChunkController, CompletedSplit, TokenBucketLimiter,
};
pub use stage_timing::{PipelineStageTimings, StageTimingMicros};
pub use table_executor::{
    resolve_table_parallelism, InlineTableExecutor, ScopedThreadPoolExecutor,
    SeededOrderTableExecutor, TableExecutorKind, TableWorkExecutor,
};
pub use voq_driver::{ManagedTableSink, MultiTableVoqDriver, VoqRoundReport};
