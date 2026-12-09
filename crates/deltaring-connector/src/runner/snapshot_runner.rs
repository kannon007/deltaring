//! Resumable Snapshot Backfill & Netflix DBLog Chunk-Window Reconciliation
//! (`deltaring-connector::runner::snapshot_runner`).

use arrow_array::RecordBatch;
use deltaring_core::DeltaBatch;

use crate::dblog::{DbLogConfig, DbLogWatermarkMachine, WalMutation, WatermarkBound};
use crate::model::{
    ChangelogBatch, ConnectorError, OpaqueCursor, ReadMode, SyncPhase, TableId, TableSyncProgress,
    WriteMode,
};
use crate::runner::checkpoint_store::SyncCheckpointStore;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch, recover_table_crash_window, SyncFaultHook,
    SyncRunReport, SyncRunnerConfig,
};
use crate::sink_api::{SinkSchemaAdmin, TransactionalTableSink};
use crate::source_api::{SourceMetadata, SplitEnumerator, SplitReader};

/// Reconciles a live snapshot chunk against concurrent `[low_lsn, high_lsn]` WAL mutations
/// via [`DbLogWatermarkMachine`] (`CONNECTOR_ARCHITECTURE.md` §8.1).
pub fn reconcile_split_with_dblog_window(
    table_id: u32,
    batch: &RecordBatch,
    pk_columns: &[String],
    low_lsn: u64,
    high_lsn: u64,
    window_mutations: &[WalMutation],
) -> Result<Vec<DeltaBatch>, ConnectorError> {
    let rows = batch.num_rows().max(1);
    let cfg = DbLogConfig {
        pipeline_id: 1,
        table_id,
        vnode_id: 0,
        schema_ver: 1,
        epoch_id: 1,
        pk_columns: pk_columns.to_vec(),
        min_chunk_rows: 1,
        max_chunk_rows: rows.max(1024),
        initial_chunk_rows: rows,
        target_chunk_bytes: 16 * 1024 * 1024,
        target_chunk_delta_ts: 1_000,
    };
    let mut machine = DbLogWatermarkMachine::new(cfg, batch.schema())
        .map_err(|e| ConnectorError::Protocol(format!("DbLog init failed: {e}")))?;
    let spec = machine.plan_next_chunk(None, true);
    let cid = spec.chunk_id;
    machine
        .register_chunk(spec)
        .map_err(|e| ConnectorError::Protocol(format!("DbLog register_chunk: {e}")))?;

    let mut out = Vec::new();
    let lw_xid = u64::MAX - 1;
    let hw_xid = u64::MAX;
    let _ = machine
        .on_wal_mutation(WalMutation::Begin { xid: lw_xid, lsn: low_lsn, ts: 0 })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let _ = machine
        .on_wal_mutation(WalMutation::Watermark {
            xid: Some(lw_xid),
            lsn: low_lsn,
            chunk_id: cid,
            bound: WatermarkBound::Low,
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    out.extend(
        machine
            .on_wal_mutation(WalMutation::Commit { xid: lw_xid, lsn: low_lsn, ts: 0 })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
    );

    machine
        .supply_chunk_snapshot(cid, batch.clone(), None, true)
        .map_err(|e| ConnectorError::Protocol(format!("DbLog supply_chunk_snapshot: {e}")))?;
    for m in window_mutations {
        out.extend(
            machine
                .on_wal_mutation(m.clone())
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        );
    }

    let _ = machine
        .on_wal_mutation(WalMutation::Begin { xid: hw_xid, lsn: high_lsn, ts: 0 })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let _ = machine
        .on_wal_mutation(WalMutation::Watermark {
            xid: Some(hw_xid),
            lsn: high_lsn,
            chunk_id: cid,
            bound: WatermarkBound::High,
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    out.extend(
        machine
            .on_wal_mutation(WalMutation::Commit { xid: hw_xid, lsn: high_lsn, ts: 0 })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
    );
    Ok(out)
}

/// Runs resumable full/incremental snapshot synchronization from `source` to `sink`.
pub fn run_table_snapshot_sync<S, K, C>(
    source: &mut S,
    source_table: &TableId,
    sink: &mut K,
    ckpt_store: &mut C,
    high_fence: Option<OpaqueCursor>,
    cfg: &SyncRunnerConfig,
) -> Result<SyncRunReport, ConnectorError>
where
    S: SourceMetadata + SplitEnumerator + SplitReader,
    K: SinkSchemaAdmin + TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let (mut ckpt, recovered, aborted) =
        recover_table_crash_window(sink, ckpt_store, cfg.pipeline_id, cfg.table_ord)?;
    let src_spec = source.table_spec(source_table)?;
    if cfg.read_mode == ReadMode::SnapshotThenCdc
        && src_spec.pk_columns.is_empty()
        && cfg.low_fence.is_some()
        && cfg.low_fence != high_fence
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "keyless live SnapshotThenCdc on '{}' with overlap (low_fence != high_fence) requires exported snapshot",
            src_spec.id
        )));
    }
    let (sink_spec, evolved) =
        align_sink_table_schema(SourceMetadata::capabilities(source), &src_spec, sink, cfg)?;
    let mut report = SyncRunReport {
        recovered_pending_commits: recovered,
        aborted_orphan_2pc: aborted,
        schema_evolutions: usize::from(evolved),
        iron_ledger: ckpt.iron_ledger.clone(),
        ..Default::default()
    };

    let tbl_key = sink.table_id().canonical_key();
    let existing_prog = ckpt.state.table_progress.get(&tbl_key).cloned();
    if existing_prog.as_ref().is_some_and(|p| matches!(p.phase, SyncPhase::LiveStreaming)) {
        return Ok(report);
    }
    let resume_cur = cfg.low_fence.clone().or_else(|| high_fence.clone());
    let (mut split_cur, mut first_split, mut splits_this_run) = (
        existing_prog.as_ref().and_then(|p| p.split_cursor.clone()),
        existing_prog.is_none(),
        0usize,
    );

    loop {
        if let SyncFaultHook::CrashAfterSplits(limit) = cfg.fault_hook {
            if splits_this_run >= limit {
                return Err(ConnectorError::Transport(format!("injected fault: CrashAfterSplits({limit})")));
            }
        }
        let fenced_split = ckpt
            .inflight_fence_for(sink.table_id())
            .and_then(|f| Some((f.split_desc.clone()?, f.split_cursor.clone()?)));
        let next_pair = match fenced_split {
            Some(pair) => Some(pair),
            None => source.next_split(&src_spec, split_cur.as_ref(), cfg.split_target_rows.max(1))?,
        };
        let Some((split_desc, next_cur)) = next_pair else {
            let final_prog = TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: split_cur,
                inflight_splits: Vec::new(),
                high_fence: high_fence.clone(),
                committed_cursor: resume_cur,
            };
            if first_split && cfg.write_mode == WriteMode::OverwriteTable {
                let _ = commit_changelog_epoch(
                    &[],
                    &sink_spec,
                    sink,
                    &mut ckpt,
                    ckpt_store,
                    WriteMode::OverwriteTable,
                    final_prog,
                    cfg,
                )?;
                report.epochs_committed += 1;
            } else {
                ckpt.state.table_progress.insert(tbl_key, final_prog);
                ckpt_store.save(&ckpt)?;
            }
            report.iron_ledger = ckpt.iron_ledger;
            return Ok(report);
        };

        let raw_qbs: Vec<DeltaBatch> = source
            .read_split(&src_spec, &split_desc)?
            .collect::<Result<Vec<_>, _>>()?;
        let cbs: Vec<ChangelogBatch> = raw_qbs.into_iter().map(ChangelogBatch::from_deltaring).collect();
        let mode = if first_split && cfg.write_mode == WriteMode::OverwriteTable {
            WriteMode::OverwriteTable
        } else if cfg.write_mode == WriteMode::OverwriteTable {
            if sink_spec.pk_columns.is_empty() { WriteMode::Append } else { WriteMode::Upsert }
        } else {
            cfg.write_mode.clone()
        };
        let prog = TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: Some(next_cur.clone()),
            inflight_splits: vec![split_desc],
            high_fence: high_fence.clone(),
            committed_cursor: None,
        };
        let (_, dlqs) =
            commit_changelog_epoch(&cbs, &sink_spec, sink, &mut ckpt, ckpt_store, mode, prog, cfg)?;
        report.dlq_batches.extend(dlqs);
        report.epochs_committed += 1;
        report.splits_committed += 1;
        report.iron_ledger = ckpt.iron_ledger.clone();
        split_cur = Some(next_cur);
        first_split = false;
        splits_this_run += 1;
    }
}
