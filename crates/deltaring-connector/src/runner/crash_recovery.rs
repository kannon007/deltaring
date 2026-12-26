//! Dual-Window 2PC & Orphan Prepared-Transaction Crash Recovery (`deltaring-connector::runner::crash_recovery`).

use arrow_array::RecordBatch;
use deltaring_core::DeltaBatch;

use crate::dblog::{DbLogConfig, DbLogWatermarkMachine, WalMutation, WatermarkBound};
use crate::model::{
    deterministic_txn_label, deterministic_txn_label_attempt, CommitGuarantee, ConnectorError,
};
use crate::runner::checkpoint_store::{PersistedSyncCheckpoint, SyncCheckpointStore};
use crate::sink_api::{PreparedToken, TransactionalTableSink};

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
    if low_lsn > high_lsn {
        return Err(ConnectorError::InvalidInput(format!(
            "DbLog window requires low_lsn ({low_lsn}) <= high_lsn ({high_lsn})"
        )));
    }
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
    out.extend(
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: low_lsn,
                chunk_id: cid,
                bound: WatermarkBound::Low,
            })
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
    out.extend(
        machine
            .on_wal_mutation(WalMutation::Watermark {
                xid: None,
                lsn: high_lsn,
                chunk_id: cid,
                bound: WatermarkBound::High,
            })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?,
    );
    Ok(out)
}

pub(crate) fn chain_err(primary: ConnectorError, ctx: &str, secondary: ConnectorError) -> ConnectorError {
    ConnectorError::Protocol(format!("{primary}; {ctx}: {secondary}"))
}

pub(crate) fn abort_and_chain<K: TransactionalTableSink + ?Sized>(
    sink: &mut K,
    label: &str,
    token: Option<&PreparedToken>,
    primary: ConnectorError,
) -> ConnectorError {
    match sink.abort_by_label(label, token) {
        Ok(()) => primary,
        Err(abort_err) => chain_err(primary, "and sink.abort_by_label failed", abort_err),
    }
}

pub(crate) fn drain_pending_2pc_for_table<K, C>(
    sink: &mut K,
    ckpt: &mut PersistedSyncCheckpoint,
    ckpt_store: &mut C,
) -> Result<usize, ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let target_tbl = sink.table_id().clone();
    if !ckpt.has_pending_token_for(&target_tbl) {
        return Ok(0);
    }
    let mut recovered = 0usize;
    let mut remaining = Vec::new();
    let mut it = std::mem::take(&mut ckpt.state.pending_sink_tokens).into_iter();
    while let Some(p) = it.next() {
        if p.table == target_tbl {
            if let Err(e) = sink.commit_epoch(&PreparedToken(p.token_bytes.clone())) {
                remaining.push(p);
                remaining.extend(it);
                ckpt.state.pending_sink_tokens = remaining;
                if recovered > 0 {
                    if let Err(save_err) = ckpt_store.save(ckpt) {
                        return Err(chain_err(
                            e,
                            "and failed saving partial 2PC recovery checkpoint",
                            save_err,
                        ));
                    }
                }
                return Err(e);
            }
            recovered += 1;
        } else {
            remaining.push(p);
        }
    }
    ckpt.state.pending_sink_tokens = remaining;
    if recovered > 0 {
        ckpt_store.save(ckpt)?;
    }
    Ok(recovered)
}

/// Aborts Window-1 orphan prepared labels for `sink`: the base attempt-0 label for
/// `next_table_epoch`, plus every retry attempt `0..=fence.attempt` (`_r1..=_rN`) for any
/// persisted `inflight_epoch_fences` entry targeting `sink`.
pub(crate) fn abort_window1_orphan_labels<K: TransactionalTableSink + ?Sized>(
    sink: &mut K,
    ckpt: &PersistedSyncCheckpoint,
    pipeline_id: u32,
    table_ord: u32,
) -> Result<usize, ConnectorError> {
    let tbl_key = sink.table_id().canonical_key();
    let orphan_epoch = ckpt.next_table_epoch(&tbl_key);
    let mut labels = vec![deterministic_txn_label(pipeline_id, table_ord, orphan_epoch)];
    if let Some(fence) = ckpt.inflight_fence_for(sink.table_id()) {
        for attempt in 0..=fence.attempt {
            let lbl = deterministic_txn_label_attempt(pipeline_id, table_ord, fence.epoch_id, attempt);
            if !labels.contains(&lbl) {
                labels.push(lbl);
            }
        }
    }
    for lbl in &labels {
        sink.abort_by_label(lbl, None)?;
    }
    Ok(labels.len())
}

/// Executes startup crash-window recovery (`CONNECTOR_ARCHITECTURE.md` §8.4).
pub fn recover_table_crash_window<K, C>(
    sink: &mut K,
    ckpt_store: &mut C,
    pipeline_id: u32,
    table_ord: u32,
) -> Result<(PersistedSyncCheckpoint, usize, usize), ConnectorError>
where
    K: TransactionalTableSink + ?Sized,
    C: SyncCheckpointStore,
{
    let loaded = ckpt_store.load()?;
    let had_prior = loaded.is_some();
    let mut ckpt = match loaded {
        Some(c) if c.pipeline_id != pipeline_id => {
            return Err(ConnectorError::InvalidInput(format!(
                "checkpoint pipeline_id mismatch: manifest={} vs requested={pipeline_id}",
                c.pipeline_id
            )));
        }
        Some(c) => c,
        None => PersistedSyncCheckpoint { pipeline_id, ..Default::default() },
    };
    let tbl_key = sink.table_id().canonical_key();
    let eff_ord = if table_ord > 0 {
        ckpt.state.table_ordinals.entry(tbl_key.clone()).or_insert(table_ord);
        table_ord
    } else {
        ckpt.allocate_table_ordinal(&tbl_key)
    };
    let recovered = drain_pending_2pc_for_table(sink, &mut ckpt, ckpt_store)?;
    let _ = abort_window1_orphan_labels(sink, &ckpt, pipeline_id, eff_ord)?;
    let is_2pc = TransactionalTableSink::capabilities(sink).commit_guarantee == CommitGuarantee::TwoPhase;
    let aborted = usize::from(is_2pc && had_prior && recovered == 0);
    Ok((ckpt, recovered, aborted))
}
