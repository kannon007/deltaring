//! Two-phase side-effect-free transaction commit for [`PgWalDbLogBridge`].
//!
//! Splits PostgreSQL `Commit` handling into a read-only [`PgWalDbLogBridge::prepare_commit`]
//! phase (which validates state, builds any parse-DLQ batch, and prepares the underlying
//! [`deltaring_connector::dblog::DbLogWatermarkMachine`] commit plan without mutating `self`) and an
//! infallible [`PgWalDbLogBridge::apply_prepared_commit`] phase.
//!
//! This allows [`crate::pg_wal::MultiTableWalMultiplexer`] to prepare commits across all
//! dirty tables in a multi-table transaction before mutating *any* table, eliminating
//! partial-commit state corruption on error or reconnect.

use deltaring_core::DeltaBatch;

use deltaring_connector::dblog::watermark_machine::PreparedDbLogCommit;
use crate::pg_wal::bridge::PgWalDbLogBridge;
use crate::pg_wal::toast_cache::StagedToastOp;
use crate::pg_wal::tuple_codec::build_parse_dlq_batch;
use crate::pg_wal::wire::{pg_ts_us_to_unix_us, PgWalError};

/// Side-effect-free prepared commit plan for a single [`PgWalDbLogBridge`].
pub(crate) struct PreparedBridgeCommit {
    xid: u64,
    effective_lsn: u64,
    commit_ts_us: i64,
    should_emit: bool,
    parse_dlq_frame: Option<DeltaBatch>,
    dblog_plan: PreparedDbLogCommit,
}

impl PgWalDbLogBridge {
    /// Phase 1 (read-only): validates and prepares all commit artifacts without mutating `self`.
    pub(crate) fn prepare_commit(
        &self,
        commit_lsn: u64,
        end_lsn: u64,
        commit_ts_us: i64,
    ) -> Result<PreparedBridgeCommit, PgWalError> {
        let xid = self.active_xid()?;
        let effective_lsn = end_lsn.max(commit_lsn);
        let ts_unix = pg_ts_us_to_unix_us(commit_ts_us);
        let should_emit = effective_lsn == 0 || effective_lsn > self.dblog.cursor().confirmed_lsn;
        let parse_dlq_frame = if should_emit {
            self.staged_dlq
                .get(&xid)
                .filter(|rows| !rows.is_empty())
                .map(|rows| {
                    build_parse_dlq_batch(
                        self.dblog.table_schema(),
                        self.dblog.config(),
                        ts_unix,
                        rows.clone(),
                    )
                })
                .transpose()?
        } else {
            None
        };

        let dblog_plan = self.dblog.prepare_commit(xid, effective_lsn, ts_unix)?;
        Ok(PreparedBridgeCommit {
            xid,
            effective_lsn,
            commit_ts_us,
            should_emit,
            parse_dlq_frame,
            dblog_plan,
        })
    }

    /// Phase 2 (infallible): commits the prepared plan, updates TOAST cache and LSN/XID state,
    /// and returns all emitted `DeltaBatch` frames.
    pub(crate) fn apply_prepared_commit(&mut self, plan: PreparedBridgeCommit) -> Vec<DeltaBatch> {
        let mut frames = self.dblog.apply_prepared_commit(plan.dblog_plan);
        self.received_lsn = self.received_lsn.max(plan.effective_lsn);
        self.last_server_ts_us = self.last_server_ts_us.max(plan.commit_ts_us);
        let toast_ops = self.staged_toast.remove(&plan.xid).unwrap_or_default();
        let truncs = self.staged_truncates.remove(&plan.xid).unwrap_or(0);
        if plan.should_emit {
            self.truncate_count = self.truncate_count.saturating_add(truncs);
            for op in toast_ops {
                match op {
                    StagedToastOp::Upsert(pk, cols) => self.toast_cache.insert(pk, cols),
                    StagedToastOp::Evict(pk) => {
                        self.toast_cache.remove(&pk);
                    }
                    StagedToastOp::ClearAll => self.toast_cache.clear(),
                }
            }
        }
        self.staged_dlq.remove(&plan.xid);
        if let Some(dlq_frame) = plan.parse_dlq_frame {
            frames.push(dlq_frame);
        }
        self.current_xid = None;
        self.txn_prior_safe_lsn = None;
        frames
    }
}
