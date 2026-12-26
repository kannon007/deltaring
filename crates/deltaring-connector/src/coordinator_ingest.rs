//! Event Ingestion, Transaction Staging & Disk-Spill Routing for [`VoqCoordinator`].

use std::cmp::Ordering;
use std::collections::BTreeSet;

use crate::coordinator::{
    PriorSafeMark, QueuedSlotItem, SlotPayload, StagedTxnBuffer, StagedTxnEntry, TableControlEvent,
    TableVoqState, VoqCoordinator,
};
use crate::coordinator_codec::{SpilledVoqPayload, StagedTxnOp};
use crate::coordinator_spill::{
    compact_spilled_for_truncate_scratch, spill_voq_item_scratch, PendingSpilledCommit,
};
use crate::model::{ConnectorError, OpaqueCursor, TableId};
use crate::source_api::CdcEvent;

const STAGED_OP_STRUCT_OVERHEAD_BYTES: usize = 512;

impl VoqCoordinator {
    fn is_table_eligible(&self, table: &TableId) -> bool {
        self.tables
            .get(table)
            .is_some_and(|s| !matches!(s.state, TableVoqState::Quarantined { .. }))
    }

    pub(crate) fn advance_safe_mark(&mut self, committed_cur: &OpaqueCursor) {
        let base = committed_cur.without_sub_seq();
        if let Some((_, ref prev)) = self.last_safe_mark {
            if prev.compare_monotonic(&base) == Some(Ordering::Greater) {
                return;
            }
        }
        let seq = self.next_ingest_seq;
        self.next_ingest_seq = self.next_ingest_seq.saturating_add(1);
        self.has_ingested = true;
        self.last_safe_mark = Some((seq, base));
    }

    pub(crate) fn enqueue_slot_item(
        &mut self,
        table: &TableId,
        prior: PriorSafeMark,
        cursor: OpaqueCursor,
        item: SlotPayload,
    ) -> Result<(), ConnectorError> {
        let Some(slot) = self.tables.get_mut(table) else {
            return Ok(());
        };
        if matches!(slot.state, TableVoqState::Quarantined { .. })
            || is_replayed_cursor(&cursor, slot.committed_cursor.as_ref())
        {
            return Ok(());
        }
        if let TableVoqState::Backfilling { ref low_fence, .. } = slot.state {
            if is_replayed_cursor(&cursor, Some(low_fence)) {
                return Ok(());
            }
        }
        let spilling = matches!(
            slot.state,
            TableVoqState::DdlBacklogSpilling | TableVoqState::Backfilling { .. }
        ) || (slot.state == TableVoqState::ActiveInMemory && slot.drained_spill_seq < slot.next_spill_seq);
        if matches!(slot.state, TableVoqState::Quarantined { .. }) {
            return Ok(());
        }
        if !spilling {
            if matches!(item, SlotPayload::Control(TableControlEvent::Truncated { .. })) {
                slot.queue.retain(|it| {
                    matches!(it.payload, SlotPayload::Control(TableControlEvent::SchemaChanged { .. }))
                });
                Self::purge_slot_spill(self.store.as_ref(), slot)?;
            }
            slot.queue.push_back(QueuedSlotItem { prior_safe: prior, payload: item });
        } else {
            match item {
                SlotPayload::Data(c, cb) => {
                    spill_voq_item_scratch(
                        self.store.as_ref(),
                        slot,
                        &prior,
                        &SpilledVoqPayload::Data(c, Box::new(cb)),
                    )?;
                }
                SlotPayload::Control(TableControlEvent::Truncated { cursor: c }) => {
                    slot.queue.retain(|it| {
                        matches!(it.payload, SlotPayload::Control(TableControlEvent::SchemaChanged { .. }))
                    });
                    compact_spilled_for_truncate_scratch(self.store.as_ref(), slot)?;
                    spill_voq_item_scratch(
                        self.store.as_ref(),
                        slot,
                        &prior,
                        &SpilledVoqPayload::Truncated(c),
                    )?;
                }
                SlotPayload::Control(TableControlEvent::SchemaChanged { new_spec, cursor: c }) => {
                    spill_voq_item_scratch(
                        self.store.as_ref(),
                        slot,
                        &prior,
                        &SpilledVoqPayload::SchemaChanged(new_spec, c),
                    )?;
                }
            }
        }
        if matches!(
            slot.state,
            TableVoqState::Backfilling { .. } | TableVoqState::DdlBacklogSpilling
        ) && slot.spilled_bytes > self.max_backfill_spill_bytes
        {
            slot.queue.clear();
            slot.inflight_prior_safe = None;
            Self::purge_slot_spill(self.store.as_ref(), slot)?;
            slot.state = TableVoqState::Quarantined {
                reason: format!(
                    "CDC spill backlog exceeded max_backfill_spill_bytes ({})",
                    self.max_backfill_spill_bytes
                ),
                quarantined_at: slot.committed_cursor.clone(),
            };
        }
        Ok(())
    }

    pub(crate) fn dispatch_committed_op(
        &mut self,
        op: StagedTxnOp,
        commit_prior: PriorSafeMark,
        op_cur: OpaqueCursor,
    ) -> Result<(), ConnectorError> {
        match op {
            StagedTxnOp::Data { table, batch, .. } => self.enqueue_slot_item(
                &table,
                commit_prior,
                op_cur.clone(),
                SlotPayload::Data(op_cur, *batch),
            ),
            StagedTxnOp::Truncate { tables } => {
                for tbl in tables {
                    self.enqueue_slot_item(
                        &tbl,
                        commit_prior.clone(),
                        op_cur.clone(),
                        SlotPayload::Control(TableControlEvent::Truncated {
                            cursor: op_cur.clone(),
                        }),
                    )?;
                }
                Ok(())
            }
            StagedTxnOp::SchemaChanged { table, new_spec } => self.enqueue_slot_item(
                &table,
                commit_prior,
                op_cur.clone(),
                SlotPayload::Control(TableControlEvent::SchemaChanged {
                    new_spec,
                    cursor: op_cur,
                }),
            ),
        }
    }

    pub fn ingest_event(&mut self, event: CdcEvent) -> Result<(), ConnectorError> {
        let prior = self.last_safe_mark.clone();
        match event {
            CdcEvent::Begin { xid, .. } => {
                if let Some(prev) = self.staged_txns.remove(&xid) {
                    self.cleanup_staged_entry(prev)?;
                }
                self.staged_txns.insert(
                    xid,
                    StagedTxnEntry {
                        prior_safe: prior,
                        active_subxid: None,
                        aborted_subxids: BTreeSet::new(),
                        next_op_seq: 1,
                        buf: StagedTxnBuffer::InMemory { approx_bytes: 0, items: Vec::new() },
                    },
                );
            }
            CdcEvent::SubBegin { xid, subxid } => {
                let entry = self.ensure_staged_txn(xid, prior);
                entry.active_subxid = (subxid != xid).then_some(subxid);
            }
            CdcEvent::SubAbort { xid, subxid } => {
                self.abort_subtxn(xid, subxid);
            }
            CdcEvent::Data { xid: Some(xid), table, cursor, batch } => {
                if self.is_table_eligible(&table) {
                    let approx = batch
                        .batch
                        .payload
                        .get_array_memory_size()
                        .saturating_add(STAGED_OP_STRUCT_OVERHEAD_BYTES);
                    self.stage_txn_op(
                        xid,
                        StagedTxnOp::Data { table, cursor, batch: Box::new(batch) },
                        approx,
                    )?;
                }
            }
            CdcEvent::Data { xid: None, table, cursor, batch } => {
                if !self.pending_spilled_commits.is_empty() {
                    let ops = if self.is_table_eligible(&table) {
                        vec![(0u32, StagedTxnOp::Data { table, cursor: cursor.clone(), batch: Box::new(batch) })]
                    } else {
                        Vec::new()
                    };
                    self.enqueue_pending_commit_ops(prior, cursor, ops, true)?;
                } else {
                    self.enqueue_slot_item(
                        &table,
                        prior,
                        cursor.clone(),
                        SlotPayload::Data(cursor.clone(), batch),
                    )?;
                    self.advance_safe_mark(&cursor);
                }
            }
            CdcEvent::Truncate { xid: Some(xid), tables, .. } => {
                let keep: Vec<TableId> =
                    tables.into_iter().filter(|t| self.is_table_eligible(t)).collect();
                if !keep.is_empty() {
                    let approx = keep
                        .len()
                        .saturating_mul(64)
                        .saturating_add(STAGED_OP_STRUCT_OVERHEAD_BYTES);
                    self.stage_txn_op(xid, StagedTxnOp::Truncate { tables: keep }, approx)?;
                }
            }
            CdcEvent::Truncate { xid: None, tables, cursor } => {
                if !self.pending_spilled_commits.is_empty() {
                    let keep: Vec<TableId> =
                        tables.into_iter().filter(|t| self.is_table_eligible(t)).collect();
                    let ops = if keep.is_empty() {
                        Vec::new()
                    } else {
                        vec![(0u32, StagedTxnOp::Truncate { tables: keep })]
                    };
                    self.enqueue_pending_commit_ops(prior, cursor, ops, true)?;
                } else {
                    for tbl in &tables {
                        self.enqueue_slot_item(
                            tbl,
                            prior.clone(),
                            cursor.clone(),
                            SlotPayload::Control(TableControlEvent::Truncated {
                                cursor: cursor.clone(),
                            }),
                        )?;
                    }
                    self.advance_safe_mark(&cursor);
                }
            }
            CdcEvent::SchemaChanged { xid: Some(xid), table, new_spec, .. } => {
                if self.is_table_eligible(&table) {
                    self.stage_txn_op(
                        xid,
                        StagedTxnOp::SchemaChanged { table, new_spec },
                        STAGED_OP_STRUCT_OVERHEAD_BYTES,
                    )?;
                }
            }
            CdcEvent::SchemaChanged { xid: None, table, new_spec, cursor } => {
                if !self.pending_spilled_commits.is_empty() {
                    let ops = if self.is_table_eligible(&table) {
                        vec![(0u32, StagedTxnOp::SchemaChanged { table, new_spec })]
                    } else {
                        Vec::new()
                    };
                    self.enqueue_pending_commit_ops(prior, cursor, ops, true)?;
                } else {
                    self.enqueue_slot_item(
                        &table,
                        prior,
                        cursor.clone(),
                        SlotPayload::Control(TableControlEvent::SchemaChanged {
                            new_spec,
                            cursor: cursor.clone(),
                        }),
                    )?;
                    self.advance_safe_mark(&cursor);
                }
            }
            CdcEvent::Commit { xid, cursor: commit_cur, .. } => {
                let commit_prior = self.last_safe_mark.clone();
                match self.staged_txns.remove(&xid) {
                    None => {
                        if !self.pending_spilled_commits.is_empty() {
                            self.enqueue_pending_commit_ops(
                                commit_prior,
                                commit_cur,
                                Vec::new(),
                                false,
                            )?;
                        } else {
                            self.advance_safe_mark(&commit_cur);
                        }
                    }
                    Some(StagedTxnEntry {
                        prior_safe,
                        aborted_subxids,
                        buf: StagedTxnBuffer::InMemory { approx_bytes, items },
                        ..
                    }) => {
                        let eff_prior = Self::cap_mark(commit_prior, &prior_safe);
                        self.total_staged_txn_bytes =
                            self.total_staged_txn_bytes.saturating_sub(approx_bytes);
                        let live_ops: Vec<(u32, StagedTxnOp)> = items
                            .into_iter()
                            .filter(|it| !it.subxid.is_some_and(|s| aborted_subxids.contains(&s)))
                            .map(|it| (it.op_seq, it.op))
                            .collect();
                        if !self.pending_spilled_commits.is_empty() {
                            self.enqueue_pending_commit_ops(eff_prior, commit_cur, live_ops, false)?;
                        } else {
                            for (op_seq, op) in live_ops {
                                let sub = commit_cur.with_sub_seq(op_seq);
                                self.dispatch_committed_op(op, eff_prior.clone(), sub)?;
                            }
                            self.advance_safe_mark(&commit_cur);
                        }
                    }
                    Some(StagedTxnEntry {
                        prior_safe,
                        aborted_subxids,
                        buf: StagedTxnBuffer::Spilled { spill_id, count },
                        ..
                    }) => {
                        let eff_prior = Self::cap_mark(commit_prior, &prior_safe);
                        self.pending_spilled_commits.push_back(PendingSpilledCommit {
                            spill_id,
                            total_ops: count,
                            next_seq: 0,
                            commit_cursor: commit_cur,
                            commit_prior: eff_prior,
                            is_autocommit: false,
                            aborted_subxids,
                        });
                    }
                }
            }
            CdcEvent::Abort { xid } => {
                if let Some(entry) = self.staged_txns.remove(&xid) {
                    self.cleanup_staged_entry(entry)?;
                }
            }
        }
        Ok(())
    }
}

fn is_replayed_cursor(incoming: &OpaqueCursor, committed: Option<&OpaqueCursor>) -> bool {
    let Some(c) = committed else { return false; };
    if incoming.is_monotonic() && c.is_monotonic() {
        if let Some(ord) = incoming.without_sub_seq().compare_monotonic(&c.without_sub_seq()) {
            return match ord {
                Ordering::Less => true,
                Ordering::Equal => c.sub_seq() == 0 || incoming.sub_seq() <= c.sub_seq(),
                Ordering::Greater => false,
            };
        }
    }
    incoming.raw_bytes() == c.raw_bytes()
        && incoming.meta_bytes() == c.meta_bytes()
        && (c.sub_seq() == 0 || incoming.sub_seq() <= c.sub_seq())
}
