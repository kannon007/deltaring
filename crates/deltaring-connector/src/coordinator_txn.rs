//! Transaction Staging, Subtransaction Savepoint Tracking & Scratch Spill Helpers for [`VoqCoordinator`].

use std::collections::BTreeSet;

use crate::coordinator::{
    PriorSafeMark, StagedTxnBuffer, StagedTxnEntry, TableVoqState, VoqCoordinator,
    TXN_SPILL_OPERATOR_ID,
};
use crate::coordinator_codec::{decode_staged_txn_op, encode_staged_txn_op, txn_key, StagedTxnOp};
use crate::coordinator_spill::{delete_spill_keys_range, PendingSpilledCommit};
use crate::model::{ConnectorError, OpaqueCursor, TableId};

pub(crate) struct StagedTxnItem {
    pub(crate) subxid: Option<u64>,
    pub(crate) op_seq: u32,
    pub(crate) approx_bytes: usize,
    pub(crate) op: StagedTxnOp,
}

pub(crate) fn encode_staged_txn_item(
    subxid: Option<u64>,
    op_seq: u32,
    op: &StagedTxnOp,
) -> Result<Vec<u8>, ConnectorError> {
    let body = encode_staged_txn_op(op)?;
    let mut out = Vec::with_capacity(13 + body.len());
    match subxid {
        Some(s) => {
            out.push(1);
            out.extend_from_slice(&s.to_le_bytes());
        }
        None => out.push(0),
    }
    out.extend_from_slice(&op_seq.to_le_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

pub(crate) fn decode_staged_txn_item(
    raw: &[u8],
) -> Result<(Option<u64>, u32, StagedTxnOp), ConnectorError> {
    let Some((&flag, rest)) = raw.split_first() else {
        return Err(ConnectorError::Protocol("empty spilled txn item".into()));
    };
    let (subxid, tail) = match flag {
        0 => (None, rest),
        1 => {
            if rest.len() < 8 {
                return Err(ConnectorError::Protocol("truncated spilled subxid".into()));
            }
            let s = u64::from_le_bytes(rest[..8].try_into().expect("8B"));
            (Some(s), &rest[8..])
        }
        other => return Err(ConnectorError::Protocol(format!("invalid spilled subxid flag {other}"))),
    };
    if tail.len() < 4 {
        return Err(ConnectorError::Protocol("truncated spilled op_seq".into()));
    }
    let op_seq = u32::from_le_bytes(tail[..4].try_into().expect("4B"));
    Ok((subxid, op_seq, decode_staged_txn_op(&tail[4..])?))
}

impl VoqCoordinator {
    pub(crate) fn alloc_spill_id(&mut self) -> u64 {
        let id = self.next_spill_batch_id;
        self.next_spill_batch_id = self.next_spill_batch_id.saturating_add(1);
        id
    }

    pub(crate) fn ensure_staged_txn(&mut self, xid: u64, prior: PriorSafeMark) -> &mut StagedTxnEntry {
        self.staged_txns.entry(xid).or_insert_with(|| StagedTxnEntry {
            prior_safe: prior,
            active_subxid: None,
            aborted_subxids: BTreeSet::new(),
            next_op_seq: 1,
            buf: StagedTxnBuffer::InMemory { approx_bytes: 0, items: Vec::new() },
        })
    }

    fn largest_in_memory_txn_xid(&self) -> Option<u64> {
        self.staged_txns
            .iter()
            .filter_map(|(&xid, entry)| match &entry.buf {
                StagedTxnBuffer::InMemory { approx_bytes, .. } if *approx_bytes > 0 => {
                    Some((xid, *approx_bytes))
                }
                _ => None,
            })
            .max_by_key(|&(_, bytes)| bytes)
            .map(|(xid, _)| xid)
    }

    /// Spills an in-memory staged transaction `xid` to unbuffered scratch storage and decrements
    /// `total_staged_txn_bytes`.
    pub(crate) fn spill_in_memory_txn(&mut self, xid: u64) -> Result<(), ConnectorError> {
        let spill_id = self.alloc_spill_id();
        let Some(entry) = self.staged_txns.get_mut(&xid) else {
            return Ok(());
        };
        let StagedTxnBuffer::InMemory { approx_bytes, items } = &mut entry.buf else {
            return Ok(());
        };
        let freed = *approx_bytes;
        let mut seq = 0u64;
        for item in items.iter() {
            if item.subxid.is_some_and(|s| entry.aborted_subxids.contains(&s)) {
                continue;
            }
            let raw = encode_staged_txn_item(item.subxid, item.op_seq, &item.op)?;
            self.store.scratch_put(TXN_SPILL_OPERATOR_ID, &txn_key(spill_id, seq), &raw)?;
            seq += 1;
        }
        entry.buf = StagedTxnBuffer::Spilled { spill_id, count: seq };
        self.total_staged_txn_bytes = self.total_staged_txn_bytes.saturating_sub(freed);
        Ok(())
    }

    pub(crate) fn stage_txn_op(
        &mut self,
        xid: u64,
        op: StagedTxnOp,
        op_approx_bytes: usize,
    ) -> Result<(), ConnectorError> {
        let prior = self.last_safe_mark.clone();
        let _ = self.ensure_staged_txn(xid, prior);

        let already_spilled = matches!(
            self.staged_txns.get(&xid),
            Some(StagedTxnEntry { buf: StagedTxnBuffer::Spilled { .. }, .. })
        );
        if !already_spilled {
            while self.total_staged_txn_bytes.saturating_add(op_approx_bytes)
                > self.config.max_txn_mem_bytes
            {
                let Some(victim_xid) = self.largest_in_memory_txn_xid() else {
                    break;
                };
                self.spill_in_memory_txn(victim_xid)?;
            }
            if self.total_staged_txn_bytes.saturating_add(op_approx_bytes)
                > self.config.max_txn_mem_bytes
            {
                self.spill_in_memory_txn(xid)?;
            }
        }

        let entry = self.staged_txns.get_mut(&xid).expect("staged txn entry");
        let subxid = entry.active_subxid;
        let op_seq = entry.next_op_seq;
        entry.next_op_seq = entry.next_op_seq.saturating_add(1);
        match &mut entry.buf {
            StagedTxnBuffer::InMemory { approx_bytes, items } => {
                *approx_bytes = approx_bytes.saturating_add(op_approx_bytes);
                self.total_staged_txn_bytes =
                    self.total_staged_txn_bytes.saturating_add(op_approx_bytes);
                items.push(StagedTxnItem { subxid, op_seq, approx_bytes: op_approx_bytes, op });
            }
            StagedTxnBuffer::Spilled { spill_id, count } => {
                let raw = encode_staged_txn_item(subxid, op_seq, &op)?;
                self.store.scratch_put(TXN_SPILL_OPERATOR_ID, &txn_key(*spill_id, *count), &raw)?;
                *count += 1;
            }
        }
        Ok(())
    }

    /// Handles `ROLLBACK TO SAVEPOINT` (`SubAbort`): marks `subxid` aborted and eagerly drops
    /// in-memory items belonging to `subxid` (spilled items are filtered during commit pump).
    pub(crate) fn abort_subtxn(&mut self, xid: u64, subxid: u64) {
        let Some(entry) = self.staged_txns.get_mut(&xid) else {
            return;
        };
        entry.aborted_subxids.insert(subxid);
        if entry.active_subxid == Some(subxid) {
            entry.active_subxid = None;
        }
        if let StagedTxnBuffer::InMemory { approx_bytes, items } = &mut entry.buf {
            let mut freed = 0usize;
            items.retain(|it| {
                if it.subxid == Some(subxid) {
                    freed = freed.saturating_add(it.approx_bytes);
                    false
                } else {
                    true
                }
            });
            *approx_bytes = approx_bytes.saturating_sub(freed);
            self.total_staged_txn_bytes = self.total_staged_txn_bytes.saturating_sub(freed);
        }
    }

    pub(crate) fn cleanup_staged_entry(&mut self, entry: StagedTxnEntry) -> Result<(), ConnectorError> {
        match entry.buf {
            StagedTxnBuffer::InMemory { approx_bytes, .. } => {
                self.total_staged_txn_bytes = self.total_staged_txn_bytes.saturating_sub(approx_bytes);
                Ok(())
            }
            StagedTxnBuffer::Spilled { spill_id, count } => {
                delete_spill_keys_range(self.store.as_ref(), TXN_SPILL_OPERATOR_ID, spill_id, 0, count)
            }
        }
    }

    /// Spills a committed op sequence behind existing `pending_spilled_commits` to guarantee strict
    /// causal FIFO order across transactions and autocommit events.
    pub(crate) fn enqueue_pending_commit_ops(
        &mut self,
        commit_prior: PriorSafeMark,
        commit_cursor: OpaqueCursor,
        ops: Vec<(u32, StagedTxnOp)>,
        is_autocommit: bool,
    ) -> Result<(), ConnectorError> {
        let spill_id = self.alloc_spill_id();
        let total_ops = ops.len() as u64;
        for (idx, (op_seq, op)) in ops.iter().enumerate() {
            let raw = encode_staged_txn_item(None, *op_seq, op)?;
            self.store
                .scratch_put(TXN_SPILL_OPERATOR_ID, &txn_key(spill_id, idx as u64), &raw)?;
        }
        self.pending_spilled_commits.push_back(PendingSpilledCommit {
            spill_id,
            total_ops,
            next_seq: 0,
            commit_cursor,
            commit_prior,
            is_autocommit,
            aborted_subxids: BTreeSet::new(),
        });
        Ok(())
    }

    /// Pure read-only preview of [`Self::compute_global_min_cursor`] assuming the currently
    /// in-flight segments of `committed_tables` are atomically committed in this Window-2 save
    /// (still capping against all queued segments, spilled commits, staged txns, and sibling tables).
    pub(crate) fn preview_global_min_cursor_assuming_committed(
        &self,
        committed_tables: &[&TableId],
    ) -> Option<OpaqueCursor> {
        if !self.tables.values().any(|s| !matches!(s.state, TableVoqState::Quarantined { .. })) {
            return None;
        }
        let mut safe = self.last_safe_mark.clone();
        for tx in self.staged_txns.values() { safe = Self::cap_mark(safe, &tx.prior_safe); }
        for pending in &self.pending_spilled_commits { safe = Self::cap_mark(safe, &pending.commit_prior); }
        for (tid, slot) in &self.tables {
            if matches!(slot.state, TableVoqState::Quarantined { .. }) { continue; }
            if let TableVoqState::Backfilling { ref backfill_floor_prior, .. } = slot.state {
                safe = Self::cap_mark(safe, backfill_floor_prior);
            }
            if !committed_tables.contains(&tid) {
                if let Some(ref inf) = slot.inflight_prior_safe { safe = Self::cap_mark(safe, inf); }
            }
            if let Some(ref sp) = slot.oldest_spilled_prior_safe { safe = Self::cap_mark(safe, sp); }
            for it in &slot.queue { safe = Self::cap_mark(safe, &it.prior_safe); }
        }
        safe.map(|(_, c)| c.without_sub_seq())
    }
}
