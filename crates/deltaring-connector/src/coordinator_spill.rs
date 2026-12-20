//! Unbuffered Scratch-Space Spill Lifecycle & Causal FIFO Commit Draining for [`VoqCoordinator`].
//!
//! All transaction spills (`TXN_SPILL_OPERATOR_ID`) and async-DDL backlogs (`VOQ_BACKLOG_OPERATOR_ID`)
//! bypass `Mode B` transactional overlays via `StateStore::scratch_*`, keeping startup cleanup and
//! giant-transaction commit drains strictly O(page) in RAM with zero swallowed storage errors.

use std::collections::BTreeSet;

use deltaring_state::StateStore;

use crate::coordinator::{
    PerTableSlot, PriorSafeMark, QueuedSlotItem, SlotPayload, TableControlEvent, TableVoqSegment,
    TableVoqState, VoqCoordinator, TXN_SPILL_OPERATOR_ID, VOQ_BACKLOG_OPERATOR_ID,
};
use crate::coordinator_codec::{
    decode_spilled_voq_item, decode_spilled_voq_prior, decode_staged_txn_item,
    encode_spilled_voq_item, txn_key, voq_key, SpilledVoqPayload, StagedTxnOp,
};
use crate::model::{ChangelogBatch, ConnectorError, OpaqueCursor, TableId};

pub(crate) const SCRATCH_PAGE_KEYS: usize = 256;

/// Committed transaction (or causal-FIFO-queued autocommit) waiting to stream from scratch storage
/// into table VOQs in bounded byte chunks without materializing the full commit in RAM.
pub(crate) struct PendingSpilledCommit {
    pub(crate) spill_id: u64,
    pub(crate) total_ops: u64,
    pub(crate) next_seq: u64,
    pub(crate) commit_cursor: OpaqueCursor,
    pub(crate) commit_prior: PriorSafeMark,
    pub(crate) is_autocommit: bool,
    pub(crate) aborted_subxids: BTreeSet<u64>,
}

/// Deletes all residual scratch keys under `(vnode=0, op_id)` in bounded `256`-key pages.
pub(crate) fn purge_scratch_operator(
    store: &dyn StateStore,
    op_id: u16,
) -> Result<(), ConnectorError> {
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let page = store.scratch_scan_keys_page(op_id, &[], cursor.as_deref(), SCRATCH_PAGE_KEYS)?;
        if !page.keys.is_empty() {
            let refs: Vec<&[u8]> = page.keys.iter().map(Vec::as_slice).collect();
            store.scratch_delete_batch(op_id, &refs)?;
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    Ok(())
}

/// Deletes `txn_key(spill_id, seq)` for `seq in start_seq..end_seq` in `256`-key scratch batches.
pub(crate) fn delete_spill_keys_range(
    store: &dyn StateStore,
    op_id: u16,
    spill_id: u64,
    start_seq: u64,
    end_seq: u64,
) -> Result<(), ConnectorError> {
    let mut seq = start_seq;
    let mut buf: Vec<[u8; 16]> = Vec::with_capacity(SCRATCH_PAGE_KEYS);
    while seq < end_seq {
        buf.clear();
        while seq < end_seq && buf.len() < SCRATCH_PAGE_KEYS {
            buf.push(txn_key(spill_id, seq));
            seq += 1;
        }
        let refs: Vec<&[u8]> = buf.iter().map(|k| k.as_slice()).collect();
        store.scratch_delete_batch(op_id, &refs)?;
    }
    Ok(())
}

/// Purges all spilled VOQ backlog keys for `slot` in bounded `256`-key scratch batches.
pub(crate) fn purge_slot_spill_scratch(
    store: &dyn StateStore,
    slot: &mut PerTableSlot,
) -> Result<(), ConnectorError> {
    let mut buf: Vec<[u8; 12]> = Vec::with_capacity(SCRATCH_PAGE_KEYS);
    while slot.drained_spill_seq < slot.next_spill_seq {
        buf.clear();
        let batch_start = slot.drained_spill_seq;
        let mut seq = batch_start;
        while seq < slot.next_spill_seq && buf.len() < SCRATCH_PAGE_KEYS {
            buf.push(voq_key(slot.ord_id, seq));
            seq += 1;
        }
        let refs: Vec<&[u8]> = buf.iter().map(|k| k.as_slice()).collect();
        store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
        slot.drained_spill_seq = seq;
    }
    slot.drained_spill_seq = 0;
    slot.next_spill_seq = 0;
    slot.spilled_bytes = 0;
    slot.oldest_spilled_prior_safe = None;
    Ok(())
}

/// Replays spilled VOQ backlog items from unbuffered scratch storage into `slot.queue`,
/// stopping once decoded in-RAM payload bytes reach `max_bytes` (after at least 1 item) so
/// large backlogs never OOM the host.
pub(crate) fn drain_slot_spill_scratch_bounded(
    store: &dyn StateStore,
    slot: &mut PerTableSlot,
    max_bytes: usize,
) -> Result<usize, ConnectorError> {
    let mut replayed = 0usize;
    let mut drained_ram = 0usize;
    let mut del_keys: Vec<[u8; 12]> = Vec::with_capacity(SCRATCH_PAGE_KEYS);
    while slot.drained_spill_seq < slot.next_spill_seq {
        if replayed > 0 && drained_ram >= max_bytes {
            break;
        }
        let key = voq_key(slot.ord_id, slot.drained_spill_seq);
        if let Some(raw) = store.scratch_get(VOQ_BACKLOG_OPERATOR_ID, &key)? {
            let raw_len = raw.len();
            let (prior_safe, payload) = decode_spilled_voq_item(&raw)?;
            let (item_ram, item_payload) = match payload {
                SpilledVoqPayload::Data(cur, cb) => {
                    let mem = cb.batch.payload.get_array_memory_size().max(raw_len);
                    (mem, SlotPayload::Data(cur, *cb))
                }
                SpilledVoqPayload::Truncated(cur) => {
                    (raw_len.max(64), SlotPayload::Control(TableControlEvent::Truncated { cursor: cur }))
                }
                SpilledVoqPayload::SchemaChanged(new_spec, cur) => (
                    raw_len.max(256),
                    SlotPayload::Control(TableControlEvent::SchemaChanged { new_spec, cursor: cur }),
                ),
            };
            slot.queue.push_back(QueuedSlotItem { prior_safe, payload: item_payload });
            slot.spilled_bytes = slot.spilled_bytes.saturating_sub(raw_len);
            drained_ram = drained_ram.saturating_add(item_ram);
            del_keys.push(key);
            replayed += 1;
            if del_keys.len() >= SCRATCH_PAGE_KEYS {
                let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
                del_keys.clear();
            }
        }
        slot.drained_spill_seq += 1;
    }
    if !del_keys.is_empty() {
        let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
        store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
    }
    if slot.drained_spill_seq >= slot.next_spill_seq {
        (slot.drained_spill_seq, slot.next_spill_seq, slot.spilled_bytes, slot.oldest_spilled_prior_safe) = (0, 0, 0, None);
    } else if slot.next_spill_seq - slot.drained_spill_seq <= SCRATCH_PAGE_KEYS as u64 {
        let mut folded: Option<PriorSafeMark> = None;
        for seq in slot.drained_spill_seq..slot.next_spill_seq {
            if let Some(raw) = store.scratch_get(VOQ_BACKLOG_OPERATOR_ID, &voq_key(slot.ord_id, seq))? {
                VoqCoordinator::fold_opt_prior_mark(&mut folded, decode_spilled_voq_prior(&raw)?);
            }
        }
        slot.oldest_spilled_prior_safe = folded;
    }
    Ok(replayed)
}

/// Appends one VOQ backlog item to unbuffered scratch storage for a spilling or draining slot.
pub(crate) fn spill_voq_item_scratch(
    store: &dyn StateStore,
    slot: &mut PerTableSlot,
    prior: &PriorSafeMark,
    payload: &SpilledVoqPayload,
) -> Result<(), ConnectorError> {
    let raw = encode_spilled_voq_item(prior, payload)?;
    store.scratch_put(VOQ_BACKLOG_OPERATOR_ID, &voq_key(slot.ord_id, slot.next_spill_seq), &raw)?;
    slot.spilled_bytes = slot.spilled_bytes.saturating_add(raw.len());
    VoqCoordinator::fold_opt_prior_mark(&mut slot.oldest_spilled_prior_safe, prior.clone());
    slot.next_spill_seq += 1;
    Ok(())
}

/// Purges pre-truncate spilled `Data` frames while preserving spilled `SchemaChanged` barriers.
pub(crate) fn compact_spilled_for_truncate_scratch(
    store: &dyn StateStore,
    slot: &mut PerTableSlot,
) -> Result<(), ConnectorError> {
    let mut kept_ddls = Vec::new();
    let mut seq = slot.drained_spill_seq;
    while seq < slot.next_spill_seq {
        let key = voq_key(slot.ord_id, seq);
        if let Some(raw) = store.scratch_get(VOQ_BACKLOG_OPERATOR_ID, &key)? {
            let (p, item) = decode_spilled_voq_item(&raw)?;
            if matches!(item, SpilledVoqPayload::SchemaChanged(_, _)) {
                kept_ddls.push((p, item));
            }
        }
        seq += 1;
    }
    purge_slot_spill_scratch(store, slot)?;
    for (p, ddl) in kept_ddls {
        spill_voq_item_scratch(store, slot, &p, &ddl)?;
    }
    Ok(())
}

impl VoqCoordinator {
    /// Returns `true` while one or more spilled commits are waiting to stream into table VOQs.
    pub fn has_pending_spilled_commits(&self) -> bool {
        !self.pending_spilled_commits.is_empty()
    }

    /// Current aggregate in-RAM bytes across all open uncommitted transactions.
    pub fn total_staged_txn_bytes(&self) -> usize {
        self.total_staged_txn_bytes
    }

    /// Streams at least one (and up to `max_bytes` encoded bytes) of pending spilled commit ops
    /// from scratch storage into per-table VOQ slots in strict FIFO order, deleting consumed
    /// scratch keys and advancing `last_safe_mark` only when each spilled commit completes.
    pub fn pump_spilled_commits(&mut self, max_bytes: usize) -> Result<usize, ConnectorError> {
        let mut pumped_ops = 0usize;
        let mut pumped_bytes = 0usize;
        let mut del_keys: Vec<[u8; 16]> = Vec::new();

        while let Some(front) = self.pending_spilled_commits.front() {
            if front.next_seq >= front.total_ops {
                if !del_keys.is_empty() {
                    let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                    self.store.scratch_delete_batch(TXN_SPILL_OPERATOR_ID, &refs)?;
                    del_keys.clear();
                }
                let done = self.pending_spilled_commits.pop_front().expect("front");
                self.advance_safe_mark(&done.commit_cursor);
                continue;
            }
            if pumped_ops > 0 && pumped_bytes >= max_bytes {
                break;
            }
            let spill_id = front.spill_id;
            let seq = front.next_seq;
            let commit_cursor = front.commit_cursor.clone();
            let commit_prior = front.commit_prior.clone();
            let is_autocommit = front.is_autocommit;

            let key = txn_key(spill_id, seq);
            if let Some(raw) = self.store.scratch_get(TXN_SPILL_OPERATOR_ID, &key)? {
                let encoded_len = raw.len();
                let (subxid, op) = decode_staged_txn_item(&raw)?;
                let is_aborted_sub = subxid.is_some_and(|s| front.aborted_subxids.contains(&s));
                if !is_aborted_sub {
                    let op_ram_bytes = match &op {
                        StagedTxnOp::Data { batch, .. } => {
                            batch.batch.payload.get_array_memory_size().max(encoded_len)
                        }
                        StagedTxnOp::Truncate { tables } => (tables.len() * 64).max(encoded_len),
                        StagedTxnOp::SchemaChanged { .. } => encoded_len.max(256),
                    };
                    let op_cur = if is_autocommit {
                        commit_cursor
                    } else {
                        commit_cursor.with_sub_seq(u32::try_from(seq + 1).unwrap_or(u32::MAX))
                    };
                    self.dispatch_committed_op(op, commit_prior, op_cur)?;
                    pumped_ops += 1;
                    pumped_bytes = pumped_bytes.saturating_add(op_ram_bytes);
                }
                del_keys.push(key);
                if del_keys.len() >= SCRATCH_PAGE_KEYS {
                    let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                    self.store.scratch_delete_batch(TXN_SPILL_OPERATOR_ID, &refs)?;
                    del_keys.clear();
                }
            }
            if let Some(f) = self.pending_spilled_commits.front_mut() {
                f.next_seq = seq + 1;
                if f.next_seq >= f.total_ops {
                    if !del_keys.is_empty() {
                        let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                        self.store.scratch_delete_batch(TXN_SPILL_OPERATOR_ID, &refs)?;
                        del_keys.clear();
                    }
                    let done = self.pending_spilled_commits.pop_front().expect("front");
                    self.advance_safe_mark(&done.commit_cursor);
                }
            }
        }
        if !del_keys.is_empty() {
            let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
            self.store.scratch_delete_batch(TXN_SPILL_OPERATOR_ID, &refs)?;
        }
        Ok(pumped_ops)
    }

    /// Drains all pre-DDL segments (`Data` and `Control`, incl. scratch backlog) in causal order
    /// and enters `DdlBacklogSpilling`; rejects while `Backfilling` so low-fence state is preserved.
    pub fn begin_async_ddl_all_segments(&mut self, table: &TableId) -> Result<Vec<TableVoqSegment>, ConnectorError> {
        let slot = self.tables.get_mut(table).ok_or_else(|| ConnectorError::InvalidInput(format!("unregistered table '{table}'")))?;
        if matches!(slot.state, TableVoqState::Backfilling { .. }) {
            return Err(ConnectorError::PreflightRejected(format!(
                "cannot begin async DDL for '{table}' while table is Backfilling"
            )));
        }
        if matches!(slot.state, TableVoqState::Quarantined { .. } | TableVoqState::DdlBacklogSpilling) {
            return Ok(Vec::new());
        }
        while slot.drained_spill_seq < slot.next_spill_seq {
            drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, usize::MAX)?;
        }
        let mut segs = Vec::new();
        while let Some(first) = slot.queue.pop_front() {
            Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, first.prior_safe);
            match first.payload {
                SlotPayload::Control(ev) => segs.push(TableVoqSegment::Control(ev)),
                SlotPayload::Data(c0, b0) => {
                    let mut run = vec![(c0, b0)];
                    while matches!(slot.queue.front(), Some(it) if matches!(it.payload, SlotPayload::Data(_, _))) {
                        if let Some(QueuedSlotItem { prior_safe, payload: SlotPayload::Data(c, b) }) = slot.queue.pop_front() {
                            Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, prior_safe);
                            run.push((c, b));
                        }
                    }
                    segs.push(TableVoqSegment::Data(run));
                }
            }
        }
        slot.state = TableVoqState::DdlBacklogSpilling;
        Ok(segs)
    }

    pub fn begin_async_ddl(&mut self, table: &TableId) -> Result<Vec<(OpaqueCursor, ChangelogBatch)>, ConnectorError> {
        let slot = self.tables.get_mut(table).ok_or_else(|| ConnectorError::InvalidInput(format!("unregistered table '{table}'")))?;
        if matches!(slot.state, TableVoqState::Backfilling { .. }) {
            return Err(ConnectorError::PreflightRejected(format!(
                "cannot begin async DDL for '{table}' while table is Backfilling"
            )));
        }
        if matches!(slot.state, TableVoqState::Quarantined { .. } | TableVoqState::DdlBacklogSpilling) {
            return Ok(Vec::new());
        }
        while slot.drained_spill_seq < slot.next_spill_seq {
            drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, usize::MAX)?;
        }
        if slot.queue.iter().any(|it| matches!(it.payload, SlotPayload::Control(_))) {
            return Err(ConnectorError::Protocol("queued control barrier requires begin_async_ddl_all_segments".into()));
        }
        let mut pre_ddl = Vec::new();
        while let Some(it) = slot.queue.pop_front() {
            Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, it.prior_safe);
            if let SlotPayload::Data(c, b) = it.payload { pre_ddl.push((c, b)); }
        }
        slot.state = TableVoqState::DdlBacklogSpilling;
        Ok(pre_ddl)
    }

    pub fn cancel_async_ddl(&mut self, table: &TableId, pre_segs: Vec<TableVoqSegment>) -> Result<(), ConnectorError> {
        self.finish_async_ddl(table)?;
        let prior = self.take_requeue_prior(table);
        for seg in pre_segs.into_iter().rev() {
            self.requeue_segment_front_with_prior(table, seg, prior.clone());
        }
        Ok(())
    }

    pub fn begin_table_backfill(&mut self, table: &TableId, low_fence: OpaqueCursor) -> Result<(), ConnectorError> {
        let seq = self.next_ingest_seq;
        self.next_ingest_seq = self.next_ingest_seq.saturating_add(1);
        let slot = self.tables.get_mut(table).ok_or_else(|| ConnectorError::InvalidInput(format!("unregistered table '{table}'")))?;
        slot.queue.clear();
        slot.inflight_prior_safe = None;
        Self::purge_slot_spill(self.store.as_ref(), slot)?;
        let floor = Some((seq, low_fence.without_sub_seq()));
        slot.committed_cursor = Some(low_fence.clone());
        slot.state = TableVoqState::Backfilling { low_fence, backfill_floor_prior: floor };
        if !self.has_ingested {
            if let Some(floor_cur) = self.compute_registered_floor() {
                self.last_safe_mark = Some((1, floor_cur));
            }
        }
        Ok(())
    }

    pub fn finish_table_backfill(&mut self, table: &TableId) -> Result<usize, ConnectorError> {
        self.finish_async_ddl(table)
    }

    pub fn finish_async_ddl(&mut self, table: &TableId) -> Result<usize, ConnectorError> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let slot = self.tables.get_mut(table).ok_or_else(|| ConnectorError::InvalidInput(format!("unregistered table '{table}'")))?;
        let n = drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget)?;
        slot.state = TableVoqState::ActiveInMemory;
        Ok(n)
    }
}
