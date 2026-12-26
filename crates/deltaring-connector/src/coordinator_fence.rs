//! Fenced Epoch Capped Popping & Bounded Spill Pumping for [`VoqCoordinator`]
//! (`deltaring-connector::coordinator_fence`).

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::VecDeque;

use deltaring_state::StateStore;

use crate::coordinator::{
    PerTableSlot, PriorSafeMark, QueuedSlotItem, SlotPayload, TableControlEvent, TableVoqSegment,
    TableVoqState, VoqCoordinator, VOQ_BACKLOG_OPERATOR_ID,
};
use crate::coordinator_codec::{
    decode_spilled_voq_item, decode_spilled_voq_prior, voq_key, SpilledVoqPayload,
};
use crate::coordinator_spill::{drain_slot_spill_scratch_bounded, SCRATCH_PAGE_KEYS};
use crate::model::{ChangelogBatch, ConnectorError, OpaqueCursor, TableId};

/// Outcome of popping the next causally bounded VOQ segment under an optional `InFlightEpochFence`.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum CappedPopOutcome {
    /// No segment is currently ready (slot inactive, empty, or waiting for fence upper cursor).
    Empty,
    /// Next contiguous data run (capped at `max_cursor`) or control barrier.
    Segment(TableVoqSegment),
    /// The front queued item already strictly exceeds `max_cursor` (`c0 > cap`); the caller MUST
    /// clear the passed fence, advance `table_epochs`, invalidate C1, persist checkpoint, and
    /// re-pop uncapped without popping `c0` under the stale fenced epoch.
    FencePassed,
}

pub(crate) fn refresh_slot_spilled_prior(
    store: &dyn StateStore,
    slot: &mut PerTableSlot,
) -> Result<(), ConnectorError> {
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
    Ok(())
}

fn queue_item_ram_bytes(it: &QueuedSlotItem) -> usize {
    match &it.payload {
        SlotPayload::Data(_, cb) => cb.batch.payload.get_array_memory_size().max(64),
        SlotPayload::Control(TableControlEvent::Truncated { .. }) => 64,
        SlotPayload::Control(TableControlEvent::SchemaChanged { .. }) => 256,
    }
}

fn cursor_matches_cap(c: &OpaqueCursor, cap: &OpaqueCursor) -> bool {
    c == cap || c.compare_monotonic(cap) == Some(Ordering::Equal)
}

fn cap_status_in_queue(q: &VecDeque<QueuedSlotItem>, cap: &OpaqueCursor) -> (bool, bool) {
    let exact_cap_in_run = q
        .iter()
        .take_while(|it| matches!(it.payload, SlotPayload::Data(_, _)))
        .any(|it| matches!(&it.payload, SlotPayload::Data(c, _) if cursor_matches_cap(c, cap)));
    let cap_ready = exact_cap_in_run
        || q.iter().any(|it| match &it.payload {
            SlotPayload::Data(c, _) => {
                matches!(c.compare_monotonic(cap), Some(Ordering::Greater | Ordering::Equal))
            }
            SlotPayload::Control(_) => true,
        });
    (exact_cap_in_run, cap_ready)
}

impl VoqCoordinator {
    /// Drains ready data batches for `table`, propagating any scratch-spill decode/IO errors.
    pub fn try_drain_ready_batches(
        &mut self,
        table: &TableId,
    ) -> Result<Vec<(OpaqueCursor, ChangelogBatch)>, ConnectorError> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let Some(slot) = self.tables.get_mut(table) else {
            return Ok(Vec::new());
        };
        if slot.state != TableVoqState::ActiveInMemory {
            return Ok(Vec::new());
        }
        if slot.queue.is_empty() && slot.drained_spill_seq < slot.next_spill_seq {
            drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget)?;
        }
        let (mut out, mut kept) = (Vec::new(), VecDeque::new());
        for it in slot.queue.drain(..) {
            match it.payload {
                SlotPayload::Data(c, b) => {
                    Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, it.prior_safe);
                    out.push((c, b));
                }
                ctrl => kept.push_back(QueuedSlotItem { prior_safe: it.prior_safe, payload: ctrl }),
            }
        }
        slot.queue = kept;
        Ok(out)
    }

    /// Pumps spilled VOQ backlog items into `slot.queue` until `cap` (or a `Control` barrier)
    /// enters `slot.queue` or the backlog drains, strictly bounded by `self.max_backfill_spill_bytes`.
    pub(crate) fn pump_table_spill_backlog_until_cap(
        &mut self,
        table: &TableId,
        cap: &OpaqueCursor,
    ) -> Result<usize, ConnectorError> {
        let max_ram = self.max_backfill_spill_bytes.max(1);
        let Some(slot) = self.tables.get_mut(table) else {
            return Ok(0);
        };
        if slot.state != TableVoqState::ActiveInMemory
            || slot.drained_spill_seq >= slot.next_spill_seq
        {
            return Ok(0);
        }
        let mut queued_ram: usize = slot.queue.iter().map(queue_item_ram_bytes).sum();
        let mut replayed = 0usize;
        let mut del_keys: Vec<[u8; 12]> = Vec::with_capacity(SCRATCH_PAGE_KEYS);

        while slot.drained_spill_seq < slot.next_spill_seq {
            if cap_status_in_queue(&slot.queue, cap).1 {
                break;
            }
            let key = voq_key(slot.ord_id, slot.drained_spill_seq);
            if let Some(raw) = self.store.scratch_get(VOQ_BACKLOG_OPERATOR_ID, &key)? {
                let raw_len = raw.len();
                let (prior_safe, payload) = decode_spilled_voq_item(&raw)?;
                let (item_ram, item_payload) = match payload {
                    SpilledVoqPayload::Data(cur, cb) => {
                        let mem = cb.batch.payload.get_array_memory_size().max(raw_len);
                        (mem, SlotPayload::Data(cur, *cb))
                    }
                    SpilledVoqPayload::Truncated(cur) => (
                        raw_len.max(64),
                        SlotPayload::Control(TableControlEvent::Truncated { cursor: cur }),
                    ),
                    SpilledVoqPayload::SchemaChanged(new_spec, cur) => (
                        raw_len.max(256),
                        SlotPayload::Control(TableControlEvent::SchemaChanged {
                            new_spec,
                            cursor: cur,
                        }),
                    ),
                };
                if !slot.queue.is_empty() && queued_ram.saturating_add(item_ram) > max_ram {
                    if !del_keys.is_empty() {
                        let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                        self.store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
                    }
                    refresh_slot_spilled_prior(self.store.as_ref(), slot)?;
                    return Err(ConnectorError::Protocol(format!(
                        "fenced spill backlog for table '{table}' exceeded max_backfill_spill_bytes ({max_ram}) before reaching fence cursor"
                    )));
                }
                slot.queue.push_back(QueuedSlotItem { prior_safe, payload: item_payload });
                slot.spilled_bytes = slot.spilled_bytes.saturating_sub(raw_len);
                queued_ram = queued_ram.saturating_add(item_ram);
                del_keys.push(key);
                replayed += 1;
                if del_keys.len() >= SCRATCH_PAGE_KEYS {
                    let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
                    self.store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
                    del_keys.clear();
                }
            }
            slot.drained_spill_seq += 1;
        }
        if !del_keys.is_empty() {
            let refs: Vec<&[u8]> = del_keys.iter().map(|k| k.as_slice()).collect();
            self.store.scratch_delete_batch(VOQ_BACKLOG_OPERATOR_ID, &refs)?;
        }
        refresh_slot_spilled_prior(self.store.as_ref(), slot)?;
        Ok(replayed)
    }

    /// Pops the next segment for `table`, enforcing `max_cursor` fence semantics without overshoot
    /// and pumping multi-page spilled backlogs within `max_backfill_spill_bytes`.
    pub fn pop_next_segment_capped(
        &mut self,
        table: &TableId,
        max_cursor: Option<&OpaqueCursor>,
    ) -> Result<CappedPopOutcome, ConnectorError> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let Some(slot) = self.tables.get_mut(table) else {
            return Ok(CappedPopOutcome::Empty);
        };
        if slot.state != TableVoqState::ActiveInMemory {
            return Ok(CappedPopOutcome::Empty);
        }
        if slot.queue.is_empty() && slot.drained_spill_seq < slot.next_spill_seq {
            drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget)?;
        }
        let Some(front) = slot.queue.front() else {
            return Ok(CappedPopOutcome::Empty);
        };
        if let Some(cap) = max_cursor {
            let front_cur = match &front.payload {
                SlotPayload::Data(c0, _) => c0,
                SlotPayload::Control(
                    TableControlEvent::Truncated { cursor }
                    | TableControlEvent::SchemaChanged { cursor, .. },
                ) => cursor,
            };
            if matches!(front_cur.compare_monotonic(cap), Some(Ordering::Greater)) {
                return Ok(CappedPopOutcome::FencePassed);
            }
        }

        let mut exact_cap_in_run = false;
        if let Some(cap) = max_cursor {
            if matches!(slot.queue.front(), Some(QueuedSlotItem { payload: SlotPayload::Data(_, _), .. })) {
                let (mut exact, mut cap_ready) = cap_status_in_queue(&slot.queue, cap);
                if !cap_ready && slot.drained_spill_seq < slot.next_spill_seq {
                    self.pump_table_spill_backlog_until_cap(table, cap)?;
                    let slot = self.tables.get(table).expect("slot");
                    (exact, cap_ready) = cap_status_in_queue(&slot.queue, cap);
                }
                if !cap_ready {
                    return Ok(CappedPopOutcome::Empty);
                }
                exact_cap_in_run = exact;
            }
        }

        let slot = self.tables.get_mut(table).expect("slot");
        let Some(first) = slot.queue.pop_front() else {
            return Ok(CappedPopOutcome::Empty);
        };
        Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, first.prior_safe);
        match first.payload {
            SlotPayload::Control(ev) => Ok(CappedPopOutcome::Segment(TableVoqSegment::Control(ev))),
            SlotPayload::Data(c0, b0) => {
                let mut hit_cap = max_cursor.is_some_and(|cap| cursor_matches_cap(&c0, cap));
                let mut run = vec![(c0, b0)];
                while !hit_cap {
                    let take = match slot.queue.front() {
                        Some(QueuedSlotItem { payload: SlotPayload::Data(c, _), .. }) => match max_cursor {
                            None => true,
                            Some(cap) => {
                                exact_cap_in_run
                                    || cursor_matches_cap(c, cap)
                                    || matches!(c.compare_monotonic(cap), Some(Ordering::Less))
                            }
                        },
                        _ => false,
                    };
                    if !take {
                        break;
                    }
                    if let Some(QueuedSlotItem {
                        prior_safe,
                        payload: SlotPayload::Data(c, b),
                    }) = slot.queue.pop_front()
                    {
                        Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, prior_safe);
                        if max_cursor.is_some_and(|cap| cursor_matches_cap(&c, cap)) {
                            hit_cap = true;
                        }
                        run.push((c, b));
                    }
                }
                Ok(CappedPopOutcome::Segment(TableVoqSegment::Data(run)))
            }
        }
    }
}
