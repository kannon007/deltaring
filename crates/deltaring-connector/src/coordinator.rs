//! Switch-ASIC VOQ (Virtual Output Queue) Coordinator, Async Per-Table DDL Backlog,
//! and Safe Global Watermark Lattice (`deltaring-connector::coordinator`).

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use deltaring_state::StateStore;

use crate::coordinator_codec::StagedTxnItem;
use crate::coordinator_spill::{
    drain_slot_spill_scratch_bounded, purge_scratch_operator, purge_slot_spill_scratch,
    PendingSpilledCommit,
};
use crate::model::{ChangelogBatch, ConnectorError, OpaqueCursor, TableId, TableSpec};

pub(crate) const TXN_SPILL_OPERATOR_ID: u16 = 0xFF01;
pub(crate) const VOQ_BACKLOG_OPERATOR_ID: u16 = 0xFF02;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableVoqState {
    ActiveInMemory,
    DdlBacklogSpilling,
    Backfilling {
        low_fence: OpaqueCursor,
        backfill_floor_prior: PriorSafeMark,
    },
    Quarantined { reason: String, quarantined_at: Option<OpaqueCursor> },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableControlEvent {
    Truncated { cursor: OpaqueCursor },
    SchemaChanged { new_spec: TableSpec, cursor: OpaqueCursor },
}
#[derive(Clone, Debug)]
pub enum TableVoqSegment {
    Data(Vec<(OpaqueCursor, ChangelogBatch)>),
    Control(TableControlEvent),
}
pub(crate) type PriorSafeMark = Option<(u64, OpaqueCursor)>;

#[derive(Clone, Debug)]
pub(crate) enum SlotPayload {
    Data(OpaqueCursor, ChangelogBatch),
    Control(TableControlEvent),
}

#[derive(Clone, Debug)]
pub(crate) struct QueuedSlotItem {
    pub(crate) prior_safe: PriorSafeMark,
    pub(crate) payload: SlotPayload,
}

#[derive(Clone, Debug)]
pub struct VoqConfig {
    pub max_txn_mem_bytes: usize,
    pub max_consecutive_table_errors: u32,
}

impl Default for VoqConfig {
    fn default() -> Self { Self { max_txn_mem_bytes: 64 * 1024 * 1024, max_consecutive_table_errors: 3 } }
}

pub(crate) struct PerTableSlot {
    pub(crate) ord_id: u32,
    pub(crate) state: TableVoqState,
    pub(crate) committed_cursor: Option<OpaqueCursor>,
    pub(crate) consecutive_errors: u32,
    pub(crate) queue: VecDeque<QueuedSlotItem>,
    pub(crate) inflight_prior_safe: Option<PriorSafeMark>,
    pub(crate) oldest_spilled_prior_safe: Option<PriorSafeMark>,
    pub(crate) next_spill_seq: u64,
    pub(crate) drained_spill_seq: u64,
    pub(crate) spilled_bytes: usize,
}

pub(crate) enum StagedTxnBuffer {
    InMemory { approx_bytes: usize, items: Vec<StagedTxnItem> },
    Spilled { spill_id: u64, count: u64 },
}

pub(crate) struct StagedTxnEntry {
    pub(crate) prior_safe: PriorSafeMark,
    pub(crate) active_subxid: Option<u64>,
    pub(crate) aborted_subxids: BTreeSet<u64>,
    pub(crate) buf: StagedTxnBuffer,
}

pub struct VoqCoordinator {
    pub(crate) config: VoqConfig,
    pub(crate) store: Arc<dyn StateStore>,
    pub(crate) tables: BTreeMap<TableId, PerTableSlot>,
    pub(crate) next_table_ord: u32,
    pub(crate) staged_txns: BTreeMap<u64, StagedTxnEntry>,
    pub(crate) total_staged_txn_bytes: usize,
    pub(crate) next_spill_batch_id: u64,
    pub(crate) pending_spilled_commits: VecDeque<PendingSpilledCommit>,
    pub(crate) next_ingest_seq: u64,
    pub(crate) has_ingested: bool,
    pub(crate) initial_safe_cursor: Option<OpaqueCursor>,
    pub(crate) last_safe_mark: PriorSafeMark,
    pub(crate) max_backfill_spill_bytes: usize,
}

impl VoqCoordinator {
    pub fn new(config: VoqConfig, store: Arc<dyn StateStore>) -> Result<Self, ConnectorError> {
        for op_id in [TXN_SPILL_OPERATOR_ID, VOQ_BACKLOG_OPERATOR_ID] {
            purge_scratch_operator(store.as_ref(), op_id)?;
        }
        let max_bf = config.max_txn_mem_bytes.saturating_mul(4).max(64 * 1024 * 1024);
        Ok(Self {
            config,
            store,
            tables: BTreeMap::new(),
            next_table_ord: 1,
            staged_txns: BTreeMap::new(),
            total_staged_txn_bytes: 0,
            next_spill_batch_id: 1,
            pending_spilled_commits: VecDeque::new(),
            next_ingest_seq: 2,
            has_ingested: false,
            initial_safe_cursor: None,
            last_safe_mark: None,
            max_backfill_spill_bytes: max_bf,
        })
    }

    pub fn with_max_backfill_spill_bytes(mut self, bytes: usize) -> Self {
        self.max_backfill_spill_bytes = bytes.max(1);
        self
    }

    pub fn set_initial_safe_cursor(&mut self, cursor: Option<OpaqueCursor>) {
        self.initial_safe_cursor = cursor.map(|c| c.without_sub_seq());
        if !self.has_ingested {
            self.last_safe_mark = self.compute_registered_floor().map(|c| (1, c));
        }
    }

    pub fn register_table(&mut self, table: TableId, committed_cursor: Option<OpaqueCursor>) {
        let ord = self.next_table_ord;
        self.next_table_ord = self.next_table_ord.saturating_add(1);
        self.tables.entry(table).or_insert(PerTableSlot {
            ord_id: ord, state: TableVoqState::ActiveInMemory, committed_cursor,
            consecutive_errors: 0, queue: VecDeque::new(), inflight_prior_safe: None,
            oldest_spilled_prior_safe: None, next_spill_seq: 0, drained_spill_seq: 0, spilled_bytes: 0,
        });
        if !self.has_ingested {
            self.last_safe_mark = self.compute_registered_floor().map(|c| (1, c));
        }
    }

    /// Unregisters a cleanly drained table on `SIGHUP` table-filter reload, purging any scratch spill.
    pub fn unregister_table(&mut self, table: &TableId) -> Result<(), ConnectorError> {
        if let Some(mut slot) = self.tables.remove(table) {
            slot.queue.clear();
            slot.inflight_prior_safe = None;
            Self::purge_slot_spill(self.store.as_ref(), &mut slot)?;
        }
        Ok(())
    }

    pub(crate) fn compute_registered_floor(&self) -> Option<OpaqueCursor> {
        let mut min_cur = self.initial_safe_cursor.clone();
        let mut active_cnt = 0usize;
        let mut missing_unseeded = false;
        for slot in self.tables.values() {
            if matches!(slot.state, TableVoqState::Quarantined { .. }) { continue; }
            active_cnt += 1;
            let raw_opt = match &slot.state {
                TableVoqState::Backfilling { low_fence, .. } => Some(low_fence),
                _ => slot.committed_cursor.as_ref(),
            };
            let Some(raw_cur) = raw_opt else {
                if self.initial_safe_cursor.is_none() { missing_unseeded = true; }
                continue;
            };
            let cur = raw_cur.without_sub_seq();
            min_cur = Some(match min_cur {
                None => cur,
                Some(prev) if prev == cur => prev,
                Some(prev) => if cur.compare_monotonic(&prev)? == Ordering::Less { cur } else { prev },
            });
        }
        if (active_cnt == 0 && self.initial_safe_cursor.is_none()) || missing_unseeded { None } else { min_cur }
    }

    pub fn restore_quarantined(&mut self, table: &TableId, reason: impl Into<String>) -> Result<(), ConnectorError> {
        if let Some(slot) = self.tables.get_mut(table) {
            slot.queue.clear();
            slot.inflight_prior_safe = None;
            Self::purge_slot_spill(self.store.as_ref(), slot)?;
            slot.state = TableVoqState::Quarantined { reason: reason.into(), quarantined_at: slot.committed_cursor.clone() };
        }
        if !self.has_ingested {
            self.last_safe_mark = self.compute_registered_floor().map(|c| (1, c));
        }
        Ok(())
    }

    pub fn table_state(&self, table: &TableId) -> Option<&TableVoqState> { self.tables.get(table).map(|s| &s.state) }
    pub fn table_committed_cursor(&self, table: &TableId) -> Option<&OpaqueCursor> {
        self.tables.get(table).and_then(|s| s.committed_cursor.as_ref())
    }

    pub(crate) fn purge_slot_spill(store: &dyn StateStore, slot: &mut PerTableSlot) -> Result<(), ConnectorError> {
        purge_slot_spill_scratch(store, slot)
    }

    pub fn record_table_error(&mut self, table: &TableId, reason: impl Into<String>) -> Result<bool, ConnectorError> {
        let Some(slot) = self.tables.get_mut(table) else { return Ok(false); };
        slot.consecutive_errors = slot.consecutive_errors.saturating_add(1);
        if slot.consecutive_errors < self.config.max_consecutive_table_errors { return Ok(false); }
        slot.queue.clear();
        slot.inflight_prior_safe = None;
        Self::purge_slot_spill(self.store.as_ref(), slot)?;
        slot.state = TableVoqState::Quarantined { reason: reason.into(), quarantined_at: slot.committed_cursor.clone() };
        Ok(true)
    }

    pub fn mark_table_committed(&mut self, table: &TableId, cursor: OpaqueCursor) {
        if let Some(slot) = self.tables.get_mut(table) {
            slot.consecutive_errors = 0;
            slot.committed_cursor = Some(cursor);
            slot.inflight_prior_safe = None;
        }
    }

    pub(crate) fn cap_mark(acc: PriorSafeMark, bound: &PriorSafeMark) -> PriorSafeMark {
        let (a_seq, a_cur) = acc?;
        let (b_seq, b_cur) = bound.as_ref()?;
        if a_seq != *b_seq && a_seq != 0 && *b_seq != 0 {
            return Some(if *b_seq < a_seq { (*b_seq, b_cur.clone()) } else { (a_seq, a_cur) });
        }
        if a_cur == *b_cur { return Some((a_seq.min(*b_seq), a_cur)); }
        match b_cur.compare_monotonic(&a_cur) {
            Some(Ordering::Less) => Some((*b_seq, b_cur.clone())),
            Some(_) => Some((a_seq, a_cur)),
            None => None,
        }
    }

    pub(crate) fn fold_opt_prior_mark(slot_opt: &mut Option<PriorSafeMark>, mark: PriorSafeMark) {
        *slot_opt = Some(match slot_opt.take() { None => mark, Some(prev) => Self::cap_mark(prev, &mark) });
    }

    pub fn compute_global_min_cursor(&self) -> Option<OpaqueCursor> {
        if !self.tables.values().any(|s| !matches!(s.state, TableVoqState::Quarantined { .. })) {
            return None;
        }
        let mut safe = self.last_safe_mark.clone();
        for tx in self.staged_txns.values() { safe = Self::cap_mark(safe, &tx.prior_safe); }
        for pending in &self.pending_spilled_commits { safe = Self::cap_mark(safe, &pending.commit_prior); }
        for slot in self.tables.values() {
            if matches!(slot.state, TableVoqState::Quarantined { .. }) { continue; }
            if let TableVoqState::Backfilling { ref backfill_floor_prior, .. } = slot.state {
                safe = Self::cap_mark(safe, backfill_floor_prior);
            }
            if let Some(ref inf) = slot.inflight_prior_safe { safe = Self::cap_mark(safe, inf); }
            if let Some(ref sp) = slot.oldest_spilled_prior_safe { safe = Self::cap_mark(safe, sp); }
            for it in &slot.queue { safe = Self::cap_mark(safe, &it.prior_safe); }
        }
        safe.map(|(_, c)| c.without_sub_seq())
    }

    pub fn drain_ready_batches(&mut self, table: &TableId) -> Vec<(OpaqueCursor, ChangelogBatch)> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let Some(slot) = self.tables.get_mut(table) else { return Vec::new(); };
        if slot.state != TableVoqState::ActiveInMemory { return Vec::new(); }
        if slot.queue.is_empty() && slot.drained_spill_seq < slot.next_spill_seq {
            let _ = drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget);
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
        out
    }

    pub fn drain_control_events(&mut self, table: &TableId) -> Vec<TableControlEvent> {
        let Some(slot) = self.tables.get_mut(table) else { return Vec::new(); };
        if slot.state != TableVoqState::ActiveInMemory { return Vec::new(); }
        let (mut out, mut kept) = (Vec::new(), VecDeque::new());
        for it in slot.queue.drain(..) {
            match it.payload {
                SlotPayload::Control(ev) => {
                    Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, it.prior_safe);
                    out.push(ev);
                }
                data => kept.push_back(QueuedSlotItem { prior_safe: it.prior_safe, payload: data }),
            }
        }
        slot.queue = kept;
        out
    }

    pub fn pop_next_segment(&mut self, table: &TableId) -> Option<TableVoqSegment> { self.pop_next_segment_capped(table, None) }

    pub fn pop_next_segment_capped(&mut self, table: &TableId, max_cursor: Option<&OpaqueCursor>) -> Option<TableVoqSegment> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let slot = self.tables.get_mut(table)?;
        if slot.state != TableVoqState::ActiveInMemory { return None; }
        if slot.queue.is_empty() && slot.drained_spill_seq < slot.next_spill_seq {
            let _ = drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget);
        }
        let mut exact_cap_in_run = false;
        if let (Some(cap), Some(QueuedSlotItem { payload: SlotPayload::Data(_, _), .. })) = (max_cursor, slot.queue.front()) {
            exact_cap_in_run = slot.queue.iter()
                .take_while(|it| matches!(it.payload, SlotPayload::Data(_, _)))
                .any(|it| matches!(&it.payload, SlotPayload::Data(c, _) if c == cap));
            let cap_ready = exact_cap_in_run || slot.queue.iter().any(|it| match &it.payload {
                SlotPayload::Data(c, _) => matches!(c.compare_monotonic(cap), Some(Ordering::Greater | Ordering::Equal)),
                SlotPayload::Control(_) => true,
            });
            if !cap_ready { return None; }
        }
        let first = slot.queue.pop_front()?;
        Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, first.prior_safe);
        match first.payload {
            SlotPayload::Control(ev) => Some(TableVoqSegment::Control(ev)),
            SlotPayload::Data(c0, b0) => {
                let mut hit_cap = max_cursor.is_some_and(|cap| &c0 == cap);
                let mut run = vec![(c0, b0)];
                while !hit_cap {
                    let take = match slot.queue.front() {
                        Some(QueuedSlotItem { payload: SlotPayload::Data(c, _), .. }) => match max_cursor {
                            None => true,
                            Some(cap) => exact_cap_in_run || c == cap || matches!(c.compare_monotonic(cap), Some(Ordering::Less | Ordering::Equal)),
                        },
                        _ => false,
                    };
                    if !take { break; }
                    if let Some(QueuedSlotItem { prior_safe, payload: SlotPayload::Data(c, b) }) = slot.queue.pop_front() {
                        Self::fold_opt_prior_mark(&mut slot.inflight_prior_safe, prior_safe);
                        if max_cursor.is_some_and(|cap| &c == cap) { hit_cap = true; }
                        run.push((c, b));
                    }
                }
                Some(TableVoqSegment::Data(run))
            }
        }
    }

    pub(crate) fn requeue_segment_front_with_prior(&mut self, table: &TableId, seg: TableVoqSegment, prior: PriorSafeMark) {
        let Some(slot) = self.tables.get_mut(table) else { return; };
        if matches!(slot.state, TableVoqState::Quarantined { .. }) { return; }
        match seg {
            TableVoqSegment::Control(ev) => slot.queue.push_front(QueuedSlotItem { prior_safe: prior, payload: SlotPayload::Control(ev) }),
            TableVoqSegment::Data(items) => for (c, b) in items.into_iter().rev() {
                slot.queue.push_front(QueuedSlotItem { prior_safe: prior.clone(), payload: SlotPayload::Data(c, b) });
            },
        }
    }

    pub(crate) fn take_requeue_prior(&mut self, table: &TableId) -> PriorSafeMark {
        let slot = self.tables.get_mut(table)?;
        if matches!(slot.state, TableVoqState::Quarantined { .. }) { return None; }
        slot.inflight_prior_safe.take().unwrap_or_else(|| slot.committed_cursor.clone().map(|c| (0, c.without_sub_seq())))
    }

    pub fn requeue_segment_front(&mut self, table: &TableId, seg: TableVoqSegment) {
        let prior = self.take_requeue_prior(table);
        self.requeue_segment_front_with_prior(table, seg, prior);
    }

    pub fn has_spilled_backlog(&self, table: &TableId) -> bool {
        self.tables.get(table).is_some_and(|s| s.drained_spill_seq < s.next_spill_seq)
    }

    pub fn pump_table_spill_backlog(&mut self, table: &TableId) -> Result<usize, ConnectorError> {
        let budget = self.config.max_txn_mem_bytes.max(1);
        let Some(slot) = self.tables.get_mut(table) else { return Ok(0); };
        if slot.state != TableVoqState::ActiveInMemory
            || !slot.queue.is_empty()
            || slot.drained_spill_seq >= slot.next_spill_seq
        {
            return Ok(0);
        }
        drain_slot_spill_scratch_bounded(self.store.as_ref(), slot, budget)
    }

    pub fn has_pending_active_control(&self) -> bool {
        self.tables.values().any(|s| s.state == TableVoqState::ActiveInMemory && s.queue.iter().any(|it| matches!(it.payload, SlotPayload::Control(_))))
    }
    pub fn has_queued_items(&self, table: &TableId) -> bool {
        self.tables.get(table).is_some_and(|s| !s.queue.is_empty() || s.drained_spill_seq < s.next_spill_seq)
    }
}
