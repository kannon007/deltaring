//! Event Ingestion, Transaction Staging & Disk-Spill Routing for [`VoqCoordinator`].

use std::cmp::Ordering;

use deltaring_state::StateStore;

use crate::coordinator::{
    PerTableSlot, PriorSafeMark, QueuedSlotItem, SlotPayload, StagedTxnBuffer, StagedTxnEntry,
    TableControlEvent, TableVoqState, VoqCoordinator, TXN_SPILL_OPERATOR_ID,
    VOQ_BACKLOG_OPERATOR_ID,
};
use crate::coordinator_codec::{
    decode_spilled_voq_item, decode_staged_txn_op, encode_spilled_voq_item, encode_staged_txn_op,
    txn_key, voq_key, SpilledVoqPayload, StagedTxnOp,
};
use crate::model::{ConnectorError, OpaqueCursor, TableId};
use crate::source_api::CdcEvent;

impl VoqCoordinator {
    fn is_table_eligible(&self, table: &TableId) -> bool {
        self.tables
            .get(table)
            .is_some_and(|s| !matches!(s.state, TableVoqState::Quarantined { .. }))
    }

    fn stage_txn_op(
        &mut self,
        xid: u64,
        op: StagedTxnOp,
        op_approx_bytes: usize,
    ) -> Result<(), ConnectorError> {
        let prior = self.last_safe_mark.clone();
        let entry = self.staged_txns.entry(xid).or_insert_with(|| StagedTxnEntry {
            prior_safe: prior,
            buf: StagedTxnBuffer::InMemory { approx_bytes: 0, items: Vec::new() },
        });
        match &mut entry.buf {
            StagedTxnBuffer::InMemory { approx_bytes, items } => {
                let next_bytes = approx_bytes.saturating_add(op_approx_bytes);
                if next_bytes <= self.config.max_txn_mem_bytes {
                    *approx_bytes = next_bytes;
                    items.push(op);
                } else {
                    let mut seq = 0u64;
                    for prev in items.drain(..) {
                        let raw = encode_staged_txn_op(&prev)?;
                        self.store.write_batch(
                            0,
                            TXN_SPILL_OPERATOR_ID,
                            &[(&txn_key(xid, seq), Some(&raw))],
                        )?;
                        seq += 1;
                    }
                    let raw = encode_staged_txn_op(&op)?;
                    self.store.write_batch(
                        0,
                        TXN_SPILL_OPERATOR_ID,
                        &[(&txn_key(xid, seq), Some(&raw))],
                    )?;
                    entry.buf = StagedTxnBuffer::Spilled { count: seq + 1 };
                }
            }
            StagedTxnBuffer::Spilled { count } => {
                let raw = encode_staged_txn_op(&op)?;
                self.store.write_batch(
                    0,
                    TXN_SPILL_OPERATOR_ID,
                    &[(&txn_key(xid, *count), Some(&raw))],
                )?;
                *count += 1;
            }
        }
        Ok(())
    }

    fn advance_safe_mark(&mut self, committed_cur: &OpaqueCursor) {
        let base = committed_cur.without_sub_seq();
        if let Some((_, ref prev)) = self.last_safe_mark {
            if prev.compare_monotonic(&base) == Some(Ordering::Greater) {
                return;
            }
        }
        let seq = self.next_ingest_seq;
        self.next_ingest_seq = self.next_ingest_seq.saturating_add(1);
        self.last_safe_mark = Some((seq, base));
    }

    fn spill_voq_item(
        store: &dyn StateStore,
        slot: &mut PerTableSlot,
        prior: &PriorSafeMark,
        payload: &SpilledVoqPayload,
    ) -> Result<(), ConnectorError> {
        let prior_cur = prior.as_ref().map(|(_, c)| c);
        let raw = encode_spilled_voq_item(prior_cur, payload)?;
        store.write_batch(
            0,
            VOQ_BACKLOG_OPERATOR_ID,
            &[(&voq_key(slot.ord_id, slot.next_spill_seq), Some(&raw))],
        )?;
        if slot.oldest_spilled_prior_safe.is_none() {
            slot.oldest_spilled_prior_safe = Some(prior.clone());
        }
        slot.next_spill_seq += 1;
        Ok(())
    }

    /// Purges pre-truncate spilled `Data` frames while preserving spilled `SchemaChanged` barriers.
    fn compact_spilled_for_truncate(
        store: &dyn StateStore,
        slot: &mut PerTableSlot,
    ) -> Result<(), ConnectorError> {
        let mut kept_ddls = Vec::new();
        let mut seq = slot.drained_spill_seq;
        while seq < slot.next_spill_seq {
            let key = voq_key(slot.ord_id, seq);
            if let Some(raw) = store.get(0, VOQ_BACKLOG_OPERATOR_ID, &key)? {
                let (p, item) = decode_spilled_voq_item(&raw)?;
                if matches!(item, SpilledVoqPayload::SchemaChanged(_, _)) {
                    kept_ddls.push((p.map(|c| (0, c)), item));
                }
            }
            seq += 1;
        }
        Self::purge_slot_spill(store, slot)?;
        for (p, ddl) in kept_ddls {
            Self::spill_voq_item(store, slot, &p, &ddl)?;
        }
        Ok(())
    }

    fn enqueue_slot_item(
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
        match (&slot.state, item) {
            (TableVoqState::ActiveInMemory, payload) => {
                if matches!(payload, SlotPayload::Control(TableControlEvent::Truncated { .. })) {
                    slot.queue.retain(|it| {
                        matches!(it.payload, SlotPayload::Control(TableControlEvent::SchemaChanged { .. }))
                    });
                    Self::purge_slot_spill(self.store.as_ref(), slot)?;
                }
                slot.queue.push_back(QueuedSlotItem { prior_safe: prior, payload });
            }
            (TableVoqState::DdlBacklogSpilling, SlotPayload::Data(c, cb)) => {
                Self::spill_voq_item(
                    self.store.as_ref(),
                    slot,
                    &prior,
                    &SpilledVoqPayload::Data(c, Box::new(cb)),
                )?;
            }
            (
                TableVoqState::DdlBacklogSpilling,
                SlotPayload::Control(TableControlEvent::Truncated { cursor: c }),
            ) => {
                Self::compact_spilled_for_truncate(self.store.as_ref(), slot)?;
                Self::spill_voq_item(
                    self.store.as_ref(),
                    slot,
                    &prior,
                    &SpilledVoqPayload::Truncated(c),
                )?;
            }
            (
                TableVoqState::DdlBacklogSpilling,
                SlotPayload::Control(TableControlEvent::SchemaChanged { new_spec, cursor: c }),
            ) => {
                Self::spill_voq_item(
                    self.store.as_ref(),
                    slot,
                    &prior,
                    &SpilledVoqPayload::SchemaChanged(new_spec, c),
                )?;
            }
            (TableVoqState::Quarantined { .. }, _) => {}
        }
        Ok(())
    }

    pub fn ingest_event(&mut self, event: CdcEvent) -> Result<(), ConnectorError> {
        let prior = self.last_safe_mark.clone();
        match event {
            CdcEvent::Begin { xid, .. } => {
                self.staged_txns.insert(
                    xid,
                    StagedTxnEntry {
                        prior_safe: prior,
                        buf: StagedTxnBuffer::InMemory { approx_bytes: 0, items: Vec::new() },
                    },
                );
            }
            CdcEvent::Data { xid: Some(xid), table, cursor, batch } => {
                if self.is_table_eligible(&table) {
                    let approx = batch.batch.payload.get_array_memory_size();
                    self.stage_txn_op(
                        xid,
                        StagedTxnOp::Data { table, cursor, batch: Box::new(batch) },
                        approx,
                    )?;
                }
            }
            CdcEvent::Data { xid: None, table, cursor, batch } => {
                self.enqueue_slot_item(
                    &table,
                    prior,
                    cursor.clone(),
                    SlotPayload::Data(cursor.clone(), batch),
                )?;
                self.advance_safe_mark(&cursor);
            }
            CdcEvent::Truncate { xid: Some(xid), tables, .. } => {
                let keep: Vec<TableId> =
                    tables.into_iter().filter(|t| self.is_table_eligible(t)).collect();
                if !keep.is_empty() {
                    let approx = keep.len() * 64;
                    self.stage_txn_op(xid, StagedTxnOp::Truncate { tables: keep }, approx)?;
                }
            }
            CdcEvent::Truncate { xid: None, tables, cursor } => {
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
            CdcEvent::SchemaChanged { xid: Some(xid), table, new_spec, .. } => {
                if self.is_table_eligible(&table) {
                    self.stage_txn_op(xid, StagedTxnOp::SchemaChanged { table, new_spec }, 256)?;
                }
            }
            CdcEvent::SchemaChanged { xid: None, table, new_spec, cursor } => {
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
            CdcEvent::Commit { xid, cursor: commit_cur, .. } => {
                let commit_prior = self.last_safe_mark.clone();
                let ops = match self.staged_txns.get(&xid) {
                    None => Vec::new(),
                    Some(StagedTxnEntry { buf: StagedTxnBuffer::InMemory { .. }, .. }) => {
                        match self.staged_txns.remove(&xid) {
                            Some(StagedTxnEntry {
                                buf: StagedTxnBuffer::InMemory { items, .. },
                                ..
                            }) => items,
                            _ => Vec::new(),
                        }
                    }
                    Some(StagedTxnEntry { buf: StagedTxnBuffer::Spilled { count }, .. }) => {
                        let cnt = *count;
                        let mut decoded = Vec::with_capacity(cnt as usize);
                        for seq in 0..cnt {
                            if let Some(raw) =
                                self.store.get(0, TXN_SPILL_OPERATOR_ID, &txn_key(xid, seq))?
                            {
                                decoded.push(decode_staged_txn_op(&raw)?);
                            }
                        }
                        self.staged_txns.remove(&xid);
                        for seq in 0..cnt {
                            let _ = self.store.write_batch(
                                0,
                                TXN_SPILL_OPERATOR_ID,
                                &[(&txn_key(xid, seq), None)],
                            );
                        }
                        decoded
                    }
                };
                for (idx, op) in ops.into_iter().enumerate() {
                    let sub = commit_cur.with_sub_seq(u32::try_from(idx + 1).unwrap_or(u32::MAX));
                    match op {
                        StagedTxnOp::Data { table, batch, .. } => {
                            self.enqueue_slot_item(
                                &table,
                                commit_prior.clone(),
                                sub.clone(),
                                SlotPayload::Data(sub, *batch),
                            )?;
                        }
                        StagedTxnOp::Truncate { tables } => {
                            for tbl in tables {
                                self.enqueue_slot_item(
                                    &tbl,
                                    commit_prior.clone(),
                                    sub.clone(),
                                    SlotPayload::Control(TableControlEvent::Truncated {
                                        cursor: sub.clone(),
                                    }),
                                )?;
                            }
                        }
                        StagedTxnOp::SchemaChanged { table, new_spec } => {
                            self.enqueue_slot_item(
                                &table,
                                commit_prior.clone(),
                                sub.clone(),
                                SlotPayload::Control(TableControlEvent::SchemaChanged {
                                    new_spec,
                                    cursor: sub,
                                }),
                            )?;
                        }
                    }
                }
                self.advance_safe_mark(&commit_cur);
            }
            CdcEvent::Abort { xid } => {
                if let Some(StagedTxnEntry { buf: StagedTxnBuffer::Spilled { count }, .. }) =
                    self.staged_txns.remove(&xid)
                {
                    for seq in 0..count {
                        self.store.write_batch(
                            0,
                            TXN_SPILL_OPERATOR_ID,
                            &[(&txn_key(xid, seq), None)],
                        )?;
                    }
                }
            }
        }
        Ok(())
    }
}

fn is_replayed_cursor(incoming: &OpaqueCursor, committed: Option<&OpaqueCursor>) -> bool {
    committed.is_some_and(|c| {
        incoming == c
            || matches!(incoming.compare_monotonic(c), Some(Ordering::Less | Ordering::Equal))
    })
}
