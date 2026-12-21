//! Table-Scoped Mutex Wrapper around a Shared [`SyncCheckpointStore`] for Concurrent Backfill.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::{Mutex, MutexGuard};

use arrow_array::RecordBatch;
use deltaring_state::CheckpointMirrorStats;

use crate::model::{ConnectorError, TableId};
use crate::runner::checkpoint_store::{
    PersistedSyncCheckpoint, SyncCheckpointStore, SyncIronLedger,
};
use crate::runner::dlq_store::StructuredDlqBatch;

pub(crate) struct SharedCheckpointState<'a, C: SyncCheckpointStore> {
    pub(crate) store: &'a mut C,
    pub(crate) latest: PersistedSyncCheckpoint,
}

#[derive(Clone, Default)]
struct TableDeltaCursor {
    committed_epoch: u64,
    rotated_dlq_rows: u64,
    iron_ledger: SyncIronLedger,
}

impl TableDeltaCursor {
    fn sync_from(&mut self, ckpt: &PersistedSyncCheckpoint) {
        self.committed_epoch = ckpt.committed_epoch;
        self.rotated_dlq_rows = ckpt.rotated_dlq_rows;
        self.iron_ledger = ckpt.iron_ledger.clone();
    }

    fn ledger_delta(&self, next: &SyncIronLedger) -> SyncIronLedger {
        SyncIronLedger {
            source_rows: next.source_rows.saturating_sub(self.iron_ledger.source_rows),
            synthesized_rows: next.synthesized_rows.saturating_sub(self.iron_ledger.synthesized_rows),
            sink_committed_rows: next.sink_committed_rows.saturating_sub(self.iron_ledger.sink_committed_rows),
            filtered_rows: next.filtered_rows.saturating_sub(self.iron_ledger.filtered_rows),
            aux_dlq_rows: next.aux_dlq_rows.saturating_sub(self.iron_ledger.aux_dlq_rows),
        }
    }
}

/// Table-scoped mutex wrapper around a shared [`SyncCheckpointStore`].
pub(crate) struct TableScopedMutexCheckpointStore<'a, C: SyncCheckpointStore> {
    shared: &'a Mutex<SharedCheckpointState<'a, C>>,
    target_table: TableId,
    tbl_key: String,
    cursor: Mutex<TableDeltaCursor>,
}

fn lock_or_err<'a, T>(m: &'a Mutex<T>, label: &str) -> Result<MutexGuard<'a, T>, ConnectorError> {
    m.lock().map_err(|_| ConnectorError::Protocol(format!("{label} mutex poisoned")))
}

impl<'a, C: SyncCheckpointStore> TableScopedMutexCheckpointStore<'a, C> {
    pub(crate) fn new(shared: &'a Mutex<SharedCheckpointState<'a, C>>, target_table: TableId) -> Self {
        let mut init = TableDeltaCursor::default();
        if let Ok(g) = shared.lock() {
            init.sync_from(&g.latest);
        }
        let tbl_key = target_table.canonical_key();
        Self { shared, target_table, tbl_key, cursor: Mutex::new(init) }
    }
}

impl<C: SyncCheckpointStore> SyncCheckpointStore for TableScopedMutexCheckpointStore<'_, C> {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        let g = lock_or_err(self.shared, "checkpoint")?;
        if let Ok(mut cur) = self.cursor.lock() {
            cur.sync_from(&g.latest);
        }
        Ok(Some(g.latest.clone()))
    }

    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        let mut g = lock_or_err(self.shared, "checkpoint")?;
        let mut cur = lock_or_err(&self.cursor, "table cursor")?;
        let mut merged = g.latest.clone();
        merged.committed_epoch =
            merged.committed_epoch.saturating_add(ckpt.committed_epoch.saturating_sub(cur.committed_epoch));
        merged.rotated_dlq_rows =
            merged.rotated_dlq_rows.saturating_add(ckpt.rotated_dlq_rows.saturating_sub(cur.rotated_dlq_rows));
        merged.iron_ledger.merge(&cur.ledger_delta(&ckpt.iron_ledger))?;

        if let Some(&ep) = ckpt.table_epochs.get(&self.tbl_key) {
            merged.table_epochs.insert(self.tbl_key.clone(), ep);
        }
        match ckpt.table_numeric_checksums.get(&self.tbl_key) {
            Some(cs) => {
                merged.table_numeric_checksums.insert(self.tbl_key.clone(), cs.clone());
            }
            None => {
                merged.table_numeric_checksums.remove(&self.tbl_key);
            }
        }
        if let Some(cols) = ckpt.baseline_declared_columns.get(&self.tbl_key) {
            merged.baseline_declared_columns.insert(self.tbl_key.clone(), cols.clone());
        }
        if let Some(&ord) = ckpt.state.table_ordinals.get(&self.tbl_key) {
            merged.state.table_ordinals.insert(self.tbl_key.clone(), ord);
        }
        if let Some(prog) = ckpt.state.table_progress.get(&self.tbl_key) {
            merged.state.table_progress.insert(self.tbl_key.clone(), prog.clone());
        }
        if ckpt.state.overwrite_first_split_tables.contains(&self.tbl_key) {
            merged.state.overwrite_first_split_tables.insert(self.tbl_key.clone());
        } else {
            merged.state.overwrite_first_split_tables.remove(&self.tbl_key);
        }
        match ckpt.state.inflight_epoch_fences.get(&self.tbl_key) {
            Some(f) => {
                merged.state.inflight_epoch_fences.insert(self.tbl_key.clone(), f.clone());
                match ckpt.state.inflight_fence_owners.get(&self.tbl_key) {
                    Some(owner) => {
                        merged.state.inflight_fence_owners.insert(self.tbl_key.clone(), owner.clone());
                    }
                    None => {
                        merged.state.inflight_fence_owners.remove(&self.tbl_key);
                    }
                }
            }
            None => {
                merged.state.inflight_epoch_fences.remove(&self.tbl_key);
                merged.state.inflight_fence_owners.remove(&self.tbl_key);
            }
        }
        merged.state.pending_sink_tokens.retain(|p| p.table != self.target_table);
        merged.state.pending_sink_tokens.extend(
            ckpt.state.pending_sink_tokens.iter().filter(|p| p.table == self.target_table).cloned(),
        );
        if merged.state.global_min_cursor.is_none() {
            merged.state.global_min_cursor = ckpt.state.global_min_cursor.clone();
        }

        g.store.save(&merged)?;
        g.latest = merged;
        cur.sync_from(ckpt);
        Ok(())
    }

    fn persist_dlq_batches(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[RecordBatch],
    ) -> Result<(), ConnectorError> {
        lock_or_err(self.shared, "checkpoint")?.store.persist_dlq_batches(pipeline_id, table_ord, epoch_id, batches)
    }

    fn persist_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<u64, ConnectorError> {
        lock_or_err(self.shared, "checkpoint")?.store.persist_structured_dlq(pipeline_id, table_ord, epoch_id, batches)
    }

    fn stage_structured_dlq(
        &mut self, pipeline_id: u32, table_ord: u32, epoch_id: u64, batches: &[StructuredDlqBatch],
    ) -> Result<(u64, Vec<PathBuf>), ConnectorError> {
        lock_or_err(self.shared, "checkpoint")?.store.stage_structured_dlq(pipeline_id, table_ord, epoch_id, batches)
    }

    fn commit_dlq_rotations(&mut self, paths: &[PathBuf]) {
        if let Ok(mut g) = self.shared.lock() {
            g.store.commit_dlq_rotations(paths);
        }
    }

    fn abort_dlq_rotations(&mut self, paths: &[PathBuf]) {
        if let Ok(mut g) = self.shared.lock() {
            g.store.abort_dlq_rotations(paths);
        }
    }

    fn mirror_stats(&self) -> CheckpointMirrorStats {
        self.shared.lock().map(|g| g.store.mirror_stats()).unwrap_or_default()
    }
}
