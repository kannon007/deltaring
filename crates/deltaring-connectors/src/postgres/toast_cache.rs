//! Strictly byte-bounded FIFO cache for PostgreSQL unchanged-TOAST (`'u'`) resolution.

use std::collections::{BTreeMap, VecDeque};

use crate::pg_wal::pgoutput::{PgColumn, PgRelation};

/// Default byte budget for [`BoundedToastCache`] (`4 MiB`).
pub const DEFAULT_TOAST_CACHE_MAX_BYTES: usize = 4 * 1024 * 1024;

/// Owned raw column representation cached for `TupleField::UnchangedToast` (`'u'`) resolution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum CachedCol {
    Null,
    Unknown,
    Text(Vec<u8>),
    Binary(Vec<u8>),
}

pub(crate) type CachedRow = Vec<CachedCol>;

/// Transactionally staged TOAST cache mutation applied atomically on `Commit` and discarded on `Abort`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum StagedToastOp {
    Upsert(Vec<u8>, CachedRow),
    Evict(Vec<u8>),
    ClearAll,
}

pub(crate) type StagedToastOps = Vec<StagedToastOp>;

#[inline]
fn entry_bytes(pk: &[u8], row: &[CachedCol]) -> usize {
    let payload: usize = row
        .iter()
        .map(|c| match c {
            CachedCol::Null | CachedCol::Unknown => 0,
            CachedCol::Text(b) | CachedCol::Binary(b) => b.len(),
        })
        .sum();
    pk.len().saturating_add(payload)
}

/// Strictly byte-bounded TOAST row cache with deterministic amortized-$O(1)$ FIFO eviction.
pub(crate) struct BoundedToastCache {
    max_bytes: usize,
    used_bytes: usize,
    next_seq: u64,
    evictions: u64,
    entries: BTreeMap<Vec<u8>, (u64, usize, CachedRow)>,
    order: VecDeque<(u64, Vec<u8>)>,
}

impl BoundedToastCache {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            used_bytes: 0,
            next_seq: 0,
            evictions: 0,
            entries: BTreeMap::new(),
            order: VecDeque::new(),
        }
    }

    #[inline] pub(crate) fn used_bytes(&self) -> usize { self.used_bytes }
    #[inline] pub(crate) fn evictions(&self) -> u64 { self.evictions }

    #[inline]
    pub(crate) fn get(&self, pk: &[u8]) -> Option<&CachedRow> {
        self.entries.get(pk).map(|(_, _, row)| row)
    }

    pub(crate) fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
        self.used_bytes = 0;
    }

    pub(crate) fn remove(&mut self, pk: &[u8]) -> bool {
        if let Some((_, bytes, _)) = self.entries.remove(pk) {
            self.used_bytes = self.used_bytes.saturating_sub(bytes);
            true
        } else {
            false
        }
    }

    pub(crate) fn insert(&mut self, pk: Vec<u8>, row: CachedRow) {
        self.remove(&pk);
        let bytes = entry_bytes(&pk, &row);
        if bytes > self.max_bytes {
            self.evictions += 1;
            return;
        }
        while self.used_bytes.saturating_add(bytes) > self.max_bytes {
            if !self.evict_oldest_fifo() {
                break;
            }
        }
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.entries.insert(pk.clone(), (seq, bytes, row));
        self.order.push_back((seq, pk));
        self.used_bytes = self.used_bytes.saturating_add(bytes);
        if self.order.len() > self.entries.len().saturating_mul(2).saturating_add(64) {
            self.compact_order();
        }
    }

    /// Remaps all committed entries by column name after an online DDL `'R'` frame,
    /// recomputing byte accounting and enforcing `used_bytes <= max_bytes`.
    pub(crate) fn remap(&mut self, old_rel: &PgRelation, new_rel: &PgRelation) {
        let mut oversized: Vec<Vec<u8>> = Vec::new();
        let mut total = 0usize;
        for (pk, (_, bytes, row)) in self.entries.iter_mut() {
            *row = remap_row_cols(row, old_rel, new_rel);
            let new_bytes = entry_bytes(pk, row);
            if new_bytes > self.max_bytes {
                oversized.push(pk.clone());
            } else {
                *bytes = new_bytes;
                total = total.saturating_add(new_bytes);
            }
        }
        for pk in oversized {
            self.entries.remove(&pk);
            self.evictions += 1;
        }
        self.used_bytes = total;
        while self.used_bytes > self.max_bytes {
            if !self.evict_oldest_fifo() {
                break;
            }
        }
        self.compact_order();
    }

    fn evict_oldest_fifo(&mut self) -> bool {
        while let Some((seq, pk)) = self.order.pop_front() {
            let is_live = self.entries.get(&pk).is_some_and(|(cur_seq, _, _)| *cur_seq == seq);
            if is_live {
                if let Some((_, bytes, _)) = self.entries.remove(&pk) {
                    self.used_bytes = self.used_bytes.saturating_sub(bytes);
                    self.evictions += 1;
                    return true;
                }
            }
        }
        false
    }

    fn compact_order(&mut self) {
        self.order.retain(|(seq, pk)| {
            self.entries.get(pk).is_some_and(|(cur_seq, _, _)| *cur_seq == *seq)
        });
    }
}

#[inline]
fn is_wire_compatible_remap(oc: &PgColumn, nc: &PgColumn) -> bool {
    (oc.type_oid == nc.type_oid && oc.atttypmod == nc.atttypmod)
        || matches!((oc.type_oid, nc.type_oid), (1043, 1043) | (1043, 25))
        || (oc.type_oid == 25 && nc.type_oid == 1043 && nc.atttypmod == -1)
}

fn remap_row_cols(row: &[CachedCol], old_rel: &PgRelation, new_rel: &PgRelation) -> CachedRow {
    new_rel
        .columns
        .iter()
        .map(|nc| {
            old_rel
                .columns
                .iter()
                .position(|oc| oc.name == nc.name && is_wire_compatible_remap(oc, nc))
                .and_then(|idx| row.get(idx).cloned())
                .unwrap_or(CachedCol::Unknown)
        })
        .collect()
}

/// Remaps in-flight staged TOAST entries by column name after an online DDL `'R'` frame.
pub(crate) fn remap_staged_toast(
    staged_toast: &mut BTreeMap<u64, StagedToastOps>,
    old_rel: &PgRelation,
    new_rel: &PgRelation,
) {
    for ops in staged_toast.values_mut() {
        for op in ops.iter_mut() {
            if let StagedToastOp::Upsert(_, row) = op {
                *row = remap_row_cols(row, old_rel, new_rel);
            }
        }
    }
}

/// Computes approximate RAM bytes of a single [`StagedToastOp`] for bounded streaming staging.
pub(crate) fn staged_toast_op_bytes(op: &StagedToastOp) -> usize {
    match op {
        StagedToastOp::Upsert(pk, row) => entry_bytes(pk, row),
        StagedToastOp::Evict(pk) => pk.len(),
        StagedToastOp::ClearAll => 0,
    }
}

/// Remaps subtransaction-tagged staged TOAST entries by column name after an online DDL `'R'` frame.
pub(crate) fn remap_staged_toast_tagged(
    staged_toast: &mut BTreeMap<u64, Vec<(Option<u64>, StagedToastOp)>>,
    old_rel: &PgRelation,
    new_rel: &PgRelation,
) {
    for ops in staged_toast.values_mut() {
        for (_, op) in ops.iter_mut() {
            if let StagedToastOp::Upsert(_, row) = op {
                *row = remap_row_cols(row, old_rel, new_rel);
            }
        }
    }
}
