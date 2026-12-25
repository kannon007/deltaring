//! Full-Row Algebraic Z-Set Variant Compaction Kernel for [`crate::lowering_compact`].
//!
//! Handles untagged out-of-order `[+1 new, -1 old]` pairs and exact self-cancellation
//! `[+1 x, -1 x]` for any primary key type `K` while maintaining exact `LoweringLedger` accounting.

#![forbid(unsafe_code)]

use std::hash::Hash;

use arrow_array::{Array, RecordBatch};
use arrow_row::{Row, RowConverter, SortField};
use arrow_schema::Field;
use hashbrown::HashMap;

use crate::lowering::LoweredEpochOutput;
use crate::lowering_compact::emit_compacted_outputs;
use crate::model::{ConnectorError, RowKind};

#[derive(Clone, Copy)]
struct RowVariantEntry<'a> {
    full_key: Row<'a>,
    net_weight: i64,
    latest_idx: u32,
    latest_seq: usize,
}

enum Variants<'a> {
    Empty,
    Single(RowVariantEntry<'a>),
    Multi(HashMap<Row<'a>, RowVariantEntry<'a>>),
}

impl<'a> Variants<'a> {
    #[inline]
    fn is_absent_or_non_positive(&self, full_key: Row<'a>) -> bool {
        match self {
            Self::Empty => true,
            Self::Single(v) => v.full_key != full_key || v.net_weight <= 0,
            Self::Multi(m) => m.get(&full_key).is_none_or(|v| v.net_weight <= 0),
        }
    }

    #[inline]
    fn zero_positive_weights(&mut self) {
        match self {
            Self::Empty => {}
            Self::Single(v) => if v.net_weight > 0 { v.net_weight = 0; },
            Self::Multi(m) => for v in m.values_mut() { if v.net_weight > 0 { v.net_weight = 0; } },
        }
    }

    #[inline]
    fn add(&mut self, full_key: Row<'a>, w: i32, r: usize) {
        match self {
            Self::Empty => {
                *self = Self::Single(RowVariantEntry {
                    full_key, net_weight: i64::from(w), latest_idx: r as u32, latest_seq: r,
                });
            }
            Self::Single(v) if v.full_key == full_key => {
                v.net_weight += i64::from(w);
                if w > 0 { v.latest_idx = r as u32; v.latest_seq = r; }
            }
            Self::Single(existing) => {
                let first = *existing;
                let mut map = HashMap::with_capacity(4);
                map.insert(first.full_key, first);
                map.insert(full_key, RowVariantEntry {
                    full_key, net_weight: i64::from(w), latest_idx: r as u32, latest_seq: r,
                });
                *self = Self::Multi(map);
            }
            Self::Multi(map) => {
                let var = map.entry(full_key).or_insert(RowVariantEntry {
                    full_key, net_weight: 0, latest_idx: r as u32, latest_seq: r,
                });
                var.net_weight += i64::from(w);
                if w > 0 { var.latest_idx = r as u32; var.latest_seq = r; }
            }
        }
    }

    #[inline]
    fn summarize(&self) -> (Option<u32>, i64) {
        match self {
            Self::Empty => (None, 0),
            Self::Single(v) => ((v.net_weight > 0).then_some(v.latest_idx), v.net_weight),
            Self::Multi(map) => {
                let mut best: Option<(usize, u32)> = None;
                let mut total_net = 0i64;
                for v in map.values() {
                    total_net += v.net_weight;
                    if v.net_weight > 0 && best.is_none_or(|(seq, _)| v.latest_seq > seq) {
                        best = Some((v.latest_seq, v.latest_idx));
                    }
                }
                (best.map(|(_, idx)| idx), total_net)
            }
        }
    }
}

struct PkBucket<'a> {
    variants: Variants<'a>,
    last_neg_idx: Option<u32>,
    tombstone_delete_idx: Option<u32>,
    abs_in: u64,
}

/// Full-row algebraic Z-set compaction supporting untagged out-of-order `[+1 new, -1 old]` and
/// exact self-cancellation `[+1 x, -1 x]` for any PK key type `K`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn compact_pk_with_variants<K, FNull, FKey>(
    combined: &RecordBatch,
    weights: &[i32],
    kinds: &[Option<u8>],
    pk_indices: &[usize],
    non_pk_indices: &[usize],
    pk_schema_fields: Vec<Field>,
    pk_has_nulls: bool,
    is_pk_null: FNull,
    key_at: FKey,
    out: &mut LoweredEpochOutput,
) -> Result<(), ConnectorError>
where
    K: Copy + Eq + Hash + Ord,
    FNull: Fn(usize) -> bool,
    FKey: Fn(usize) -> K,
{
    let full_sort: Vec<SortField> = combined.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let full_rows = RowConverter::new(full_sort)?.convert_columns(combined.columns())?;

    let mut buckets: HashMap<K, PkBucket<'_>> = HashMap::with_capacity(weights.len());
    for (r, &w) in weights.iter().enumerate() {
        if w == 0 { out.ledger.zero_weight_dropped_rows += 1; continue; }
        let mag = i64::from(w).unsigned_abs();
        out.ledger.logical_in_rows += mag;
        if pk_has_nulls && is_pk_null(r) {
            out.ledger.cancelled_rows += mag;
            continue;
        }
        let pk_key = key_at(r);
        let b = buckets.entry(pk_key).or_insert(PkBucket {
            variants: Variants::Empty, last_neg_idx: None, tombstone_delete_idx: None, abs_in: 0,
        });
        b.abs_in += mag;
        let rk = kinds.get(r).copied().flatten();
        if w < 0 && rk == Some(RowKind::UpdateBefore as u8) {
            b.variants.zero_positive_weights();
            if r + 1 < weights.len() && weights[r + 1] > 0 && !(pk_has_nulls && is_pk_null(r + 1)) && pk_key == key_at(r + 1) {
                continue;
            }
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            continue;
        }
        let full_key = full_rows.row(r);
        let is_key_only_tombstone = w < 0
            && (rk == Some(RowKind::Delete as u8)
                || (rk.is_none()
                    && !non_pk_indices.is_empty()
                    && non_pk_indices.iter().all(|&i| combined.column(i).is_null(r))
                    && b.variants.is_absent_or_non_positive(full_key)));
        if is_key_only_tombstone {
            b.last_neg_idx = Some(r as u32);
            b.tombstone_delete_idx = Some(r as u32);
            b.variants.zero_positive_weights();
            continue;
        }
        if w < 0 { b.last_neg_idx = Some(r as u32); } else { b.tombstone_delete_idx = None; }
        b.variants.add(full_key, w, r);
    }

    let mut upserts: Vec<(K, u32)> = Vec::new();
    let mut deletes: Vec<(K, u32)> = Vec::new();
    for (pk_key, b) in buckets {
        let (best_pos, total_net) = b.variants.summarize();
        if let Some(winner_idx) = best_pos {
            upserts.push((pk_key, winner_idx));
            out.ledger.physical_upsert_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if let Some(tomb_idx) = b.tombstone_delete_idx {
            deletes.push((pk_key, tomb_idx));
            out.ledger.physical_delete_rows += 1;
            out.ledger.cancelled_rows += b.abs_in - 1;
        } else if total_net < 0 {
            if let Some(neg_idx) = b.last_neg_idx {
                deletes.push((pk_key, neg_idx));
                out.ledger.physical_delete_rows += 1;
                out.ledger.cancelled_rows += b.abs_in - 1;
            } else {
                out.ledger.cancelled_rows += b.abs_in;
            }
        } else {
            out.ledger.cancelled_rows += b.abs_in;
        }
    }
    emit_compacted_outputs(combined, pk_indices, pk_schema_fields, upserts, deletes, out)
}
