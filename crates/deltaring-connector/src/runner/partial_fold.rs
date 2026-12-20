//! Epoch-Wide Algebraic Partial-Column Z-Set Folding (`deltaring-connector::runner::partial_fold`).
//!
//! Unifies partial-column CDC patches (`changed_cols_mask`) with DBSP Z-set multiset algebra:
//! - preserves positive net Z-weights (`[+2, -1] -> Upsert`),
//! - cancels exact retractions (`[+1 x, -1 x] -> 0 ops`),
//! - commutes on out-of-order updates (`[+1 new, -1 old] -> Upsert(new)`),
//! - honors key-only `-1` tombstones (`[+1 x, -1 key_only] -> DeleteByKey`),
//! - merges multi-patch column masks per PK (`[+1 col_a, +1 col_b] -> Upsert(col_a + col_b)`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use deltaring_core::{
    frame_flags, normalize_schema_to_views, split_valid_and_dlq_with_weights, DeltaBatch,
    DlqErrorCode,
};

use crate::lowering::LoweringLedger;
use crate::model::{ChangelogBatch, ConnectorError, RowKind, TableSpec};
use crate::runner::checkpoint_store::SyncIronLedger;
use crate::runner::coercion::{
    align_batch_to_sink_spec_with_meta, is_pk_col, lookup_source_col_index,
};
use crate::runner::epoch_writer::{hash_record_batches, rebind_strict_schema_if_clean};
use crate::schema_planner::OVERFLOW_JSON_COLUMN;
use crate::sink_api::{SinkWriteOp, TransactionalTableSink};

struct PartialVariant {
    net_weight: i64,
    latest_row: u32,
    latest_seq: usize,
    mask: Vec<bool>,
}

struct PartialPkBucket {
    variants: BTreeMap<Vec<u8>, PartialVariant>,
    last_neg_row: Option<u32>,
    tombstone_row: Option<u32>,
    abs_in: u64,
}

pub(crate) type PartialDlqMeta = (RecordBatch, Vec<DlqErrorCode>, Vec<Option<String>>);

/// Pure pre-`begin_epoch` folded result for partial-column Z-set updates.
pub(crate) struct FoldedPartialEpoch {
    pub(crate) delete_keys: Option<RecordBatch>,
    pub(crate) upserts: Vec<(RecordBatch, Vec<bool>)>,
    pub(crate) aligned_batches: Vec<DeltaBatch>,
    pub(crate) payload_hash: u64,
    pub(crate) epoch_ledger: SyncIronLedger,
}

/// Purely aligns, folds, rebinds, hashes, and audits a partial-mask epoch WITHOUT touching `sink`.
pub(crate) fn fold_partial_mask_epoch(
    batches: &[ChangelogBatch],
    sink_spec: &TableSpec,
    case_sensitive: bool,
    dlq_out: &mut Vec<PartialDlqMeta>,
) -> Result<FoldedPartialEpoch, ConnectorError> {
    let mut epoch_ledger = SyncIronLedger::default();
    let ncols = sink_spec.schema.fields().len();
    let view_sink_schema = normalize_schema_to_views(&sink_spec.schema);
    let carrier_fields: Vec<Field> = view_sink_schema
        .fields()
        .iter()
        .map(|f| Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone()))
        .collect();
    let carrier_schema = Arc::new(Schema::new(carrier_fields));

    let (mut raw_in, mut dlq_cnt) = (0u64, 0u64);
    let mut aligned_batches = Vec::with_capacity(batches.len());
    let mut clean_batches = Vec::new();
    let mut all_weights = Vec::new();
    let mut all_kinds: Vec<Option<u8>> = Vec::new();
    let mut row_is_partial: Vec<bool> = Vec::new();
    let mut row_masks: Vec<Vec<bool>> = Vec::new();

    for cb in batches {
        raw_in += cb.batch.num_rows() as u64;
        let (aligned, dlq_meta) = align_batch_to_sink_spec_with_meta(
            &cb.batch,
            sink_spec,
            cb.changed_cols_mask.as_deref(),
            case_sensitive,
        )?;
        if let Some(meta) = dlq_meta {
            dlq_out.push(meta);
        }
        aligned_batches.push(aligned.clone());
        let (clean, ws, dlq_part) = split_valid_and_dlq_with_weights(
            &aligned.payload,
            aligned.dlq_mask.as_ref(),
            aligned.z_weights.as_ref(),
        )?;
        dlq_cnt += dlq_part.as_ref().map_or(0, |d| d.num_rows() as u64);
        if clean.num_rows() == 0 {
            continue;
        }
        let key_only_flag = (cb.batch.envelope.flags & frame_flags::KEY_ONLY_DELETES) != 0;
        let ks_opt = cb.row_kinds.as_deref();
        for r in 0..aligned.num_rows() {
            if aligned.is_row_valid(r) {
                let k = ks_opt.and_then(|ks| ks.get(r).copied()).or_else(|| {
                    (key_only_flag && aligned.z_weight(r) < 0).then_some(RowKind::Delete as u8)
                });
                all_kinds.push(k);
            }
        }
        let src_schema = cb.batch.payload.schema();
        let is_part = cb.changed_cols_mask.is_some();
        let dst_mask: Vec<bool> = match cb.changed_cols_mask.as_deref() {
            None => vec![true; ncols],
            Some(sm) => sink_spec
                .schema
                .fields()
                .iter()
                .map(|df| {
                    is_pk_col(&sink_spec.pk_columns, df.name(), case_sensitive)
                        || lookup_source_col_index(src_schema.as_ref(), df.name(), case_sensitive)
                            .is_some_and(|si| si < sm.len() && sm[si])
                })
                .collect(),
        };
        let nr = clean.num_rows();
        match ws {
            Some(sb) => all_weights.extend_from_slice(sb.as_ref()),
            None => all_weights.extend(std::iter::repeat_n(1i32, nr)),
        }
        row_is_partial.extend(std::iter::repeat_n(is_part, nr));
        row_masks.extend(std::iter::repeat_n(dst_mask, nr));
        let opts = RecordBatchOptions::new().with_row_count(Some(nr));
        clean_batches.push(RecordBatch::try_new_with_options(
            Arc::clone(&carrier_schema),
            clean.columns().to_vec(),
            &opts,
        )?);
    }

    if clean_batches.is_empty() {
        let ll = LoweringLedger { dlq_bypassed_rows: dlq_cnt, ..Default::default() };
        epoch_ledger.absorb_lowering(raw_in, &ll)?;
        let payload_hash = hash_record_batches(&[])?;
        return Ok(FoldedPartialEpoch {
            delete_keys: None,
            upserts: Vec::new(),
            aligned_batches,
            payload_hash,
            epoch_ledger,
        });
    }

    let combined = concat_batches(&carrier_schema, &clean_batches)?;
    let mut pk_proj = Vec::with_capacity(sink_spec.pk_columns.len());
    let mut pk_sorts = Vec::with_capacity(sink_spec.pk_columns.len());
    let mut pk_arrays = Vec::with_capacity(sink_spec.pk_columns.len());
    for pk in &sink_spec.pk_columns {
        let idx = sink_spec
            .schema
            .fields()
            .iter()
            .position(|f| if case_sensitive { f.name() == pk } else { f.name().eq_ignore_ascii_case(pk) })
            .ok_or_else(|| ConnectorError::InvalidInput(format!("missing PK '{pk}'")))?;
        pk_proj.push(idx);
        pk_sorts.push(SortField::new(carrier_schema.field(idx).data_type().clone()));
        pk_arrays.push(Arc::clone(combined.column(idx)));
    }
    let non_pk_indices: Vec<usize> = (0..ncols).filter(|i| !pk_proj.contains(i)).collect();
    let full_sorts: Vec<SortField> =
        carrier_schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let pk_rows = RowConverter::new(pk_sorts)?.convert_columns(&pk_arrays)?;
    let full_rows = RowConverter::new(full_sorts)?.convert_columns(combined.columns())?;

    let mut per_key: BTreeMap<Vec<u8>, PartialPkBucket> = BTreeMap::new();
    let (mut logical_in, mut zero_dropped) = (0u64, 0u64);
    for (r, &w) in all_weights.iter().enumerate() {
        if w == 0 {
            zero_dropped += 1;
            continue;
        }
        let mag = i64::from(w).unsigned_abs();
        logical_in += mag;
        let b = per_key.entry(pk_rows.row(r).as_ref().to_vec()).or_insert_with(|| PartialPkBucket {
            variants: BTreeMap::new(),
            last_neg_row: None,
            tombstone_row: None,
            abs_in: 0,
        });
        b.abs_in += mag;
        let rk = all_kinds[r];
        if w < 0 && rk == Some(RowKind::UpdateBefore as u8) && row_is_partial[r] {
            if r + 1 < all_weights.len() && all_weights[r + 1] > 0 && pk_rows.row(r) == pk_rows.row(r + 1) {
                continue;
            }
            b.last_neg_row = Some(r as u32);
            b.tombstone_row = Some(r as u32);
            for v in b.variants.values_mut() {
                if v.net_weight > 0 {
                    v.net_weight = 0;
                }
            }
            continue;
        }
        let mut vkey = full_rows.row(r).as_ref().to_vec();
        for &bit in &row_masks[r] {
            vkey.push(u8::from(bit));
        }
        let is_tombstone = w < 0
            && (rk == Some(RowKind::Delete as u8)
                || (rk.is_none()
                    && !non_pk_indices.is_empty()
                    && non_pk_indices.iter().all(|&i| combined.column(i).is_null(r))
                    && b.variants.get(&vkey).is_none_or(|v| v.net_weight <= 0)));
        if is_tombstone {
            b.last_neg_row = Some(r as u32);
            b.tombstone_row = Some(r as u32);
            for v in b.variants.values_mut() {
                if v.net_weight > 0 {
                    v.net_weight = 0;
                }
            }
            continue;
        }
        if w < 0 {
            b.last_neg_row = Some(r as u32);
        } else {
            b.tombstone_row = None;
        }
        let var = b.variants.entry(vkey).or_insert_with(|| PartialVariant {
            net_weight: 0,
            latest_row: r as u32,
            latest_seq: r,
            mask: row_masks[r].clone(),
        });
        var.net_weight += i64::from(w);
        if w > 0 {
            var.latest_row = r as u32;
            var.latest_seq = r;
            var.mask.clone_from(&row_masks[r]);
        }
    }

    let has_overflow_col = sink_spec.schema.fields().iter().any(|f| {
        if case_sensitive { f.name() == OVERFLOW_JSON_COLUMN } else { f.name().eq_ignore_ascii_case(OVERFLOW_JSON_COLUMN) }
    });
    let mut neg_idx: Vec<u32> = Vec::new();
    let mut mask_groups: BTreeMap<Vec<bool>, Vec<Vec<u32>>> = BTreeMap::new();
    let mut ordered_steps: Vec<BTreeMap<Vec<bool>, Vec<u32>>> = Vec::new();
    let (mut pos_count, mut cancelled) = (0u64, 0u64);

    for (_pk, b) in per_key {
        let mut pos_vars: Vec<&PartialVariant> =
            b.variants.values().filter(|v| v.net_weight > 0).collect();
        pos_vars.sort_by_key(|v| v.latest_seq);
        let total_net: i64 = b.variants.values().map(|v| v.net_weight).sum();

        if !pos_vars.is_empty() {
            if has_overflow_col && pos_vars.len() > 1 {
                if ordered_steps.len() < pos_vars.len() {
                    ordered_steps.resize_with(pos_vars.len(), BTreeMap::new);
                }
                for (step_i, pv) in pos_vars.iter().enumerate() {
                    ordered_steps[step_i].entry(pv.mask.clone()).or_default().push(pv.latest_row);
                }
                let emitted = pos_vars.len() as u64;
                pos_count += emitted;
                cancelled += b.abs_in - emitted;
            } else {
                let fallback_row = pos_vars.last().unwrap().latest_row;
                let mut merged_mask = vec![false; ncols];
                let mut col_src_row = vec![fallback_row; ncols];
                for pv in &pos_vars {
                    for c in 0..ncols {
                        if pv.mask[c] {
                            merged_mask[c] = true;
                            col_src_row[c] = pv.latest_row;
                        }
                    }
                }
                let cols_entry = mask_groups
                    .entry(merged_mask)
                    .or_insert_with(|| vec![Vec::new(); ncols]);
                for (c, &src_r) in col_src_row.iter().enumerate() {
                    cols_entry[c].push(src_r);
                }
                pos_count += 1;
                cancelled += b.abs_in - 1;
            }
        } else if let Some(tomb) = b.tombstone_row {
            neg_idx.push(tomb);
            cancelled += b.abs_in - 1;
        } else if total_net < 0 {
            if let Some(nr) = b.last_neg_row {
                neg_idx.push(nr);
                cancelled += b.abs_in - 1;
            } else {
                cancelled += b.abs_in;
            }
        } else {
            cancelled += b.abs_in;
        }
    }

    let del_cnt = neg_idx.len() as u64;
    let delete_keys = if !neg_idx.is_empty() {
        neg_idx.sort_unstable();
        let idx_arr = UInt32Array::from(neg_idx);
        let key_cols: Vec<ArrayRef> = pk_proj
            .iter()
            .map(|&c| take(combined.column(c).as_ref(), &idx_arr, None))
            .collect::<Result<_, _>>()?;
        let pk_carrier_fields: Vec<Field> =
            pk_proj.iter().map(|&c| carrier_schema.field(c).clone()).collect();
        let pk_strict_fields: Vec<Field> =
            pk_proj.iter().map(|&c| sink_spec.schema.field(c).clone()).collect();
        Some(rebind_strict_schema_if_clean(
            &RecordBatch::try_new(Arc::new(Schema::new(pk_carrier_fields)), key_cols)?,
            &Arc::new(Schema::new(pk_strict_fields)),
        )?)
    } else {
        None
    };

    let mut upserts: Vec<(RecordBatch, Vec<bool>)> = Vec::with_capacity(mask_groups.len() + ordered_steps.len());
    for (grp_mask, per_col_indices) in mask_groups {
        let grp_rows = per_col_indices[0].len();
        let mut grp_cols = Vec::with_capacity(ncols);
        for (col_i, idx_vec) in per_col_indices.into_iter().enumerate() {
            grp_cols.push(take(
                combined.column(col_i).as_ref(),
                &UInt32Array::from(idx_vec),
                None,
            )?);
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(grp_rows));
        let raw_rb = RecordBatch::try_new_with_options(Arc::clone(&carrier_schema), grp_cols, &opts)?;
        let strict_rb = rebind_strict_schema_if_clean(&raw_rb, &sink_spec.schema)?;
        upserts.push((strict_rb, grp_mask));
    }
    for step_map in ordered_steps {
        for (grp_mask, row_indices) in step_map {
            let idx_arr = UInt32Array::from(row_indices);
            let grp_cols: Vec<ArrayRef> = (0..ncols)
                .map(|c| take(combined.column(c).as_ref(), &idx_arr, None))
                .collect::<Result<_, _>>()?;
            let opts = RecordBatchOptions::new().with_row_count(Some(idx_arr.len()));
            let raw_rb = RecordBatch::try_new_with_options(Arc::clone(&carrier_schema), grp_cols, &opts)?;
            let strict_rb = rebind_strict_schema_if_clean(&raw_rb, &sink_spec.schema)?;
            upserts.push((strict_rb, grp_mask));
        }
    }

    let ll = LoweringLedger {
        logical_in_rows: logical_in,
        zero_weight_dropped_rows: zero_dropped,
        dlq_bypassed_rows: dlq_cnt,
        cancelled_rows: cancelled,
        physical_upsert_rows: pos_count,
        physical_delete_rows: del_cnt,
        ..Default::default()
    };
    epoch_ledger.absorb_lowering(raw_in, &ll)?;

    let mut refs: Vec<&RecordBatch> = Vec::with_capacity(usize::from(delete_keys.is_some()) + upserts.len());
    if let Some(ref dk) = delete_keys {
        refs.push(dk);
    }
    for (rb, _) in &upserts {
        refs.push(rb);
    }
    let payload_hash = hash_record_batches(&refs)?;
    Ok(FoldedPartialEpoch { delete_keys, upserts, aligned_batches, payload_hash, epoch_ledger })
}

/// Dispatches an already-folded [`FoldedPartialEpoch`] to an opened sink transaction.
pub(crate) fn dispatch_folded_partial<K: TransactionalTableSink + ?Sized>(
    sink: &mut K,
    folded: &FoldedPartialEpoch,
) -> Result<(), ConnectorError> {
    if let Some(ref del_keys) = folded.delete_keys {
        sink.write_op(SinkWriteOp::DeleteByKey(del_keys))?;
    }
    for (strict_rb, grp_mask) in &folded.upserts {
        sink.write_op(SinkWriteOp::Upsert {
            batch: strict_rb,
            changed_cols_mask: Some(grp_mask.as_slice()),
        })?;
    }
    Ok(())
}
