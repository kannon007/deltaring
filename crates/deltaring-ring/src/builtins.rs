use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Float64Array, StringViewArray};
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    deterministic_hash64, frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqEntry,
    DlqErrorCode, LazyDlqBuilder,
};
use deltaring_state::{
    prefetch_slice_slot, VNodeEntityIndex, VNodePagedColumn, VNodeState, ROF_PREFETCH_DISTANCE,
    VNODE_PAGE_LEN,
};

use crate::checkpoint_manifest::OperatorStateSchema;
use crate::executor::{EvalContext, OperatorCartridge};

/// Reference stdlib stateful operator (`deltaring_v3_0.md` §5.3 & §7.2):
/// Computes DBSP Z-weight-aware causal online VWAP (`vwap_factor`) over `VNodePagedColumn<f64>`
/// SoA pages with two-stage ROF hardware prefetching.
#[derive(Default)]
pub struct CausalVwapCartridge {
    eids_scratch: Vec<u32>,
    cached_schema: Option<(SchemaRef, SchemaRef)>,
}

impl CausalVwapCartridge {
    pub fn new() -> Self {
        Self {
            eids_scratch: Vec::with_capacity(1024),
            cached_schema: None,
        }
    }

    fn attach_vwap_column(
        &mut self,
        batch: DeltaBatch,
        vwap_col: Float64Array,
    ) -> Result<DeltaBatch, CoreError> {
        let in_schema = batch.payload.schema();
        let vwap_arr: ArrayRef = Arc::new(vwap_col);
        if let Some((ref cached_in, ref cached_out)) = self.cached_schema {
            if Arc::ptr_eq(cached_in, &in_schema) {
                return batch.with_prevalidated_column(Arc::clone(cached_out), vwap_arr);
            }
        }
        if in_schema.index_of("vwap_factor").is_err() {
            let mut fields: Vec<Arc<Field>> = in_schema.fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("vwap_factor", DataType::Float64, false)));
            let out_schema = Arc::new(Schema::new_with_metadata(
                fields,
                in_schema.metadata().clone(),
            ));
            self.cached_schema = Some((in_schema, Arc::clone(&out_schema)));
            return batch.with_prevalidated_column(out_schema, vwap_arr);
        }
        batch.with_column("vwap_factor", vwap_arr)
    }
}

#[inline]
fn eval_vwap_unique(
    batch: &DeltaBatch,
    eids: &[u32],
    price_vals: &[f64],
    vol_vals: &[f64],
    pv_pages: &mut [&mut [f64; VNODE_PAGE_LEN]],
    v_pages: &mut [&mut [f64; VNODE_PAGE_LEN]],
    overflow_dlq: &mut LazyDlqBuilder,
) -> Float64Array {
    let len = eids.len();
    batch.map_valid_rows_f64(|row, z_weight| {
        if row + ROF_PREFETCH_DISTANCE < len {
            let ahead_eid = eids[row + ROF_PREFETCH_DISTANCE];
            if ahead_eid != u32::MAX {
                let ap = (ahead_eid >> 12) as usize;
                let aslot = (ahead_eid & 4095) as usize;
                prefetch_slice_slot(&pv_pages[ap][..], aslot);
                prefetch_slice_slot(&v_pages[ap][..], aslot);
            }
        }
        let eid = eids[row];
        if eid == u32::MAX {
            return 0.0;
        }
        let page = (eid >> 12) as usize;
        let slot = (eid & 4095) as usize;
        let w = f64::from(z_weight);
        let p = price_vals[row];
        let v = vol_vals[row];
        let pv_cell = &mut pv_pages[page][slot];
        let v_cell = &mut v_pages[page][slot];
        let next_pv = *pv_cell + w * p * v;
        let next_v = *v_cell + w * v;
        let vwap = if next_v.abs() > 1e-12 {
            next_pv / next_v
        } else {
            0.0
        };
        if !next_pv.is_finite() || !next_v.is_finite() || !vwap.is_finite() {
            overflow_dlq.mark_dirty(row, DlqErrorCode::CastOrNumericOverflow);
            return 0.0;
        }
        *pv_cell = next_pv;
        *v_cell = next_v;
        vwap
    })
}

#[cold]
fn eval_vwap_cow(
    batch: &DeltaBatch,
    eids: &[u32],
    price_vals: &[f64],
    vol_vals: &[f64],
    sum_pv: &mut VNodePagedColumn<f64>,
    sum_v: &mut VNodePagedColumn<f64>,
    overflow_dlq: &mut LazyDlqBuilder,
) -> Float64Array {
    let len = eids.len();
    batch.map_valid_rows_f64(|row, z_weight| {
        if row + ROF_PREFETCH_DISTANCE < len {
            let ahead_eid = eids[row + ROF_PREFETCH_DISTANCE];
            if ahead_eid != u32::MAX {
                sum_pv.prefetch(ahead_eid);
                sum_v.prefetch(ahead_eid);
            }
        }
        let eid = eids[row];
        if eid == u32::MAX {
            return 0.0;
        }
        let w = f64::from(z_weight);
        let p = price_vals[row];
        let v = vol_vals[row];
        let next_pv = sum_pv.get(eid) + w * p * v;
        let next_v = sum_v.get(eid) + w * v;
        let vwap = if next_v.abs() > 1e-12 {
            next_pv / next_v
        } else {
            0.0
        };
        if !next_pv.is_finite() || !next_v.is_finite() || !vwap.is_finite() {
            overflow_dlq.mark_dirty(row, DlqErrorCode::CastOrNumericOverflow);
            return 0.0;
        }
        sum_pv.write(eid, next_pv);
        sum_v.write(eid, next_v);
        vwap
    })
}

fn prefilter_vwap_overflows(
    batch: &mut DeltaBatch, symbols: &StringViewArray, price_vals: &[f64], vol_vals: &[f64], index: &VNodeEntityIndex,
) -> Result<(), CoreError> {
    let (rows, has_null_syms) = (price_vals.len(), symbols.null_count() > 0);
    let weights = batch.z_weights.as_ref().map(ScalarBuffer::as_ref);
    let (mut pre_mask, mut pre_entries): (Option<BooleanBufferBuilder>, Vec<DlqEntry>) = (None, Vec::new());
    let mut seen_valid_syms: Option<HashSet<&[u8]>> = None;
    for row in 0..rows {
        if !batch.is_row_valid(row) { continue; }
        // Match Rust left-to-right precedence in eval_vwap_unique / eval_vwap_cow: (w * p) * v.
        let w = f64::from(weights.map_or(1, |ws| ws[row]));
        let (pv_delta, v_delta) = ((w * price_vals[row]) * vol_vals[row], w * vol_vals[row]);
        let sym = (!has_null_syms || !symbols.is_null(row)).then(|| symbols.value(row).as_bytes());
        let case_a = !pv_delta.is_finite() || !v_delta.is_finite();
        let case_b = !case_a && v_delta.abs() > 1e-12 && !(pv_delta / v_delta).is_finite();
        let mark = case_a || (case_b && sym.is_some_and(|s| {
            index.lookup_bytes(s).is_none() && !seen_valid_syms.get_or_insert_with(|| {
                (0..row)
                    .filter(|&r| batch.is_row_valid(r) && !pre_mask.as_ref().is_some_and(|b| b.get_bit(r)) && (!has_null_syms || !symbols.is_null(r)))
                    .map(|r| symbols.value(r).as_bytes())
                    .collect()
            }).contains(s)
        }));
        if mark {
            let bits = pre_mask.get_or_insert_with(|| { let mut b = BooleanBufferBuilder::new(rows); b.append_n(rows, false); b });
            bits.set_bit(row, true);
            pre_entries.push(DlqEntry { row_offset: u32::try_from(row).expect("dlq row fits in u32"), code: DlqErrorCode::CastOrNumericOverflow });
        } else if let (Some(seen), Some(s)) = (seen_valid_syms.as_mut(), sym) {
            seen.insert(s);
        }
    }
    if let Some(mut bits) = pre_mask {
        batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), Some(&bits.finish()))?;
        batch.dlq_entries.append(&mut pre_entries);
        batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
    }
    Ok(())
}

impl OperatorCartridge for CausalVwapCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "causal_vwap_alpha",
            read_columns: &["symbol", "price", "volume"],
            write_columns: &["vwap_factor"],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn state_schema_signature(&self) -> Option<OperatorStateSchema> {
        Some(OperatorStateSchema {
            slot_id: 0,
            operator_kind: "causal_vwap_alpha".to_string(),
            key_columns: vec!["symbol".to_string()],
            state_columns: vec!["sum_pv:F64".to_string(), "sum_v:F64".to_string()],
            config_compat_hash: deterministic_hash64(b"causal_vwap_alpha:v1"),
        })
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() == 0 {
            return self.attach_vwap_column(batch, Float64Array::from(Vec::<f64>::new()));
        }

        // Dirty rows in `price` or `volume` automatically set 1-bit `dlq_mask` without aborting.
        let symbols = batch.col_str_view("symbol")?;
        let prices = batch.col_f64_or_dlq("price")?;
        let volumes = batch.col_f64_or_dlq("volume")?;

        // Stage 1: Pre-DLQ finite-operand overflows before entity allocation, then resolve keys.
        let price_vals = prices.values().as_ref();
        let vol_vals = volumes.values().as_ref();
        prefilter_vwap_overflows(&mut batch, &symbols, price_vals, vol_vals, &state.index)?;
        let dlq_arr = batch.dlq_mask.as_ref().map(|m| BooleanArray::new(m.clone(), None));
        state.index.resolve_valid_str_views(&symbols, dlq_arr.as_ref(), &mut self.eids_scratch);
        let mut sum_pv = state.take_f64_col("sum_pv");
        let mut sum_v = state.take_f64_col("sum_v");

        // Stage 2: Hoist Arc uniqueness outside row loop when no snapshot holds frozen handles
        let eids = &self.eids_scratch;
        let mut overflow_dlq = LazyDlqBuilder::new(eids.len());
        let vwap_col = sum_pv
            .with_unique_pages(
                |pv_pages| {
                    sum_v.with_unique_pages(
                        |v_pages| {
                            Some(eval_vwap_unique(
                                &batch,
                                eids,
                                price_vals,
                                vol_vals,
                                pv_pages,
                                v_pages,
                                &mut overflow_dlq,
                            ))
                        },
                        |_| None,
                    )
                },
                |_| None,
            )
            .unwrap_or_else(|| {
                eval_vwap_cow(
                    &batch,
                    eids,
                    price_vals,
                    vol_vals,
                    &mut sum_pv,
                    &mut sum_v,
                    &mut overflow_dlq,
                )
            });

        let (added_mask, mut entries) = overflow_dlq.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        state.put_f64_col("sum_pv", sum_pv);
        state.put_f64_col("sum_v", sum_v);
        self.attach_vwap_column(batch, vwap_col)
    }
}

/// Vectorized minimum volume filter operator tracking filtered row counts in `EvalContext`
/// so the Iron Ledger conservation law remains exact.
pub struct MinVolumeFilterCartridge {
    pub min_volume: f64,
}

impl OperatorCartridge for MinVolumeFilterCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "min_volume_filter",
            read_columns: &["volume"],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Ok(batch);
        }
        let volumes = batch.col_f64_or_dlq("volume")?;
        let vol_vals = volumes.values().as_ref();

        // Keep ALL dirty rows in the batch until egress so they route cleanly to `Aux DLQ`
        // rather than getting miscounted as `Filtered`.
        let mut keep_builder = BooleanBufferBuilder::new(rows);
        let mut dropped_valid = 0u64;
        for (r, &vol) in vol_vals.iter().enumerate() {
            if !batch.is_row_valid(r) || vol >= self.min_volume {
                keep_builder.append(true);
            } else {
                keep_builder.append(false);
                dropped_valid += 1;
            }
        }
        if dropped_valid == 0 {
            return Ok(batch);
        }

        ctx.filtered_rows += dropped_valid;
        let kept_rows = rows - dropped_valid as usize;
        let keep_buf = keep_builder.finish();
        let pred = BooleanArray::new(keep_buf.clone(), None);
        let next_payload = filter_record_batch(&batch.payload, &pred)?;

        let next_dlq = if let Some(ref mask) = batch.dlq_mask {
            let mut builder = BooleanBufferBuilder::new(kept_rows);
            let mut any_dirty = false;
            for r in keep_buf.set_indices() {
                let dirty = mask.value(r);
                any_dirty |= dirty;
                builder.append(dirty);
            }
            any_dirty.then(|| builder.finish())
        } else {
            None
        };

        let remapped_entries = if batch.dlq_entries.is_empty() {
            Vec::new()
        } else {
            let mut old_to_new: Vec<Option<u32>> = vec![None; rows];
            for (next_idx, r) in keep_buf.set_indices().enumerate() {
                old_to_new[r] = Some(next_idx as u32);
            }
            batch
                .dlq_entries
                .iter()
                .filter_map(|e| {
                    old_to_new
                        .get(e.row_offset as usize)
                        .and_then(|opt| *opt)
                        .map(|new_offset| DlqEntry {
                            row_offset: new_offset,
                            code: e.code,
                        })
                })
                .collect()
        };

        let next_weights = batch.z_weights.as_ref().map(|w| {
            let ws = w.as_ref();
            let mut kept_w = Vec::with_capacity(kept_rows);
            for r in keep_buf.set_indices() {
                kept_w.push(ws[r]);
            }
            ScalarBuffer::from(kept_w)
        });

        let mut out = DeltaBatch::try_new(batch.envelope, next_payload, next_dlq, next_weights)?;
        out.dlq_entries = remapped_entries;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{RecordBatch, StringViewArray};
    use arrow_buffer::BooleanBuffer;
    use deltaring_core::FrameEnvelope;

    fn mk_batch_weighted(
        syms: Vec<String>,
        prices: Vec<f64>,
        vols: Vec<f64>,
        dlq: Option<BooleanBuffer>,
        weights: Option<Vec<i32>>,
    ) -> DeltaBatch {
        let rows = syms.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(syms.iter().map(String::as_str).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(vols)),
            ],
        )
        .unwrap();
        let zw = weights.map(ScalarBuffer::from);
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, rows as u32), rb, dlq, zw).unwrap()
    }

    fn mk_batch(syms: Vec<String>, prices: Vec<f64>, vols: Vec<f64>, dlq: Option<BooleanBuffer>) -> DeltaBatch {
        mk_batch_weighted(syms, prices, vols, dlq, None)
    }

    #[test]
    fn r6_k5_dirty_vwap_rows_skip_entity_state_and_match_batch_parity() {
        // 1. Sustained dirty rows (NaN price + Inf volume + pre-set dlq_mask) with unique short & arena keys.
        let mut op = CausalVwapCartridge::new();
        let mut state = VNodeState::default();
        let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 1000, filtered_rows: 0, synthesized_rows: 0 };
        let mut syms = Vec::new();
        let mut prices = Vec::new();
        let mut vols = Vec::new();
        let mut pre_dlq = BooleanBufferBuilder::new(200);
        for i in 0..200usize {
            let s = if i % 2 == 0 {
                format!("BAD_{i:04}")
            } else {
                format!("bad_arena_poison_symbol_{i:06}_padding_xyz")
            };
            syms.push(s);
            prices.push(if i % 3 == 0 { f64::NAN } else { 10.0 });
            vols.push(if i % 3 == 1 { f64::INFINITY } else { 5.0 });
            pre_dlq.append(i % 3 == 2);
        }
        let dirty_batch = mk_batch(syms, prices, vols, Some(pre_dlq.finish()));
        let out = op.process(&mut ctx, dirty_batch, &mut state).unwrap();
        assert_eq!(out.dlq_count(), 200);
        assert_eq!(state.index.active_entities(), 0);
        assert_eq!(state.index.high_water_mark(), 0);
        assert!(state.index.arena_snapshot_handles().0.is_empty());
        assert!(state.index.arena_snapshot_handles().1.is_empty());

        // 2. Mixed valid + dirty rows (> ROF_PREFETCH_DISTANCE=40) across batch=64 vs single batch parity
        //    on both unique-page and CoW paths.
        let total = 256usize;
        let run = |chunk: usize, hold_cow: bool| -> (Vec<u64>, u32, u32) {
            let mut op_r = CausalVwapCartridge::new();
            let mut st = VNodeState::default();
            let mut cx = EvalContext { epoch_id: 1, watermark_ts: 1000, filtered_rows: 0, synthesized_rows: 0 };
            let mut bits = Vec::with_capacity(total);
            let mut held = None;
            let mut start = 0usize;
            while start < total {
                let end = (start + chunk).min(total);
                let (mut s, mut p, mut v) = (Vec::new(), Vec::new(), Vec::new());
                for i in start..end {
                    let is_bad = i % 5 == 0;
                    s.push(if is_bad { format!("dirty_unique_symbol_long_{i:05}") } else { format!("SYM_{}", i % 4) });
                    p.push(if is_bad { f64::NAN } else { 100.0 + (i % 7) as f64 });
                    v.push(if is_bad { 0.0 } else { 1.0 + (i % 3) as f64 });
                }
                let res = op_r.process(&mut cx, mk_batch(s, p, v, None), &mut st).unwrap();
                let col = res.payload.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                for r in 0..col.len() {
                    bits.push(col.value(r).to_bits());
                }
                if hold_cow && held.is_none() {
                    held = Some(st.freeze_vnode());
                }
                start = end;
            }
            (bits, st.index.active_entities(), st.index.high_water_mark())
        };
        let (b64, a64, h64) = run(64, false);
        let (ball, aall, hall) = run(total, false);
        let (bcow, acow, hcow) = run(64, true);
        assert_eq!(b64, ball, "batch=64 vs batch=256 VWAP output must be bit-identical");
        assert_eq!(b64, bcow, "unique vs CoW VWAP output must be bit-identical");
        assert_eq!((a64, h64), (4, 4));
        assert_eq!((aall, hall), (4, 4));
        assert_eq!((acow, hcow), (4, 4));
    }

    #[test]
    fn r7_k1_finite_operand_overflow_skips_entity_alloc_and_preserves_parity() {
        let new_ctx = || EvalContext { epoch_id: 1, watermark_ts: 1000, filtered_rows: 0, synthesized_rows: 0 };
        let run_seq = |rows: &[(String, f64, f64, i32)], chunk: usize, hold_cow: bool| {
            let mut op = CausalVwapCartridge::new();
            let mut st = VNodeState::default();
            let mut cx = new_ctx();
            let mut bits = Vec::with_capacity(rows.len());
            let mut dlq_total = 0usize;
            let mut held = None;
            for slice in rows.chunks(chunk) {
                let s = slice.iter().map(|r| r.0.clone()).collect();
                let p = slice.iter().map(|r| r.1).collect();
                let v = slice.iter().map(|r| r.2).collect();
                let w = slice.iter().map(|r| r.3).collect();
                let out = op.process(&mut cx, mk_batch_weighted(s, p, v, None, Some(w)), &mut st).unwrap();
                dlq_total += out.dlq_count();
                let col = out.payload.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
                bits.extend((0..col.len()).map(|i| col.value(i).to_bits()));
                if hold_cow && held.is_none() {
                    held = Some(st.freeze_vnode());
                }
            }
            (bits, dlq_total, st)
        };

        // 1. All finite-operand Case A overflows with unique >15B arena symbols allocate 0 entities.
        let mut poison = Vec::new();
        for i in 0..160usize {
            let key = format!("overflow_arena_poison_sym_{i:05}_pad");
            match i % 5 {
                0 => poison.push((key, 1e200, 1e200, 1)),
                1 => poison.push((key, 1e308, 2.0, 1)),
                2 => poison.push((key, 1.0, 1e308, 2)),
                3 => poison.push((key, 1e308, 0.5, 2)), // left-to-right (2.0 * 1e308) * 0.5 == inf
                _ => poison.push((key, 1e308, 2.0, -1)),
            }
        }
        // Case A followed by max-price tuple on the exact same fresh key stays unallocated.
        poison.push(("shared_case_a_then_max_symbol_pad".to_string(), 1e308, 2.0, 1));
        poison.push(("shared_case_a_then_max_symbol_pad".to_string(), f64::MAX, 1.01e-12, 1));
        let (p_bits, p_dlq, p_st) = run_seq(&poison[..161], 161, false);
        assert_eq!(p_dlq, 161);
        assert_eq!(p_st.index.active_entities(), 0);
        assert_eq!(p_st.index.high_water_mark(), 0);
        assert!(p_st.index.arena_snapshot_handles().0.is_empty());
        assert!(p_st.index.arena_snapshot_handles().1.is_empty());
        assert!(p_bits.iter().all(|&b| b == 0.0_f64.to_bits()));

        // Verify Case A + same-key follow-up with w=0 (1e308 * 1e308 * 0.0 == 0.0) matches parity.
        let mut mixed = Vec::new();
        for i in 0..128usize {
            let sym = format!("MIX_{:02}_arena_padding_xyz", i % 3);
            match i % 8 {
                0 => mixed.push((sym, -1.0, 1.0, 1)),
                1 => mixed.push((sym, f64::MAX, 1.01e-12, 1)), // IEEE-754 finite quotient (~1.797e308)
                2 => mixed.push((sym, 1e308, 1e308, 0)),       // (0.0 * 1e308) * 1e308 == 0.0
                3 => mixed.push((sym, 1e200, 1e200, 1)),       // Case A
                4 => mixed.push((sym, 1e308, 2.0, 1)),         // Case A
                5 => mixed.push((sym, 1.0, 1e308, 2)),         // Case A
                6 => mixed.push((sym, 1e308, 0.5, 2)),         // Case A (left-to-right precedence)
                _ => mixed.push((sym, 25.0, 2.0, 1)),
            }
        }
        // Place same-key cross-boundary pair right across chunk=64 (rows 63 and 64).
        mixed[63] = ("CROSS_CHUNK_X_ARENA_PAD".to_string(), -1.0, 1.0, 1);
        mixed[64] = ("CROSS_CHUNK_X_ARENA_PAD".to_string(), f64::MAX, 1.01e-12, 1);

        let (b64, d64, s64) = run_seq(&mixed, 64, false);
        let (ball, dall, sall) = run_seq(&mixed, mixed.len(), false);
        let (bcow, dcow, scow) = run_seq(&mixed, 64, true);
        assert_eq!(b64, ball, "batch=64 vs full-batch VWAP must be bit-identical");
        assert_eq!(b64, bcow, "unique vs CoW VWAP must be bit-identical");
        assert_eq!((d64, dall, dcow), (64, 64, 64));
        assert_eq!(s64.index.active_entities(), 4);
        assert_eq!(sall.index.active_entities(), 4);
        assert_eq!(scow.index.active_entities(), 4);

        // 2. Standalone fresh key with (f64::MAX, 1.01e-12, w=1): finite in IEEE-754 RNE.
        let solo = vec![("fresh_max_price_symbol_padding".to_string(), f64::MAX, 1.01e-12, 1)];
        let (s_bits, s_dlq, s_st) = run_seq(&solo, 1, false);
        assert_eq!(s_dlq, 0);
        assert!(f64::from_bits(s_bits[0]).is_finite());
        assert_eq!(s_st.index.active_entities(), 1);
        // Same key with Case A first then finite max-price tuple: only the Case A row is DLQ'd.
        let (d_bits, d_dlq, d_st) = run_seq(&poison[160..162], 2, false);
        assert_eq!(d_dlq, 1);
        assert_eq!(d_st.index.active_entities(), 1);
        assert!(f64::from_bits(d_bits[1]).is_finite());
        // Check w=0 alone on fresh key: finite 0.0, not DLQ'd.
        let zero_w = vec![("zero_weight_fresh_symbol_padding".to_string(), 1e308, 1e308, 0)];
        let (z_bits, z_dlq, z_st) = run_seq(&zero_w, 1, false);
        assert_eq!(z_dlq, 0);
        assert_eq!(z_bits[0], 0.0_f64.to_bits());
        assert_eq!(z_st.index.active_entities(), 1);
    }
}
