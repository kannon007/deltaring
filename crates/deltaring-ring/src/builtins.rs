use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Float64Array};
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::filter::filter_record_batch;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    deterministic_hash64, frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqEntry,
    DlqErrorCode, LazyDlqBuilder,
};
use deltaring_state::{
    prefetch_slice_slot, VNodePagedColumn, VNodeState, ROF_PREFETCH_DISTANCE, VNODE_PAGE_LEN,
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

        // Stage 1: Batch key resolution + ROF bucket prefetch (skipping dirty DLQ rows)
        let dlq_arr = batch.dlq_mask.as_ref().map(|m| BooleanArray::new(m.clone(), None));
        state.index.resolve_valid_str_views(&symbols, dlq_arr.as_ref(), &mut self.eids_scratch);
        let mut sum_pv = state.take_f64_col("sum_pv");
        let mut sum_v = state.take_f64_col("sum_v");

        // Stage 2: Hoist Arc uniqueness outside row loop when no snapshot holds frozen handles
        let eids = &self.eids_scratch;
        let price_vals = prices.values().as_ref();
        let vol_vals = volumes.values().as_ref();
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

    fn mk_batch(syms: Vec<String>, prices: Vec<f64>, vols: Vec<f64>, dlq: Option<BooleanBuffer>) -> DeltaBatch {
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
        DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, rows as u32), rb, dlq, None).unwrap()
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
}
