use std::sync::Arc;

use arrow_array::{BooleanArray, Float64Array};
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_select::filter::filter_record_batch;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqEntry, DlqErrorCode, LazyDlqBuilder,
    DeltaBatch,
};
use deltaring_state::{VNodeState, ROF_PREFETCH_DISTANCE};

use crate::executor::{EvalContext, OperatorCartridge};

/// Reference stdlib stateful operator (`deltaring_v3_0.md` §5.3 & §7.2):
/// Computes DBSP Z-weight-aware causal online VWAP (`vwap_factor`) over `VNodePagedColumn<f64>`
/// SoA pages with two-stage ROF hardware prefetching.
#[derive(Default)]
pub struct CausalVwapCartridge {
    eids_scratch: Vec<u32>,
}

impl CausalVwapCartridge {
    pub fn new() -> Self {
        Self {
            eids_scratch: Vec::with_capacity(1024),
        }
    }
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

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.num_rows() == 0 {
            let empty_vwap = Arc::new(Float64Array::from(Vec::<f64>::new()));
            return batch.with_column("vwap_factor", empty_vwap);
        }

        // Dirty rows in `price` or `volume` automatically set 1-bit `dlq_mask` without aborting.
        let symbols = batch.col_str_view("symbol")?;
        let prices = batch.col_f64_or_dlq("price")?;
        let volumes = batch.col_f64_or_dlq("volume")?;

        // Stage 1: Batch key resolution + ROF out-of-line buffer prefetch
        state.index.resolve_str_views(&symbols, &mut self.eids_scratch);
        let mut sum_pv = state.take_f64_col("sum_pv");
        let mut sum_v = state.take_f64_col("sum_v");

        // Stage 2: Pure Safe Rust loop with ROF state-page prefetch & DBSP Z-weight awareness
        let eids = &self.eids_scratch;
        let len = eids.len();
        let mut overflow_dlq = LazyDlqBuilder::new(len);
        let vwap_col = batch.map_valid_rows_f64(|row, z_weight| {
            if row + ROF_PREFETCH_DISTANCE < len {
                let ahead_eid = eids[row + ROF_PREFETCH_DISTANCE];
                sum_pv.prefetch(ahead_eid);
                sum_v.prefetch(ahead_eid);
            }
            let eid = eids[row];
            let w = f64::from(z_weight);
            let p = prices.value(row);
            let v = volumes.value(row);
            let next_pv = sum_pv.get(eid) + w * p * v;
            let next_v = sum_v.get(eid) + w * v;
            if !next_pv.is_finite() || !next_v.is_finite() {
                overflow_dlq.mark_dirty(row, DlqErrorCode::CastOrNumericOverflow);
                return 0.0;
            }
            sum_pv.write(eid, next_pv);
            sum_v.write(eid, next_v);
            if next_v.abs() > 1e-12 {
                next_pv / next_v
            } else {
                0.0
            }
        });

        let (added_mask, mut entries) = overflow_dlq.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
        state.put_f64_col("sum_pv", sum_pv);
        state.put_f64_col("sum_v", sum_v);
        batch.with_column("vwap_factor", Arc::new(vwap_col))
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

        // Keep ALL dirty rows in the batch until egress so they route cleanly to `Aux DLQ`
        // rather than getting miscounted as `Filtered`.
        let mut keep_flags = Vec::with_capacity(rows);
        let mut dropped_valid = 0u64;
        for r in 0..rows {
            if !batch.is_row_valid(r) || volumes.value(r) >= self.min_volume {
                keep_flags.push(true);
            } else {
                keep_flags.push(false);
                dropped_valid += 1;
            }
        }
        if dropped_valid == 0 {
            return Ok(batch);
        }

        ctx.filtered_rows += dropped_valid;
        let kept_rows = rows - dropped_valid as usize;
        let pred = BooleanArray::from(keep_flags.clone());
        let next_payload = filter_record_batch(&batch.payload, &pred)?;

        let next_dlq = if let Some(ref mask) = batch.dlq_mask {
            let mut builder = BooleanBufferBuilder::new(kept_rows);
            let mut any_dirty = false;
            for (r, &keep) in keep_flags.iter().enumerate() {
                if keep {
                    let dirty = mask.value(r);
                    any_dirty |= dirty;
                    builder.append(dirty);
                }
            }
            any_dirty.then(|| builder.finish())
        } else {
            None
        };

        let remapped_entries = if batch.dlq_entries.is_empty() {
            Vec::new()
        } else {
            let mut old_to_new: Vec<Option<u32>> = vec![None; rows];
            let mut next_idx = 0u32;
            for (r, &keep) in keep_flags.iter().enumerate() {
                if keep {
                    old_to_new[r] = Some(next_idx);
                    next_idx += 1;
                }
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
            let mut kept_w = Vec::with_capacity(kept_rows);
            for (r, &keep) in keep_flags.iter().enumerate() {
                if keep {
                    kept_w.push(w[r]);
                }
            }
            ScalarBuffer::from(kept_w)
        });

        let mut out = DeltaBatch::try_new(batch.envelope, next_payload, next_dlq, next_weights)?;
        out.dlq_entries = remapped_entries;
        Ok(out)
    }
}
