//! 1-to-1 Stateless Row-Metadata Preservation (`changed_cols_mask`, DLQ-filtered `row_kinds`,
//! `KEY_ONLY_DELETES`) and Partial-Column Fail-Closed Guard for [`crate::runner::RingTransformStage`].
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::ScalarBuffer;
use arrow_row::{RowConverter, SortField};
use arrow_schema::Schema;
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, FrameEnvelope};

use crate::model::{ChangelogBatch, ConnectorError};
use crate::runner::dlq_store::DlqOriginStage;

fn find_schema_col_index(schema: &Schema, name: &str) -> Option<usize> {
    schema.column_with_name(name).map(|(i, _)| i).or_else(|| {
        schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(name))
    })
}

const MAX_ALIGNMENT_FRONTIER: usize = 64;
const MAX_ALIGNMENT_STATES: usize = 262_144;

/// Validates incoming partial-column CDC masks (`changed_cols_mask` containing `false` bits)
/// BEFORE stepping any batch into the ring: rejects non-1:1/SQL/Wasm/stateful stages and any
/// enricher input, active privacy rule, dynamic fail-closed column, or watermark column whose
/// mask bit is `false` (excluding `enricher_output_col` from post-enricher ring/watermark checks
/// because `pre_enricher` populates it before the ring runs).
pub(crate) fn validate_partial_mask_batches(
    batches: &[ChangelogBatch],
    preserve_row_meta: bool,
    static_read_cols: &BTreeSet<String>,
    fail_closed_cols: Option<&Arc<RwLock<BTreeSet<String>>>>,
    watermark_col: Option<&str>,
    enricher_inputs: &[String],
    enricher_output_col: Option<&str>,
) -> Result<(), ConnectorError> {
    let any_omitted = batches
        .iter()
        .any(|cb| cb.changed_cols_mask.as_deref().is_some_and(|m| m.iter().any(|&bit| !bit)));
    if !any_omitted {
        return Ok(());
    }
    if !preserve_row_meta {
        return Err(ConnectorError::PreflightRejected(
            "partial-column CDC update with omitted columns (changed_cols_mask has false bits) \
             cannot safely execute through stateful/SQL/Wasm/non-1:1 transform; enable full row \
             image (e.g. REPLICA IDENTITY FULL / binlog_row_image=FULL)"
                .into(),
        ));
    }
    let dyn_fc: Option<BTreeSet<String>> =
        fail_closed_cols.map(|h| h.read().unwrap_or_else(|p| p.into_inner()).clone());
    let is_enriched_out = |name: &str| {
        enricher_output_col.is_some_and(|eo| eo.eq_ignore_ascii_case(name))
    };
    for cb in batches {
        let Some(mask) = cb.changed_cols_mask.as_deref() else { continue };
        if !mask.iter().any(|&bit| !bit) {
            continue;
        }
        let schema = cb.batch.payload.schema();
        let post_enrich_reads = static_read_cols
            .iter()
            .map(String::as_str)
            .chain(dyn_fc.iter().flat_map(|s| s.iter().map(String::as_str)))
            .chain(watermark_col)
            .filter(|col_name| !is_enriched_out(col_name));
        for col_name in enricher_inputs.iter().map(String::as_str).chain(post_enrich_reads) {
            if let Some(idx) = find_schema_col_index(schema.as_ref(), col_name) {
                if mask.get(idx) == Some(&false) {
                    return Err(ConnectorError::PreflightRejected(format!(
                        "partial-column CDC update omitted column '{col_name}' \
                         (changed_cols_mask[{idx}]=false) required by active transform/privacy rule; \
                         enable full row image (e.g. REPLICA IDENTITY FULL / binlog_row_image=FULL)"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Maps an input batch's `changed_cols_mask` onto `out_schema` by column name (newly added columns
/// and any pre-ring `enricher_output_col` replaced in place force `true`; untouched omitted
/// columns preserve `false`).
pub(crate) fn map_changed_cols_mask(
    in_schema: &Schema,
    out_schema: &Schema,
    in_mask: Option<&[bool]>,
    enricher_output_col: Option<&str>,
) -> Option<Vec<bool>> {
    let sm = in_mask?;
    Some(
        out_schema
            .fields()
            .iter()
            .map(|out_f| {
                if enricher_output_col.is_some_and(|col| out_f.name().eq_ignore_ascii_case(col)) {
                    return true;
                }
                find_schema_col_index(in_schema, out_f.name())
                    .is_none_or(|si| sm.get(si).copied().unwrap_or(true))
            })
            .collect(),
    )
}

pub(crate) fn has_mixed_row_kinds(kinds: &[u8]) -> bool {
    kinds.first().is_some_and(|&k0| kinds.iter().any(|&k| k != k0))
}

/// Filters `cb.row_kinds` through pre-ring `frame.is_row_valid(r)` when `preserve_row_meta` is active.
pub(crate) fn filter_pre_ring_row_kinds(
    preserve_row_meta: bool,
    row_kinds: Option<&ScalarBuffer<u8>>,
    frame: &DeltaBatch,
) -> Option<Vec<u8>> {
    if !preserve_row_meta {
        return None;
    }
    row_kinds.map(|ks| {
        if frame.dlq_count() == 0 {
            ks.as_ref().to_vec()
        } else {
            (0..frame.num_rows())
                .filter(|&r| frame.is_row_valid(r))
                .filter_map(|r| ks.get(r).copied())
                .collect()
        }
    })
}

/// Filters `surviving_kinds` across any ring-operator DLQ removals in `step_dlq`, preserving exact
/// per-row `RowKind` alignment for 1-to-1 stateless transforms (falling back to `None` only if
/// genuinely ambiguous).
pub(crate) fn filter_kinds_after_ring_dlq(
    in_frame: Option<&DeltaBatch>,
    surviving_kinds: Option<&[u8]>,
    out_rb: &RecordBatch,
    out_weights: Option<&ScalarBuffer<i32>>,
    step_dlq: &[(RecordBatch, Vec<DlqErrorCode>, DlqOriginStage)],
    static_read_cols: &BTreeSet<String>,
    fail_closed_cols: Option<&Arc<RwLock<BTreeSet<String>>>>,
) -> Option<ScalarBuffer<u8>> {
    let ks = surviving_kinds?;
    let n_out = out_rb.num_rows();
    if n_out == 0 {
        return None;
    }
    if step_dlq.is_empty() && n_out == ks.len() {
        return Some(ScalarBuffer::from(ks.to_vec()));
    }
    if !has_mixed_row_kinds(ks) {
        let &k0 = ks.first()?;
        return Some(ScalarBuffer::from(vec![k0; n_out]));
    }
    let clean = in_frame?;
    let n_dlq: usize = step_dlq.iter().map(|(b, _, _)| b.num_rows()).sum();
    if n_dlq == 0 && n_out == ks.len() {
        return Some(ScalarBuffer::from(ks.to_vec()));
    }
    if n_out + n_dlq != ks.len()
        || step_dlq.len() != 1
        || clean.num_rows() != ks.len()
        || out_weights.is_some_and(|w| w.len() != n_out)
    {
        return None;
    }
    let n_out_u32 = u32::try_from(n_out).ok()?;
    let dlq_rb = &step_dlq[0].0;
    let dyn_fc = fail_closed_cols.map(|h| h.read().unwrap_or_else(|p| p.into_inner()).clone());
    let is_modified = |name: &str| {
        static_read_cols.iter().any(|c| c.eq_ignore_ascii_case(name))
            || dyn_fc.as_ref().is_some_and(|s| s.iter().any(|c| c.eq_ignore_ascii_case(name)))
    };

    let (in_sc, out_sc, dlq_sc) = (clean.payload.schema(), out_rb.schema(), dlq_rb.schema());
    let mut col_triples: Vec<(usize, usize, usize)> = Vec::new();
    let mut sort_fields: Vec<SortField> = Vec::new();
    for (ii, f) in in_sc.fields().iter().enumerate() {
        if is_modified(f.name()) {
            continue;
        }
        if let (Some((oi, of)), Some((di, df))) =
            (out_sc.column_with_name(f.name()), dlq_sc.column_with_name(f.name()))
        {
            if of.data_type() == f.data_type() && df.data_type() == f.data_type() {
                col_triples.push((ii, oi, di));
                sort_fields.push(SortField::new(f.data_type().clone()));
            }
        }
    }
    let conv_pair = if !col_triples.is_empty() {
        let conv = RowConverter::new(sort_fields).ok()?;
        let c_cols: Vec<ArrayRef> =
            col_triples.iter().map(|&(i, _, _)| Arc::clone(clean.payload.column(i))).collect();
        let o_cols: Vec<ArrayRef> =
            col_triples.iter().map(|&(_, o, _)| Arc::clone(out_rb.column(o))).collect();
        let d_cols: Vec<ArrayRef> =
            col_triples.iter().map(|&(_, _, d)| Arc::clone(dlq_rb.column(d))).collect();
        Some((
            conv.convert_columns(&c_cols).ok()?,
            conv.convert_columns(&o_cols).ok()?,
            conv.convert_columns(&d_cols).ok()?,
        ))
    } else {
        None
    };

    let match_v = |r: usize, vi: usize| -> bool {
        vi < n_out
            && clean.z_weight(r) == out_weights.map_or(1, |w| w[vi])
            && conv_pair.as_ref().is_none_or(|(cr, or, _)| cr.row(r) == or.row(vi))
    };
    let match_d = |r: usize, di: usize| -> bool {
        di < n_dlq && conv_pair.as_ref().is_none_or(|(cr, _, dr)| cr.row(r) == dr.row(di))
    };
    // Exact bounded forward reachability DP over `(r, vi)` (`di = r - vi`).
    let n = ks.len();
    let mut fwd: Vec<Vec<u32>> = Vec::with_capacity(n + 1);
    fwd.push(vec![0]);
    let mut total_states = 1usize;
    for r in 0..n {
        let prev = &fwd[r];
        let mut next: Vec<u32> = Vec::with_capacity(prev.len().min(MAX_ALIGNMENT_FRONTIER));
        for &vi_u32 in prev {
            let (vi, di) = (vi_u32 as usize, r - vi_u32 as usize);
            if di < n_dlq && match_d(r, di) && next.last() != Some(&vi_u32) {
                next.push(vi_u32);
            }
            if vi < n_out && match_v(r, vi) && next.last() != Some(&(vi_u32 + 1)) {
                next.push(vi_u32 + 1);
            }
            if next.len() > MAX_ALIGNMENT_FRONTIER {
                return None;
            }
        }
        total_states = total_states.saturating_add(next.len());
        if next.is_empty() || total_states > MAX_ALIGNMENT_STATES {
            return None;
        }
        fwd.push(next);
    }
    if fwd[n].binary_search(&n_out_u32).is_err() {
        return None;
    }

    // Exact backward reachability pass: fail closed (`None`) if any `out[vi]` can receive
    // distinct `RowKind`s across valid `(0, 0) -> (n, n_out)` alignments.
    let mut live_next: Vec<u32> = vec![n_out_u32];
    let mut out_kinds: Vec<Option<u8>> = vec![None; n_out];
    for r in (0..n).rev() {
        let k = ks[r];
        let mut live_curr: Vec<u32> = Vec::with_capacity(fwd[r].len());
        for &vi_u32 in &fwd[r] {
            let (vi, di) = (vi_u32 as usize, r - vi_u32 as usize);
            let can_d = di < n_dlq && match_d(r, di) && live_next.binary_search(&vi_u32).is_ok();
            let can_v =
                vi < n_out && match_v(r, vi) && live_next.binary_search(&(vi_u32 + 1)).is_ok();
            if can_v {
                match out_kinds[vi] {
                    None => out_kinds[vi] = Some(k),
                    Some(prev) if prev != k => return None,
                    Some(_) => {}
                }
            }
            if can_d || can_v {
                live_curr.push(vi_u32);
            }
        }
        if live_curr.is_empty() {
            return None;
        }
        live_next = live_curr;
    }
    out_kinds.into_iter().collect::<Option<Vec<u8>>>().map(ScalarBuffer::from)
}

pub(crate) struct StepMetaContext<'a> {
    pub(crate) pipeline_id: u32,
    pub(crate) table_ord: u32,
    pub(crate) epoch_id: u64,
    pub(crate) preserve_row_meta: bool,
    pub(crate) in_schema: &'a Schema,
    pub(crate) in_mask: Option<&'a [bool]>,
    pub(crate) in_key_only: bool,
    pub(crate) enricher_output_col: Option<&'a str>,
    pub(crate) clean_ref: Option<&'a DeltaBatch>,
    pub(crate) surviving_kinds: Option<&'a [u8]>,
    pub(crate) static_read_cols: &'a BTreeSet<String>,
    pub(crate) fail_closed_cols: Option<&'a Arc<RwLock<BTreeSet<String>>>>,
}

pub(crate) struct EpochOutputCollector {
    pub(crate) out_batches: Vec<ChangelogBatch>,
    pub(crate) dlq_batches: Vec<RecordBatch>,
    pub(crate) dlq_codes: Vec<Vec<DlqErrorCode>>,
    pub(crate) dlq_columns: Vec<Vec<Option<String>>>,
    pub(crate) dlq_stages: Vec<DlqOriginStage>,
    pub(crate) pre_dlq_rows: u64,
}

impl EpochOutputCollector {
    pub(crate) fn with_capacity(n: usize) -> Self {
        Self {
            out_batches: Vec::with_capacity(n), dlq_batches: Vec::new(), dlq_codes: Vec::new(),
            dlq_columns: Vec::new(), dlq_stages: Vec::new(), pre_dlq_rows: 0,
        }
    }

    pub(crate) fn push_pre_dlq(&mut self, rb: RecordBatch, codes: Vec<DlqErrorCode>, cols: Vec<Option<String>>) {
        self.pre_dlq_rows = self.pre_dlq_rows.saturating_add(rb.num_rows() as u64);
        self.dlq_batches.push(rb); self.dlq_codes.push(codes);
        self.dlq_columns.push(cols); self.dlq_stages.push(DlqOriginStage::PreTransform);
    }

    pub(crate) fn push_dlq_pairs(&mut self, pairs: Vec<(RecordBatch, Vec<DlqErrorCode>, DlqOriginStage)>) {
        for (rb, codes, stage) in pairs {
            let n = rb.num_rows();
            self.dlq_batches.push(rb);
            self.dlq_codes.push(if codes.len() == n { codes } else { vec![DlqErrorCode::WasmTrap; n] });
            self.dlq_columns.push(vec![None; n]); self.dlq_stages.push(stage);
        }
    }

    pub(crate) fn push_step_outputs(
        &mut self,
        ctx: &StepMetaContext<'_>,
        step_committed: Vec<(RecordBatch, Option<ScalarBuffer<i32>>)>,
        step_dlq: Vec<(RecordBatch, Vec<DlqErrorCode>, DlqOriginStage)>,
    ) -> Result<(), ConnectorError> {
        let single_out = step_committed.len() == 1;
        for (rb, z_weights) in step_committed {
            let mut env = FrameEnvelope::new_data(
                ctx.pipeline_id, ctx.table_ord, 0, ctx.epoch_id, 0, 1, rb.num_rows() as u32,
            );
            if ctx.preserve_row_meta && ctx.in_key_only {
                env.flags |= frame_flags::KEY_ONLY_DELETES;
            }
            let out_mask = if ctx.preserve_row_meta {
                map_changed_cols_mask(
                    ctx.in_schema, rb.schema().as_ref(), ctx.in_mask, ctx.enricher_output_col,
                )
            } else {
                None
            };
            let out_kinds = if ctx.preserve_row_meta && single_out {
                filter_kinds_after_ring_dlq(
                    ctx.clean_ref, ctx.surviving_kinds, &rb, z_weights.as_ref(),
                    &step_dlq, ctx.static_read_cols, ctx.fail_closed_cols,
                )
            } else {
                None
            };
            self.out_batches.push(ChangelogBatch {
                batch: DeltaBatch::try_new(env, rb, None, z_weights)?,
                row_kinds: out_kinds,
                changed_cols_mask: out_mask,
            });
        }
        self.push_dlq_pairs(step_dlq);
        Ok(())
    }

    pub(crate) fn push_tail_outputs(
        &mut self,
        pipeline_id: u32,
        table_ord: u32,
        epoch_id: u64,
        eff_wm: i64,
        tail_committed: Vec<(RecordBatch, Option<ScalarBuffer<i32>>)>,
        tail_dlq: Vec<(RecordBatch, Vec<DlqErrorCode>, DlqOriginStage)>,
    ) -> Result<(), ConnectorError> {
        for (rb, z_weights) in tail_committed {
            let env = FrameEnvelope::new_data(
                pipeline_id, table_ord, 0, epoch_id, eff_wm, 1, rb.num_rows() as u32,
            );
            self.out_batches.push(ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, z_weights)?));
        }
        for cb in &mut self.out_batches {
            cb.batch.envelope.watermark_ts = eff_wm;
        }
        self.push_dlq_pairs(tail_dlq);
        Ok(())
    }
}
