//! Packed `VNodeBlobColumn` incremental rolling Ridge regression buffer & `faer 0.24` solver.
//!
//! Stores a compact binary header `[MAGIC_V2 | head | count | sub_ops | xtx(p*p) | xty(p)]`
//! followed by active positive-weight ring samples `(x_1..x_p, y, w > 0)` in little-endian `f64`.
//! Positive updates maintain `(X^T W X, X^T W y)` in `O(p^2)` via rank-1 add / eviction-subtract
//! with deterministic periodic & cancellation-triggered exact rebuilds, reusing scratch `faer::Mat`s.

use std::collections::BTreeSet;

use deltaring_core::deterministic_hash64;
use deltaring_ring::OperatorStateSchema;
use faer::dyn_stack::{MemBuffer, MemStack, StackReq};
use faer::linalg::cholesky::llt::factor::{cholesky_in_place, cholesky_in_place_scratch};
use faer::linalg::cholesky::llt::solve::solve_in_place;
use faer::linalg::solvers::Solve;
use faer::{Mat, Par, Spec};

use crate::error::PlanError;
use crate::stdlib_quant::online_moments_faer::OnlineMomentsFaerConfig;

const RIDGE_MAGIC_V2: u32 = 0x5244_4732;
const HEADER_FIXED_BYTES: usize = 16;
const REBUILD_INTERVAL: u32 = 256;
const CANCEL_DROP_RATIO: f64 = 1e-4;
const MAX_FEATURE_COLS: usize = 16;
const STACK_CHOLESKY_MAX_P: usize = 8;
const MAX_ROLLING_WINDOW: usize = 4096;
const MIN_RIDGE_LAMBDA: f64 = 1e-8;

/// Reusable per-cartridge linear-algebra scratch buffers (zero persistent business state).
pub(crate) struct RidgeScratch {
    xtx: Mat<f64>,
    xty: Mat<f64>,
    llt_mem: MemBuffer,
    cand_xtx: Vec<f64>,
    cand_xty: Vec<f64>,
}

impl RidgeScratch {
    pub(crate) fn new(p: usize) -> Self {
        let req = if p > STACK_CHOLESKY_MAX_P {
            cholesky_in_place_scratch::<f64>(p, Par::Seq, Spec::default())
        } else {
            StackReq::EMPTY
        };
        Self {
            xtx: Mat::<f64>::zeros(p, p),
            xty: Mat::<f64>::zeros(p, 1),
            llt_mem: MemBuffer::new(req),
            cand_xtx: vec![0.0; p * p],
            cand_xty: vec![0.0; p],
        }
    }
}

/// Candidate result for a positive-weight Ridge update (applied only after finiteness succeeds).
pub(crate) struct PendingRidgeAdd {
    pub(crate) pred: f64,
    pub(crate) next_sub_ops: u32,
}

#[inline] fn header_bytes(p: usize) -> usize { HEADER_FIXED_BYTES + (p * p + p) * 8 }
#[inline] fn sample_stride(p: usize) -> usize { (p + 2) * 8 }
#[inline] fn read_u32_le(buf: &[u8], off: usize) -> u32 { u32::from_le_bytes(buf[off..off + 4].try_into().expect("4B")) }
#[inline] fn write_u32_le(buf: &mut [u8], off: usize, val: u32) { buf[off..off + 4].copy_from_slice(&val.to_le_bytes()); }
#[inline] fn read_f64_le(buf: &[u8], off: usize) -> f64 { f64::from_le_bytes(buf[off..off + 8].try_into().expect("8B")) }
#[inline] fn write_f64_le(buf: &mut [u8], off: usize, val: f64) { buf[off..off + 8].copy_from_slice(&val.to_le_bytes()); }
#[inline] fn has_v2_header(buf: &[u8], p: usize) -> bool { buf.len() >= header_bytes(p) && read_u32_le(buf, 0) == RIDGE_MAGIC_V2 }

fn read_header_meta(buf: &[u8], p: usize, rolling_window: usize) -> (usize, usize, u32) {
    if !has_v2_header(buf, p) { return (0, 0, 0); }
    let max_slots = (buf.len() - header_bytes(p)) / sample_stride(p);
    let count = (read_u32_le(buf, 8) as usize).min(max_slots).min(rolling_window);
    let head = if count == rolling_window && count > 0 { (read_u32_le(buf, 4) as usize) % count } else { 0 };
    (head, count, read_u32_le(buf, 12))
}

fn load_gram_from_header(buf: &[u8], p: usize, xtx_out: &mut [f64], xty_out: &mut [f64]) {
    if has_v2_header(buf, p) {
        let mut off = HEADER_FIXED_BYTES;
        for v in xtx_out.iter_mut() { *v = read_f64_le(buf, off); off += 8; }
        for v in xty_out.iter_mut() { *v = read_f64_le(buf, off); off += 8; }
    } else {
        xtx_out.fill(0.0);
        xty_out.fill(0.0);
    }
}

fn write_gram_to_header(buf: &mut [u8], p: usize, head: usize, count: usize, sub_ops: u32, xtx: &[f64], xty: &[f64]) {
    write_u32_le(buf, 0, RIDGE_MAGIC_V2);
    write_u32_le(buf, 4, head as u32);
    write_u32_le(buf, 8, count as u32);
    write_u32_le(buf, 12, sub_ops);
    let mut off = HEADER_FIXED_BYTES;
    for &v in xtx.iter().take(p * p) { write_f64_le(buf, off, v); off += 8; }
    for &v in xty.iter().take(p) { write_f64_le(buf, off, v); off += 8; }
}

#[inline]
fn rank1_add_slice(p: usize, x: &[f64], y: f64, w: f64, xtx: &mut [f64], xty: &mut [f64]) {
    for i in 0..p {
        let wxi = w * x[i];
        xty[i] += wxi * y;
        let row = i * p;
        for j in 0..p { xtx[row + j] += wxi * x[j]; }
    }
}

#[inline]
fn rank1_sub_slot(
    p: usize, rolling_window: usize, slot_bytes: &[u8], w_sub: f64, xtx: &mut [f64], xty: &mut [f64],
) -> bool {
    let y = read_f64_le(slot_bytes, p * 8);
    let scale_cap = (rolling_window.max(1) as f64) * 1.0e4;
    let mut needs_rebuild = false;
    for i in 0..p {
        let xi = read_f64_le(slot_bytes, i * 8);
        let wxi = w_sub * xi;
        let diag_sub = wxi * xi;
        xty[i] -= wxi * y;
        if !xty[i].is_finite() { needs_rebuild = true; }
        let row = i * p;
        let old_diag = xtx[row + i];
        for j in 0..p {
            xtx[row + j] -= wxi * read_f64_le(slot_bytes, j * 8);
            if !xtx[row + j].is_finite() { needs_rebuild = true; }
        }
        let new_diag = xtx[row + i];
        if !new_diag.is_finite()
            || new_diag < 0.0
            || (old_diag > 0.0 && new_diag < old_diag * CANCEL_DROP_RATIO)
            || (diag_sub > 0.0 && old_diag > diag_sub * scale_cap)
        {
            needs_rebuild = true;
        }
    }
    needs_rebuild
}

#[allow(clippy::too_many_arguments)]
fn rebuild_gram_from_ring(
    buf: &[u8], p: usize, head: usize, count: usize, skip_oldest: usize,
    extra: Option<(&[f64], f64, f64)>, xtx: &mut [f64], xty: &mut [f64],
) {
    xtx.fill(0.0);
    xty.fill(0.0);
    let (hdr, stride) = (header_bytes(p), sample_stride(p));
    if count > 0 && has_v2_header(buf, p) {
        let cap = (buf.len() - hdr) / stride;
        for k in skip_oldest..count {
            let off = hdr + ((head + k) % cap) * stride;
            let (y, w) = (read_f64_le(buf, off + p * 8), read_f64_le(buf, off + (p + 1) * 8));
            for (i, xty_i) in xty.iter_mut().enumerate().take(p) {
                let wxi = w * read_f64_le(buf, off + i * 8);
                *xty_i += wxi * y;
                let row = i * p;
                for j in 0..p { xtx[row + j] += wxi * read_f64_le(buf, off + j * 8); }
            }
        }
    }
    if let Some((cx, cy, cw)) = extra { rank1_add_slice(p, cx, cy, cw, xtx, xty); }
}

/// Zero-allocation stack Cholesky `L L^T` solver for `p <= 8` matching `faer` ULP conditioning
/// (`l[j,j] = diag * inv` cancels first-order `sqrt`/`recip` ULP drift during triangular solve).
fn solve_stack_cholesky(
    p: usize, ridge_lambda: f64, cand_xtx: &[f64], cand_xty: &[f64], eval_x: &[f64],
) -> Option<f64> {
    let mut l = [0.0f64; STACK_CHOLESKY_MAX_P * STACK_CHOLESKY_MAX_P];
    for j in 0..p {
        let j_row = j * p;
        let mut diag = cand_xtx[j_row + j] + ridge_lambda;
        for k in 0..j { diag = (-l[j_row + k]).mul_add(l[j_row + k], diag); }
        if !(diag > 0.0 && diag.is_finite()) { return None; }
        let d = diag.sqrt();
        if d == 0.0 || !d.is_finite() { return None; }
        let inv = d.recip();
        l[j_row + j] = diag * inv;
        for i in (j + 1)..p {
            let i_row = i * p;
            let mut s = cand_xtx[i_row + j];
            for k in 0..j { s = (-l[j_row + k]).mul_add(l[i_row + k], s); }
            l[i_row + j] = s * inv;
        }
    }
    let mut inv_l = [0.0f64; STACK_CHOLESKY_MAX_P];
    for i in 0..p { inv_l[i] = l[i * p + i].recip(); }
    let mut z = [0.0f64; STACK_CHOLESKY_MAX_P];
    for i in 0..p {
        let row = i * p;
        let mut s = cand_xty[i] * inv_l[i];
        for k in 0..i { s += (-l[row + k] * inv_l[i]) * z[k]; }
        z[i] = s;
    }
    let mut beta = [0.0f64; STACK_CHOLESKY_MAX_P];
    for i in (0..p).rev() {
        let mut s = z[i] * inv_l[i];
        for k in (i + 1)..p { s += (-l[k * p + i] * inv_l[i]) * beta[k]; }
        beta[i] = s;
    }
    let pred = eval_x.iter().enumerate().fold(0.0, |acc, (i, &xi)| acc + xi * beta[i]);
    pred.is_finite().then_some(pred)
}

fn fill_faer_mats(p: usize, ridge_lambda: f64, scratch: &mut RidgeScratch) {
    for i in 0..p {
        scratch.xty[(i, 0)] = scratch.cand_xty[i];
        let row = i * p;
        for j in 0..p {
            scratch.xtx[(i, j)] = scratch.cand_xtx[row + j] + if i == j { ridge_lambda } else { 0.0 };
        }
    }
}

fn solve_from_cand(ridge_lambda: f64, eval_x: &[f64], scratch: &mut RidgeScratch) -> f64 {
    let p = eval_x.len();
    if p == 0 { return 0.0; }
    for i in 0..p {
        if !scratch.cand_xty[i].is_finite() { return f64::NAN; }
        let row = i * p;
        for j in 0..p {
            if !(scratch.cand_xtx[row + j] + if i == j { ridge_lambda } else { 0.0 }).is_finite() {
                return f64::NAN;
            }
        }
    }
    if p <= STACK_CHOLESKY_MAX_P {
        if let Some(pred) = solve_stack_cholesky(p, ridge_lambda, &scratch.cand_xtx, &scratch.cand_xty, eval_x) {
            return pred;
        }
    } else {
        fill_faer_mats(p, ridge_lambda, scratch);
        if cholesky_in_place(scratch.xtx.as_mut(), Default::default(), Par::Seq, MemStack::new(&mut scratch.llt_mem), Spec::default()).is_ok() {
            solve_in_place(scratch.xtx.as_ref(), scratch.xty.as_mut(), Par::Seq, MemStack::new(&mut []));
            let pred = eval_x.iter().enumerate().fold(0.0, |acc, (i, &xi)| xi.mul_add(scratch.xty[(i, 0)], acc));
            if pred.is_finite() { return pred; }
        }
    }
    fill_faer_mats(p, ridge_lambda, scratch);
    let beta = scratch.xtx.full_piv_lu().solve(&scratch.xty);
    eval_x.iter().enumerate().fold(0.0, |acc, (i, &xi)| acc + xi * beta[(i, 0)])
}

/// Evaluates Ridge prediction without mutating state (`z_weight == 0`).
pub(crate) fn solve_ridge_readonly(
    ridge_lambda: f64, buf: Option<&[u8]>, eval_x: &[f64], scratch: &mut RidgeScratch,
) -> f64 {
    let p = eval_x.len();
    let Some(raw) = buf else { return 0.0; };
    if p == 0 || !has_v2_header(raw, p) || read_u32_le(raw, 8) == 0 { return 0.0; }
    load_gram_from_header(raw, p, &mut scratch.cand_xtx, &mut scratch.cand_xty);
    solve_from_cand(ridge_lambda, eval_x, scratch)
}

/// Evaluates a candidate positive-weight Ridge update in `O(p^2)` without mutating `cur_buf`.
pub(crate) fn eval_ridge_add(
    cur_buf: &[u8], rolling_window: usize, ridge_lambda: f64,
    cand_x: &[f64], cand_y: f64, cand_w: f64, scratch: &mut RidgeScratch,
) -> PendingRidgeAdd {
    let p = cand_x.len();
    let (head, count, sub_ops) = read_header_meta(cur_buf, p, rolling_window);
    load_gram_from_header(cur_buf, p, &mut scratch.cand_xtx, &mut scratch.cand_xty);
    let mut next_sub_ops = sub_ops;
    let mut needs_rebuild = false;
    let evicting = count == rolling_window && count > 0;
    if evicting {
        let off = header_bytes(p) + head * sample_stride(p);
        let slot_bytes = &cur_buf[off..off + sample_stride(p)];
        let old_w = read_f64_le(slot_bytes, (p + 1) * 8);
        needs_rebuild = rank1_sub_slot(p, rolling_window, slot_bytes, old_w, &mut scratch.cand_xtx, &mut scratch.cand_xty);
        next_sub_ops = next_sub_ops.saturating_add(1);
        if next_sub_ops >= REBUILD_INTERVAL { needs_rebuild = true; }
    }
    rank1_add_slice(p, cand_x, cand_y, cand_w, &mut scratch.cand_xtx, &mut scratch.cand_xty);
    if needs_rebuild {
        rebuild_gram_from_ring(
            cur_buf, p, head, count, usize::from(evicting), Some((cand_x, cand_y, cand_w)),
            &mut scratch.cand_xtx, &mut scratch.cand_xty,
        );
        next_sub_ops = 0;
    }
    PendingRidgeAdd { pred: solve_from_cand(ridge_lambda, cand_x, scratch), next_sub_ops }
}

/// Commits the already-evaluated `eval_ridge_add` candidate in-place into `cur_buf` in `O(p^2)`.
pub(crate) fn commit_ridge_add(
    cur_buf: &mut Vec<u8>, rolling_window: usize,
    cand_x: &[f64], cand_y: f64, cand_w: f64, next_sub_ops: u32, scratch: &RidgeScratch,
) {
    let (p, hdr, stride) = (cand_x.len(), header_bytes(cand_x.len()), sample_stride(cand_x.len()));
    let (mut head, mut count, _) = read_header_meta(cur_buf, p, rolling_window);
    if !has_v2_header(cur_buf, p) {
        cur_buf.clear();
        cur_buf.resize(hdr, 0);
        head = 0;
        count = 0;
    }
    if count == rolling_window && count > 0 {
        let off = hdr + head * stride;
        for (j, &xj) in cand_x.iter().enumerate() { write_f64_le(cur_buf, off + j * 8, xj); }
        write_f64_le(cur_buf, off + p * 8, cand_y);
        write_f64_le(cur_buf, off + (p + 1) * 8, cand_w);
        head = (head + 1) % rolling_window;
    } else {
        for &xj in cand_x { cur_buf.extend_from_slice(&xj.to_le_bytes()); }
        cur_buf.extend_from_slice(&cand_y.to_le_bytes());
        cur_buf.extend_from_slice(&cand_w.to_le_bytes());
        count += 1;
    }
    write_gram_to_header(cur_buf, p, head, count, next_sub_ops, &scratch.cand_xtx, &scratch.cand_xty);
}

/// Evaluates a negative-weight Ridge retraction into candidate buffer `out` and returns prediction.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_ridge_retract(
    cur_buf: &[u8], rolling_window: usize, ridge_lambda: f64,
    cand_x: &[f64], cand_y: f64, cand_w: f64, out: &mut Vec<u8>, scratch: &mut RidgeScratch,
) -> f64 {
    let p = cand_x.len();
    out.clear();
    if p == 0 || !has_v2_header(cur_buf, p) { return 0.0; }
    let (head, mut count, mut sub_ops) = read_header_meta(cur_buf, p, rolling_window);
    if count == 0 { return 0.0; }
    let (hdr, stride) = (header_bytes(p), sample_stride(p));
    out.extend_from_slice(&cur_buf[..hdr + count * stride]);
    if head != 0 { out[hdr..hdr + count * stride].rotate_left(head * stride); }
    load_gram_from_header(out, p, &mut scratch.cand_xtx, &mut scratch.cand_xty);

    let mut rem = -cand_w;
    let mut needs_rebuild = false;
    for i in (0..count).rev() {
        if rem <= 1e-12 { break; }
        let off = hdr + i * stride;
        let matched = read_f64_le(out, off + p * 8) == cand_y
            && cand_x.iter().enumerate().all(|(j, &xj)| read_f64_le(out, off + j * 8) == xj);
        if matched {
            let sw = read_f64_le(out, off + (p + 1) * 8);
            let cancel = if sw > rem + 1e-12 { rem } else { sw };
            needs_rebuild |= rank1_sub_slot(p, rolling_window, &out[off..off + stride], cancel, &mut scratch.cand_xtx, &mut scratch.cand_xty);
            sub_ops = sub_ops.saturating_add(1);
            if sw > rem + 1e-12 {
                write_f64_le(out, off + (p + 1) * 8, sw - rem);
                rem = 0.0;
            } else {
                rem -= sw;
                out.drain(off..off + stride);
                count -= 1;
            }
        }
    }
    if count == 0 { out.clear(); return 0.0; }
    if needs_rebuild || sub_ops >= REBUILD_INTERVAL {
        rebuild_gram_from_ring(out, p, 0, count, 0, None, &mut scratch.cand_xtx, &mut scratch.cand_xty);
        sub_ops = 0;
    }
    write_gram_to_header(out, p, 0, count, sub_ops, &scratch.cand_xtx, &scratch.cand_xty);
    solve_from_cand(ridge_lambda, cand_x, scratch)
}

/// Validates [`OnlineMomentsFaerConfig`] invariants at construction time.
pub(crate) fn validate_moments_config(config: &OnlineMomentsFaerConfig) -> Result<(), PlanError> {
    if config.key_column.trim().is_empty() || config.target_column.trim().is_empty() {
        return Err(PlanError::ExprEval("online_moments_faer key_column and target_column must be non-empty".into()));
    }
    if config.feature_columns.len() > MAX_FEATURE_COLS {
        return Err(PlanError::ExprEval(format!("online_moments_faer supports at most {MAX_FEATURE_COLS} feature columns")));
    }
    let mut seen = BTreeSet::new();
    for f in &config.feature_columns {
        if f.trim().is_empty() || !seen.insert(f.as_str()) { return Err(PlanError::ExprEval(format!("invalid or duplicate feature '{f}'"))); }
    }
    if config.rolling_window == 0 || config.rolling_window > MAX_ROLLING_WINDOW {
        return Err(PlanError::ExprEval(format!("rolling_window must be in 1..={MAX_ROLLING_WINDOW}")));
    }
    if !config.ridge_lambda.is_finite() || config.ridge_lambda < MIN_RIDGE_LAMBDA {
        return Err(PlanError::ExprEval(format!("ridge_lambda must be finite and >= {MIN_RIDGE_LAMBDA:e}")));
    }
    let out_cols = [
        config.mean_column.as_str(), config.variance_column.as_str(),
        config.z_score_column.as_str(), config.prediction_column.as_str(),
    ];
    if out_cols.iter().any(|c| c.trim().is_empty()) { return Err(PlanError::ExprEval("output column names must be non-empty".into())); }
    if out_cols.into_iter().collect::<BTreeSet<_>>().len() != 4 {
        return Err(PlanError::ExprEval("online_moments_faer output column names must be distinct".into()));
    }
    Ok(())
}

/// Builds the structural state schema signature for [`OnlineMomentsFaerCartridge`].
pub(crate) fn online_moments_state_signature(cfg: &OnlineMomentsFaerConfig) -> OperatorStateSchema {
    let mut cols = vec!["__moments_w_sum:F64".into(), "__moments_mean:F64".into(), "__moments_m2:F64".into()];
    if !cfg.feature_columns.is_empty() { cols.push("__moments_ridge:Blob".into()); }
    let structural = format!("online_moments_faer_v2|{}|{:?}|{}", cfg.target_column, cfg.feature_columns, cfg.rolling_window);
    OperatorStateSchema {
        slot_id: 0, operator_kind: "online_moments_faer".into(),
        key_columns: vec![cfg.key_column.clone()], state_columns: cols,
        config_compat_hash: deterministic_hash64(structural.as_bytes()),
    }
}
