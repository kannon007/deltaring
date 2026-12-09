//! Packed `VNodeBlobColumn` rolling Ridge regression buffer & `faer 0.24` solver.
//!
//! Stores active positive-weight samples `(x_1..x_p, y, w > 0)` as contiguous little-endian `f64`
//! records. Retractions (`w < 0`) cancel matching `(x, y)` active weights and never insert negative
//! weights, keeping `X^T W X + lambda * I` strictly positive definite.

use faer::linalg::solvers::Solve;
use faer::{Mat, Side};

#[inline]
fn read_f64_le(buf: &[u8], off: usize) -> f64 {
    f64::from_le_bytes(buf[off..off + 8].try_into().expect("8B"))
}

/// Builds candidate packed Ridge buffer from `existing` + `(cand_x, cand_y, cand_w)`.
pub(crate) fn prepare_ridge_buffer(
    existing: Option<&[u8]>,
    rolling_window: usize,
    cand_x: &[f64],
    cand_y: f64,
    cand_w: f64,
    out: &mut Vec<u8>,
) {
    let p = cand_x.len();
    let stride = (p + 2) * 8;
    out.clear();
    let src = existing.unwrap_or(&[]);
    let n = src.len() / stride;

    if cand_w > 0.0 {
        let skip = n.saturating_sub(rolling_window.saturating_sub(1));
        out.extend_from_slice(&src[skip * stride..n * stride]);
        for &xi in cand_x {
            out.extend_from_slice(&xi.to_le_bytes());
        }
        out.extend_from_slice(&cand_y.to_le_bytes());
        out.extend_from_slice(&cand_w.to_le_bytes());
    } else if cand_w < 0.0 && n > 0 {
        out.extend_from_slice(&src[..n * stride]);
        let mut rem = -cand_w;
        for i in (0..n).rev() {
            if rem <= 1e-12 {
                break;
            }
            let off = i * stride;
            let mut matched = read_f64_le(out, off + p * 8) == cand_y;
            if matched {
                for (j, &xj) in cand_x.iter().enumerate() {
                    if read_f64_le(out, off + j * 8) != xj {
                        matched = false;
                        break;
                    }
                }
            }
            if matched {
                let sw = read_f64_le(out, off + (p + 1) * 8);
                if sw > rem + 1e-12 {
                    let nw = sw - rem;
                    out[off + (p + 1) * 8..off + stride].copy_from_slice(&nw.to_le_bytes());
                    rem = 0.0;
                } else {
                    rem -= sw;
                    out.drain(off..off + stride);
                }
            }
        }
    }
}

/// Solves `(X^T W X + lambda * I) beta = X^T W y` and returns `eval_x . beta`.
pub(crate) fn solve_ridge_from_blob(ridge_lambda: f64, blob: &[u8], eval_x: &[f64]) -> f64 {
    let p = eval_x.len();
    if p == 0 {
        return 0.0;
    }
    let stride = (p + 2) * 8;
    let n = blob.len() / stride;
    let mut xtx = Mat::<f64>::zeros(p, p);
    let mut xty = Mat::<f64>::zeros(p, 1);

    for k in 0..n {
        let off = k * stride;
        let y = read_f64_le(blob, off + p * 8);
        let w = read_f64_le(blob, off + (p + 1) * 8);
        for i in 0..p {
            let wxi = w * read_f64_le(blob, off + i * 8);
            xty[(i, 0)] += wxi * y;
            for j in 0..p {
                xtx[(i, j)] += wxi * read_f64_le(blob, off + j * 8);
            }
        }
    }

    for i in 0..p {
        if !xty[(i, 0)].is_finite() {
            return f64::NAN;
        }
        xtx[(i, i)] += ridge_lambda;
        for j in 0..p {
            if !xtx[(i, j)].is_finite() {
                return f64::NAN;
            }
        }
    }

    let beta = match xtx.llt(Side::Lower) {
        Ok(llt) => llt.solve(&xty),
        Err(_) => xtx.full_piv_lu().solve(&xty),
    };
    eval_x
        .iter()
        .enumerate()
        .fold(0.0, |acc, (i, &xi)| acc + xi * beta[(i, 0)])
}
