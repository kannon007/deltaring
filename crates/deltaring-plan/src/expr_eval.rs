//! Pure functional 4-valued Kleene-Fault AST evaluator for [`DlqSafeExpr`] / [`BoundExpr`].
//!
//! Tracks SQL 3-valued logic (`True`, `False`, `Null`) alongside a fourth `Fault` state in
//! [`FaultSet`]. Symmetric Kleene short-circuiting absorbs faults when the opposite branch proves
//! the result without faulting (`FALSE AND <fault> = FALSE`, `TRUE OR <fault> = TRUE`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::DataType;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, LazyDlqBuilder, LogicalNullMask};

use crate::error::PlanError;
use crate::expr::{BinaryOp, DlqSafeExpr, LiteralValue};
use crate::expr_cmp::eval_comparison;
use crate::expr_kernels::{eval_arithmetic, eval_cast};
use crate::expr_val::{BoundExpr, ColumnarValue};

/// Deterministic per-row fault set collected purely functionally during subtree evaluation.
#[derive(Default)]
pub(crate) struct FaultSet {
    entries: BTreeMap<usize, DlqErrorCode>,
}

impl FaultSet {
    #[inline] pub(crate) fn new() -> Self { Self::default() }
    #[inline] pub(crate) fn is_empty(&self) -> bool { self.entries.is_empty() }
    #[inline] pub(crate) fn has_fault(&self, row: usize) -> bool {
        !self.entries.is_empty() && self.entries.contains_key(&row)
    }
    #[inline] pub(crate) fn get(&self, row: usize) -> Option<DlqErrorCode> {
        (!self.entries.is_empty()).then(|| self.entries.get(&row).copied()).flatten()
    }
    /// Records a new fault on `row` only if `batch.is_row_valid(row)` is `true`.
    #[inline] pub(crate) fn record(&mut self, batch: &DeltaBatch, row: usize, code: DlqErrorCode) {
        if batch.is_row_valid(row) {
            self.entries.entry(row).or_insert(code);
        }
    }
    #[inline] pub(crate) fn insert_raw(&mut self, row: usize, code: DlqErrorCode) {
        self.entries.entry(row).or_insert(code);
    }
    pub(crate) fn merge(&mut self, other: Self) {
        for (row, code) in other.entries {
            self.entries.entry(row).or_insert(code);
        }
    }
    pub(crate) fn into_iter(self) -> impl Iterator<Item = (usize, DlqErrorCode)> {
        self.entries.into_iter()
    }
}

/// Pure functional output of evaluating a [`BoundExpr`] subtree without mutating `batch`.
pub(crate) struct EvalOut {
    pub(crate) val: ColumnarValue,
    pub(crate) faults: FaultSet,
}

fn commit_faults(faults: FaultSet, batch: &mut DeltaBatch) -> Result<(), PlanError> {
    if !faults.is_empty() {
        let mut dlq = LazyDlqBuilder::new(batch.num_rows());
        for (row, code) in faults.into_iter() {
            dlq.mark_dirty(row, code);
        }
        let (added_mask, mut entries) = dlq.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
    }
    Ok(())
}

pub(crate) fn evaluate_root(expr: &DlqSafeExpr, batch: &mut DeltaBatch) -> Result<ArrayRef, PlanError> {
    let bound = BoundExpr::bind(expr, batch.payload.schema().as_ref())?;
    evaluate_bound_root(&bound, batch)
}

pub(crate) fn evaluate_bound_root(expr: &BoundExpr, batch: &mut DeltaBatch) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let mut out = eval_bound_node(expr, batch)?;
    let array = out.val.into_array(rows, batch, &mut out.faults)?;
    commit_faults(out.faults, batch)?;
    Ok(array)
}

/// Vectorized filter-mask evaluation using Arrow `BooleanBuffer` word-at-a-time bitwise ops
/// and O(1) constant scalar fast paths (zero per-row branching on clean data).
pub(crate) fn eval_bound_filter_mask(
    expr: &BoundExpr,
    batch: &mut DeltaBatch,
) -> Result<(BooleanArray, u64), PlanError> {
    let rows = batch.num_rows();
    let out = eval_bound_node(expr, batch)?;
    commit_faults(out.faults, batch)?;
    if rows == 0 {
        let dt = out.val.data_type();
        if dt != DataType::Null && dt != DataType::Boolean {
            return Err(PlanError::ExprEval(format!(
                "filter predicate must evaluate to Boolean, got {dt:?}"
            )));
        }
        return Ok((BooleanArray::from(Vec::<bool>::new()), 0));
    }
    match out.val {
        ColumnarValue::Scalar(LiteralValue::Boolean(true)) => {
            Ok((BooleanArray::new(BooleanBuffer::new_set(rows), None), 0))
        }
        ColumnarValue::Scalar(LiteralValue::Boolean(false) | LiteralValue::Null) => {
            if let Some(ref dlq_mask) = batch.dlq_mask {
                let kept = dlq_mask.count_set_bits();
                Ok((BooleanArray::new(dlq_mask.clone(), None), (rows - kept) as u64))
            } else {
                Ok((BooleanArray::new(BooleanBuffer::new_unset(rows), None), rows as u64))
            }
        }
        ColumnarValue::Scalar(other) => Err(PlanError::ExprEval(format!(
            "filter predicate must evaluate to Boolean, got {:?}",
            crate::expr_val::literal_data_type(&other)
        ))),
        ColumnarValue::Array(arr) => {
            if arr.data_type() == &DataType::Null {
                return if let Some(ref dlq_mask) = batch.dlq_mask {
                    let kept = dlq_mask.count_set_bits();
                    Ok((BooleanArray::new(dlq_mask.clone(), None), (rows - kept) as u64))
                } else {
                    Ok((BooleanArray::new(BooleanBuffer::new_unset(rows), None), rows as u64))
                };
            }
            let bool_arr = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                PlanError::ExprEval(format!(
                    "filter predicate must evaluate to Boolean, got {:?}",
                    arr.data_type()
                ))
            })?;
            if batch.dlq_mask.is_none() && bool_arr.null_count() == 0 {
                let kept = bool_arr.true_count();
                return Ok((bool_arr.clone(), (rows - kept) as u64));
            }
            let valid_true = match bool_arr.nulls() {
                Some(nulls) if nulls.null_count() > 0 => bool_arr.values() & nulls.inner(),
                _ => bool_arr.values().clone(),
            };
            let keep_buf = match batch.dlq_mask {
                Some(ref dlq) => &valid_true | dlq,
                None => valid_true,
            };
            let kept = keep_buf.count_set_bits();
            Ok((BooleanArray::new(keep_buf, None), (rows - kept) as u64))
        }
    }
}

fn eval_bound_node(expr: &BoundExpr, batch: &DeltaBatch) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    match expr {
        BoundExpr::Column(idx) => Ok(EvalOut {
            val: ColumnarValue::Array(Arc::clone(batch.payload.column(*idx))),
            faults: FaultSet::new(),
        }),
        BoundExpr::Literal(lit) => {
            let mut faults = FaultSet::new();
            let val = match lit {
                LiteralValue::Float64(v) if !v.is_finite() => {
                    for r in 0..rows {
                        faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                    }
                    ColumnarValue::Scalar(LiteralValue::Float64(0.0))
                }
                _ => ColumnarValue::Scalar(lit.clone()),
            };
            Ok(EvalOut { val, faults })
        }
        BoundExpr::Not(inner) => {
            let out = eval_bound_node(inner, batch)?;
            Ok(EvalOut { val: eval_not(out.val, rows)?, faults: out.faults })
        }
        BoundExpr::IsNull(inner) => {
            let out = eval_bound_node(inner, batch)?;
            let val = eval_is_null(&out.val, rows, true);
            Ok(EvalOut { val, faults: out.faults })
        }
        BoundExpr::IsNotNull(inner) => {
            let out = eval_bound_node(inner, batch)?;
            let val = eval_is_null(&out.val, rows, false);
            Ok(EvalOut { val, faults: out.faults })
        }
        BoundExpr::Cast { expr: inner, target } => {
            let src = eval_bound_node(inner, batch)?;
            eval_cast(src, *target, batch)
        }
        BoundExpr::Case { when_then, else_expr } => {
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((eval_bound_node(w, batch)?, eval_bound_node(t, batch)?));
            }
            let else_out = else_expr.as_deref().map(|e| eval_bound_node(e, batch)).transpose()?;
            crate::expr_nested::eval_case(branches, else_out, batch)
        }
        BoundExpr::Coalesce(items) => {
            let mut evals = Vec::with_capacity(items.len());
            for item in items {
                evals.push(eval_bound_node(item, batch)?);
            }
            crate::expr_nested::eval_coalesce(evals, batch)
        }
        BoundExpr::ScalarFn { func, args } => {
            if *func == crate::expr_funcs::ScalarFunc::StructField && args.len() == 2 {
                if let BoundExpr::Literal(LiteralValue::Utf8(field_name)) = &args[1] {
                    let st = eval_bound_node(&args[0], batch)?;
                    return crate::expr_nested::eval_struct_field_named(st, field_name, batch);
                }
            }
            let mut evals = Vec::with_capacity(args.len());
            for a in args {
                evals.push(eval_bound_node(a, batch)?);
            }
            crate::expr_funcs::eval_scalar_func(*func, evals, batch)
        }
        BoundExpr::Binary { left, op, right } => {
            let l = eval_bound_node(left, batch)?;
            let r = eval_bound_node(right, batch)?;
            match op {
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    eval_arithmetic(l, *op, r, batch)
                }
                BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => {
                    eval_comparison(l, *op, r, batch)
                }
                BinaryOp::And | BinaryOp::Or => eval_boolean_logic(l, *op, r, rows, batch),
            }
        }
    }
}

fn eval_is_null(val: &ColumnarValue, rows: usize, want_null: bool) -> ColumnarValue {
    match val {
        ColumnarValue::Scalar(LiteralValue::Null) => ColumnarValue::Scalar(LiteralValue::Boolean(want_null)),
        ColumnarValue::Scalar(_) => ColumnarValue::Scalar(LiteralValue::Boolean(!want_null)),
        ColumnarValue::Array(arr) => {
            let nulls = LogicalNullMask::from_array(arr.as_ref());
            let mut b = BooleanBufferBuilder::new(rows);
            if want_null {
                for r in 0..rows { b.append(nulls.is_null(r)); }
            } else {
                for r in 0..rows { b.append(nulls.is_valid(r)); }
            }
            ColumnarValue::Array(Arc::new(BooleanArray::new(b.finish(), None)))
        }
    }
}

fn eval_not(val: ColumnarValue, rows: usize) -> Result<ColumnarValue, PlanError> {
    match val {
        ColumnarValue::Scalar(LiteralValue::Null) => {
            Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(vec![None; rows]))))
        }
        ColumnarValue::Scalar(LiteralValue::Boolean(b)) => {
            Ok(ColumnarValue::Scalar(LiteralValue::Boolean(!b)))
        }
        ColumnarValue::Scalar(other) => Err(PlanError::ExprEval(format!(
            "NOT expects Boolean, got {:?}", crate::expr_val::literal_data_type(&other)
        ))),
        ColumnarValue::Array(arr) => {
            if arr.data_type() == &DataType::Null {
                return Ok(ColumnarValue::Array(Arc::new(BooleanArray::from(vec![None; rows]))));
            }
            let b = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                PlanError::ExprEval(format!("NOT expects Boolean, got {:?}", arr.data_type()))
            })?;
            Ok(ColumnarValue::Array(Arc::new(BooleanArray::new(!b.values(), b.nulls().cloned()))))
        }
    }
}

fn eval_boolean_logic(
    mut left: EvalOut, op: BinaryOp, mut right: EvalOut, rows: usize, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    for (side, v) in [("left", &left.val), ("right", &right.val)] {
        let dt = v.data_type();
        if dt != DataType::Null && dt != DataType::Boolean {
            return Err(PlanError::ExprEval(format!(
                "boolean operator {op:?} expects Boolean {side} operand, got {dt:?}"
            )));
        }
    }
    // Scalar fast paths preserving exact Kleene-Fault short-circuit absorption.
    if left.faults.is_empty() {
        if let ColumnarValue::Scalar(LiteralValue::Boolean(b)) = left.val {
            match (op, b) {
                (BinaryOp::And, false) => return Ok(EvalOut { val: ColumnarValue::Scalar(LiteralValue::Boolean(false)), faults: FaultSet::new() }),
                (BinaryOp::Or, true) => return Ok(EvalOut { val: ColumnarValue::Scalar(LiteralValue::Boolean(true)), faults: FaultSet::new() }),
                (BinaryOp::And, true) | (BinaryOp::Or, false) if right.val.data_type() == DataType::Boolean => return Ok(right),
                _ => {}
            }
        }
    }
    if right.faults.is_empty() {
        if let ColumnarValue::Scalar(LiteralValue::Boolean(b)) = right.val {
            match (op, b) {
                (BinaryOp::And, false) => return Ok(EvalOut { val: ColumnarValue::Scalar(LiteralValue::Boolean(false)), faults: FaultSet::new() }),
                (BinaryOp::Or, true) => return Ok(EvalOut { val: ColumnarValue::Scalar(LiteralValue::Boolean(true)), faults: FaultSet::new() }),
                (BinaryOp::And, true) | (BinaryOp::Or, false) if left.val.data_type() == DataType::Boolean => return Ok(left),
                _ => {}
            }
        }
    }

    let la = left.val.into_array(rows, batch, &mut left.faults)?;
    let ra = right.val.into_array(rows, batch, &mut right.faults)?;
    let l_arr = la.as_any().downcast_ref::<BooleanArray>();
    let r_arr = ra.as_any().downcast_ref::<BooleanArray>();

    // Fast path: zero faults and zero nulls on both BooleanArrays -> single bitwise Arrow op!
    if left.faults.is_empty() && right.faults.is_empty() {
        if let (Some(lb), Some(rb)) = (l_arr, r_arr) {
            if lb.null_count() == 0 && rb.null_count() == 0 {
                let buf = match op {
                    BinaryOp::And => lb.values() & rb.values(),
                    BinaryOp::Or => lb.values() | rb.values(),
                    _ => unreachable!(),
                };
                return Ok(EvalOut {
                    val: ColumnarValue::Array(Arc::new(BooleanArray::new(buf, None))),
                    faults: FaultSet::new(),
                });
            }
        }
    }

    let mut out = Vec::with_capacity(rows);
    let mut out_faults = FaultSet::new();
    for r in 0..rows {
        let (lf, rf) = (left.faults.has_fault(r), right.faults.has_fault(r));
        let lv = l_arr.and_then(|b| b.is_valid(r).then(|| b.value(r)));
        let rv = r_arr.and_then(|b| b.is_valid(r).then(|| b.value(r)));
        match op {
            BinaryOp::And => {
                if (!lf && lv == Some(false)) || (!rf && rv == Some(false)) {
                    out.push(Some(false));
                } else if let Some(code) = left.faults.get(r).or_else(|| right.faults.get(r)) {
                    out_faults.insert_raw(r, code);
                    out.push(Some(false));
                } else {
                    out.push(match (lv, rv) { (Some(true), Some(true)) => Some(true), _ => None });
                }
            }
            BinaryOp::Or => {
                if (!lf && lv == Some(true)) || (!rf && rv == Some(true)) {
                    out.push(Some(true));
                } else if let Some(code) = left.faults.get(r).or_else(|| right.faults.get(r)) {
                    out_faults.insert_raw(r, code);
                    out.push(Some(false));
                } else {
                    out.push(match (lv, rv) { (Some(false), Some(false)) => Some(false), _ => None });
                }
            }
            _ => unreachable!(),
        }
    }
    Ok(EvalOut { val: ColumnarValue::Array(Arc::new(BooleanArray::from(out))), faults: out_faults })
}
