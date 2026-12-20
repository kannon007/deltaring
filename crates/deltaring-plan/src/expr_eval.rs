//! Pure functional 4-valued Kleene-Fault AST evaluator for [`DlqSafeExpr`].
//!
//! Tracks SQL 3-valued logic (`True`, `False`, `Null`) alongside a fourth `Fault` state in
//! [`FaultSet`]. Symmetric Kleene short-circuiting absorbs faults when the opposite branch proves
//! the result without faulting (`FALSE AND <fault> = FALSE`, `TRUE OR <fault> = TRUE`).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array,
    NullArray, StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, LazyDlqBuilder, LogicalNullMask};

use crate::error::PlanError;
use crate::expr::{BinaryOp, DlqSafeExpr, LiteralValue};
use crate::expr_kernels::{eval_arithmetic, eval_cast, eval_comparison};

/// Deterministic per-row fault set collected purely functionally during subtree evaluation.
#[derive(Default)]
pub(crate) struct FaultSet {
    entries: BTreeMap<usize, DlqErrorCode>,
}

impl FaultSet {
    #[inline]
    pub(crate) fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub(crate) fn has_fault(&self, row: usize) -> bool {
        !self.entries.is_empty() && self.entries.contains_key(&row)
    }

    #[inline]
    pub(crate) fn get(&self, row: usize) -> Option<DlqErrorCode> {
        (!self.entries.is_empty()).then(|| self.entries.get(&row).copied()).flatten()
    }

    /// Records a new fault on `row` only if `batch.is_row_valid(row)` is `true`.
    #[inline]
    pub(crate) fn record(&mut self, batch: &DeltaBatch, row: usize, code: DlqErrorCode) {
        if batch.is_row_valid(row) {
            self.entries.entry(row).or_insert(code);
        }
    }

    #[inline]
    pub(crate) fn insert_raw(&mut self, row: usize, code: DlqErrorCode) {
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

/// Pure functional output of evaluating a [`DlqSafeExpr`] subtree without mutating `batch`.
pub(crate) struct EvalOut {
    pub(crate) array: ArrayRef,
    pub(crate) faults: FaultSet,
}

pub(crate) fn evaluate_root(
    expr: &DlqSafeExpr,
    batch: &mut DeltaBatch,
) -> Result<ArrayRef, PlanError> {
    let rows = batch.num_rows();
    let out = eval_node(expr, batch)?;
    if !out.faults.is_empty() {
        let mut dlq = LazyDlqBuilder::new(rows);
        for (row, code) in out.faults.into_iter() {
            dlq.mark_dirty(row, code);
        }
        let (added_mask, mut entries) = dlq.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
    }
    Ok(out.array)
}

fn eval_node(expr: &DlqSafeExpr, batch: &DeltaBatch) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    match expr {
        DlqSafeExpr::Column(name) => {
            let idx = batch
                .payload
                .schema()
                .index_of(name)
                .map_err(|_| PlanError::ExprEval(format!("column '{name}' not found in batch")))?;
            Ok(EvalOut {
                array: Arc::clone(batch.payload.column(idx)),
                faults: FaultSet::new(),
            })
        }
        DlqSafeExpr::Literal(lit) => eval_literal(lit, rows, batch),
        DlqSafeExpr::Not(inner) => {
            let out = eval_node(inner, batch)?;
            Ok(EvalOut {
                array: eval_not(&out.array, rows)?,
                faults: out.faults,
            })
        }
        DlqSafeExpr::IsNull(inner) => {
            let out = eval_node(inner, batch)?;
            let nulls = LogicalNullMask::from_array(out.array.as_ref());
            let arr: BooleanArray = (0..rows).map(|r| Some(nulls.is_null(r))).collect();
            Ok(EvalOut { array: Arc::new(arr), faults: out.faults })
        }
        DlqSafeExpr::IsNotNull(inner) => {
            let out = eval_node(inner, batch)?;
            let nulls = LogicalNullMask::from_array(out.array.as_ref());
            let arr: BooleanArray = (0..rows).map(|r| Some(nulls.is_valid(r))).collect();
            Ok(EvalOut { array: Arc::new(arr), faults: out.faults })
        }
        DlqSafeExpr::Cast { expr: inner, target } => {
            let src = eval_node(inner, batch)?;
            eval_cast(src, *target, batch)
        }
        DlqSafeExpr::Case { when_then, else_expr } => {
            let mut branches = Vec::with_capacity(when_then.len());
            for (w, t) in when_then {
                branches.push((eval_node(w, batch)?, eval_node(t, batch)?));
            }
            let else_out = else_expr.as_deref().map(|e| eval_node(e, batch)).transpose()?;
            crate::expr_nested::eval_case(branches, else_out, batch)
        }
        DlqSafeExpr::Coalesce(items) => {
            let mut evals = Vec::with_capacity(items.len());
            for item in items {
                evals.push(eval_node(item, batch)?);
            }
            crate::expr_nested::eval_coalesce(evals, batch)
        }
        DlqSafeExpr::ScalarFn { func, args } => {
            if *func == crate::expr_funcs::ScalarFunc::StructField && args.len() == 2 {
                if let DlqSafeExpr::Literal(LiteralValue::Utf8(field_name)) = &args[1] {
                    let st = eval_node(&args[0], batch)?;
                    return crate::expr_nested::eval_struct_field_named(st, field_name);
                }
            }
            let mut evals = Vec::with_capacity(args.len());
            for a in args {
                evals.push(eval_node(a, batch)?);
            }
            crate::expr_funcs::eval_scalar_func(*func, evals, batch)
        }
        DlqSafeExpr::Binary { left, op, right } => {
            let l = eval_node(left, batch)?;
            let r = eval_node(right, batch)?;
            match op {
                BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                    eval_arithmetic(l, *op, r, batch)
                }
                BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq => eval_comparison(l, *op, r, batch),
                BinaryOp::And | BinaryOp::Or => eval_boolean_logic(l, *op, r),
            }
        }
    }
}

fn eval_literal(
    lit: &LiteralValue,
    rows: usize,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let mut faults = FaultSet::new();
    let array: ArrayRef = match lit {
        LiteralValue::Null => Arc::new(NullArray::new(rows)),
        LiteralValue::Boolean(v) => Arc::new(BooleanArray::from(vec![*v; rows])),
        LiteralValue::Int64(v) => Arc::new(Int64Array::from(vec![*v; rows])),
        LiteralValue::Float64(v) => {
            if !v.is_finite() {
                for r in 0..rows {
                    faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                }
                Arc::new(Float64Array::from(vec![0.0; rows]))
            } else {
                Arc::new(Float64Array::from(vec![*v; rows]))
            }
        }
        LiteralValue::Decimal128 { value, precision, scale } => {
            let arr = Decimal128Array::from(vec![*value; rows])
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| PlanError::ExprEval(e.to_string()))?;
            Arc::new(arr)
        }
        LiteralValue::Date32(d) => Arc::new(Date32Array::from(vec![*d; rows])),
        LiteralValue::TimestampMicros(us) => Arc::new(TimestampMicrosecondArray::from(vec![*us; rows])),
        LiteralValue::Utf8(s) => Arc::new(StringViewArray::from(vec![s.as_str(); rows])),
    };
    Ok(EvalOut { array, faults })
}

fn eval_not(arr: &ArrayRef, rows: usize) -> Result<ArrayRef, PlanError> {
    if arr.data_type() == &DataType::Null {
        return Ok(Arc::new(BooleanArray::from(vec![None; rows])));
    }
    let b = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
        PlanError::ExprEval(format!("NOT expects Boolean, got {:?}", arr.data_type()))
    })?;
    let out: BooleanArray = (0..rows)
        .map(|r| if b.is_null(r) { None } else { Some(!b.value(r)) })
        .collect();
    Ok(Arc::new(out))
}

fn eval_boolean_logic(left: EvalOut, op: BinaryOp, right: EvalOut) -> Result<EvalOut, PlanError> {
    let rows = left.array.len();
    for (side, arr) in [("left", &left.array), ("right", &right.array)] {
        if arr.data_type() != &DataType::Null && arr.data_type() != &DataType::Boolean {
            return Err(PlanError::ExprEval(format!(
                "boolean operator {op:?} expects Boolean {side} operand, got {:?}",
                arr.data_type()
            )));
        }
    }
    let l_arr = left.array.as_any().downcast_ref::<BooleanArray>();
    let r_arr = right.array.as_any().downcast_ref::<BooleanArray>();
    let mut out = Vec::with_capacity(rows);
    let mut out_faults = FaultSet::new();

    for r in 0..rows {
        let lf = left.faults.has_fault(r);
        let rf = right.faults.has_fault(r);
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
                    out.push(match (lv, rv) {
                        (Some(true), Some(true)) => Some(true),
                        _ => None,
                    });
                }
            }
            BinaryOp::Or => {
                if (!lf && lv == Some(true)) || (!rf && rv == Some(true)) {
                    out.push(Some(true));
                } else if let Some(code) = left.faults.get(r).or_else(|| right.faults.get(r)) {
                    out_faults.insert_raw(r, code);
                    out.push(Some(false));
                } else {
                    out.push(match (lv, rv) {
                        (Some(false), Some(false)) => Some(false),
                        _ => None,
                    });
                }
            }
            _ => unreachable!(),
        }
    }
    Ok(EvalOut {
        array: Arc::new(BooleanArray::from(out)),
        faults: out_faults,
    })
}
