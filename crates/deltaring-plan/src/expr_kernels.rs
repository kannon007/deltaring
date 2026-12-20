//! Vectorized cast, arithmetic, and lossless comparison kernels for [`DlqSafeExpr`].

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, NullArray, StringArray, StringViewArray, TimestampMicrosecondArray,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode, LogicalNullMask};

use crate::error::PlanError;
use crate::expr::{BinaryOp, CastTargetType};
use crate::expr_decimal::{
    cast_to_decimal128, eval_decimal_arith, eval_decimal_cmp, extract_str_opt, is_decimal_pair,
};
use crate::expr_eval::{EvalOut, FaultSet};
use crate::expr_funcs::{parse_iso_date32, parse_iso_timestamp_us};

enum IntView<'a> { I64(&'a Int64Array), I32(&'a Int32Array) }
impl IntView<'_> {
    fn from(a: &ArrayRef) -> Option<IntView<'_>> {
        match a.data_type() {
            DataType::Int64 => a.as_any().downcast_ref().map(IntView::I64),
            DataType::Int32 => a.as_any().downcast_ref().map(IntView::I32),
            _ => None,
        }
    }
    #[inline]
    fn get(&self, r: usize) -> Option<i64> {
        match self {
            Self::I64(a) => a.is_valid(r).then(|| a.value(r)),
            Self::I32(a) => a.is_valid(r).then(|| i64::from(a.value(r))),
        }
    }
}

enum FloatView<'a> { F64(&'a Float64Array), F32(&'a Float32Array) }
impl FloatView<'_> {
    fn from(a: &ArrayRef) -> Option<FloatView<'_>> {
        match a.data_type() {
            DataType::Float64 => a.as_any().downcast_ref().map(FloatView::F64),
            DataType::Float32 => a.as_any().downcast_ref().map(FloatView::F32),
            _ => None,
        }
    }
    #[inline]
    fn get(&self, r: usize) -> Option<f64> {
        match self {
            Self::F64(a) => a.is_valid(r).then(|| a.value(r)),
            Self::F32(a) => a.is_valid(r).then(|| f64::from(a.value(r))),
        }
    }
}

enum NumView<'a> { Int(IntView<'a>), Float(FloatView<'a>) }
impl NumView<'_> {
    fn from(a: &ArrayRef) -> Option<NumView<'_>> {
        FloatView::from(a).map(NumView::Float).or_else(|| IntView::from(a).map(NumView::Int))
    }
    #[inline]
    fn get_f64(&self, r: usize) -> Option<f64> {
        match self { Self::Int(v) => v.get(r).map(|i| i as f64), Self::Float(v) => v.get(r) }
    }
}

enum StrView<'a> { View(&'a StringViewArray), Utf8(&'a StringArray), Large(&'a LargeStringArray) }
impl<'a> StrView<'a> {
    fn from(a: &'a ArrayRef) -> Option<Self> {
        match a.data_type() {
            DataType::Utf8View => a.as_any().downcast_ref().map(Self::View),
            DataType::Utf8 => a.as_any().downcast_ref().map(Self::Utf8),
            DataType::LargeUtf8 => a.as_any().downcast_ref().map(Self::Large),
            _ => None,
        }
    }
    #[inline]
    fn get(&self, r: usize) -> Option<&'a str> {
        match self {
            Self::View(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Utf8(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Large(a) => a.is_valid(r).then(|| a.value(r)),
        }
    }
}

pub(crate) fn eval_cast(
    mut src: EvalOut,
    target: CastTargetType,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    if let CastTargetType::Decimal128 { precision, scale } = target {
        return cast_to_decimal128(src, precision, scale, batch);
    }
    if target == CastTargetType::Date32 && matches!(src.array.data_type(), DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) {
        let rows = src.array.len();
        let mut out = Vec::with_capacity(rows);
        for r in 0..rows {
            match extract_str_opt(&src.array, r) {
                None => out.push(None),
                Some(s) => match parse_iso_date32(s) {
                    Some(d) => out.push(Some(d)),
                    None => { src.faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                },
            }
        }
        return Ok(EvalOut { array: Arc::new(Date32Array::from(out)), faults: src.faults });
    }
    if target == CastTargetType::TimestampMicros && matches!(src.array.data_type(), DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8) {
        let rows = src.array.len();
        let mut out = Vec::with_capacity(rows);
        for r in 0..rows {
            match extract_str_opt(&src.array, r) {
                None => out.push(None),
                Some(s) => match parse_iso_timestamp_us(s) {
                    Some(us) => out.push(Some(us)),
                    None => { src.faults.record(batch, r, DlqErrorCode::ParseError); out.push(None); }
                },
            }
        }
        return Ok(EvalOut { array: Arc::new(TimestampMicrosecondArray::from(out)), faults: src.faults });
    }
    let dt = target.to_arrow_type();
    let opts = CastOptions { safe: true, ..Default::default() };
    let casted = cast_with_options(&src.array, &dt, &opts)
        .map_err(|e| PlanError::ExprEval(format!("CAST to {dt:?} failed: {e}")))?;
    let rows = src.array.len();
    let src_nulls = LogicalNullMask::from_array(src.array.as_ref());
    let dst_nulls = LogicalNullMask::from_array(casted.as_ref());
    for r in 0..rows {
        if src_nulls.is_valid(r) && dst_nulls.is_null(r) {
            src.faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow);
        }
    }
    if target == CastTargetType::Float64 {
        let f_arr = casted.as_any().downcast_ref::<Float64Array>()
            .ok_or_else(|| PlanError::ExprEval("expected Float64Array after cast".to_string()))?;
        let mut dirty = false;
        for r in 0..rows {
            if f_arr.is_valid(r) && !f_arr.value(r).is_finite() {
                src.faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                dirty = true;
            }
        }
        if dirty {
            let clean: Float64Array = (0..rows).map(|r| {
                f_arr.is_valid(r).then(|| if f_arr.value(r).is_finite() { f_arr.value(r) } else { 0.0 })
            }).collect();
            return Ok(EvalOut { array: Arc::new(clean), faults: src.faults });
        }
    }
    Ok(EvalOut { array: casted, faults: src.faults })
}

pub(crate) fn eval_arithmetic(
    mut left: EvalOut,
    op: BinaryOp,
    right: EvalOut,
    batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    left.faults.merge(right.faults);
    let mut faults = left.faults;

    if left.array.data_type() == &DataType::Null || right.array.data_type() == &DataType::Null {
        let dt = if left.array.data_type() == &DataType::Null { right.array.data_type() } else { left.array.data_type() };
        let array: ArrayRef = match dt {
            DataType::Int64 | DataType::Int32 => Arc::new(Int64Array::from(vec![None; rows])),
            DataType::Float64 | DataType::Float32 => Arc::new(Float64Array::from(vec![None; rows])),
            DataType::Decimal128(p, s) => Arc::new(
                arrow_array::Decimal128Array::from(vec![None; rows])
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| PlanError::ExprEval(e.to_string()))?,
            ),
            DataType::Null => Arc::new(NullArray::new(rows)),
            other => return Err(PlanError::ExprEval(format!("unsupported arithmetic operand type {other:?}"))),
        };
        return Ok(EvalOut { array, faults });
    }
    if is_decimal_pair(left.array.data_type(), right.array.data_type()) {
        let array = eval_decimal_arith(&left.array, op, &right.array, batch, &mut faults)?;
        return Ok(EvalOut { array, faults });
    }
    if let (Some(lv), Some(rv)) = (IntView::from(&left.array), IntView::from(&right.array)) {
        let mut out = Vec::with_capacity(rows);
        for r in 0..rows {
            match (lv.get(r), rv.get(r)) {
                (Some(a), Some(b)) => match match op {
                    BinaryOp::Add => a.checked_add(b), BinaryOp::Sub => a.checked_sub(b),
                    BinaryOp::Mul => a.checked_mul(b), BinaryOp::Div => a.checked_div(b),
                    BinaryOp::Mod => a.checked_rem(b), _ => unreachable!(),
                } {
                    Some(v) => out.push(Some(v)),
                    None => { faults.record(batch, r, DlqErrorCode::CastOrNumericOverflow); out.push(Some(0)); }
                },
                _ => out.push(None),
            }
        }
        return Ok(EvalOut { array: Arc::new(Int64Array::from(out)), faults });
    }
    if let (Some(lv), Some(rv)) = (NumView::from(&left.array), NumView::from(&right.array)) {
        let mut out = Vec::with_capacity(rows);
        for r in 0..rows {
            match (lv.get_f64(r), rv.get_f64(r)) {
                (Some(a), Some(b)) => {
                    let bad = !a.is_finite() || !b.is_finite()
                        || (matches!(op, BinaryOp::Div | BinaryOp::Mod) && b == 0.0);
                    let res = if bad { f64::NAN } else {
                        match op {
                            BinaryOp::Add => a + b, BinaryOp::Sub => a - b, BinaryOp::Mul => a * b,
                            BinaryOp::Div => a / b, BinaryOp::Mod => a % b, _ => unreachable!(),
                        }
                    };
                    if res.is_finite() { out.push(Some(res)); } else {
                        faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                        out.push(Some(0.0));
                    }
                }
                _ => out.push(None),
            }
        }
        return Ok(EvalOut { array: Arc::new(Float64Array::from(out)), faults });
    }
    Err(PlanError::ExprEval(format!(
        "unsupported arithmetic types {:?} {op:?} {:?}", left.array.data_type(), right.array.data_type()
    )))
}

/// Lossless exact comparison between an `i64` and a finite `f64` over `[-2^63, 2^63)`.
#[inline]
pub(crate) fn cmp_i64_f64(i: i64, f: f64) -> Ordering {
    if f >= 9_223_372_036_854_775_808.0 { return Ordering::Less; }
    if f < -9_223_372_036_854_775_808.0 { return Ordering::Greater; }
    let trunc = f.trunc() as i64;
    match i.cmp(&trunc) {
        Ordering::Equal => {
            let frac = f - f.trunc();
            if frac > 0.0 { Ordering::Less } else if frac < 0.0 { Ordering::Greater } else { Ordering::Equal }
        }
        ord => ord,
    }
}

#[inline]
fn apply_ordering(ord: Ordering, op: BinaryOp) -> bool {
    match op {
        BinaryOp::Eq => ord == Ordering::Equal, BinaryOp::NotEq => ord != Ordering::Equal,
        BinaryOp::Lt => ord == Ordering::Less, BinaryOp::LtEq => ord != Ordering::Greater,
        BinaryOp::Gt => ord == Ordering::Greater, BinaryOp::GtEq => ord != Ordering::Less,
        _ => unreachable!(),
    }
}

fn eval_cmp_int_float(
    iv: &IntView<'_>, fv: &FloatView<'_>, rev: bool, op: BinaryOp,
    batch: &DeltaBatch, faults: &mut FaultSet,
) -> ArrayRef {
    let mut out = Vec::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        match (iv.get(r), fv.get(r)) {
            (Some(_), Some(f)) if !f.is_finite() => {
                faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                out.push(Some(false));
            }
            (Some(i), Some(f)) => {
                let ord = cmp_i64_f64(i, f);
                out.push(Some(apply_ordering(if rev { ord.reverse() } else { ord }, op)));
            }
            _ => out.push(None),
        }
    }
    Arc::new(BooleanArray::from(out))
}

pub(crate) fn eval_comparison(
    mut left: EvalOut, op: BinaryOp, right: EvalOut, batch: &DeltaBatch,
) -> Result<EvalOut, PlanError> {
    let rows = batch.num_rows();
    left.faults.merge(right.faults);
    let mut faults = left.faults;

    if left.array.data_type() == &DataType::Null || right.array.data_type() == &DataType::Null {
        return Ok(EvalOut { array: Arc::new(BooleanArray::from(vec![None; rows])), faults });
    }
    if is_decimal_pair(left.array.data_type(), right.array.data_type()) {
        let array = eval_decimal_cmp(&left.array, op, &right.array, batch, &mut faults)?;
        return Ok(EvalOut { array, faults });
    }
    if let (Some(la), Some(ra)) = (
        left.array.as_any().downcast_ref::<Date32Array>(),
        right.array.as_any().downcast_ref::<Date32Array>(),
    ) {
        let out: BooleanArray = (0..rows)
            .map(|r| (la.is_valid(r) && ra.is_valid(r)).then(|| apply_ordering(la.value(r).cmp(&ra.value(r)), op)))
            .collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    if matches!(left.array.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _))
        && matches!(right.array.data_type(), DataType::Timestamp(TimeUnit::Microsecond, _))
    {
        let la = left.array.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts");
        let ra = right.array.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts");
        let out: BooleanArray = (0..rows)
            .map(|r| (la.is_valid(r) && ra.is_valid(r)).then(|| apply_ordering(la.value(r).cmp(&ra.value(r)), op)))
            .collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    if let (Some(lv), Some(rv)) = (IntView::from(&left.array), IntView::from(&right.array)) {
        let out: BooleanArray = (0..rows).map(|r| Some(apply_ordering(lv.get(r)?.cmp(&rv.get(r)?), op))).collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    if let (Some(iv), Some(fv)) = (IntView::from(&left.array), FloatView::from(&right.array)) {
        return Ok(EvalOut { array: eval_cmp_int_float(&iv, &fv, false, op, batch, &mut faults), faults });
    }
    if let (Some(fv), Some(iv)) = (FloatView::from(&left.array), IntView::from(&right.array)) {
        return Ok(EvalOut { array: eval_cmp_int_float(&iv, &fv, true, op, batch, &mut faults), faults });
    }
    if let (Some(lv), Some(rv)) = (FloatView::from(&left.array), FloatView::from(&right.array)) {
        let out: BooleanArray = (0..rows).map(|r| match (lv.get(r), rv.get(r)) {
            (Some(a), Some(b)) if !a.is_finite() || !b.is_finite() => {
                faults.record(batch, r, DlqErrorCode::NonFiniteFloat);
                Some(false)
            }
            (Some(a), Some(b)) => Some(apply_ordering(a.partial_cmp(&b).unwrap_or(Ordering::Equal), op)),
            _ => None,
        }).collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    if let (Some(lv), Some(rv)) = (StrView::from(&left.array), StrView::from(&right.array)) {
        let out: BooleanArray = (0..rows).map(|r| Some(apply_ordering(lv.get(r)?.cmp(rv.get(r)?), op))).collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    if let (Some(la), Some(ra)) = (
        left.array.as_any().downcast_ref::<BooleanArray>(),
        right.array.as_any().downcast_ref::<BooleanArray>(),
    ) {
        let out: BooleanArray = (0..rows).map(|r| (la.is_valid(r) && ra.is_valid(r)).then(|| apply_ordering(la.value(r).cmp(&ra.value(r)), op))).collect();
        return Ok(EvalOut { array: Arc::new(out), faults });
    }
    Err(PlanError::ExprEval(format!(
        "unsupported comparison types {:?} {op:?} {:?}", left.array.data_type(), right.array.data_type()
    )))
}
