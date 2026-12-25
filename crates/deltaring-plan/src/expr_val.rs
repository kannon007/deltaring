//! `ColumnarValue` (`Array` | `Scalar`), schema-bound `BoundExpr`, and hoisted typed argument
//! views eliminating N-row constant materialization and per-row `downcast_ref` overhead.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::builder::make_view;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int32Array,
    Int64Array, LargeStringArray, NullArray, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Schema, TimeUnit};
use deltaring_core::{DeltaBatch, DlqErrorCode};

use crate::error::PlanError;
use crate::expr::{BinaryOp, CastTargetType, DlqSafeExpr, LiteralValue};
use crate::expr_eval::FaultSet;
use crate::expr_funcs::ScalarFunc;

const US_PER_SEC: i64 = 1_000_000;
const US_PER_DAY: i64 = 86_400 * US_PER_SEC;

/// Unified columnar or scalar value passed between vectorized expression kernels.
#[derive(Clone)]
pub(crate) enum ColumnarValue {
    Array(ArrayRef),
    Scalar(LiteralValue),
}

impl ColumnarValue {
    #[inline]
    pub(crate) fn data_type(&self) -> DataType {
        match self {
            Self::Array(a) => a.data_type().clone(),
            Self::Scalar(lit) => literal_data_type(lit),
        }
    }

    #[inline]
    pub(crate) fn is_null_type(&self) -> bool {
        match self {
            Self::Array(a) => a.data_type() == &DataType::Null,
            Self::Scalar(LiteralValue::Null) => true,
            Self::Scalar(_) => false,
        }
    }

    /// Materializes a `Scalar` into an `rows`-length Arrow `ArrayRef` (no-op for `Array`).
    pub(crate) fn into_array(
        self,
        rows: usize,
        batch: &DeltaBatch,
        faults: &mut FaultSet,
    ) -> Result<ArrayRef, PlanError> {
        match self {
            Self::Array(a) => Ok(a),
            Self::Scalar(lit) => materialize_literal(&lit, rows, batch, faults),
        }
    }

    /// Materializes a borrowed `ColumnarValue` into an `ArrayRef` when a fallback requires it.
    pub(crate) fn to_array(
        &self,
        rows: usize,
        batch: &DeltaBatch,
        faults: &mut FaultSet,
    ) -> Result<ArrayRef, PlanError> {
        match self {
            Self::Array(a) => Ok(Arc::clone(a)),
            Self::Scalar(lit) => materialize_literal(lit, rows, batch, faults),
        }
    }
}

#[inline]
pub(crate) fn literal_data_type(lit: &LiteralValue) -> DataType {
    match lit {
        LiteralValue::Null => DataType::Null,
        LiteralValue::Boolean(_) => DataType::Boolean,
        LiteralValue::Int64(_) => DataType::Int64,
        LiteralValue::Float64(_) => DataType::Float64,
        LiteralValue::Decimal128 { precision, scale, .. } => DataType::Decimal128(*precision, *scale),
        LiteralValue::Date32(_) => DataType::Date32,
        LiteralValue::TimestampMicros(_) => DataType::Timestamp(TimeUnit::Microsecond, None),
        LiteralValue::Utf8(_) => DataType::Utf8View,
    }
}

/// Materializes a scalar `LiteralValue` into an `rows`-length Arrow array, sharing a single
/// string buffer for `Utf8` literals > 12B.
pub(crate) fn materialize_literal(
    lit: &LiteralValue,
    rows: usize,
    batch: &DeltaBatch,
    faults: &mut FaultSet,
) -> Result<ArrayRef, PlanError> {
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
        LiteralValue::Utf8(s) => {
            if rows == 0 {
                Arc::new(StringViewArray::from(Vec::<&str>::new()))
            } else {
                let bytes = s.as_bytes();
                let view = make_view(bytes, 0, 0);
                let buffers = if bytes.len() <= 12 {
                    Vec::new()
                } else {
                    vec![Buffer::from_slice_ref(bytes)]
                };
                Arc::new(
                    StringViewArray::try_new(ScalarBuffer::from(vec![view; rows]), buffers, None)
                        .map_err(|e| PlanError::ExprEval(e.to_string()))?,
                )
            }
        }
    };
    Ok(array)
}

/// Schema-bound expression AST replacing `Column(String)` with pre-resolved `Column(usize)`.
#[derive(Clone, Debug)]
pub(crate) enum BoundExpr {
    Column(usize),
    Literal(LiteralValue),
    Binary { left: Box<BoundExpr>, op: BinaryOp, right: Box<BoundExpr> },
    Not(Box<BoundExpr>),
    IsNull(Box<BoundExpr>),
    IsNotNull(Box<BoundExpr>),
    Cast { expr: Box<BoundExpr>, target: CastTargetType },
    Case { when_then: Vec<(BoundExpr, BoundExpr)>, else_expr: Option<Box<BoundExpr>> },
    Coalesce(Vec<BoundExpr>),
    ScalarFn { func: ScalarFunc, args: Vec<BoundExpr> },
}

impl BoundExpr {
    /// Resolves every `Column(name)` against `schema` once so hot-path evaluation never hashes names.
    pub(crate) fn bind(expr: &DlqSafeExpr, schema: &Schema) -> Result<Self, PlanError> {
        Ok(match expr {
            DlqSafeExpr::Column(name) => {
                let idx = schema
                    .index_of(name)
                    .map_err(|_| PlanError::ExprEval(format!("column '{name}' not found in batch")))?;
                Self::Column(idx)
            }
            DlqSafeExpr::Literal(lit) => Self::Literal(lit.clone()),
            DlqSafeExpr::Binary { left, op, right } => Self::Binary {
                left: Box::new(Self::bind(left, schema)?),
                op: *op,
                right: Box::new(Self::bind(right, schema)?),
            },
            DlqSafeExpr::Not(inner) => Self::Not(Box::new(Self::bind(inner, schema)?)),
            DlqSafeExpr::IsNull(inner) => Self::IsNull(Box::new(Self::bind(inner, schema)?)),
            DlqSafeExpr::IsNotNull(inner) => Self::IsNotNull(Box::new(Self::bind(inner, schema)?)),
            DlqSafeExpr::Cast { expr, target } => Self::Cast {
                expr: Box::new(Self::bind(expr, schema)?),
                target: *target,
            },
            DlqSafeExpr::Case { when_then, else_expr } => {
                let mut branches = Vec::with_capacity(when_then.len());
                for (w, t) in when_then {
                    branches.push((Self::bind(w, schema)?, Self::bind(t, schema)?));
                }
                let el = else_expr.as_deref().map(|e| Self::bind(e, schema)).transpose()?.map(Box::new);
                Self::Case { when_then: branches, else_expr: el }
            }
            DlqSafeExpr::Coalesce(items) => Self::Coalesce(
                items.iter().map(|i| Self::bind(i, schema)).collect::<Result<Vec<_>, _>>()?,
            ),
            DlqSafeExpr::ScalarFn { func, args } => Self::ScalarFn {
                func: *func,
                args: args.iter().map(|a| Self::bind(a, schema)).collect::<Result<Vec<_>, _>>()?,
            },
        })
    }
}

/// Hoisted string view over either a `Scalar` or a downcast Arrow string array.
pub(crate) enum StrArg<'a> {
    Scalar(Option<&'a str>),
    View(&'a StringViewArray),
    Utf8(&'a StringArray),
    Large(&'a LargeStringArray),
    Other,
}

impl<'a> StrArg<'a> {
    pub(crate) fn from_val(v: &'a ColumnarValue) -> Self {
        match v {
            ColumnarValue::Scalar(LiteralValue::Utf8(s)) => Self::Scalar(Some(s.as_str())),
            ColumnarValue::Scalar(LiteralValue::Null) => Self::Scalar(None),
            ColumnarValue::Scalar(_) => Self::Other,
            ColumnarValue::Array(a) => Self::from_array(a),
        }
    }

    pub(crate) fn from_array(a: &'a ArrayRef) -> Self {
        match a.data_type() {
            DataType::Utf8View => a.as_any().downcast_ref().map_or(Self::Other, Self::View),
            DataType::Utf8 => a.as_any().downcast_ref().map_or(Self::Other, Self::Utf8),
            DataType::LargeUtf8 => a.as_any().downcast_ref().map_or(Self::Other, Self::Large),
            DataType::Null => Self::Scalar(None),
            _ => Self::Other,
        }
    }

    #[inline]
    pub(crate) fn as_const(&self) -> Option<Option<&'a str>> {
        match self { Self::Scalar(s) => Some(*s), _ => None }
    }

    #[inline]
    pub(crate) fn get(&self, r: usize) -> Option<&'a str> {
        match self {
            Self::Scalar(s) => *s,
            Self::View(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Utf8(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Large(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Other => None,
        }
    }
}

/// Hoisted integer view over either a `Scalar` or a downcast `Int64`/`Int32` array.
pub(crate) enum IntArg<'a> {
    Scalar(Option<i64>),
    I64(&'a Int64Array),
    I32(&'a Int32Array),
    Other,
}

impl<'a> IntArg<'a> {
    pub(crate) fn from_val(v: &'a ColumnarValue) -> Self {
        match v {
            ColumnarValue::Scalar(LiteralValue::Int64(x)) => Self::Scalar(Some(*x)),
            ColumnarValue::Scalar(LiteralValue::Null) => Self::Scalar(None),
            ColumnarValue::Scalar(_) => Self::Other,
            ColumnarValue::Array(a) => match a.data_type() {
                DataType::Int64 => a.as_any().downcast_ref().map_or(Self::Other, Self::I64),
                DataType::Int32 => a.as_any().downcast_ref().map_or(Self::Other, Self::I32),
                DataType::Null => Self::Scalar(None),
                _ => Self::Other,
            },
        }
    }

    #[inline]
    pub(crate) fn as_const(&self) -> Option<Option<i64>> {
        match self { Self::Scalar(x) => Some(*x), _ => None }
    }

    #[inline]
    pub(crate) fn get(&self, r: usize) -> Option<i64> {
        match self {
            Self::Scalar(x) => *x,
            Self::I64(a) => a.is_valid(r).then(|| a.value(r)),
            Self::I32(a) => a.is_valid(r).then(|| i64::from(a.value(r))),
            Self::Other => None,
        }
    }
}

/// Hoisted timestamp-microsecond view over either a `Scalar` or downcast Arrow temporal/int array.
pub(crate) enum TsArg<'a> {
    Scalar(Option<i64>),
    TsUs(&'a TimestampMicrosecondArray),
    TsMs(&'a TimestampMillisecondArray),
    TsS(&'a TimestampSecondArray),
    Date32(&'a Date32Array),
    I64(&'a Int64Array),
    Other,
}

impl<'a> TsArg<'a> {
    pub(crate) fn from_val(v: &'a ColumnarValue) -> Self {
        match v {
            ColumnarValue::Scalar(LiteralValue::TimestampMicros(us)) => Self::Scalar(Some(*us)),
            ColumnarValue::Scalar(LiteralValue::Date32(d)) => Self::Scalar(i64::from(*d).checked_mul(US_PER_DAY)),
            ColumnarValue::Scalar(LiteralValue::Int64(x)) => Self::Scalar(Some(*x)),
            ColumnarValue::Scalar(LiteralValue::Null) => Self::Scalar(None),
            ColumnarValue::Scalar(_) => Self::Other,
            ColumnarValue::Array(a) => match a.data_type() {
                DataType::Timestamp(TimeUnit::Microsecond, _) => a.as_any().downcast_ref().map_or(Self::Other, Self::TsUs),
                DataType::Timestamp(TimeUnit::Millisecond, _) => a.as_any().downcast_ref().map_or(Self::Other, Self::TsMs),
                DataType::Timestamp(TimeUnit::Second, _) => a.as_any().downcast_ref().map_or(Self::Other, Self::TsS),
                DataType::Date32 => a.as_any().downcast_ref().map_or(Self::Other, Self::Date32),
                DataType::Int64 => a.as_any().downcast_ref().map_or(Self::Other, Self::I64),
                DataType::Null => Self::Scalar(None),
                _ => Self::Other,
            },
        }
    }

    #[inline]
    pub(crate) fn get(&self, r: usize) -> Option<i64> {
        match self {
            Self::Scalar(x) => *x,
            Self::TsUs(a) => a.is_valid(r).then(|| a.value(r)),
            Self::TsMs(a) => a.is_valid(r).then(|| a.value(r)).and_then(|v| v.checked_mul(1_000)),
            Self::TsS(a) => a.is_valid(r).then(|| a.value(r)).and_then(|v| v.checked_mul(US_PER_SEC)),
            Self::Date32(a) => a.is_valid(r).then(|| i64::from(a.value(r))).and_then(|d| d.checked_mul(US_PER_DAY)),
            Self::I64(a) => a.is_valid(r).then(|| a.value(r)),
            Self::Other => None,
        }
    }
}
