//! DLQ-safe physical expression AST, vectorized evaluator, and DataFusion expression bridge.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic row-wise IEEE-754 & checked integer math,
//! zero `.await`, and zero system wall-clock reads.

use std::collections::BTreeSet;
#[cfg(feature = "df-bridge")]
use {
    arrow_cast::CastOptions,
    arrow_schema::Schema,
    datafusion_common::ScalarValue,
    datafusion_expr::{Expr as DfExpr, Operator as DfOperator},
    datafusion_physical_expr::{expressions as df_phys, PhysicalExpr},
    std::sync::Arc,
};
use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_schema::DataType;
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::expr_eval::evaluate_root;

/// Scalar literal values supported by [`DlqSafeExpr`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum LiteralValue {
    Null,
    Boolean(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
}

/// Binary operators supported by [`DlqSafeExpr`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BinaryOp {
    Add, Sub, Mul, Div, Mod,
    Eq, NotEq, Lt, LtEq, Gt, GtEq,
    And, Or,
}

#[cfg(feature = "df-bridge")]
impl BinaryOp {
    fn to_df_op(self) -> DfOperator {
        match self {
            Self::Add => DfOperator::Plus,
            Self::Sub => DfOperator::Minus,
            Self::Mul => DfOperator::Multiply,
            Self::Div => DfOperator::Divide,
            Self::Mod => DfOperator::Modulo,
            Self::Eq => DfOperator::Eq,
            Self::NotEq => DfOperator::NotEq,
            Self::Lt => DfOperator::Lt,
            Self::LtEq => DfOperator::LtEq,
            Self::Gt => DfOperator::Gt,
            Self::GtEq => DfOperator::GtEq,
            Self::And => DfOperator::And,
            Self::Or => DfOperator::Or,
        }
    }

    fn from_df_op(op: DfOperator) -> Result<Self, PlanError> {
        match op {
            DfOperator::Plus => Ok(Self::Add),
            DfOperator::Minus => Ok(Self::Sub),
            DfOperator::Multiply => Ok(Self::Mul),
            DfOperator::Divide => Ok(Self::Div),
            DfOperator::Modulo => Ok(Self::Mod),
            DfOperator::Eq => Ok(Self::Eq),
            DfOperator::NotEq => Ok(Self::NotEq),
            DfOperator::Lt => Ok(Self::Lt),
            DfOperator::LtEq => Ok(Self::LtEq),
            DfOperator::Gt => Ok(Self::Gt),
            DfOperator::GtEq => Ok(Self::GtEq),
            DfOperator::And => Ok(Self::And),
            DfOperator::Or => Ok(Self::Or),
            other => Err(PlanError::ExprEval(format!(
                "unsupported DataFusion binary operator: {other}"
            ))),
        }
    }
}

/// Target Arrow data types supported by safe `CAST` expressions.
///
/// String targets normalize to `DataType::Utf8View` to preserve the `DeltaBatch` StringView
/// invariant.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CastTargetType {
    Boolean,
    Int64,
    Float64,
    #[serde(alias = "Utf8", alias = "String")]
    Utf8View,
}

impl CastTargetType {
    pub fn to_arrow_type(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Utf8View => DataType::Utf8View,
        }
    }

    pub fn from_arrow_type(dt: &DataType) -> Result<Self, PlanError> {
        match dt {
            DataType::Boolean => Ok(Self::Boolean),
            DataType::Int32 | DataType::Int64 => Ok(Self::Int64),
            DataType::Float32 | DataType::Float64 => Ok(Self::Float64),
            DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => Ok(Self::Utf8View),
            other => Err(PlanError::ExprEval(format!(
                "unsupported CAST target type: {other:?}"
            ))),
        }
    }
}

/// Vectorized, zero-abort expression AST that routes per-row evaluation faults to
/// `DeltaBatch::dlq_mask` while preserving legitimate SQL `NULL`s.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum DlqSafeExpr {
    Column(String),
    Literal(LiteralValue),
    Binary {
        left: Box<DlqSafeExpr>,
        op: BinaryOp,
        right: Box<DlqSafeExpr>,
    },
    Not(Box<DlqSafeExpr>),
    IsNull(Box<DlqSafeExpr>),
    IsNotNull(Box<DlqSafeExpr>),
    Cast {
        expr: Box<DlqSafeExpr>,
        target: CastTargetType,
    },
}

/// Projection item pairing an output expression with its deterministic column alias.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NamedExpr {
    pub expr: DlqSafeExpr,
    pub alias: String,
}

/// Configuration payload emitted by `SqlCompiler` for `vector_project_filter` cartridges.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorProjectFilterConfig {
    #[serde(default)]
    pub pruned_columns: Vec<String>,
    #[serde(default)]
    pub predicate: Option<DlqSafeExpr>,
    #[serde(default)]
    pub projections: Vec<NamedExpr>,
}

impl DlqSafeExpr {
    /// Collects all referenced column names into a deterministic `BTreeSet`.
    pub fn referenced_columns(&self, out: &mut BTreeSet<String>) {
        match self {
            Self::Column(name) => {
                out.insert(name.clone());
            }
            Self::Literal(_) => {}
            Self::Binary { left, right, .. } => {
                left.referenced_columns(out);
                right.referenced_columns(out);
            }
            Self::Not(inner)
            | Self::IsNull(inner)
            | Self::IsNotNull(inner)
            | Self::Cast { expr: inner, .. } => {
                inner.referenced_columns(out);
            }
        }
    }

    /// Evaluates this expression over `batch`, recording any runtime row-level faults
    /// into `batch.dlq_mask` without aborting the batch.
    pub fn evaluate(&self, batch: &mut DeltaBatch) -> Result<ArrayRef, PlanError> {
        evaluate_root(self, batch)
    }

    /// Evaluates a boolean filter predicate and returns `(keep_mask, dropped_valid_rows)`.
    ///
    /// Four Iron Ledgers invariant: ALL dirty rows (pre-existing or newly faulted) are kept
    /// (`keep = true`) so egress routes them to `Aux DLQ` rather than miscounting them as
    /// `filtered_rows`. Only valid rows evaluating to `false` or `NULL` are dropped.
    pub fn eval_filter_mask(
        &self,
        batch: &mut DeltaBatch,
    ) -> Result<(BooleanArray, u64), PlanError> {
        let rows = batch.num_rows();
        let evaluated = self.evaluate(batch)?;
        if rows == 0 {
            return Ok((BooleanArray::from(Vec::<bool>::new()), 0));
        }

        let bool_arr = if evaluated.data_type() == &DataType::Null {
            BooleanArray::from(vec![None; rows])
        } else {
            evaluated
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    PlanError::ExprEval(format!(
                        "filter predicate must evaluate to Boolean, got {:?}",
                        evaluated.data_type()
                    ))
                })?
                .clone()
        };

        let mut keep_flags = Vec::with_capacity(rows);
        let mut dropped_valid = 0u64;
        for r in 0..rows {
            if !batch.is_row_valid(r) || (bool_arr.is_valid(r) && bool_arr.value(r)) {
                keep_flags.push(true);
            } else {
                keep_flags.push(false);
                dropped_valid += 1;
            }
        }
        Ok((BooleanArray::from(keep_flags), dropped_valid))
    }

    /// Lowers a `datafusion_expr::Expr` logical expression into a [`DlqSafeExpr`].
    #[cfg(feature = "df-bridge")]
    pub fn from_df_expr(expr: &DfExpr) -> Result<Self, PlanError> {
        match expr {
            DfExpr::Column(col) => Ok(Self::Column(col.name.clone())),
            DfExpr::Literal(scalar, _) => Ok(Self::Literal(literal_from_scalar(scalar)?)),
            DfExpr::BinaryExpr(bin) => Ok(Self::Binary {
                left: Box::new(Self::from_df_expr(&bin.left)?),
                op: BinaryOp::from_df_op(bin.op)?,
                right: Box::new(Self::from_df_expr(&bin.right)?),
            }),
            DfExpr::Not(inner) => Ok(Self::Not(Box::new(Self::from_df_expr(inner)?))),
            DfExpr::IsNull(inner) => Ok(Self::IsNull(Box::new(Self::from_df_expr(inner)?))),
            DfExpr::IsNotNull(inner) => Ok(Self::IsNotNull(Box::new(Self::from_df_expr(inner)?))),
            DfExpr::Cast(cast) => Ok(Self::Cast {
                expr: Box::new(Self::from_df_expr(&cast.expr)?),
                target: CastTargetType::from_arrow_type(cast.field.data_type())?,
            }),
            DfExpr::TryCast(cast) => Ok(Self::Cast {
                expr: Box::new(Self::from_df_expr(&cast.expr)?),
                target: CastTargetType::from_arrow_type(cast.field.data_type())?,
            }),
            DfExpr::Alias(alias) => Self::from_df_expr(&alias.expr),
            DfExpr::Negative(inner) => Ok(Self::Binary {
                left: Box::new(Self::Literal(LiteralValue::Int64(0))),
                op: BinaryOp::Sub,
                right: Box::new(Self::from_df_expr(inner)?),
            }),
            other => Err(PlanError::ExprEval(format!(
                "unsupported DataFusion expression: {other}"
            ))),
        }
    }

    /// Converts this [`DlqSafeExpr`] into a DataFusion [`PhysicalExpr`] bound to `schema`
    /// for interoperability with DataFusion-based tooling.
    #[cfg(feature = "df-bridge")]
    pub fn to_df_physical_expr(&self, schema: &Schema) -> Result<Arc<dyn PhysicalExpr>, PlanError> {
        match self {
            Self::Column(name) => {
                let idx = schema
                    .index_of(name)
                    .map_err(|_| PlanError::ExprEval(format!("column '{name}' not found in schema")))?;
                Ok(Arc::new(df_phys::Column::new(name, idx)))
            }
            Self::Literal(lit) => Ok(Arc::new(df_phys::Literal::new(scalar_from_literal(lit)))),
            Self::Binary { left, op, right } => {
                let l = left.to_df_physical_expr(schema)?;
                let r = right.to_df_physical_expr(schema)?;
                let (l, r) = coerce_df_binary_operands(l, r, schema)?;
                Ok(Arc::new(df_phys::BinaryExpr::new(l, op.to_df_op(), r)))
            }
            Self::Not(inner) => {
                let e = inner.to_df_physical_expr(schema)?;
                Ok(Arc::new(df_phys::NotExpr::new(e)))
            }
            Self::IsNull(inner) => {
                let e = inner.to_df_physical_expr(schema)?;
                Ok(Arc::new(df_phys::IsNullExpr::new(e)))
            }
            Self::IsNotNull(inner) => {
                let e = inner.to_df_physical_expr(schema)?;
                Ok(Arc::new(df_phys::IsNotNullExpr::new(e)))
            }
            Self::Cast { expr, target } => {
                let e = expr.to_df_physical_expr(schema)?;
                let opts = CastOptions { safe: true, ..Default::default() };
                Ok(Arc::new(df_phys::CastExpr::new(e, target.to_arrow_type(), Some(opts))))
            }
        }
    }
}

#[cfg(feature = "df-bridge")]
type DfPhysPair = (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>);

#[cfg(feature = "df-bridge")]
fn coerce_df_binary_operands(
    l: Arc<dyn PhysicalExpr>, r: Arc<dyn PhysicalExpr>, schema: &Schema,
) -> Result<DfPhysPair, PlanError> {
    let lt = l.data_type(schema).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    let rt = r.data_type(schema).map_err(|e| PlanError::ExprEval(e.to_string()))?;
    if lt == rt { return Ok((l, r)); }
    let cast = |e: Arc<dyn PhysicalExpr>, dt: DataType| -> Arc<dyn PhysicalExpr> {
        Arc::new(df_phys::CastExpr::new(e, dt, Some(CastOptions { safe: true, ..Default::default() })))
    };
    let is_num = |t: &DataType| matches!(t, DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64);
    let is_str = |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    if is_num(&lt) && is_num(&rt) {
        let tgt = if matches!(lt, DataType::Float32 | DataType::Float64) || matches!(rt, DataType::Float32 | DataType::Float64) {
            DataType::Float64
        } else { DataType::Int64 };
        return Ok((if lt == tgt { l } else { cast(l, tgt.clone()) }, if rt == tgt { r } else { cast(r, tgt) }));
    }
    if is_str(&lt) && is_str(&rt) {
        return Ok((
            if lt == DataType::Utf8View { l } else { cast(l, DataType::Utf8View) },
            if rt == DataType::Utf8View { r } else { cast(r, DataType::Utf8View) },
        ));
    }
    Ok((l, r))
}

#[cfg(feature = "df-bridge")]
fn literal_from_scalar(scalar: &ScalarValue) -> Result<LiteralValue, PlanError> {
    match scalar {
        ScalarValue::Null => Ok(LiteralValue::Null),
        ScalarValue::Boolean(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Boolean)),
        ScalarValue::Int32(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Int64(i64::from(x)))),
        ScalarValue::Int64(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Int64)),
        ScalarValue::Float32(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Float64(f64::from(x)))),
        ScalarValue::Float64(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Float64)),
        ScalarValue::Utf8(v) | ScalarValue::Utf8View(v) | ScalarValue::LargeUtf8(v) => {
            Ok(v.clone().map_or(LiteralValue::Null, LiteralValue::Utf8))
        }
        other => Err(PlanError::ExprEval(format!(
            "unsupported DataFusion literal scalar: {other:?}"
        ))),
    }
}

#[cfg(feature = "df-bridge")]
fn scalar_from_literal(lit: &LiteralValue) -> ScalarValue {
    match lit {
        LiteralValue::Null => ScalarValue::Null,
        LiteralValue::Boolean(v) => ScalarValue::Boolean(Some(*v)),
        LiteralValue::Int64(v) => ScalarValue::Int64(Some(*v)),
        LiteralValue::Float64(v) => ScalarValue::Float64(Some(*v)),
        LiteralValue::Utf8(s) => ScalarValue::Utf8View(Some(s.clone())),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "df-bridge")]
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use arrow_array::{
        Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringViewArray,
    };
    use arrow_schema::{DataType, Field, Schema};
    #[cfg(feature = "df-bridge")]
    use datafusion_common::ScalarValue;
    #[cfg(feature = "df-bridge")]
    use datafusion_expr::{col, lit, Expr as DfExpr};
    use deltaring_core::{
        frame_flags, CartridgeContract, CoreError, DlqErrorCode, EpochIronLedger, FrameEnvelope,
        FrameKind, DeltaBatch,
    };
    use deltaring_ring::{
        slice_into_deltaring_frames, DeterministicRingRuntime, EvalContext, OperatorCartridge,
    };
    use deltaring_state::VNodeState;

    use super::*;

    fn make_batch(schema: Arc<Schema>, cols: Vec<ArrayRef>) -> DeltaBatch {
        let rb = RecordBatch::try_new(schema, cols).expect("valid record batch");
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_733_000_000_000, 1, rb.num_rows() as u32);
        DeltaBatch::try_new(env, rb, None, None).expect("valid deltaring batch")
    }

    #[test]
    fn float_div_and_mod_by_zero_mark_dlq_without_abort() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("num", DataType::Float64, true),
            Field::new("den", DataType::Float64, true),
        ]));
        let mut batch = make_batch(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![Some(10.0), Some(10.0), Some(0.0), None])),
                Arc::new(Float64Array::from(vec![Some(2.0), Some(0.0), Some(0.0), Some(2.0)])),
            ],
        );

        let div_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("num".to_string())),
            op: BinaryOp::Div,
            right: Box::new(DlqSafeExpr::Column("den".to_string())),
        };
        let out = div_expr.evaluate(&mut batch).expect("must not abort");
        let f_arr = out.as_any().downcast_ref::<Float64Array>().expect("f64");

        assert_eq!(f_arr.value(0), 5.0);
        assert!(batch.is_row_valid(0));
        assert!(!batch.is_row_valid(1));
        assert!(!batch.is_row_valid(2));
        // Row 3 has legitimate SQL NULL -> remains valid, NOT dirty!
        assert!(batch.is_row_valid(3));
        assert!(f_arr.is_null(3));
        assert_eq!(batch.dlq_count(), 2);
        assert_ne!(batch.envelope.flags & frame_flags::HAS_DLQ_MASK, 0);
        assert!(batch
            .dlq_entries
            .iter()
            .all(|e| e.code == DlqErrorCode::NonFiniteFloat));

        // Also test float mod-by-zero on a fresh batch.
        let mut mod_batch = make_batch(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Float64, false),
                Field::new("b", DataType::Float64, false),
            ])),
            vec![
                Arc::new(Float64Array::from(vec![5.5, 1.0])),
                Arc::new(Float64Array::from(vec![2.0, 0.0])),
            ],
        );
        let mod_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("a".to_string())),
            op: BinaryOp::Mod,
            right: Box::new(DlqSafeExpr::Column("b".to_string())),
        };
        let mod_out = mod_expr.evaluate(&mut mod_batch).expect("mod must not abort");
        let mod_f = mod_out.as_any().downcast_ref::<Float64Array>().expect("f64");
        assert_eq!(mod_f.value(0), 1.5);
        assert!(mod_batch.is_row_valid(0));
        assert!(!mod_batch.is_row_valid(1));
        assert_eq!(mod_batch.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
    }

    #[test]
    fn integer_div_mod_and_overflow_mark_dlq_without_panic() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        // Row 0: clean 20 / 4 = 5
        // Row 1: 10 / 0 -> DLQ
        // Row 2: i64::MIN / -1 -> DLQ (would panic in Rust without checked_div)
        let mut div_batch = make_batch(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![20, 10, i64::MIN])),
                Arc::new(Int64Array::from(vec![4, 0, -1])),
            ],
        );
        let div_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("a".to_string())),
            op: BinaryOp::Div,
            right: Box::new(DlqSafeExpr::Column("b".to_string())),
        };
        let div_out = div_expr.evaluate(&mut div_batch).expect("checked div");
        let div_i = div_out.as_any().downcast_ref::<Int64Array>().expect("i64");
        assert_eq!(div_i.value(0), 5);
        assert!(div_batch.is_row_valid(0));
        assert!(!div_batch.is_row_valid(1));
        assert!(!div_batch.is_row_valid(2));
        assert!(div_batch
            .dlq_entries
            .iter()
            .all(|e| e.code == DlqErrorCode::CastOrNumericOverflow));

        // Mod: 10 % 0 and i64::MIN % -1
        let mut mod_batch = make_batch(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![10, 10, i64::MIN])),
                Arc::new(Int64Array::from(vec![3, 0, -1])),
            ],
        );
        let mod_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("a".to_string())),
            op: BinaryOp::Mod,
            right: Box::new(DlqSafeExpr::Column("b".to_string())),
        };
        let mod_out = mod_expr.evaluate(&mut mod_batch).expect("checked rem");
        let mod_i = mod_out.as_any().downcast_ref::<Int64Array>().expect("i64");
        assert_eq!(mod_i.value(0), 1);
        assert!(mod_batch.is_row_valid(0));
        assert!(!mod_batch.is_row_valid(1));
        assert!(!mod_batch.is_row_valid(2));

        // Add & Mul overflow: i64::MAX + 1, i64::MAX * 2
        let mut ovf_batch = make_batch(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, i64::MAX])),
                Arc::new(Int64Array::from(vec![5, 2])),
            ],
        );
        let add_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("a".to_string())),
            op: BinaryOp::Add,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(1))),
        };
        let add_out = add_expr.evaluate(&mut ovf_batch).expect("checked add");
        assert_eq!(
            add_out.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            11
        );
        assert!(ovf_batch.is_row_valid(0));
        assert!(!ovf_batch.is_row_valid(1));

        let mut mul_batch = make_batch(
            Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int64, false),
                Field::new("b", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![3, i64::MAX])),
                Arc::new(Int64Array::from(vec![4, 2])),
            ],
        );
        let mul_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("a".to_string())),
            op: BinaryOp::Mul,
            right: Box::new(DlqSafeExpr::Column("b".to_string())),
        };
        let mul_out = mul_expr.evaluate(&mut mul_batch).expect("checked mul");
        assert_eq!(
            mul_out.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            12
        );
        assert!(mul_batch.is_row_valid(0));
        assert!(!mul_batch.is_row_valid(1));
    }

    #[test]
    fn sql_null_and_three_valued_logic_preserve_validity_without_dlq() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b1", DataType::Boolean, true),
            Field::new("b2", DataType::Boolean, true),
        ]));
        let mut batch = make_batch(
            schema,
            vec![
                Arc::new(BooleanArray::from(vec![
                    Some(false),
                    Some(true),
                    Some(true),
                    None,
                ])),
                Arc::new(BooleanArray::from(vec![None, None, Some(true), None])),
            ],
        );

        let and_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("b1".to_string())),
            op: BinaryOp::And,
            right: Box::new(DlqSafeExpr::Column("b2".to_string())),
        };
        let and_out = and_expr.evaluate(&mut batch).unwrap();
        let and_b = and_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(and_b.is_valid(0));
        assert!(!and_b.value(0)); // FALSE AND NULL = FALSE
        assert!(and_b.is_null(1)); // TRUE AND NULL = NULL
        assert!(and_b.value(2)); // TRUE AND TRUE = TRUE
        assert!(and_b.is_null(3)); // NULL AND NULL = NULL

        let or_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("b1".to_string())),
            op: BinaryOp::Or,
            right: Box::new(DlqSafeExpr::Column("b2".to_string())),
        };
        let or_out = or_expr.evaluate(&mut batch).unwrap();
        let or_b = or_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(or_b.is_null(0)); // FALSE OR NULL = NULL
        assert!(or_b.is_valid(1));
        assert!(or_b.value(1)); // TRUE OR NULL = TRUE

        let not_expr = DlqSafeExpr::Not(Box::new(DlqSafeExpr::Column("b1".to_string())));
        let not_out = not_expr.evaluate(&mut batch).unwrap();
        let not_b = not_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(not_b.value(0));
        assert!(not_b.is_null(3)); // NOT NULL = NULL

        let is_null = DlqSafeExpr::IsNull(Box::new(DlqSafeExpr::Column("b1".to_string())));
        let is_null_out = is_null.evaluate(&mut batch).unwrap();
        let is_null_b = is_null_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!is_null_b.value(0));
        assert!(is_null_b.value(3));

        let is_not_null = DlqSafeExpr::IsNotNull(Box::new(DlqSafeExpr::Column("b1".to_string())));
        let is_nn_out = is_not_null.evaluate(&mut batch).unwrap();
        let is_nn_b = is_nn_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(is_nn_b.value(0));
        assert!(!is_nn_b.value(3));

        assert_eq!(batch.dlq_count(), 0, "legitimate SQL NULLs must never mark DLQ");
    }

    #[test]
    fn safe_cast_marks_dlq_on_parse_failure_and_nan_while_preserving_null_and_utf8view() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("raw", DataType::Utf8View, true),
            Field::new("id", DataType::Int64, false),
        ]));
        let mut batch = make_batch(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec![
                    Some("123.5"),
                    Some("bad_num"),
                    None,
                    Some("NaN"),
                ])),
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
            ],
        );

        let cast_f64 = DlqSafeExpr::Cast {
            expr: Box::new(DlqSafeExpr::Column("raw".to_string())),
            target: CastTargetType::Float64,
        };
        let f_out = cast_f64.evaluate(&mut batch).expect("safe cast");
        let f_arr = f_out.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(f_arr.value(0), 123.5);
        assert!(batch.is_row_valid(0));
        assert!(!batch.is_row_valid(1));
        assert!(batch.is_row_valid(2), "NULL input must remain valid, not DLQ");
        assert!(f_arr.is_null(2));
        assert!(!batch.is_row_valid(3), "NaN float must mark DLQ");
        assert_eq!(f_arr.value(3), 0.0);
        assert_eq!(batch.dlq_count(), 2);
        assert_eq!(batch.dlq_entries[0].code, DlqErrorCode::CastOrNumericOverflow);
        assert_eq!(batch.dlq_entries[1].code, DlqErrorCode::NonFiniteFloat);

        let cast_str = DlqSafeExpr::Cast {
            expr: Box::new(DlqSafeExpr::Column("id".to_string())),
            target: CastTargetType::Utf8View,
        };
        let s_out = cast_str.evaluate(&mut batch).expect("cast to utf8view");
        assert_eq!(s_out.data_type(), &DataType::Utf8View);
        let sv = s_out.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(sv.value(0), "10");
        assert_eq!(sv.value(3), "40");
    }

    #[cfg(feature = "df-bridge")]
    #[test]
    fn datafusion_expr_and_physical_expr_bridge_roundtrip() {
        let df_logical = (col("price") * lit(2.0_f64))
            .gt(lit(50.0_f64))
            .and(col("symbol").not_eq(lit(ScalarValue::Utf8(Some("BAD".to_string())))));
        let lowered = DlqSafeExpr::from_df_expr(&df_logical).expect("lower df expr");

        let mut cols = BTreeSet::new();
        lowered.referenced_columns(&mut cols);
        assert_eq!(
            cols.into_iter().collect::<Vec<_>>(),
            vec!["price".to_string(), "symbol".to_string()]
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
        ]));
        let mut batch = make_batch(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "BAD", "MSFT"])),
                Arc::new(Float64Array::from(vec![30.0, 100.0, 10.0])),
            ],
        );

        let qe_out = lowered.evaluate(&mut batch).expect("qe eval");
        let df_phys = lowered
            .to_df_physical_expr(&schema)
            .expect("to df physical expr");
        let df_val = df_phys
            .evaluate(&batch.payload)
            .expect("df physical eval")
            .into_array(batch.num_rows())
            .expect("into array");

        let qe_b = qe_out.as_any().downcast_ref::<BooleanArray>().unwrap();
        let df_b = df_val.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert_eq!(qe_b, df_b);
        assert!(qe_b.value(0));
        assert!(!qe_b.value(1));
        assert!(!qe_b.value(2));

        // Verify Null / IsNull / Cast lowering round-trip
        let df_cast = DfExpr::Cast(datafusion_expr::Cast::new(
            Box::new(col("price")),
            DataType::Utf8,
        ));
        let lowered_cast = DlqSafeExpr::from_df_expr(&df_cast).expect("lower cast");
        assert!(matches!(
            lowered_cast,
            DlqSafeExpr::Cast {
                target: CastTargetType::Utf8View,
                ..
            }
        ));

        // Verify numeric (Int32/Int64/Float64) and string (Utf8/LargeUtf8 -> Utf8View) coercion.
        let mixed_schema = Arc::new(Schema::new(vec![
            Field::new("i32_col", DataType::Int32, false),
            Field::new("f64_col", DataType::Float64, false),
            Field::new("utf8_col", DataType::Utf8, false),
        ]));
        let mixed_rb = RecordBatch::try_new(
            Arc::clone(&mixed_schema),
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![2, 5])),
                Arc::new(Float64Array::from(vec![3.5, 1.5])),
                Arc::new(arrow_array::StringArray::from(vec!["OK", "BAD"])),
            ],
        )
        .expect("mixed rb");
        let num_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("i32_col".into())),
            op: BinaryOp::Add,
            right: Box::new(DlqSafeExpr::Column("f64_col".into())),
        };
        let num_phys = num_expr.to_df_physical_expr(&mixed_schema).expect("coerce num");
        let num_arr = num_phys.evaluate(&mixed_rb).expect("eval num").into_array(2).expect("arr");
        let num_f64 = num_arr.as_any().downcast_ref::<Float64Array>().expect("f64");
        assert_eq!(num_f64.value(0), 5.5);
        assert_eq!(num_f64.value(1), 6.5);

        let str_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("utf8_col".into())),
            op: BinaryOp::Eq,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Utf8("OK".into()))),
        };
        let str_phys = str_expr.to_df_physical_expr(&mixed_schema).expect("coerce str");
        let str_arr = str_phys.evaluate(&mixed_rb).expect("eval str").into_array(2).expect("arr");
        let str_b = str_arr.as_any().downcast_ref::<BooleanArray>().expect("bool");
        assert!(str_b.value(0));
        assert!(!str_b.value(1));
    }

    struct ExprFilterProjectCartridge {
        predicate: DlqSafeExpr,
        value_expr: DlqSafeExpr,
    }

    impl OperatorCartridge for ExprFilterProjectCartridge {
        fn contract(&self) -> CartridgeContract {
            CartridgeContract {
                name: "expr_filter_project_test",
                read_columns: &["price", "qty"],
                write_columns: &["unit_px"],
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
                return batch.with_column(
                    "unit_px",
                    Arc::new(Float64Array::from(Vec::<f64>::new())),
                );
            }
            let (keep_mask, dropped_valid) = self
                .predicate
                .eval_filter_mask(&mut batch)
                .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ComputeError(e.to_string())))?;

            if dropped_valid > 0 {
                ctx.filtered_rows += dropped_valid;
                batch = crate::stdlib_sync::common::filter_deltaring_batch(&batch, &keep_mask)?;
            }

            let unit_px = self
                .value_expr
                .evaluate(&mut batch)
                .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ComputeError(e.to_string())))?;
            batch.with_column("unit_px", unit_px)
        }
    }

    #[test]
    fn e2e_predicate_filter_four_iron_ledgers_and_dual_mode_determinism() {
        let total_rows = 1_024usize;
        let mut prices = Vec::with_capacity(total_rows);
        let mut qtys = Vec::with_capacity(total_rows);
        let mut expected_dirty = 0u64;
        let mut expected_filtered = 0u64;

        for i in 0..total_rows {
            if i % 37 == 0 {
                // Div-by-zero in predicate price / qty > 10.0 -> MUST route to Aux DLQ, NOT filtered!
                prices.push(Some(100.0));
                qtys.push(Some(0.0));
                expected_dirty += 1;
            } else if i % 19 == 0 {
                // Legitimate SQL NULL -> evaluates to NULL in predicate -> filtered (NOT dirty!)
                prices.push(None);
                qtys.push(Some(2.0));
                expected_filtered += 1;
            } else if i % 5 == 0 {
                // Valid row failing predicate (15.0 / 3.0 = 5.0 <= 10.0) -> filtered
                prices.push(Some(15.0));
                qtys.push(Some(3.0));
                expected_filtered += 1;
            } else {
                // Valid row passing predicate
                prices.push(Some(100.0 + (i % 50) as f64));
                qtys.push(Some(2.0));
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("qty", DataType::Float64, true),
        ]));
        let input_batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(qtys)),
            ],
        )
        .expect("input batch");

        let ratio_expr = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("price".to_string())),
            op: BinaryOp::Div,
            right: Box::new(DlqSafeExpr::Column("qty".to_string())),
        };
        let pred_expr = DlqSafeExpr::Binary {
            left: Box::new(ratio_expr.clone()),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
        };

        let run_mode = |chunk_rows: usize| -> (Vec<u8>, EpochIronLedger) {
            let op = ExprFilterProjectCartridge {
                predicate: pred_expr.clone(),
                value_expr: ratio_expr.clone(),
            };
            let mut runtime = DeterministicRingRuntime::new(
                None,
                vec![Box::new(op)],
                Some("unit_px".to_string()),
            );
            let base_env = FrameEnvelope::new_data(
                2,
                1,
                0,
                1,
                1_733_000_000_000,
                1,
                input_batch.num_rows() as u32,
            );
            let frames = slice_into_deltaring_frames(base_env, &input_batch, None, chunk_rows)
                .expect("slice frames");
            for frame in frames {
                runtime.step_frame(frame).expect("step data frame");
            }
            let barrier = DeltaBatch::new_control(
                FrameEnvelope::new_control(
                    FrameKind::EpochBarrier,
                    2,
                    1,
                    0,
                    999,
                    1_733_000_001_000,
                    1,
                ),
                input_batch.schema(),
            );
            runtime.step_frame(barrier).expect("epoch barrier");
            (
                runtime.export_committed_parquet().expect("parquet"),
                runtime.sealed_ledgers[0],
            )
        };

        let (stream_parquet, stream_ledger) = run_mode(64);
        let (batch_parquet, batch_ledger) = run_mode(16_384);

        assert_eq!(stream_parquet, batch_parquet);
        assert_eq!(stream_ledger, batch_ledger);
        assert_eq!(stream_ledger.source_rows, total_rows as u64);
        assert_eq!(stream_ledger.aux_dlq_rows, expected_dirty);
        assert_eq!(stream_ledger.filtered_rows, expected_filtered);
        assert_eq!(
            stream_ledger.source_rows,
            stream_ledger.sink_committed_rows
                + stream_ledger.filtered_rows
                + stream_ledger.aux_dlq_rows
        );
    }

    #[test]
    fn kleene_fault_short_circuit_and_demorgan_absorb_guarded_div_by_zero() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("price", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
        ]));
        // Row 0: volume=0.0, price=100.0 -> guarded div-by-zero MUST filter cleanly (0 DLQ)
        // Row 1: volume=2.0, price=100.0 -> 50.0 > 10.0 -> keep (valid)
        // Row 2: volume=1.0, price=NaN   -> volume > 0 is true, NaN/1.0 faults -> Aux DLQ
        // Row 3: volume=5.0, price=20.0  -> 4.0 <= 10.0 -> filter (0 DLQ)
        let make_test_batch = || {
            make_batch(
                Arc::clone(&schema),
                vec![
                    Arc::new(Float64Array::from(vec![100.0, 100.0, f64::NAN, 20.0])),
                    Arc::new(Float64Array::from(vec![0.0, 2.0, 1.0, 5.0])),
                ],
            )
        };

        let vol_gt_zero = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("volume".to_string())),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
        };
        let ratio_gt_ten = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("price".to_string())),
                op: BinaryOp::Div,
                right: Box::new(DlqSafeExpr::Column("volume".to_string())),
            }),
            op: BinaryOp::Gt,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
        };
        let vol_le_zero = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Column("volume".to_string())),
            op: BinaryOp::LtEq,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
        };
        let ratio_le_ten = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("price".to_string())),
                op: BinaryOp::Div,
                right: Box::new(DlqSafeExpr::Column("volume".to_string())),
            }),
            op: BinaryOp::LtEq,
            right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
        };

        let pred_fwd = DlqSafeExpr::Binary {
            left: Box::new(vol_gt_zero.clone()),
            op: BinaryOp::And,
            right: Box::new(ratio_gt_ten.clone()),
        };
        let pred_rev = DlqSafeExpr::Binary {
            left: Box::new(ratio_gt_ten),
            op: BinaryOp::And,
            right: Box::new(vol_gt_zero),
        };
        let pred_demorgan = DlqSafeExpr::Not(Box::new(DlqSafeExpr::Binary {
            left: Box::new(vol_le_zero),
            op: BinaryOp::Or,
            right: Box::new(ratio_le_ten),
        }));

        for (label, pred) in [
            ("forward AND", pred_fwd),
            ("reversed AND", pred_rev),
            ("De Morgan NOT(OR)", pred_demorgan),
        ] {
            let mut batch = make_test_batch();
            let (keep, dropped_valid) = pred.eval_filter_mask(&mut batch).expect(label);
            assert!(batch.is_row_valid(0), "{label}: volume==0 row must NOT be DLQ");
            assert!(!keep.value(0), "{label}: volume==0 row must be filtered");
            assert!(batch.is_row_valid(1), "{label}: valid passing row");
            assert!(keep.value(1), "{label}: valid passing row must be kept");
            assert!(!batch.is_row_valid(2), "{label}: NaN row must route to Aux DLQ");
            assert!(keep.value(2), "{label}: DLQ row kept for Aux DLQ egress");
            assert!(batch.is_row_valid(3), "{label}: valid failing row");
            assert!(!keep.value(3), "{label}: valid failing row must be filtered");
            assert_eq!(batch.dlq_count(), 1, "{label}: only NaN row should be DLQ");
            assert_eq!(dropped_valid, 2, "{label}: rows 0 and 3 dropped cleanly");
        }
    }

    #[test]
    fn lossless_int64_float64_comparison_boundaries() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int64, false),
            Field::new("f", DataType::Float64, false),
        ]));
        let mut batch = make_batch(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![
                    9_007_199_254_740_993_i64,
                    i64::MAX,
                    i64::MIN,
                    0_i64,
                ])),
                Arc::new(Float64Array::from(vec![
                    9_007_199_254_740_992.0_f64,
                    9_223_372_036_854_775_808.0_f64,
                    -9_223_372_036_854_775_808.0_f64,
                    -0.0_f64,
                ])),
            ],
        );

        let eval_cmp = |left_col: &str, op: BinaryOp, right_col: &str, b: &mut DeltaBatch| {
            let expr = DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column(left_col.to_string())),
                op,
                right: Box::new(DlqSafeExpr::Column(right_col.to_string())),
            };
            let arr = expr.evaluate(b).expect("cmp");
            arr.as_any().downcast_ref::<BooleanArray>().unwrap().clone()
        };

        let neq = eval_cmp("i", BinaryOp::NotEq, "f", &mut batch);
        let lt = eval_cmp("i", BinaryOp::Lt, "f", &mut batch);
        let eq = eval_cmp("i", BinaryOp::Eq, "f", &mut batch);
        let gt_rev = eval_cmp("f", BinaryOp::Gt, "i", &mut batch);

        assert!(neq.value(0), "2^53 + 1 != 2^53");
        assert!(lt.value(1), "i64::MAX < 2^63");
        assert!(gt_rev.value(1), "2^63 > i64::MAX");
        assert!(eq.value(2), "i64::MIN == -2^63");
        assert!(eq.value(3), "0_i64 == -0.0_f64");
        assert_eq!(batch.dlq_count(), 0);
    }
}
