//! DataFusion Logical/Physical Expression Bridge & Compile-Time UDF Stubs (`df-bridge`).
//!
//! Strictly `#![forbid(unsafe_code)]`, compile-time only (zero DataFusion `ExecutionPlan` runtime).

use std::sync::Arc;

use arrow_cast::CastOptions;
use arrow_schema::{DataType, Schema};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::{Expr as DfExpr, Operator as DfOperator};
use datafusion_physical_expr::{expressions as df_phys, PhysicalExpr};

use crate::error::PlanError;
use crate::expr::{BinaryOp, CastTargetType, DlqSafeExpr, LiteralValue};
use crate::expr_funcs::ScalarFunc;

pub(crate) fn to_df_op(op: BinaryOp) -> DfOperator {
    match op {
        BinaryOp::Add => DfOperator::Plus,
        BinaryOp::Sub => DfOperator::Minus,
        BinaryOp::Mul => DfOperator::Multiply,
        BinaryOp::Div => DfOperator::Divide,
        BinaryOp::Mod => DfOperator::Modulo,
        BinaryOp::Eq => DfOperator::Eq,
        BinaryOp::NotEq => DfOperator::NotEq,
        BinaryOp::Lt => DfOperator::Lt,
        BinaryOp::LtEq => DfOperator::LtEq,
        BinaryOp::Gt => DfOperator::Gt,
        BinaryOp::GtEq => DfOperator::GtEq,
        BinaryOp::And => DfOperator::And,
        BinaryOp::Or => DfOperator::Or,
    }
}

pub(crate) fn from_df_op(op: DfOperator) -> Result<BinaryOp, PlanError> {
    match op {
        DfOperator::Plus => Ok(BinaryOp::Add),
        DfOperator::Minus => Ok(BinaryOp::Sub),
        DfOperator::Multiply => Ok(BinaryOp::Mul),
        DfOperator::Divide => Ok(BinaryOp::Div),
        DfOperator::Modulo => Ok(BinaryOp::Mod),
        DfOperator::Eq => Ok(BinaryOp::Eq),
        DfOperator::NotEq => Ok(BinaryOp::NotEq),
        DfOperator::Lt => Ok(BinaryOp::Lt),
        DfOperator::LtEq => Ok(BinaryOp::LtEq),
        DfOperator::Gt => Ok(BinaryOp::Gt),
        DfOperator::GtEq => Ok(BinaryOp::GtEq),
        DfOperator::And => Ok(BinaryOp::And),
        DfOperator::Or => Ok(BinaryOp::Or),
        other => Err(PlanError::ExprEval(format!("unsupported DataFusion binary operator: {other}"))),
    }
}

/// Lowers a `datafusion_expr::Expr` into [`DlqSafeExpr`] using default unqualified column names.
pub fn from_df_expr(expr: &DfExpr) -> Result<DlqSafeExpr, PlanError> {
    from_df_expr_with_col_map(expr, &|c| Ok(c.name.clone()))
}

/// Lowers a `datafusion_expr::Expr` while rewriting every [`Column`] via `col_map`
/// (used for post-join right-table prefix rewriting and post-window alias lowering).
pub fn from_df_expr_with_col_map(
    expr: &DfExpr,
    col_map: &dyn Fn(&Column) -> Result<String, PlanError>,
) -> Result<DlqSafeExpr, PlanError> {
    match expr {
        DfExpr::Column(col) => Ok(DlqSafeExpr::Column(col_map(col)?)),
        DfExpr::Literal(scalar, _) => Ok(DlqSafeExpr::Literal(literal_from_scalar(scalar)?)),
        DfExpr::BinaryExpr(bin) => Ok(DlqSafeExpr::Binary {
            left: Box::new(from_df_expr_with_col_map(&bin.left, col_map)?),
            op: from_df_op(bin.op)?,
            right: Box::new(from_df_expr_with_col_map(&bin.right, col_map)?),
        }),
        DfExpr::Not(inner) => Ok(DlqSafeExpr::Not(Box::new(from_df_expr_with_col_map(inner, col_map)?))),
        DfExpr::IsNull(inner) => Ok(DlqSafeExpr::IsNull(Box::new(from_df_expr_with_col_map(inner, col_map)?))),
        DfExpr::IsNotNull(inner) => Ok(DlqSafeExpr::IsNotNull(Box::new(from_df_expr_with_col_map(inner, col_map)?))),
        DfExpr::Cast(cast) => Ok(DlqSafeExpr::Cast {
            expr: Box::new(from_df_expr_with_col_map(&cast.expr, col_map)?),
            target: CastTargetType::from_arrow_type(cast.field.data_type())?,
        }),
        DfExpr::TryCast(cast) => Ok(DlqSafeExpr::Cast {
            expr: Box::new(from_df_expr_with_col_map(&cast.expr, col_map)?),
            target: CastTargetType::from_arrow_type(cast.field.data_type())?,
        }),
        DfExpr::Alias(alias) => from_df_expr_with_col_map(&alias.expr, col_map),
        DfExpr::Negative(inner) => Ok(DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(0))),
            op: BinaryOp::Sub,
            right: Box::new(from_df_expr_with_col_map(inner, col_map)?),
        }),
        DfExpr::Case(case) => {
            let base = case.expr.as_deref().map(|e| from_df_expr_with_col_map(e, col_map)).transpose()?;
            let mut branches = Vec::with_capacity(case.when_then_expr.len());
            for (w, t) in &case.when_then_expr {
                let w_l = from_df_expr_with_col_map(w, col_map)?;
                let cond = match &base {
                    Some(b) => DlqSafeExpr::Binary {
                        left: Box::new(b.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(w_l),
                    },
                    None => w_l,
                };
                branches.push((cond, from_df_expr_with_col_map(t, col_map)?));
            }
            let else_expr = case.else_expr.as_deref().map(|e| from_df_expr_with_col_map(e, col_map)).transpose()?.map(Box::new);
            Ok(DlqSafeExpr::Case { when_then: branches, else_expr })
        }
        DfExpr::Like(like) => {
            let func = if like.case_insensitive { ScalarFunc::ILike } else { ScalarFunc::Like };
            let call = DlqSafeExpr::ScalarFn {
                func,
                args: vec![
                    from_df_expr_with_col_map(&like.expr, col_map)?,
                    from_df_expr_with_col_map(&like.pattern, col_map)?,
                ],
            };
            Ok(if like.negated { DlqSafeExpr::Not(Box::new(call)) } else { call })
        }
        DfExpr::InList(in_list) => {
            if in_list.list.is_empty() {
                return Ok(DlqSafeExpr::Literal(LiteralValue::Boolean(in_list.negated)));
            }
            let needle = from_df_expr_with_col_map(&in_list.expr, col_map)?;
            let mut disj: Option<DlqSafeExpr> = None;
            for item in &in_list.list {
                let cmp = DlqSafeExpr::Binary {
                    left: Box::new(needle.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(from_df_expr_with_col_map(item, col_map)?),
                };
                disj = Some(match disj {
                    None => cmp,
                    Some(prev) => DlqSafeExpr::Binary {
                        left: Box::new(prev),
                        op: BinaryOp::Or,
                        right: Box::new(cmp),
                    },
                });
            }
            let res = disj.expect("non-empty");
            Ok(if in_list.negated { DlqSafeExpr::Not(Box::new(res)) } else { res })
        }
        DfExpr::ScalarFunction(sf) => {
            let name = sf.func.name().to_ascii_lowercase();
            let args: Vec<DlqSafeExpr> = sf
                .args
                .iter()
                .map(|a| from_df_expr_with_col_map(a, col_map))
                .collect::<Result<_, _>>()?;
            if name == "coalesce" {
                return Ok(DlqSafeExpr::Coalesce(args));
            }
            let func = map_sql_scalar_fn(&name).ok_or_else(|| {
                PlanError::ExprEval(format!("unsupported SQL scalar function '{name}'"))
            })?;
            Ok(DlqSafeExpr::ScalarFn { func, args })
        }
        other => Err(PlanError::ExprEval(format!("unsupported DataFusion expression: {other}"))),
    }
}

pub(crate) fn map_sql_scalar_fn(name: &str) -> Option<ScalarFunc> {
    Some(match name {
        "date_trunc" => ScalarFunc::DateTrunc,
        "date_part" | "extract" => ScalarFunc::DatePart,
        "date_add" => ScalarFunc::DateAdd,
        "date_diff" | "datediff" => ScalarFunc::DateDiff,
        "to_timestamp" => ScalarFunc::ToTimestamp,
        "to_date" => ScalarFunc::ToDate,
        "lower" => ScalarFunc::Lower,
        "upper" => ScalarFunc::Upper,
        "trim" | "btrim" => ScalarFunc::Trim,
        "ltrim" => ScalarFunc::LTrim,
        "rtrim" => ScalarFunc::RTrim,
        "char_length" | "character_length" | "length" => ScalarFunc::CharLength,
        "concat" => ScalarFunc::Concat,
        "substring" | "substr" => ScalarFunc::Substring,
        "replace" => ScalarFunc::Replace,
        "split_part" => ScalarFunc::SplitPart,
        "starts_with" => ScalarFunc::StartsWith,
        "ends_with" => ScalarFunc::EndsWith,
        "contains" => ScalarFunc::Contains,
        "like" => ScalarFunc::Like,
        "ilike" => ScalarFunc::ILike,
        "regexp_like" | "regexp_match" => ScalarFunc::RegexpLike,
        "regexp_replace" => ScalarFunc::RegexpReplace,
        "regexp_extract" => ScalarFunc::RegexpExtract,
        "abs" => ScalarFunc::Abs,
        "round" => ScalarFunc::Round,
        "floor" => ScalarFunc::Floor,
        "ceil" | "ceiling" => ScalarFunc::Ceil,
        "struct_field" | "get_field" => ScalarFunc::StructField,
        "list_element" | "array_element" => ScalarFunc::ListElement,
        "list_length" | "array_length" => ScalarFunc::ListLength,
        "list_contains" | "array_contains" => ScalarFunc::ListContains,
        "json_get" | "json_extract" => ScalarFunc::JsonGet,
        _ => return None,
    })
}

pub(crate) fn literal_from_scalar(scalar: &ScalarValue) -> Result<LiteralValue, PlanError> {
    match scalar {
        ScalarValue::Null => Ok(LiteralValue::Null),
        ScalarValue::Boolean(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Boolean)),
        ScalarValue::Int8(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Int64(i64::from(x)))),
        ScalarValue::Int16(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Int64(i64::from(x)))),
        ScalarValue::Int32(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Int64(i64::from(x)))),
        ScalarValue::Int64(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Int64)),
        ScalarValue::UInt32(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Int64(i64::from(x)))),
        ScalarValue::UInt64(v) => Ok(match v {
            Some(x) => LiteralValue::Int64(i64::try_from(*x).map_err(|_| PlanError::ExprEval("u64 literal overflows i64".into()))?),
            None => LiteralValue::Null,
        }),
        ScalarValue::Float32(v) => Ok(v.map_or(LiteralValue::Null, |x| LiteralValue::Float64(f64::from(x)))),
        ScalarValue::Float64(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Float64)),
        ScalarValue::Decimal128(v, p, s) => Ok(match v {
            Some(val) => LiteralValue::Decimal128 { value: *val, precision: *p, scale: *s },
            None => LiteralValue::Null,
        }),
        ScalarValue::Date32(v) => Ok(v.map_or(LiteralValue::Null, LiteralValue::Date32)),
        ScalarValue::TimestampMicrosecond(v, _) => Ok(v.map_or(LiteralValue::Null, LiteralValue::TimestampMicros)),
        ScalarValue::TimestampMillisecond(v, _) => Ok(match v {
            Some(ms) => LiteralValue::TimestampMicros(ms.saturating_mul(1_000)),
            None => LiteralValue::Null,
        }),
        ScalarValue::TimestampSecond(v, _) => Ok(match v {
            Some(sec) => LiteralValue::TimestampMicros(sec.saturating_mul(1_000_000)),
            None => LiteralValue::Null,
        }),
        ScalarValue::Utf8(v) | ScalarValue::Utf8View(v) | ScalarValue::LargeUtf8(v) => {
            Ok(v.clone().map_or(LiteralValue::Null, LiteralValue::Utf8))
        }
        other => Err(PlanError::ExprEval(format!("unsupported DataFusion literal scalar: {other:?}"))),
    }
}

pub(crate) fn scalar_from_literal(lit: &LiteralValue) -> ScalarValue {
    match lit {
        LiteralValue::Null => ScalarValue::Null,
        LiteralValue::Boolean(v) => ScalarValue::Boolean(Some(*v)),
        LiteralValue::Int64(v) => ScalarValue::Int64(Some(*v)),
        LiteralValue::Float64(v) => ScalarValue::Float64(Some(*v)),
        LiteralValue::Decimal128 { value, precision, scale } => {
            ScalarValue::Decimal128(Some(*value), *precision, *scale)
        }
        LiteralValue::Date32(d) => ScalarValue::Date32(Some(*d)),
        LiteralValue::TimestampMicros(us) => ScalarValue::TimestampMicrosecond(Some(*us), None),
        LiteralValue::Utf8(s) => ScalarValue::Utf8View(Some(s.clone())),
    }
}

pub(crate) fn to_df_physical_expr(
    expr: &DlqSafeExpr,
    schema: &Schema,
) -> Result<Arc<dyn PhysicalExpr>, PlanError> {
    match expr {
        DlqSafeExpr::Column(name) => {
            let idx = schema
                .index_of(name)
                .map_err(|_| PlanError::ExprEval(format!("column '{name}' not found in schema")))?;
            Ok(Arc::new(df_phys::Column::new(name, idx)))
        }
        DlqSafeExpr::Literal(lit) => Ok(Arc::new(df_phys::Literal::new(scalar_from_literal(lit)))),
        DlqSafeExpr::Binary { left, op, right } => {
            let l = to_df_physical_expr(left, schema)?;
            let r = to_df_physical_expr(right, schema)?;
            let (l, r) = coerce_df_binary_operands(l, r, schema)?;
            Ok(Arc::new(df_phys::BinaryExpr::new(l, to_df_op(*op), r)))
        }
        DlqSafeExpr::Not(inner) => Ok(Arc::new(df_phys::NotExpr::new(to_df_physical_expr(inner, schema)?))),
        DlqSafeExpr::IsNull(inner) => Ok(Arc::new(df_phys::IsNullExpr::new(to_df_physical_expr(inner, schema)?))),
        DlqSafeExpr::IsNotNull(inner) => Ok(Arc::new(df_phys::IsNotNullExpr::new(to_df_physical_expr(inner, schema)?))),
        DlqSafeExpr::Cast { expr, target } => {
            let e = to_df_physical_expr(expr, schema)?;
            let opts = CastOptions { safe: true, ..Default::default() };
            Ok(Arc::new(df_phys::CastExpr::new(e, target.to_arrow_type(), Some(opts))))
        }
        other => Err(PlanError::ExprEval(format!(
            "to_df_physical_expr does not bridge extended expr variant directly: {other:?}"
        ))),
    }
}

type DfPhysPair = (Arc<dyn PhysicalExpr>, Arc<dyn PhysicalExpr>);

fn coerce_df_binary_operands(
    l: Arc<dyn PhysicalExpr>,
    r: Arc<dyn PhysicalExpr>,
    schema: &Schema,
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
