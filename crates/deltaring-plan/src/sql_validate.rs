//! SQL AST `QUALIFY` rewriter & stateful Join / Window compile-time validation helpers.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::{DataType, Schema, TimeUnit};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::expr::AggregateFunction;
use datafusion_expr::{Expr as DfExpr, Operator};
use datafusion_sql::sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, Ident, SelectItem, SetExpr, Statement, TableFactor,
    WildcardAdditionalOptions,
};
use datafusion_sql::sqlparser::dialect::GenericDialect;
use datafusion_sql::sqlparser::parser::Parser;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, NamedExpr};
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_stateful::expr_output_alias;
use crate::stdlib_quant::WindowAggKind;

/// Returns `true` when `projs` contains any computed or renamed projection (not pure `col AS col`).
pub(crate) fn has_non_trivial_projection(projs: &Option<Vec<NamedExpr>>) -> bool {
    projs.as_ref().is_some_and(|list| {
        list.iter()
            .any(|ne| !matches!(&ne.expr, DlqSafeExpr::Column(c) if c == &ne.alias))
    })
}

/// Validates aggregate modifiers (`DISTINCT`, `FILTER`, `ORDER BY`) and rejects `COUNT(nullable)`.
pub(crate) fn validate_window_agg_func(
    af: &AggregateFunction,
    kind: WindowAggKind,
    input_schema: &Schema,
) -> Result<(), PlanError> {
    if af.params.distinct {
        return Err(PlanError::SqlCompile(
            "DISTINCT inside event-time window aggregates is not supported".into(),
        ));
    }
    if af.params.filter.is_some() {
        return Err(PlanError::SqlCompile(
            "FILTER clause inside event-time window aggregates is not supported".into(),
        ));
    }
    if !af.params.order_by.is_empty() {
        return Err(PlanError::SqlCompile(
            "ORDER BY inside event-time window aggregates is not supported".into(),
        ));
    }
    if kind == WindowAggKind::Count {
        for arg in &af.params.args {
            match arg {
                DfExpr::Literal(sv, _) if !sv.is_null() => {}
                DfExpr::Column(c) => {
                    let field = input_schema.field_with_name(&c.name).map_err(|_| {
                        PlanError::SqlCompile(format!("COUNT column '{}' not found in table", c.name))
                    })?;
                    if field.is_nullable() {
                        return Err(PlanError::SqlCompile(format!(
                            "COUNT({}) on nullable column is not supported in event_time_window; use COUNT(*) or a non-nullable column",
                            c.name
                        )));
                    }
                }
                #[allow(deprecated)]
                DfExpr::Wildcard { .. } => {}
                other => {
                    return Err(PlanError::SqlCompile(format!(
                        "unsupported COUNT({other}) in event_time_window; only COUNT(*), COUNT(1), or COUNT(non_nullable_col) is supported"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Returns `true` iff `pred` is strictly `<rn_col> = 1` or `1 = <rn_col>` where `<rn_col>` is
/// bound directly to the `ROW_NUMBER()` window expression (or its alias).
pub(crate) fn is_eq_one_predicate(pred: &DfExpr, rn_col_names: &BTreeSet<String>) -> bool {
    let DfExpr::BinaryExpr(bin) = pred else {
        return false;
    };
    if bin.op != Operator::Eq {
        return false;
    }
    let is_one = |e: &DfExpr| match e {
        DfExpr::Literal(
            ScalarValue::Int64(Some(1))
            | ScalarValue::Int32(Some(1))
            | ScalarValue::UInt64(Some(1)),
            _,
        ) => true,
        DfExpr::Cast(c) => matches!(
            *c.expr,
            DfExpr::Literal(
                ScalarValue::Int64(Some(1))
                | ScalarValue::Int32(Some(1))
                | ScalarValue::UInt64(Some(1)),
                _
            )
        ),
        _ => false,
    };
    let is_rn = |e: &DfExpr| match e {
        DfExpr::Column(c) => rn_col_names.contains(&c.name),
        DfExpr::Cast(c) => matches!(c.expr.as_ref(), DfExpr::Column(col) if rn_col_names.contains(&col.name)),
        _ => false,
    };
    (is_rn(&bin.left) && is_one(&bin.right)) || (is_rn(&bin.right) && is_one(&bin.left))
}

fn split_and_conjuncts<'a>(expr: &'a DfExpr, out: &mut Vec<&'a DfExpr>) {
    if let DfExpr::BinaryExpr(b) = expr {
        if b.op == Operator::And {
            split_and_conjuncts(&b.left, out);
            split_and_conjuncts(&b.right, out);
            return;
        }
    }
    out.push(expr);
}

fn col_is_right(
    c: &Column,
    right_alias_lc: &str,
    right_table_lc: &str,
    left_schema: &Schema,
    right_schema: &Schema,
) -> bool {
    match &c.relation {
        Some(rel) => {
            let r = rel.table().to_ascii_lowercase();
            r == right_alias_lc || r == right_table_lc
        }
        None => left_schema.index_of(&c.name).is_err() && right_schema.index_of(&c.name).is_ok(),
    }
}

/// Extracts equi-join key columns from BOTH `join.on` and `join.filter`, returning
/// `(key_columns, residual_filter_exprs)`. Skips already-validated `AS OF` causal time bounds.
pub(crate) fn extract_join_keys_and_residuals<'a>(
    join: &'a datafusion_expr::Join,
    right_alias_lc: &str,
    right_table_lc: &str,
    left_schema: &Schema,
    right_schema: &Schema,
    asof_ts_col: Option<&str>,
) -> Result<(Vec<String>, Vec<&'a DfExpr>), PlanError> {
    let mut keys = Vec::new();
    let mut residuals = Vec::new();
    for (l_expr, r_expr) in &join.on {
        let (DfExpr::Column(lc), DfExpr::Column(rc)) = (l_expr, r_expr) else {
            return Err(PlanError::SqlCompile("JOIN ON supports column equality predicates only".into()));
        };
        if lc.name != rc.name {
            return Err(PlanError::SqlCompile(format!(
                "JOIN key names must align across sides (got '{}' = '{}')",
                lc.name, rc.name
            )));
        }
        if !keys.contains(&lc.name) {
            keys.push(lc.name.clone());
        }
    }
    if let Some(ref jf) = join.filter {
        let mut conj = Vec::new();
        split_and_conjuncts(jf, &mut conj);
        for c in conj {
            if let DfExpr::BinaryExpr(b) = c {
                if let (DfExpr::Column(c1), DfExpr::Column(c2)) = (b.left.as_ref(), b.right.as_ref()) {
                    let r1 = col_is_right(c1, right_alias_lc, right_table_lc, left_schema, right_schema);
                    let r2 = col_is_right(c2, right_alias_lc, right_table_lc, left_schema, right_schema);
                    if b.op == Operator::Eq && r1 != r2 {
                        if c1.name != c2.name {
                            return Err(PlanError::SqlCompile(format!(
                                "JOIN key names must align across sides (got '{}' = '{}')",
                                c1.name, c2.name
                            )));
                        }
                        if !keys.contains(&c1.name) {
                            keys.push(c1.name.clone());
                        }
                        continue;
                    }
                    if let Some(ts_col) = asof_ts_col {
                        if r1 != r2
                            && c1.name.eq_ignore_ascii_case(ts_col)
                            && c2.name.eq_ignore_ascii_case(ts_col)
                            && matches!(b.op, Operator::LtEq | Operator::GtEq)
                        {
                            continue;
                        }
                    }
                }
            }
            residuals.push(c);
        }
    }
    if keys.is_empty() {
        return Err(PlanError::SqlCompile("JOIN requires at least one equality key in ON".into()));
    }
    Ok((keys, residuals))
}

fn outer_projection_from_inner(items: &[SelectItem]) -> Result<Vec<SelectItem>, PlanError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(id)) => {
                out.push(SelectItem::UnnamedExpr(SqlExpr::Identifier(id.clone())));
            }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) if !parts.is_empty() => {
                out.push(SelectItem::UnnamedExpr(SqlExpr::Identifier(
                    parts.last().expect("part").clone(),
                )));
            }
            SelectItem::ExprWithAlias { alias, .. } => {
                out.push(SelectItem::UnnamedExpr(SqlExpr::Identifier(alias.clone())));
            }
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _) => {
                out.push(SelectItem::Wildcard(WildcardAdditionalOptions::default()));
            }
            other => {
                return Err(PlanError::SqlCompile(format!(
                    "QUALIFY requires explicit alias (`AS name`) for computed SELECT expression '{other}'"
                )));
            }
        }
    }
    Ok(out)
}

/// Rewrites `SELECT ... FROM t ... QUALIFY <pred>` directly at the AST level (zero SQL string
/// slicing) so outer `SELECT` projects output aliases only and string literals are never mangled.
pub(crate) fn rewrite_qualify_if_present(mut stmt: Statement) -> Result<Statement, PlanError> {
    let has_qualify = matches!(
        &stmt,
        Statement::Query(q) if matches!(q.body.as_ref(), SetExpr::Select(s) if s.qualify.is_some())
    );
    if !has_qualify {
        return Ok(stmt);
    }
    let Statement::Query(mut inner_query) = stmt else {
        unreachable!()
    };
    let qualify = {
        let SetExpr::Select(ref mut inner_sel) = *inner_query.body else {
            unreachable!()
        };
        inner_sel.qualify.take().expect("checked above")
    };
    let outer_projection = {
        let SetExpr::Select(ref inner_sel) = *inner_query.body else {
            unreachable!()
        };
        outer_projection_from_inner(&inner_sel.projection)?
    };

    let (inner_alias_expr, outer_selection) = match qualify {
        SqlExpr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            let (win_expr, lit_expr) = if matches!(right.as_ref(), SqlExpr::Value(_)) {
                (*left, *right)
            } else {
                (*right, *left)
            };
            let alias = Ident::new("__dr_rn");
            let pred = SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Identifier(alias.clone())),
                op: BinaryOperator::Eq,
                right: Box::new(lit_expr),
            };
            (SelectItem::ExprWithAlias { expr: win_expr, alias }, pred)
        }
        other => {
            let alias = Ident::new("__dr_qualify_pred");
            let pred = SqlExpr::Identifier(alias.clone());
            (SelectItem::ExprWithAlias { expr: other, alias }, pred)
        }
    };
    if let SetExpr::Select(ref mut inner_sel) = *inner_query.body {
        inner_sel.projection.push(inner_alias_expr);
    }

    let mut tmpl_stmts = Parser::parse_sql(
        &GenericDialect {},
        "SELECT __dr_x FROM (SELECT 1) __dr_q WHERE __dr_rn = 1",
    )
    .map_err(|e| PlanError::SqlCompile(format!("QUALIFY template parse failed: {e}")))?;
    stmt = tmpl_stmts.remove(0);
    if let Statement::Query(ref mut outer_q) = stmt {
        if let SetExpr::Select(ref mut outer_sel) = *outer_q.body {
            outer_sel.projection = outer_projection;
            outer_sel.selection = Some(outer_selection);
            if let Some(twj) = outer_sel.from.first_mut() {
                if let TableFactor::Derived { ref mut subquery, .. } = twj.relation {
                    *subquery = inner_query;
                }
            }
        }
    }
    Ok(stmt)
}

pub(crate) fn format_canonical_type(dt: &DataType) -> Result<String, PlanError> {
    Ok(match dt {
        DataType::Boolean => "Boolean".into(),
        DataType::Int8 => "Int8".into(),
        DataType::Int16 => "Int16".into(),
        DataType::Int32 => "Int32".into(),
        DataType::Int64 => "Int64".into(),
        DataType::UInt8 => "UInt8".into(),
        DataType::UInt16 => "UInt16".into(),
        DataType::UInt32 => "UInt32".into(),
        DataType::UInt64 => "UInt64".into(),
        DataType::Float32 => "Float32".into(),
        DataType::Float64 => "Float64".into(),
        DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8 => "Utf8View".into(),
        DataType::Binary | DataType::BinaryView | DataType::LargeBinary => "BinaryView".into(),
        DataType::Date32 => "Date32".into(),
        DataType::Time64(TimeUnit::Microsecond) => "Time64(Microsecond)".into(),
        DataType::Timestamp(u, None) => format!("Timestamp({u:?})"),
        DataType::Timestamp(u, Some(tz)) => {
            if tz.trim().is_empty() {
                return Err(PlanError::SqlCompile(
                    "empty timezone in stream_join right Timestamp column".into(),
                ));
            }
            if tz.as_ref() == "None" || tz.starts_with("Some(") || tz.starts_with('"') {
                format!("Timestamp({u:?}, Some(\"{tz}\"))")
            } else {
                format!("Timestamp({u:?}, {tz})")
            }
        }
        DataType::Decimal128(p, s) => format!("Decimal128({p}, {s})"),
        other => return Err(PlanError::SqlCompile(format!("unsupported stream_join right column type {other:?}"))),
    })
}

pub(crate) fn resolve_row_number_projections(
    outer_proj: Option<&[DfExpr]>,
    inner_map: &BTreeMap<String, NamedExpr>,
    inner_non_identity: bool,
    rn_col_names: &BTreeSet<String>,
) -> Result<Vec<NamedExpr>, PlanError> {
    let mut projs = Vec::new();
    let Some(exprs) = outer_proj else {
        if inner_non_identity {
            projs.extend(inner_map.values().cloned());
        }
        return Ok(projs);
    };
    for e in exprs {
        let alias = expr_output_alias(e);
        if rn_col_names.contains(&alias)
            || matches!(e, DfExpr::Column(c) if rn_col_names.contains(&c.name))
        {
            continue;
        }
        if inner_non_identity {
            let src_col = match e {
                DfExpr::Column(c) => Some(c.name.as_str()),
                DfExpr::Alias(a) => match a.expr.as_ref() {
                    DfExpr::Column(c) => Some(c.name.as_str()),
                    _ => None,
                },
                _ => None,
            };
            let Some(col_name) = src_col else {
                return Err(PlanError::SqlCompile(
                    "stacked computed projections above ROW_NUMBER() are not supported".into(),
                ));
            };
            if let Some(mapped) = inner_map.get(col_name) {
                projs.push(NamedExpr { expr: mapped.expr.clone(), alias });
            } else {
                projs.push(NamedExpr { expr: DlqSafeExpr::Column(col_name.to_string()), alias });
            }
        } else {
            projs.push(NamedExpr {
                expr: from_df_expr(e).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
                alias,
            });
        }
    }
    Ok(projs)
}
