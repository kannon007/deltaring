//! Post-window expression validation and lowering (`TUMBLE`/`HOP` bounds & `GROUP BY` columns).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeMap;

use arrow_schema::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, DataFusionError};
use datafusion_expr::{BinaryExpr, Expr as DfExpr, Operator};

use crate::error::PlanError;
use crate::expr::DlqSafeExpr;
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_stubs::extract_duration_literal;
use crate::stdlib_quant::WindowKind;

pub(super) struct PostWindowCtx<'a> {
    pub(super) win_schema_name: &'a str,
    pub(super) ts_col: &'a str,
    pub(super) ts_dt: &'a DataType,
    pub(super) window_type: &'a WindowKind,
    pub(super) agg_map: &'a BTreeMap<String, String>,
}

fn validate_ts_arg(fn_name: &str, arg: &DfExpr, ts_col: &str) -> Result<(), PlanError> {
    match arg {
        DfExpr::Column(c) if c.name == ts_col => Ok(()),
        other => Err(PlanError::SqlCompile(format!(
            "window function '{fn_name}' timestamp argument must be column '{ts_col}', got {other}"
        ))),
    }
}

fn validate_duration_arg(
    fn_name: &str,
    label: &str,
    arg: &DfExpr,
    ts_dt: &DataType,
    expected: i64,
) -> Result<(), PlanError> {
    let actual = extract_duration_literal(arg, ts_dt)?;
    if actual != expected {
        return Err(PlanError::SqlCompile(format!(
            "window function '{fn_name}' {label} ({actual} ticks) does not match GROUP BY window {label} ({expected} ticks)"
        )));
    }
    Ok(())
}

fn resolve_window_bound_col(
    fn_name: &str,
    args: &[DfExpr],
    ctx: &PostWindowCtx<'_>,
) -> Result<Option<&'static str>, PlanError> {
    let (allow_nullary, out_col, is_tumble_fn) = match fn_name {
        "tumble" => (false, "window_start", true),
        "tumble_start" => (true, "window_start", true),
        "tumble_end" => (true, "window_end", true),
        "hop" => (false, "window_start", false),
        "hop_start" => (true, "window_start", false),
        "hop_end" => (true, "window_end", false),
        _ => return Ok(None),
    };

    match ctx.window_type {
        WindowKind::Tumbling { size } => {
            if !is_tumble_fn {
                return Err(PlanError::SqlCompile(format!(
                    "window function '{fn_name}' does not match TUMBLE window in GROUP BY"
                )));
            }
            if args.is_empty() && allow_nullary {
                return Ok(Some(out_col));
            }
            if args.len() != 2 {
                return Err(PlanError::SqlCompile(format!(
                    "window function '{fn_name}' expects {} arguments matching GROUP BY TUMBLE, got {}",
                    if allow_nullary { "0 or 2" } else { "2" },
                    args.len()
                )));
            }
            validate_ts_arg(fn_name, &args[0], ctx.ts_col)?;
            validate_duration_arg(fn_name, "size", &args[1], ctx.ts_dt, *size)?;
            Ok(Some(out_col))
        }
        WindowKind::Sliding { size, slide } => {
            if is_tumble_fn {
                return Err(PlanError::SqlCompile(format!(
                    "window function '{fn_name}' does not match HOP window in GROUP BY"
                )));
            }
            if args.is_empty() && allow_nullary {
                return Ok(Some(out_col));
            }
            if args.len() != 3 {
                return Err(PlanError::SqlCompile(format!(
                    "window function '{fn_name}' expects {} arguments matching GROUP BY HOP, got {}",
                    if allow_nullary { "0 or 3" } else { "3" },
                    args.len()
                )));
            }
            validate_ts_arg(fn_name, &args[0], ctx.ts_col)?;
            validate_duration_arg(fn_name, "slide", &args[1], ctx.ts_dt, *slide)?;
            validate_duration_arg(fn_name, "size", &args[2], ctx.ts_dt, *size)?;
            Ok(Some(out_col))
        }
    }
}

pub(super) fn lower_post_window_expr(
    e: &DfExpr,
    ctx: &PostWindowCtx<'_>,
) -> Result<DlqSafeExpr, PlanError> {
    let rewritten = e
        .clone()
        .transform_down(|node| match node {
            DfExpr::Column(c) => {
                if let Some(mapped) = ctx.agg_map.get(&c.name) {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(
                        mapped.clone(),
                    ))));
                }
                if c.name == ctx.win_schema_name {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(
                        "window_start",
                    ))));
                }
                Ok(Transformed::no(DfExpr::Column(c)))
            }
            DfExpr::ScalarFunction(sf) => {
                let fn_name = sf.func.name().to_ascii_lowercase();
                match resolve_window_bound_col(&fn_name, &sf.args, ctx) {
                    Ok(Some(col)) => {
                        Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(col))))
                    }
                    Ok(None) => Ok(Transformed::no(DfExpr::ScalarFunction(sf))),
                    Err(PlanError::SqlCompile(msg)) => Err(DataFusionError::Plan(msg)),
                    Err(other) => Err(DataFusionError::Plan(other.to_string())),
                }
            }
            DfExpr::Between(b) => {
                let ge = DfExpr::BinaryExpr(BinaryExpr::new(b.expr.clone(), Operator::GtEq, b.low));
                let le = DfExpr::BinaryExpr(BinaryExpr::new(b.expr, Operator::LtEq, b.high));
                let conj =
                    DfExpr::BinaryExpr(BinaryExpr::new(Box::new(ge), Operator::And, Box::new(le)));
                let out = if b.negated {
                    DfExpr::Not(Box::new(conj))
                } else {
                    conj
                };
                Ok(Transformed::yes(out))
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|er| match er {
            DataFusionError::Plan(msg) => PlanError::SqlCompile(msg),
            other => PlanError::SqlCompile(other.to_string()),
        })?
        .data;
    from_df_expr(&rewritten).map_err(|er| PlanError::SqlCompile(er.to_string()))
}
