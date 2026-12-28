//! Outer Projection Resolution & `ROW_NUMBER() = 1` Constant Folding (`sql_validate::rn`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::{BTreeMap, BTreeSet};

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::ScalarValue;
use datafusion_expr::Expr as DfExpr;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, NamedExpr};
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_stateful::expr_output_alias;

/// Replaces every reference to a `ROW_NUMBER() = 1` window column with constant `Int64(1)`.
fn rewrite_rn_refs_to_one(
    expr: &DfExpr,
    rn_col_names: &BTreeSet<String>,
) -> Result<DfExpr, PlanError> {
    expr.clone()
        .transform_up(|node| match node {
            DfExpr::Column(c) if rn_col_names.contains(&c.name) => Ok(Transformed::yes(
                DfExpr::Literal(ScalarValue::Int64(Some(1)), None),
            )),
            other => Ok(Transformed::no(other)),
        })
        .map(|t| t.data)
        .map_err(|e| PlanError::SqlCompile(e.to_string()))
}

/// Returns `true` when `e` is a bare `rn` column or an optimizer-folded identity alias
/// (`win_col AS rn`) expanded from an outer wildcard (`SELECT *`) and NOT explicitly named in
/// the outer projection list.
fn is_wildcard_rn_item(
    e: &DfExpr,
    rn_col_names: &BTreeSet<String>,
    explicit_aliases: &BTreeSet<String>,
) -> bool {
    match e {
        DfExpr::Column(c) => rn_col_names.contains(&c.name) && !explicit_aliases.contains(&c.name),
        DfExpr::Alias(a) => {
            !explicit_aliases.contains(&a.name)
                && matches!(a.expr.as_ref(), DfExpr::Column(c) if rn_col_names.contains(&c.name))
        }
        _ => false,
    }
}

/// Resolves outer projections above `ROW_NUMBER() = 1` deduplication.
///
/// Wildcard-expanded bare `rn` (or folded `win_col AS rn`) items are stripped **iff**
/// `wildcard_explicit_aliases` is `Some(explicit)` (top-level `SELECT *` / `SELECT t.*`) and the
/// item's output name is not in `explicit`. Explicit projection lists keep every item and fold
/// `rn` refs to `1` via [`rewrite_rn_refs_to_one`] so `rn`, `1 AS rn`, `rn AS rank_one`, and
/// `rn + 1 AS next_rn` remain exact for both identity and non-identity inner projections.
pub(crate) fn resolve_row_number_projections(
    outer_proj: Option<&[DfExpr]>,
    inner_map: &BTreeMap<String, NamedExpr>,
    inner_non_identity: bool,
    rn_col_names: &BTreeSet<String>,
    wildcard_explicit_aliases: Option<&BTreeSet<String>>,
) -> Result<Vec<NamedExpr>, PlanError> {
    let mut projs = Vec::new();
    let Some(exprs) = outer_proj else {
        if inner_non_identity {
            projs.extend(inner_map.values().cloned());
        }
        return Ok(projs);
    };
    for e in exprs {
        if let Some(explicit) = wildcard_explicit_aliases {
            if is_wildcard_rn_item(e, rn_col_names, explicit) {
                continue;
            }
        }
        let alias = expr_output_alias(e);
        let rewritten = rewrite_rn_refs_to_one(e, rn_col_names)?;
        if inner_non_identity {
            let src_col = match &rewritten {
                DfExpr::Column(c) => Some(c.name.as_str()),
                DfExpr::Alias(a) => match a.expr.as_ref() {
                    DfExpr::Column(c) => Some(c.name.as_str()),
                    _ => None,
                },
                _ => None,
            };
            if let Some(col_name) = src_col {
                let expr = inner_map
                    .get(col_name)
                    .map_or_else(|| DlqSafeExpr::Column(col_name.to_string()), |m| m.expr.clone());
                projs.push(NamedExpr { expr, alias });
            } else if !rewritten
                .exists(|n| Ok(matches!(n, DfExpr::Column(_))))
                .unwrap_or(true)
            {
                projs.push(NamedExpr {
                    expr: from_df_expr(&rewritten).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
                    alias,
                });
            } else {
                return Err(PlanError::SqlCompile(
                    "stacked computed projections above ROW_NUMBER() are not supported".into(),
                ));
            }
        } else {
            projs.push(NamedExpr {
                expr: from_df_expr(&rewritten).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
                alias,
            });
        }
    }
    Ok(projs)
}

#[cfg(test)]
mod tests {
    use datafusion_common::Column;
    use datafusion_expr::{BinaryExpr, Operator};

    use super::*;
    use crate::expr::{BinaryOp, LiteralValue};

    #[test]
    fn inner_non_identity_rewrites_rn_constants_and_rejects_stacked_computed_cols() {
        let mut inner_map = BTreeMap::new();
        inner_map.insert(
            "v2".into(),
            NamedExpr {
                expr: DlqSafeExpr::Binary {
                    left: Box::new(DlqSafeExpr::Column("val".into())),
                    op: BinaryOp::Mul,
                    right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(2))),
                },
                alias: "v2".into(),
            },
        );
        let rn_cols = BTreeSet::from(["rn".to_string()]);
        let one = DfExpr::Literal(ScalarValue::Int64(Some(1)), None);
        let rn = DfExpr::Column(Column::new_unqualified("rn"));
        let v2 = DfExpr::Column(Column::new_unqualified("v2"));
        let outer = vec![
            v2.clone(),
            rn.clone(),
            one.clone().alias("rn"),
            rn.clone().alias("rank_one"),
            DfExpr::BinaryExpr(BinaryExpr::new(Box::new(rn), Operator::Plus, Box::new(one.clone()))).alias("next_rn"),
        ];
        let out = resolve_row_number_projections(Some(&outer), &inner_map, true, &rn_cols, None).unwrap();
        assert_eq!(out.len(), 5);
        assert_eq!(out[1], NamedExpr { expr: DlqSafeExpr::Literal(LiteralValue::Int64(1)), alias: "rn".into() });
        assert_eq!(out[2], NamedExpr { expr: DlqSafeExpr::Literal(LiteralValue::Int64(1)), alias: "rn".into() });
        assert_eq!(out[3], NamedExpr { expr: DlqSafeExpr::Literal(LiteralValue::Int64(1)), alias: "rank_one".into() });
        assert_eq!(
            out[4],
            NamedExpr {
                expr: DlqSafeExpr::Binary {
                    left: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(1))),
                    op: BinaryOp::Add,
                    right: Box::new(DlqSafeExpr::Literal(LiteralValue::Int64(1))),
                },
                alias: "next_rn".into(),
            }
        );

        let stacked = vec![DfExpr::BinaryExpr(BinaryExpr::new(Box::new(v2), Operator::Plus, Box::new(one))).alias("v3")];
        assert!(resolve_row_number_projections(Some(&stacked), &inner_map, true, &rn_cols, None).is_err());
    }
}
