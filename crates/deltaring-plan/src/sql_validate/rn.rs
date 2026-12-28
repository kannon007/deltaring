//! Outer Projection Resolution & `ROW_NUMBER() = 1` Constant Folding (`sql_validate::rn`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;

use arrow_schema::SchemaRef;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::ScalarValue;
use datafusion_expr::Expr as DfExpr;
use datafusion_sql::sqlparser::ast::{
    BinaryOperator, Expr as SqlExpr, Ident, ObjectName, ObjectNamePart, OrderByKind, Query,
    Select, SelectItem, SetExpr, Statement, TableFactor, Value, Visit, Visitor,
    visit_expressions_mut,
};

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, NamedExpr};
use crate::sql_compiler::sql_ident_key;
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_stateful::expr_output_alias;
use crate::sql_validate::pick_unique_internal_alias;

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

/// Returns `true` when `PushDownFilter` pushed `WHERE rn = 1` below the inner subquery projection
/// (leaving only pure identity columns below `Filter` and an alias of `win_col_name` above it).
pub(crate) fn is_pushed_rn_inner_proj(
    pushed: &[DfExpr],
    below_proj: Option<&[DfExpr]>,
    win_col_name: &str,
) -> bool {
    let below_identity = below_proj.is_none_or(|b| b.iter().all(|e| matches!(e, DfExpr::Column(_))));
    below_identity
        && pushed.iter().any(|e| {
            matches!(e, DfExpr::Alias(a) if matches!(a.expr.as_ref(), DfExpr::Column(c) if c.name == win_col_name))
        })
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

struct IdentCollector(BTreeSet<String>);

impl Visitor for IdentCollector {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        if let Some(with) = &query.with {
            for cte in &with.cte_tables {
                self.0.insert(sql_ident_key(&cte.alias.name));
                for c in &cte.alias.columns { self.0.insert(sql_ident_key(&c.name)); }
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                self.0.insert(sql_ident_key(alias));
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, rel: &ObjectName) -> ControlFlow<()> {
        for part in &rel.0 {
            if let ObjectNamePart::Identifier(id) = part { self.0.insert(sql_ident_key(id)); }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, tf: &TableFactor) -> ControlFlow<()> {
        let alias = match tf {
            TableFactor::Table { alias, .. }
            | TableFactor::Derived { alias, .. }
            | TableFactor::TableFunction { alias, .. }
            | TableFactor::NestedJoin { alias, .. }
            | TableFactor::UNNEST { alias, .. } => alias.as_ref(),
            _ => None,
        };
        if let Some(a) = alias {
            self.0.insert(sql_ident_key(&a.name));
            for c in &a.columns { self.0.insert(sql_ident_key(&c.name)); }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        match expr {
            SqlExpr::Identifier(id) => { self.0.insert(sql_ident_key(id)); }
            SqlExpr::CompoundIdentifier(parts) => {
                for p in parts { self.0.insert(sql_ident_key(p)); }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Collects table/column names from registered schemas plus every AST identifier in `stmt`.
pub(crate) fn collect_used_sql_idents(
    tables: &BTreeMap<String, SchemaRef>,
    stmt: &Statement,
) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for (tname, schema) in tables {
        set.insert(tname.clone());
        set.insert(tname.to_ascii_lowercase());
        for f in schema.fields() {
            set.insert(f.name().clone());
            set.insert(f.name().to_ascii_lowercase());
        }
    }
    let mut col = IdentCollector(set);
    let _ = stmt.visit(&mut col);
    col.0
}

fn find_inner_row_number_alias(subquery: &Query) -> Option<(usize, Ident)> {
    let SetExpr::Select(inner_sel) = subquery.body.as_ref() else { return None; };
    let mut found = None;
    for (idx, item) in inner_sel.projection.iter().enumerate() {
        let SelectItem::ExprWithAlias { expr, alias } = item else { continue; };
        let mut expr = expr;
        while let SqlExpr::Nested(inner) = expr { expr = inner.as_ref(); }
        let SqlExpr::Function(f) = expr else { continue; };
        if f.over.is_none() { continue; }
        let is_rn = f.name.0.last().and_then(|p| p.as_ident())
            .is_some_and(|id| id.value.eq_ignore_ascii_case("row_number"));
        if is_rn {
            if found.is_some() { return None; }
            found = Some((idx, alias.clone()));
        }
    }
    found
}

fn expr_matches_rn_ref(expr: &SqlExpr, rn_key: &str, sub_alias_key: Option<&str>) -> bool {
    match expr {
        SqlExpr::Identifier(id) => sql_ident_key(id) == rn_key,
        SqlExpr::CompoundIdentifier(parts) if parts.len() == 2 => {
            sub_alias_key.is_some_and(|sa| sql_ident_key(&parts[0]) == sa)
                && sql_ident_key(&parts[1]) == rn_key
        }
        SqlExpr::Nested(inner) | SqlExpr::Cast { expr: inner, .. } => {
            expr_matches_rn_ref(inner, rn_key, sub_alias_key)
        }
        _ => false,
    }
}

fn is_sql_one(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Value(v) => matches!(&v.value, Value::Number(s, _) if s == "1"),
        SqlExpr::Nested(inner) | SqlExpr::Cast { expr: inner, .. } => is_sql_one(inner),
        _ => false,
    }
}

fn where_filters_rn_eq_one(expr: &SqlExpr, rn_key: &str, sub_alias_key: Option<&str>) -> bool {
    match expr {
        SqlExpr::BinaryOp { left, op: BinaryOperator::And, right } => {
            where_filters_rn_eq_one(left, rn_key, sub_alias_key)
                || where_filters_rn_eq_one(right, rn_key, sub_alias_key)
        }
        SqlExpr::BinaryOp { left, op: BinaryOperator::Eq, right } => {
            (expr_matches_rn_ref(left, rn_key, sub_alias_key) && is_sql_one(right))
                || (expr_matches_rn_ref(right, rn_key, sub_alias_key) && is_sql_one(left))
        }
        SqlExpr::Nested(inner) => where_filters_rn_eq_one(inner, rn_key, sub_alias_key),
        _ => false,
    }
}

fn rewrite_rn_ident_in_expr(
    expr: &mut SqlExpr,
    rn_key: &str,
    sub_alias_key: Option<&str>,
    internal_rn: &str,
) {
    let _ = visit_expressions_mut(expr, |e| {
        match e {
            SqlExpr::Identifier(id) if sql_ident_key(id) == rn_key => *id = Ident::new(internal_rn),
            SqlExpr::CompoundIdentifier(parts)
                if parts.len() == 2
                    && sub_alias_key.is_some_and(|sa| sql_ident_key(&parts[0]) == sa)
                    && sql_ident_key(&parts[1]) == rn_key =>
            {
                parts[1] = Ident::new(internal_rn);
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
}

/// Renames an inner `ROW_NUMBER() OVER (...) AS <rn_alias>` to a collision-free internal alias
/// when an outer `SELECT *` / `q.*` dedup query projects an explicit item colliding with
/// `<rn_alias>`, preserving explicit output aliases and never rewriting non-matching qualifiers.
pub(crate) fn disambiguate_wildcard_rn_dedup(stmt: &mut Statement, used: &BTreeSet<String>) {
    let Statement::Query(outer_q) = stmt else { return; };
    let SetExpr::Select(outer_sel) = outer_q.body.as_mut() else { return; };
    let has_wc = outer_sel.projection.iter().any(|it| {
        matches!(it, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _))
    });
    if !has_wc || outer_sel.from.len() != 1 || !outer_sel.from[0].joins.is_empty() { return; }
    let TableFactor::Derived { subquery, alias, .. } = &mut outer_sel.from[0].relation else { return; };
    let sub_alias_key = alias.as_ref().map(|a| sql_ident_key(&a.name));
    let Some((inner_idx, rn_alias)) = find_inner_row_number_alias(subquery) else { return; };
    let rn_key = sql_ident_key(&rn_alias);
    if !outer_sel.selection.as_ref().is_some_and(|w| where_filters_rn_eq_one(w, &rn_key, sub_alias_key.as_deref())) {
        return;
    }
    let collides = outer_sel.projection.iter().any(|it| match it {
        SelectItem::ExprWithAlias { alias, .. } => sql_ident_key(alias) == rn_key,
        SelectItem::UnnamedExpr(SqlExpr::Identifier(id)) => sql_ident_key(id) == rn_key,
        SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
            parts.len() == 2
                && sub_alias_key.as_deref().is_some_and(|sa| sql_ident_key(&parts[0]) == sa)
                && sql_ident_key(&parts[1]) == rn_key
        }
        _ => false,
    });
    if !collides { return; }
    let internal_rn = pick_unique_internal_alias("__dr_rn_dedup", used);
    if let SetExpr::Select(inner_sel) = subquery.body.as_mut() {
        if let SelectItem::ExprWithAlias { alias, .. } = &mut inner_sel.projection[inner_idx] {
            *alias = Ident::new(internal_rn.clone());
        }
    }
    for item in &mut outer_sel.projection {
        match item {
            SelectItem::UnnamedExpr(SqlExpr::Identifier(id)) if sql_ident_key(id) == rn_key => {
                let orig = id.clone();
                *item = SelectItem::ExprWithAlias {
                    expr: SqlExpr::Identifier(Ident::new(internal_rn.clone())),
                    alias: orig,
                };
            }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts))
                if parts.len() == 2
                    && sub_alias_key.as_deref().is_some_and(|sa| sql_ident_key(&parts[0]) == sa)
                    && sql_ident_key(&parts[1]) == rn_key =>
            {
                let orig = parts[1].clone();
                parts[1] = Ident::new(internal_rn.clone());
                let new_parts = std::mem::take(parts);
                *item = SelectItem::ExprWithAlias {
                    expr: SqlExpr::CompoundIdentifier(new_parts),
                    alias: orig,
                };
            }
            SelectItem::ExprWithAlias { expr, .. } | SelectItem::UnnamedExpr(expr) => {
                rewrite_rn_ident_in_expr(expr, &rn_key, sub_alias_key.as_deref(), &internal_rn);
            }
            _ => {}
        }
    }
    if let Some(sel) = &mut outer_sel.selection {
        rewrite_rn_ident_in_expr(sel, &rn_key, sub_alias_key.as_deref(), &internal_rn);
    }
    if let Some(hav) = &mut outer_sel.having {
        rewrite_rn_ident_in_expr(hav, &rn_key, sub_alias_key.as_deref(), &internal_rn);
    }
    if let Some(ob) = &mut outer_q.order_by {
        if let OrderByKind::Expressions(exprs) = &mut ob.kind {
            for oe in exprs {
                rewrite_rn_ident_in_expr(&mut oe.expr, &rn_key, sub_alias_key.as_deref(), &internal_rn);
            }
        }
    }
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

    #[test]
    fn disambiguate_rn_preserves_foreign_qualifier_and_rewrites_having_order_by() {
        use datafusion_sql::sqlparser::dialect::GenericDialect;
        use datafusion_sql::sqlparser::parser::Parser;
        use crate::sql_validate::rewrite_qualify_if_present;

        let mut used = BTreeSet::from(["__dr_rn_dedup".to_string()]);
        let sql = "SELECT *, q.rn, t.rn AS foreign_rn, q.val AS rn FROM (SELECT id, val, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) AS rn FROM src) q WHERE q.rn = 1 AND t.rn = 9 HAVING q.rn > 0 ORDER BY rn, t.rn";
        let mut stmt = Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0);
        used.extend(collect_used_sql_idents(&BTreeMap::new(), &stmt));
        disambiguate_wildcard_rn_dedup(&mut stmt, &used);
        let s = stmt.to_string();
        assert!(s.contains("AS __dr_rn_dedup_1"), "{s}");
        assert!(s.contains("q.__dr_rn_dedup_1 AS rn"), "{s}");
        assert!(s.contains("t.rn AS foreign_rn"), "{s}");
        assert!(s.contains("q.__dr_rn_dedup_1 = 1 AND t.rn = 9"), "{s}");
        assert!(s.contains("HAVING q.__dr_rn_dedup_1 > 0"), "{s}");
        assert!(s.contains("ORDER BY __dr_rn_dedup_1, t.rn"), "{s}");

        let q_used = BTreeSet::from([
            "__dr_rn".to_string(),
            "__dr_qualify_pred".to_string(),
            "__dr_q".to_string(),
        ]);
        let q_sql = "SELECT id, __dr_rn, __dr_qualify_pred FROM src QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC) <= 2";
        let q_stmt = Parser::parse_sql(&GenericDialect {}, q_sql).unwrap().remove(0);
        let rewritten = rewrite_qualify_if_present(q_stmt, &q_used).unwrap().to_string();
        assert!(rewritten.contains("AS __dr_qualify_pred_1"), "{rewritten}");
        assert!(rewritten.contains(") AS __dr_q_1") || rewritten.contains(") __dr_q_1"), "{rewritten}");
        assert!(rewritten.contains("WHERE __dr_qualify_pred_1"), "{rewritten}");
    }
}
