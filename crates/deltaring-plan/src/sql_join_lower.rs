//! Stateful SQL `INNER/LEFT JOIN` & causal `AS OF JOIN` lowering to `PipelineTopology`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::{Case, Expr as DfExpr, JoinType, LogicalPlan};
use deltaring_ring::OperatorCartridge;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, NamedExpr, VectorProjectFilterConfig};
use crate::proto::PipelineTopology;
use crate::sql_asof::{validate_asof_right_numeric, ValidatedAsOfSpec};
use crate::sql_compiler::SqlCompiler;
use crate::sql_expr_bridge::{from_df_expr, from_df_expr_with_col_map};
use crate::sql_stateful::{
    conjoin, expr_output_alias, extract_scan_branch, push_vpf_node, LinearDagBuilder, ScanBranch,
};
use crate::sql_validate::{
    extract_join_keys_and_residuals, format_canonical_type, has_non_trivial_projection,
};
use crate::stdlib_quant::{CausalAsOfJoinCartridge, CausalAsOfJoinConfig};
use crate::stdlib_sync::{StreamJoinCartridge, StreamJoinConfig, StreamJoinType};

/// Rewrites post-`AS OF JOIN` expressions before lowering so right-table equijoin keys `r.<key>`
/// evaluate as `CASE WHEN <matched_ts_col> IS NOT NULL THEN <left_key> ELSE NULL END`, preserving
/// exact SQL LEFT `AS OF JOIN` NULL semantics on unmatched left rows without emitting `right_<key>`.
fn lower_asof_post_expr(
    expr: &DfExpr,
    is_right_col: &dyn Fn(&Column) -> bool,
    key_columns: &[String],
    matched_ts_col: &str,
    prefix: &str,
) -> Result<DlqSafeExpr, PlanError> {
    let rewritten = expr
        .clone()
        .transform_up(|node| match node {
            DfExpr::Column(c) => {
                if is_right_col(&c) {
                    if key_columns.iter().any(|k| k == &c.name) {
                        Ok(Transformed::yes(DfExpr::Case(Case {
                            expr: None,
                            when_then_expr: vec![(
                                Box::new(DfExpr::IsNotNull(Box::new(DfExpr::Column(
                                    Column::new_unqualified(matched_ts_col),
                                )))),
                                Box::new(DfExpr::Column(Column::new_unqualified(c.name))),
                            )],
                            else_expr: Some(Box::new(DfExpr::Literal(ScalarValue::Null, None))),
                        })))
                    } else {
                        Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(
                            format!("{prefix}{}", c.name),
                        ))))
                    }
                } else {
                    Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(c.name))))
                }
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|e| PlanError::SqlCompile(e.to_string()))?
        .data;
    from_df_expr(&rewritten).map_err(|e| PlanError::SqlCompile(e.to_string()))
}

pub(crate) fn lower_join_plan(
    compiler: &SqlCompiler,
    plan: &LogicalPlan,
    asof: Option<&ValidatedAsOfSpec>,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut post_projs: Option<&[DfExpr]> = None;
    let mut post_filters: Vec<&DfExpr> = Vec::new();
    let mut saw_subquery_alias = false;
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Projection(p) => {
                if post_projs.is_some() || !post_filters.is_empty() {
                    let pure_col_prune = !saw_subquery_alias
                        && p.expr.iter().all(|e| matches!(e, DfExpr::Column(_)));
                    if pure_col_prune {
                        if post_projs.is_none() {
                            post_projs = Some(&p.expr);
                        }
                        cur = &p.input;
                        continue;
                    }
                    return Err(PlanError::SqlCompile(
                        "stacked projections or filters above JOIN projection are not supported".into(),
                    ));
                }
                post_projs = Some(&p.expr);
                cur = &p.input;
            }
            LogicalPlan::Filter(f) => { post_filters.push(&f.predicate); cur = &f.input; }
            LogicalPlan::SubqueryAlias(a) => { saw_subquery_alias = true; cur = &a.input; }
            LogicalPlan::Join(_) => break,
            other => return Err(PlanError::SqlCompile(format!("unsupported operator above JOIN: {}", other.display()))),
        }
    }
    let LogicalPlan::Join(join) = cur else { unreachable!() };
    let stream_join_type = match join.join_type {
        JoinType::Inner => StreamJoinType::Inner,
        JoinType::Left => StreamJoinType::Left,
        other => return Err(PlanError::SqlCompile(format!("unsupported JOIN type {other:?}; only INNER, LEFT, and causal AS OF JOIN are supported"))),
    };
    if asof.is_some() && !matches!(stream_join_type, StreamJoinType::Left) {
        return Err(PlanError::SqlCompile(format!(
            "causal AS OF JOIN requires LEFT join semantics, got {stream_join_type:?}"
        )));
    }

    let (mut left_br, mut right_br) = (ScanBranch::default(), ScanBranch::default());
    extract_scan_branch(&join.left, &mut left_br)?;
    extract_scan_branch(&join.right, &mut right_br)?;
    if has_non_trivial_projection(&left_br.projections)
        || has_non_trivial_projection(&right_br.projections)
    {
        return Err(PlanError::SqlCompile(
            "computed or renamed pre-JOIN subquery projections are not supported".into(),
        ));
    }

    let left_tid = compiler.resolved_table_id(&left_br.table_name);
    let right_tid = compiler.resolved_table_id(&right_br.table_name);
    if left_tid == right_tid {
        return Err(PlanError::SqlCompile(format!(
            "self-join on table '{}' (table_id={left_tid}) is not supported",
            left_br.table_name
        )));
    }
    let prefix = "right_";
    let left_alias_lc = left_br.alias.to_ascii_lowercase();
    let right_alias_lc = right_br.alias.to_ascii_lowercase();
    let right_table_lc = right_br.table_name.to_ascii_lowercase();
    let left_schema = left_br.schema.as_ref().expect("left schema");
    let right_schema = right_br.schema.as_ref().expect("right schema");

    let (key_columns, join_residuals) = extract_join_keys_and_residuals(
        join,
        &right_alias_lc,
        &right_table_lc,
        left_schema,
        right_schema,
        asof.map(|a| a.timestamp_column.as_str()),
    )?;
    if stream_join_type == StreamJoinType::Left && !join_residuals.is_empty() {
        return Err(PlanError::SqlCompile(
            "LEFT JOIN with non-equi ON predicates is not supported".into(),
        ));
    }

    let is_right_col = |c: &Column| -> bool {
        match &c.relation {
            Some(rel) => {
                let r_lc = rel.table().to_ascii_lowercase();
                r_lc == right_alias_lc || (r_lc == right_table_lc && r_lc != left_alias_lc)
            }
            None => left_schema.index_of(&c.name).is_err() && right_schema.index_of(&c.name).is_ok(),
        }
    };
    let map_col = |c: &Column| -> Result<String, PlanError> {
        Ok(if is_right_col(c) { format!("{prefix}{}", c.name) } else { c.name.clone() })
    };
    let asof_matched_ts_col = asof.map(|spec| format!("{prefix}{}", spec.timestamp_column));

    let mut post_pred_exprs = Vec::new();
    for f in post_filters.into_iter().chain(join_residuals) {
        let lowered = if let Some(ref matched_ts_col) = asof_matched_ts_col {
            lower_asof_post_expr(f, &is_right_col, &key_columns, matched_ts_col, prefix)?
        } else {
            from_df_expr_with_col_map(f, &map_col).map_err(|e| PlanError::SqlCompile(e.to_string()))?
        };
        post_pred_exprs.push(lowered);
    }
    let mut final_projs = Vec::new();
    if let Some(exprs) = post_projs {
        for e in exprs {
            let out_alias = expr_output_alias(e);
            let lowered = if let Some(ref matched_ts_col) = asof_matched_ts_col {
                lower_asof_post_expr(e, &is_right_col, &key_columns, matched_ts_col, prefix)?
            } else {
                from_df_expr_with_col_map(e, &map_col).map_err(|er| PlanError::SqlCompile(er.to_string()))?
            };
            final_projs.push(NamedExpr { expr: lowered, alias: out_alias });
        }
    }

    let mut dag = LinearDagBuilder::new();
    if !left_br.predicates.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(left_br.predicates),
            projections: Vec::new(), table_id_filter: Some(left_tid),
        })?;
    }
    if !right_br.predicates.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(right_br.predicates),
            projections: Vec::new(), table_id_filter: Some(right_tid),
        })?;
    }

    if let Some(asof_spec) = asof {
        let mut right_val_cols: Vec<String> = right_br.scan_ordered.iter()
            .filter(|c| !key_columns.contains(c) && *c != &asof_spec.timestamp_column).cloned().collect();
        if right_val_cols.is_empty() {
            right_val_cols = right_schema.fields().iter().map(|f| f.name().clone())
                .filter(|c| !key_columns.contains(c) && c != &asof_spec.timestamp_column).collect();
        }
        validate_asof_right_numeric(compiler, &right_br.table_name, &right_val_cols)?;
        let cfg = CausalAsOfJoinConfig {
            key_columns, timestamp_column: asof_spec.timestamp_column.clone(),
            right_value_columns: right_val_cols, output_prefix: prefix.to_string(),
            matched_ts_column: asof_matched_ts_col,
            max_lookback: asof_spec.max_lookback, max_history_per_key: 4096,
            right_table_id: Some(right_tid), side_column: None, right_side_value: None,
        };
        let op = CausalAsOfJoinCartridge::new(cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        let (r, w) = op.resolved_columns();
        let payload = serde_json::to_vec(&cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        dag.push_node("causal_asof_join", r, w, false, payload);
    } else {
        let left_col_names: Vec<String> = left_schema.fields().iter().map(|f| f.name().clone()).collect();
        let left_col_types: Vec<String> = left_schema.fields().iter()
            .map(|f| format_canonical_type(f.data_type())).collect::<Result<_, _>>()?;
        let right_val_cols: Vec<String> = right_schema.fields().iter().map(|f| f.name().clone()).collect();
        let right_val_types: Vec<String> = right_schema.fields().iter()
            .map(|f| format_canonical_type(f.data_type())).collect::<Result<_, _>>()?;
        let left_pks = compiler.resolved_pk_columns(&left_br.table_name, &key_columns);
        let right_pks = compiler.resolved_pk_columns(&right_br.table_name, &key_columns);
        let cfg = StreamJoinConfig {
            key_columns, left_pk_columns: left_pks, right_pk_columns: right_pks,
            left_column_names: left_col_names, left_column_types: left_col_types,
            right_value_columns: right_val_cols, right_value_types: right_val_types,
            output_prefix: prefix.to_string(), right_table_id: Some(right_tid),
            side_column: None, right_side_value: None, bloom_bits_per_vnode: 16_384,
            max_emit_rows_per_batch: 1_000_000, max_emit_bytes_per_batch: 64 * 1024 * 1024,
            join_type: stream_join_type, state_ttl: None,
        };
        let op = StreamJoinCartridge::new(cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        let (r, w) = op.resolved_columns();
        let payload = serde_json::to_vec(&cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        dag.push_node("stream_join", r, w, false, payload);
    }

    if !post_pred_exprs.is_empty() || !final_projs.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(post_pred_exprs),
            projections: final_projs, table_id_filter: asof.map(|_| left_tid),
        })?;
    }
    Ok(dag.finish(pipeline_id, pipeline_name, schema_version))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use datafusion_sql::planner::SqlToRel;
    use datafusion_sql::sqlparser::dialect::GenericDialect;
    use datafusion_sql::sqlparser::parser::Parser;

    use super::*;
    use crate::sql_stubs::InMemoryContextProvider;

    #[test]
    fn asof_join_defensively_rejects_non_left_logical_join_type() {
        let mut tables = std::collections::BTreeMap::new();
        let l_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
        ]));
        let r_schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("px", DataType::Float64, false),
        ]));
        tables.insert("trades".to_string(), Arc::clone(&l_schema));
        tables.insert("quotes".to_string(), Arc::clone(&r_schema));

        let mut compiler = SqlCompiler::new();
        compiler.register_table_with_id("trades", 1, l_schema);
        compiler.register_table_with_id("quotes", 2, r_schema);

        let stmt = Parser::parse_sql(
            &GenericDialect {},
            "SELECT l.sym, r.px FROM trades l INNER JOIN quotes r ON l.sym = r.sym",
        )
        .unwrap()
        .remove(0);
        let provider = InMemoryContextProvider::new(&tables);
        let plan = SqlToRel::new(&provider).sql_statement_to_plan(stmt).unwrap();
        let asof = ValidatedAsOfSpec {
            timestamp_column: "ts".into(),
            max_lookback: None,
        };
        let err = lower_join_plan(&compiler, &plan, Some(&asof), 1, "inner_asof".into(), 1)
            .expect_err("INNER JOIN with ASOF spec must fail closed");
        assert!(matches!(err, PlanError::SqlCompile(_)), "got {err:?}");
    }
}
