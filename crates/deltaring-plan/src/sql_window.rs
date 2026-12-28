//! Stateful SQL Event-Time Window (`TUMBLE`/`HOP` `GROUP BY`) & `ROW_NUMBER() = 1` Dedup Lowering.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::{BTreeMap, BTreeSet};

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::Column;
use datafusion_expr::{BinaryExpr, Expr as DfExpr, LogicalPlan, Operator};
use deltaring_ring::OperatorCartridge;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, LiteralValue, NamedExpr, VectorProjectFilterConfig};
use crate::proto::PipelineTopology;
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_stateful::{
    conjoin, contains_window_bound_expr, expr_output_alias, extract_scan_branch,
    extract_scan_branch_with_deferred, push_vpf_node, unwrap_aliases, LinearDagBuilder, ScanBranch,
};
use crate::sql_stubs::extract_duration_literal;
use crate::sql_validate::{
    has_non_trivial_projection, is_eq_one_predicate, is_pushed_rn_inner_proj,
    resolve_row_number_projections, validate_window_agg_func,
};
use crate::stdlib_quant::{
    EventTimeWindowCartridge, EventTimeWindowConfig, WindowAggKind, WindowKind,
};
use crate::stdlib_sync::{PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig};

pub(crate) fn lower_window_agg_plan(
    plan: &LogicalPlan,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut post_projs: Option<&[DfExpr]> = None;
    let mut having_preds: Vec<&DfExpr> = Vec::new();
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Projection(p) => {
                if post_projs.is_some() || !having_preds.is_empty() {
                    return Err(PlanError::SqlCompile(
                        "stacked projections or filters above window GROUP BY projection are not supported".into(),
                    ));
                }
                post_projs = Some(&p.expr);
                cur = &p.input;
            }
            LogicalPlan::Filter(f) => { having_preds.push(&f.predicate); cur = &f.input; }
            LogicalPlan::SubqueryAlias(a) => { cur = &a.input; }
            LogicalPlan::Aggregate(_) => break,
            other => return Err(PlanError::SqlCompile(format!("unsupported operator above GROUP BY: {}", other.display()))),
        }
    }
    let LogicalPlan::Aggregate(agg) = cur else { unreachable!() };
    let mut br = ScanBranch::default();
    extract_scan_branch_with_deferred(
        &agg.input,
        &mut br,
        &contains_window_bound_expr,
        &mut having_preds,
    )?;
    if has_non_trivial_projection(&br.projections) {
        return Err(PlanError::SqlCompile(
            "computed or renamed pre-window subquery projections are not supported".into(),
        ));
    }
    let input_schema = br.schema.as_ref().expect("window input schema");

    let mut key_cols = Vec::new();
    let mut win_spec: Option<(String, WindowKind)> = None;
    for ge in &agg.group_expr {
        match ge {
            DfExpr::Column(c) => key_cols.push(c.name.clone()),
            DfExpr::ScalarFunction(sf) => {
                let fn_name = sf.func.name().to_ascii_lowercase();
                let is_tumble = fn_name == "tumble" && sf.args.len() == 2;
                let is_hop = fn_name == "hop" && sf.args.len() == 3;
                if (is_tumble || is_hop) && win_spec.is_some() {
                    return Err(PlanError::SqlCompile(
                        "event-time window GROUP BY supports at most one TUMBLE or HOP window expression".into(),
                    ));
                }
                if is_tumble {
                    let DfExpr::Column(ts_c) = &sf.args[0] else {
                        return Err(PlanError::SqlCompile("TUMBLE first arg must be timestamp column".into()));
                    };
                    let ts_dt = input_schema
                        .field_with_name(&ts_c.name)
                        .map_err(|_| PlanError::SqlCompile(format!("window timestamp column '{}' not found in table", ts_c.name)))?
                        .data_type();
                    let size = extract_duration_literal(&sf.args[1], ts_dt)?;
                    win_spec = Some((ts_c.name.clone(), WindowKind::Tumbling { size }));
                } else if is_hop {
                    let DfExpr::Column(ts_c) = &sf.args[0] else {
                        return Err(PlanError::SqlCompile("HOP first arg must be timestamp column".into()));
                    };
                    let ts_dt = input_schema
                        .field_with_name(&ts_c.name)
                        .map_err(|_| PlanError::SqlCompile(format!("window timestamp column '{}' not found in table", ts_c.name)))?
                        .data_type();
                    let slide = extract_duration_literal(&sf.args[1], ts_dt)?;
                    let size = extract_duration_literal(&sf.args[2], ts_dt)?;
                    win_spec = Some((ts_c.name.clone(), WindowKind::Sliding { size, slide }));
                } else {
                    return Err(PlanError::SqlCompile(format!("unsupported GROUP BY function '{fn_name}'; expected TUMBLE or HOP")));
                }
            }
            other => return Err(PlanError::SqlCompile(format!("unsupported GROUP BY expr: {other}"))),
        }
    }
    let (ts_col, window_type) = win_spec.ok_or_else(|| {
        PlanError::SqlCompile("GROUP BY requires an event-time TUMBLE(...) or HOP(...) window function".into())
    })?;
    if key_cols.is_empty() {
        return Err(PlanError::SqlCompile("event-time window GROUP BY requires at least one partition key column".into()));
    }

    let mut aggs = Vec::new();
    let mut agg_name_map: BTreeMap<String, String> = BTreeMap::new();
    let mut val_expr: Option<DlqSafeExpr> = None;
    for ae in &agg.aggr_expr {
        let schema_key = ae.schema_name().to_string();
        let DfExpr::AggregateFunction(af) = ae else {
            return Err(PlanError::SqlCompile(format!("unsupported aggregate expr: {ae}")));
        };
        let kind = match af.func.name().to_ascii_lowercase().as_str() {
            "sum" => WindowAggKind::Sum,
            "count" => WindowAggKind::Count,
            "min" => WindowAggKind::Min,
            "max" => WindowAggKind::Max,
            "avg" => WindowAggKind::Avg,
            other => return Err(PlanError::SqlCompile(format!("unsupported window aggregate '{other}'"))),
        };
        validate_window_agg_func(af, kind, input_schema)?;
        if !aggs.contains(&kind) { aggs.push(kind); }
        agg_name_map.insert(schema_key, kind.output_field().name().clone());
        if kind != WindowAggKind::Count {
            if let Some(arg0) = af.params.args.first() {
                let lowered = from_df_expr(arg0).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
                if let Some(ref prev) = val_expr {
                    if prev != &lowered {
                        return Err(PlanError::SqlCompile("event_time_window supports one common value expression per window stage".into()));
                    }
                } else {
                    val_expr = Some(lowered);
                }
            }
        }
    }
    if aggs.is_empty() {
        return Err(PlanError::SqlCompile("window GROUP BY requires at least one aggregate (SUM/COUNT/MIN/MAX/AVG)".into()));
    }

    let (val_col_name, need_pre_proj) = match &val_expr {
        Some(DlqSafeExpr::Column(c)) => (c.clone(), false),
        _ => ("__dr_win_val".to_string(), true),
    };

    let mut dag = LinearDagBuilder::new();
    if need_pre_proj || !br.predicates.is_empty() {
        let mut pre_projs = Vec::new();
        if need_pre_proj {
            for k in &key_cols {
                pre_projs.push(NamedExpr { expr: DlqSafeExpr::Column(k.clone()), alias: k.clone() });
            }
            if !key_cols.contains(&ts_col) {
                pre_projs.push(NamedExpr { expr: DlqSafeExpr::Column(ts_col.clone()), alias: ts_col.clone() });
            }
            pre_projs.push(NamedExpr {
                expr: val_expr.unwrap_or(DlqSafeExpr::Literal(LiteralValue::Float64(1.0))),
                alias: val_col_name.clone(),
            });
        }
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(br.predicates),
            projections: pre_projs, table_id_filter: None,
        })?;
    }

    let win_cfg = EventTimeWindowConfig {
        key_columns: key_cols,
        timestamp_column: ts_col,
        value_column: val_col_name,
        window_type,
        aggregations: aggs,
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let win_op = EventTimeWindowCartridge::new(win_cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    let (r, w) = win_op.resolved_columns();
    let payload = serde_json::to_vec(&win_cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    dag.push_node("event_time_window", r, w, false, payload);

    let mut post_preds = Vec::new();
    for hp in having_preds { post_preds.push(lower_post_window_expr(hp, &agg_name_map)?); }
    let mut final_projs = Vec::new();
    if let Some(exprs) = post_projs {
        for e in exprs {
            final_projs.push(NamedExpr {
                expr: lower_post_window_expr(e, &agg_name_map)?,
                alias: expr_output_alias(e),
            });
        }
    }
    if !post_preds.is_empty() || !final_projs.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(post_preds),
            projections: final_projs, table_id_filter: None,
        })?;
    }
    Ok(dag.finish(pipeline_id, pipeline_name, schema_version))
}

fn lower_post_window_expr(e: &DfExpr, agg_map: &BTreeMap<String, String>) -> Result<DlqSafeExpr, PlanError> {
    let rewritten = e
        .clone()
        .transform_up(|node| match node {
            DfExpr::Column(c) => {
                if let Some(mapped) = agg_map.get(&c.name) {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified(mapped.clone()))));
                }
                let lc = c.name.to_ascii_lowercase();
                if lc.starts_with("tumble_start(")
                    || lc.starts_with("hop_start(")
                    || lc.starts_with("tumble(")
                    || lc.starts_with("hop(")
                {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified("window_start"))));
                }
                if lc.starts_with("tumble_end(") || lc.starts_with("hop_end(") {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified("window_end"))));
                }
                Ok(Transformed::no(DfExpr::Column(c)))
            }
            DfExpr::ScalarFunction(sf) => {
                let n = sf.func.name().to_ascii_lowercase();
                if n == "tumble_start" || n == "hop_start" || n == "tumble" || n == "hop" {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified("window_start"))));
                }
                if n == "tumble_end" || n == "hop_end" {
                    return Ok(Transformed::yes(DfExpr::Column(Column::new_unqualified("window_end"))));
                }
                Ok(Transformed::no(DfExpr::ScalarFunction(sf)))
            }
            DfExpr::Between(b) => {
                let ge = DfExpr::BinaryExpr(BinaryExpr::new(b.expr.clone(), Operator::GtEq, b.low));
                let le = DfExpr::BinaryExpr(BinaryExpr::new(b.expr, Operator::LtEq, b.high));
                let conj = DfExpr::BinaryExpr(BinaryExpr::new(Box::new(ge), Operator::And, Box::new(le)));
                let out = if b.negated { DfExpr::Not(Box::new(conj)) } else { conj };
                Ok(Transformed::yes(out))
            }
            other => Ok(Transformed::no(other)),
        })
        .map_err(|er| PlanError::SqlCompile(er.to_string()))?
        .data;
    from_df_expr(&rewritten).map_err(|er| PlanError::SqlCompile(er.to_string()))
}

pub(crate) fn lower_row_number_plan(
    plan: &LogicalPlan,
    wildcard_explicit_aliases: Option<&BTreeSet<String>>,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut outer_proj: Option<&[DfExpr]> = None;
    let mut pushed_inner: Option<&[DfExpr]> = None;
    let mut inner_proj: Option<&[DfExpr]> = None;
    let mut filter_pred = None;
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Projection(p) => {
                if filter_pred.is_none() {
                    if outer_proj.is_none() { outer_proj = Some(&p.expr); }
                    else if pushed_inner.is_none() { pushed_inner = Some(&p.expr); }
                    else { return Err(PlanError::SqlCompile("stacked outer projections above ROW_NUMBER() are not supported".into())); }
                } else {
                    if inner_proj.is_some() { return Err(PlanError::SqlCompile("stacked inner projections above ROW_NUMBER() are not supported".into())); }
                    inner_proj = Some(&p.expr);
                }
                cur = &p.input;
            }
            LogicalPlan::Filter(f) => {
                if filter_pred.is_some() { return Err(PlanError::SqlCompile("stacked filters above ROW_NUMBER() are not supported".into())); }
                filter_pred = Some(&f.predicate); cur = &f.input;
            }
            LogicalPlan::SubqueryAlias(a) => { cur = &a.input; }
            LogicalPlan::Window(_) => break,
            other => return Err(PlanError::SqlCompile(format!("unsupported operator in ROW_NUMBER() dedup: {}", other.display()))),
        }
    }
    let LogicalPlan::Window(win) = cur else { unreachable!() };
    let Some(pred) = filter_pred else {
        return Err(PlanError::SqlCompile("ROW_NUMBER() requires a filter `rn = 1`".into()));
    };
    if win.window_expr.len() != 1 {
        return Err(PlanError::SqlCompile("dedup requires exactly one ROW_NUMBER() window expression".into()));
    }
    let DfExpr::WindowFunction(wf) = &win.window_expr[0] else {
        return Err(PlanError::SqlCompile("expected ROW_NUMBER() window function".into()));
    };
    if !wf.fun.name().eq_ignore_ascii_case("row_number") {
        return Err(PlanError::SqlCompile(format!("unsupported window function '{}'; only ROW_NUMBER()=1 is supported", wf.fun.name())));
    }
    let win_col_name = win.window_expr[0].schema_name().to_string();
    if let Some(pushed) = pushed_inner.take() {
        if !is_pushed_rn_inner_proj(pushed, inner_proj, &win_col_name) {
            return Err(PlanError::SqlCompile("stacked outer projections above ROW_NUMBER() are not supported".into()));
        }
        inner_proj = Some(pushed);
    }
    let mut rn_col_names = BTreeSet::new();
    rn_col_names.insert(win_col_name.clone());
    let mut inner_map: BTreeMap<String, NamedExpr> = BTreeMap::new();
    let mut inner_non_identity = false;
    if let Some(in_exprs) = inner_proj {
        for e in in_exprs {
            let alias = expr_output_alias(e);
            let is_win_ref = match e {
                DfExpr::Column(c) => c.name == win_col_name,
                DfExpr::Alias(a) => matches!(a.expr.as_ref(), DfExpr::Column(c) if c.name == win_col_name),
                _ => false,
            };
            if is_win_ref {
                rn_col_names.insert(alias);
                continue;
            }
            let lowered = from_df_expr(e).map_err(|er| PlanError::SqlCompile(er.to_string()))?;
            if !matches!(&lowered, DlqSafeExpr::Column(c) if c == &alias) {
                inner_non_identity = true;
            }
            inner_map.insert(alias.clone(), NamedExpr { expr: lowered, alias });
        }
    }
    if !is_eq_one_predicate(pred, &rn_col_names) {
        return Err(PlanError::SqlCompile(format!(
            "only `ROW_NUMBER() = 1` deduplication on the window column is supported, got {pred}"
        )));
    }
    let key_columns: Vec<String> = wf.params.partition_by.iter().map(|e| match e {
        DfExpr::Column(c) => Ok(c.name.clone()),
        other => Err(PlanError::SqlCompile(format!("PARTITION BY requires plain column, got {other}"))),
    }).collect::<Result<_, _>>()?;
    if key_columns.is_empty() {
        return Err(PlanError::SqlCompile("ROW_NUMBER() dedup requires PARTITION BY key column(s)".into()));
    }
    if wf.params.order_by.len() > 1 {
        return Err(PlanError::SqlCompile(format!(
            "ROW_NUMBER() dedup supports at most one ORDER BY column, got {}",
            wf.params.order_by.len()
        )));
    }
    let (order_by_column, order_desc) = match wf.params.order_by.first() {
        Some(sort) => {
            let DfExpr::Column(c) = &sort.expr else {
                return Err(PlanError::SqlCompile("ORDER BY in ROW_NUMBER() requires a plain column".into()));
            };
            (Some(c.name.clone()), !sort.asc)
        }
        None => (None, true),
    };

    let mut br = ScanBranch::default();
    extract_scan_branch(unwrap_aliases(&win.input), &mut br)?;
    if has_non_trivial_projection(&br.projections) {
        return Err(PlanError::SqlCompile(
            "computed or renamed pre-window subquery projections are not supported".into(),
        ));
    }
    let mut dag = LinearDagBuilder::new();
    if !br.predicates.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(br.predicates),
            projections: Vec::new(), table_id_filter: None,
        })?;
    }
    let pk_cfg = PkDeduplicateUpsertConfig { key_columns, value_columns: Vec::new(), weight_column: None, order_by_column, order_desc, state_ttl: None };
    let pk_op = PkDeduplicateUpsertCartridge::new(pk_cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    let (r, w) = pk_op.resolved_columns();
    let payload = serde_json::to_vec(&pk_cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    dag.push_node("pk_deduplicate_upsert", r, w, false, payload);

    let final_projs = resolve_row_number_projections(outer_proj, &inner_map, inner_non_identity, &rn_col_names, wildcard_explicit_aliases)?;
    if !final_projs.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: None, projections: final_projs, table_id_filter: None,
        })?;
    }
    Ok(dag.finish(pipeline_id, pipeline_name, schema_version))
}
