//! Stateful SQL Event-Time Window (`TUMBLE`/`HOP` `GROUP BY`) & `ROW_NUMBER() = 1` Dedup Lowering.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeMap;

use datafusion_common::Column;
use datafusion_expr::{Expr as DfExpr, LogicalPlan, Operator};
use deltaring_ring::OperatorCartridge;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, LiteralValue, NamedExpr, VectorProjectFilterConfig};
use crate::proto::PipelineTopology;
use crate::sql_expr_bridge::{from_df_expr, from_df_expr_with_col_map};
use crate::sql_stateful::{
    conjoin, expr_output_alias, extract_scan_branch, push_vpf_node, unwrap_aliases,
    LinearDagBuilder, ScanBranch,
};
use crate::sql_stubs::extract_duration_literal;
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
            LogicalPlan::Projection(p) => { post_projs = Some(&p.expr); cur = &p.input; }
            LogicalPlan::Filter(f) => { having_preds.push(&f.predicate); cur = &f.input; }
            LogicalPlan::SubqueryAlias(a) => { cur = &a.input; }
            LogicalPlan::Aggregate(_) => break,
            other => return Err(PlanError::SqlCompile(format!("unsupported operator above GROUP BY: {}", other.display()))),
        }
    }
    let LogicalPlan::Aggregate(agg) = cur else { unreachable!() };

    let mut key_cols = Vec::new();
    let mut win_spec: Option<(String, WindowKind)> = None;
    for ge in &agg.group_expr {
        match ge {
            DfExpr::Column(c) => key_cols.push(c.name.clone()),
            DfExpr::ScalarFunction(sf) => {
                let fn_name = sf.func.name().to_ascii_lowercase();
                if fn_name == "tumble" && sf.args.len() == 2 {
                    let DfExpr::Column(ts_c) = &sf.args[0] else {
                        return Err(PlanError::SqlCompile("TUMBLE first arg must be timestamp column".into()));
                    };
                    let size = extract_duration_literal(&sf.args[1])?;
                    win_spec = Some((ts_c.name.clone(), WindowKind::Tumbling { size }));
                } else if fn_name == "hop" && sf.args.len() == 3 {
                    let DfExpr::Column(ts_c) = &sf.args[0] else {
                        return Err(PlanError::SqlCompile("HOP first arg must be timestamp column".into()));
                    };
                    let slide = extract_duration_literal(&sf.args[1])?;
                    let size = extract_duration_literal(&sf.args[2])?;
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

    let mut br = ScanBranch::default();
    extract_scan_branch(&agg.input, &mut br)?;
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
    match e {
        DfExpr::Alias(a) => lower_post_window_expr(&a.expr, agg_map),
        DfExpr::Column(c) => {
            if let Some(mapped) = agg_map.get(&c.name) {
                return Ok(DlqSafeExpr::Column(mapped.clone()));
            }
            let lc = c.name.to_ascii_lowercase();
            if lc.starts_with("tumble_start(") || lc.starts_with("hop_start(") || lc.starts_with("tumble(") || lc.starts_with("hop(") {
                return Ok(DlqSafeExpr::Column("window_start".into()));
            }
            if lc.starts_with("tumble_end(") || lc.starts_with("hop_end(") {
                return Ok(DlqSafeExpr::Column("window_end".into()));
            }
            Ok(DlqSafeExpr::Column(c.name.clone()))
        }
        DfExpr::ScalarFunction(sf) => {
            let n = sf.func.name().to_ascii_lowercase();
            if n == "tumble_start" || n == "hop_start" || n == "tumble" || n == "hop" {
                return Ok(DlqSafeExpr::Column("window_start".into()));
            }
            if n == "tumble_end" || n == "hop_end" {
                return Ok(DlqSafeExpr::Column("window_end".into()));
            }
            from_df_expr_with_col_map(e, &|c| Ok(agg_map.get(&c.name).cloned().unwrap_or_else(|| c.name.clone())))
                .map_err(|er| PlanError::SqlCompile(er.to_string()))
        }
        DfExpr::BinaryExpr(b) => Ok(DlqSafeExpr::Binary {
            left: Box::new(lower_post_window_expr(&b.left, agg_map)?),
            op: crate::sql_expr_bridge::from_df_op(b.op).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
            right: Box::new(lower_post_window_expr(&b.right, agg_map)?),
        }),
        _ => from_df_expr_with_col_map(e, &|c| Ok(agg_map.get(&c.name).cloned().unwrap_or_else(|| c.name.clone())))
            .map_err(|er| PlanError::SqlCompile(er.to_string())),
    }
}

pub(crate) fn lower_row_number_plan(
    plan: &LogicalPlan,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut outer_proj: Option<&[DfExpr]> = None;
    let mut filter_pred: Option<&DfExpr> = None;
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Projection(p) => { if outer_proj.is_none() { outer_proj = Some(&p.expr); } cur = &p.input; }
            LogicalPlan::Filter(f) => { filter_pred = Some(&f.predicate); cur = &f.input; }
            LogicalPlan::SubqueryAlias(a) => { cur = &a.input; }
            LogicalPlan::Window(_) => break,
            other => return Err(PlanError::SqlCompile(format!("unsupported operator in ROW_NUMBER() dedup: {}", other.display()))),
        }
    }
    let LogicalPlan::Window(win) = cur else { unreachable!() };
    let Some(pred) = filter_pred else {
        return Err(PlanError::SqlCompile("ROW_NUMBER() requires a filter `rn = 1`".into()));
    };
    if !is_eq_one_predicate(pred) {
        return Err(PlanError::SqlCompile(format!("only `ROW_NUMBER() = 1` deduplication is supported, got {pred}")));
    }
    if win.window_expr.len() != 1 {
        return Err(PlanError::SqlCompile("dedup requires exactly one ROW_NUMBER() window expression".into()));
    }
    let DfExpr::WindowFunction(wf) = &win.window_expr[0] else {
        return Err(PlanError::SqlCompile("expected ROW_NUMBER() window function".into()));
    };
    if !wf.fun.name().eq_ignore_ascii_case("row_number") {
        return Err(PlanError::SqlCompile(format!("unsupported window function '{}'; only ROW_NUMBER()=1 is supported", wf.fun.name())));
    }
    let key_columns: Vec<String> = wf.params.partition_by.iter().map(|e| match e {
        DfExpr::Column(c) => Ok(c.name.clone()),
        other => Err(PlanError::SqlCompile(format!("PARTITION BY requires plain column, got {other}"))),
    }).collect::<Result<_, _>>()?;
    if key_columns.is_empty() {
        return Err(PlanError::SqlCompile("ROW_NUMBER() dedup requires PARTITION BY key column(s)".into()));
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
    let mut dag = LinearDagBuilder::new();
    if !br.predicates.is_empty() {
        push_vpf_node(&mut dag, VectorProjectFilterConfig {
            pruned_columns: Vec::new(), predicate: conjoin(br.predicates),
            projections: Vec::new(), table_id_filter: None,
        })?;
    }
    let pk_cfg = PkDeduplicateUpsertConfig {
        key_columns, value_columns: Vec::new(), weight_column: None,
        order_by_column, order_desc, state_ttl: None,
    };
    let pk_op = PkDeduplicateUpsertCartridge::new(pk_cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    let (r, w) = pk_op.resolved_columns();
    let payload = serde_json::to_vec(&pk_cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    dag.push_node("pk_deduplicate_upsert", r, w, false, payload);

    if let Some(exprs) = outer_proj {
        let mut projs = Vec::new();
        for e in exprs {
            let alias = expr_output_alias(e);
            if alias == "__dr_rn" || (alias.eq_ignore_ascii_case("rn") && matches!(e, DfExpr::Column(c) if c.name == "__dr_rn")) {
                continue;
            }
            projs.push(NamedExpr {
                expr: from_df_expr(e).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
                alias,
            });
        }
        if !projs.is_empty() {
            push_vpf_node(&mut dag, VectorProjectFilterConfig {
                pruned_columns: Vec::new(), predicate: None, projections: projs, table_id_filter: None,
            })?;
        }
    }
    Ok(dag.finish(pipeline_id, pipeline_name, schema_version))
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

fn col_is_right(c: &Column, right_alias_lc: &str, right_table_lc: &str, left_schema: &arrow_schema::Schema, right_schema: &arrow_schema::Schema) -> bool {
    match &c.relation {
        Some(rel) => {
            let r = rel.table().to_ascii_lowercase();
            r == right_alias_lc || r == right_table_lc
        }
        None => left_schema.index_of(&c.name).is_err() && right_schema.index_of(&c.name).is_ok(),
    }
}

/// Extracts equi-join key columns from BOTH `join.on` and `join.filter` (because unoptimized
/// DataFusion `SqlToRel` places `ON` predicates inside `join.filter`), returning
/// `(key_columns, residual_filter_exprs)`. Skips already-validated `AS OF` causal time bounds.
pub(crate) fn extract_join_keys_and_residuals<'a>(
    join: &'a datafusion_expr::Join,
    right_alias_lc: &str,
    right_table_lc: &str,
    left_schema: &arrow_schema::Schema,
    right_schema: &arrow_schema::Schema,
    asof_ts_col: Option<&str>,
) -> Result<(Vec<String>, Vec<&'a DfExpr>), PlanError> {
    let mut keys = Vec::new();
    let mut residuals = Vec::new();
    for (l_expr, r_expr) in &join.on {
        let (DfExpr::Column(lc), DfExpr::Column(rc)) = (l_expr, r_expr) else {
            return Err(PlanError::SqlCompile("JOIN ON supports column equality predicates only".into()));
        };
        if lc.name != rc.name {
            return Err(PlanError::SqlCompile(format!("JOIN key names must align across sides (got '{}' = '{}')", lc.name, rc.name)));
        }
        if !keys.contains(&lc.name) { keys.push(lc.name.clone()); }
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
                            return Err(PlanError::SqlCompile(format!("JOIN key names must align across sides (got '{}' = '{}')", c1.name, c2.name)));
                        }
                        if !keys.contains(&c1.name) { keys.push(c1.name.clone()); }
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

fn is_eq_one_predicate(pred: &DfExpr) -> bool {
    let DfExpr::BinaryExpr(bin) = pred else { return false; };
    if bin.op != datafusion_expr::Operator::Eq { return false; }
    let is_one = |e: &DfExpr| match e {
        DfExpr::Literal(datafusion_common::ScalarValue::Int64(Some(1)) | datafusion_common::ScalarValue::Int32(Some(1)) | datafusion_common::ScalarValue::UInt64(Some(1)), _) => true,
        DfExpr::Cast(c) => matches!(*c.expr, DfExpr::Literal(datafusion_common::ScalarValue::Int64(Some(1)) | datafusion_common::ScalarValue::Int32(Some(1)), _)),
        _ => false,
    };
    is_one(&bin.right) || is_one(&bin.left)
}
