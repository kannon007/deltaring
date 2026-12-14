//! Stateful SQL LogicalPlan Lowering Dispatcher (`SELECT`, `INNER/LEFT JOIN`, `AS OF JOIN`)
//! targeting DeltaRing's linear `PipelineTopology` Protobuf DAG.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, deterministic `BTreeSet`.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef, TimeUnit};
use datafusion_common::Column;
use datafusion_expr::{Expr as DfExpr, JoinType, LogicalPlan};
use deltaring_ring::OperatorCartridge;

use crate::error::PlanError;
use crate::expr::{BinaryOp, DlqSafeExpr, NamedExpr, VectorProjectFilterConfig};
use crate::proto::{CartridgeSpec, ChannelEdge, OperatorNode, PartitionStrategy, PipelineTopology};
use crate::sql_asof::{validate_asof_right_numeric, ValidatedAsOfSpec};
use crate::sql_compiler::SqlCompiler;
use crate::sql_expr_bridge::{from_df_expr, from_df_expr_with_col_map};
use crate::sql_window::{lower_row_number_plan, lower_window_agg_plan};
use crate::stdlib_quant::{CausalAsOfJoinCartridge, CausalAsOfJoinConfig};
use crate::stdlib_sync::{
    StreamJoinCartridge, StreamJoinConfig, StreamJoinType, VectorProjectFilterCartridge,
};

pub(crate) struct LinearDagBuilder {
    nodes: Vec<OperatorNode>,
    edges: Vec<ChannelEdge>,
}

impl LinearDagBuilder {
    pub(crate) fn new() -> Self { Self { nodes: Vec::new(), edges: Vec::new() } }

    pub(crate) fn push_node(
        &mut self,
        operator_kind: &str,
        read_columns: Vec<String>,
        write_columns: Vec<String>,
        is_associative: bool,
        config_payload: Vec<u8>,
    ) {
        let id = (self.nodes.len() as u32) + 1;
        if id > 1 {
            self.edges.push(ChannelEdge {
                from_node_id: id - 1,
                to_node_id: id,
                partition: PartitionStrategy::Forward as i32,
            });
        }
        self.nodes.push(OperatorNode {
            node_id: id,
            operator_kind: operator_kind.to_string(),
            contract: Some(CartridgeSpec {
                name: operator_kind.to_string(),
                read_columns,
                write_columns,
                is_associative,
                is_deterministic: true,
            }),
            config_payload,
            wasm_module: None,
        });
    }

    pub(crate) fn finish(self, pipeline_id: u32, name: String, schema_version: u32) -> PipelineTopology {
        PipelineTopology { pipeline_id, name, schema_version, nodes: self.nodes, edges: self.edges }
    }
}

pub(crate) fn push_vpf_node(dag: &mut LinearDagBuilder, cfg: VectorProjectFilterConfig) -> Result<(), PlanError> {
    let op = VectorProjectFilterCartridge::new(cfg.clone())
        .map_err(|e| PlanError::SqlCompile(e.to_string()))?;
    let (reads, writes) = op.resolved_columns();
    let payload = serde_json::to_vec(&cfg)
        .map_err(|e| PlanError::SqlCompile(format!("config serialization failed: {e}")))?;
    let eff_reads = if cfg.pruned_columns.is_empty() { reads } else { cfg.pruned_columns.clone() };
    let eff_writes = if cfg.projections.is_empty() { writes } else { cfg.projections.iter().map(|p| p.alias.clone()).collect() };
    dag.push_node("vector_project_filter", eff_reads, eff_writes, true, payload);
    Ok(())
}

pub(crate) fn conjoin(preds: Vec<DlqSafeExpr>) -> Option<DlqSafeExpr> {
    preds.into_iter().reduce(|a, b| DlqSafeExpr::Binary {
        left: Box::new(a), op: BinaryOp::And, right: Box::new(b),
    })
}

pub(crate) fn unwrap_aliases(mut plan: &LogicalPlan) -> &LogicalPlan {
    while let LogicalPlan::SubqueryAlias(a) = plan {
        plan = &a.input;
    }
    plan
}

fn contains_plan_kind(plan: &LogicalPlan, kind: u8) -> bool {
    match plan {
        LogicalPlan::Join(_) if kind == 0 => true,
        LogicalPlan::Aggregate(_) if kind == 1 => true,
        LogicalPlan::Window(_) if kind == 2 => true,
        LogicalPlan::Projection(p) => contains_plan_kind(&p.input, kind),
        LogicalPlan::Filter(f) => contains_plan_kind(&f.input, kind),
        LogicalPlan::SubqueryAlias(a) => contains_plan_kind(&a.input, kind),
        _ => false,
    }
}

/// Top-level dispatcher lowering an optimized DataFusion [`LogicalPlan`] into a linear [`PipelineTopology`].
pub(crate) fn lower_plan_to_topology(
    compiler: &SqlCompiler,
    plan: &LogicalPlan,
    asof: Option<&ValidatedAsOfSpec>,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    if contains_plan_kind(plan, 0) {
        return lower_join_plan(compiler, plan, asof, pipeline_id, pipeline_name, schema_version);
    }
    if asof.is_some() {
        return Err(PlanError::SqlCompile("AS OF JOIN expected a 2-table Join logical plan".into()));
    }
    if contains_plan_kind(plan, 1) {
        return lower_window_agg_plan(plan, pipeline_id, pipeline_name, schema_version);
    }
    if contains_plan_kind(plan, 2) {
        return lower_row_number_plan(plan, pipeline_id, pipeline_name, schema_version);
    }
    lower_stateless_select(plan, pipeline_id, pipeline_name, schema_version)
}

#[derive(Default)]
pub(crate) struct ScanBranch {
    pub(crate) table_name: String,
    pub(crate) alias: String,
    pub(crate) schema: Option<SchemaRef>,
    pub(crate) pruned_columns: BTreeSet<String>,
    pub(crate) scan_ordered: Vec<String>,
    pub(crate) predicates: Vec<DlqSafeExpr>,
    pub(crate) projections: Option<Vec<NamedExpr>>,
}

pub(crate) fn extract_scan_branch(plan: &LogicalPlan, out: &mut ScanBranch) -> Result<(), PlanError> {
    match plan {
        LogicalPlan::SubqueryAlias(a) => {
            if out.alias.is_empty() { out.alias = a.alias.table().to_ascii_lowercase(); }
            extract_scan_branch(&a.input, out)
        }
        LogicalPlan::Projection(proj) => {
            if out.projections.is_some() || !out.predicates.is_empty() {
                return Err(PlanError::SqlCompile("nested projections / subqueries are not supported".into()));
            }
            let mut projs = Vec::with_capacity(proj.expr.len());
            for e in &proj.expr {
                let alias = expr_output_alias(e);
                let lowered = from_df_expr(e).map_err(|er| PlanError::SqlCompile(er.to_string()))?;
                projs.push(NamedExpr { expr: lowered, alias });
            }
            out.projections = Some(projs);
            extract_scan_branch(&proj.input, out)
        }
        LogicalPlan::Filter(f) => {
            let p = from_df_expr(&f.predicate).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
            p.referenced_columns(&mut out.pruned_columns);
            out.predicates.push(p);
            extract_scan_branch(&f.input, out)
        }
        LogicalPlan::TableScan(scan) => {
            out.table_name = scan.table_name.table().to_string();
            if out.alias.is_empty() { out.alias = out.table_name.to_ascii_lowercase(); }
            let schema = scan.source.schema();
            out.schema = Some(Arc::clone(&schema));
            if let Some(ref indices) = scan.projection {
                for &idx in indices {
                    let f = schema.fields().get(idx).ok_or_else(|| {
                        PlanError::SqlCompile(format!("table scan projection index {idx} out of bounds"))
                    })?;
                    out.scan_ordered.push(f.name().clone());
                    out.pruned_columns.insert(f.name().clone());
                }
            } else {
                for f in schema.fields() {
                    out.scan_ordered.push(f.name().clone());
                    out.pruned_columns.insert(f.name().clone());
                }
            }
            for pushed in &scan.filters {
                let p = from_df_expr(pushed).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
                p.referenced_columns(&mut out.pruned_columns);
                out.predicates.push(p);
            }
            Ok(())
        }
        other => Err(PlanError::SqlCompile(format!("unsupported SQL logical plan construct: {}", other.display()))),
    }
}

pub(crate) fn expr_output_alias(expr: &DfExpr) -> String {
    match expr {
        DfExpr::Alias(a) => a.name.clone(),
        DfExpr::Column(c) => c.name.clone(),
        other => other.schema_name().to_string(),
    }
}

fn lower_stateless_select(
    plan: &LogicalPlan,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut br = ScanBranch::default();
    extract_scan_branch(plan, &mut br)?;
    let projections = br.projections.unwrap_or_else(|| {
        br.scan_ordered
            .iter()
            .map(|c| NamedExpr { expr: DlqSafeExpr::Column(c.clone()), alias: c.clone() })
            .collect()
    });
    let mut dag = LinearDagBuilder::new();
    push_vpf_node(&mut dag, VectorProjectFilterConfig {
        pruned_columns: br.pruned_columns.into_iter().collect(),
        predicate: conjoin(br.predicates),
        projections,
        table_id_filter: None,
    })?;
    Ok(dag.finish(pipeline_id, pipeline_name, schema_version))
}

fn format_canonical_type(dt: &DataType) -> Result<String, PlanError> {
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
        DataType::Timestamp(_, None) => "Timestamp(Microsecond)".into(),
        DataType::Timestamp(_, Some(_)) => "Timestamptz".into(),
        DataType::Decimal128(p, s) => format!("Decimal128({p}, {s})"),
        other => return Err(PlanError::SqlCompile(format!("unsupported stream_join right column type {other:?}"))),
    })
}

fn lower_join_plan(
    compiler: &SqlCompiler,
    plan: &LogicalPlan,
    asof: Option<&ValidatedAsOfSpec>,
    pipeline_id: u32,
    pipeline_name: String,
    schema_version: u32,
) -> Result<PipelineTopology, PlanError> {
    let mut post_projs: Option<&[DfExpr]> = None;
    let mut post_filters: Vec<&DfExpr> = Vec::new();
    let mut cur = plan;
    loop {
        match cur {
            LogicalPlan::Projection(p) => { post_projs = Some(&p.expr); cur = &p.input; }
            LogicalPlan::Filter(f) => { post_filters.push(&f.predicate); cur = &f.input; }
            LogicalPlan::SubqueryAlias(a) => { cur = &a.input; }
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

    let (mut left_br, mut right_br) = (ScanBranch::default(), ScanBranch::default());
    extract_scan_branch(&join.left, &mut left_br)?;
    extract_scan_branch(&join.right, &mut right_br)?;

    let left_tid = compiler.resolved_table_id(&left_br.table_name);
    let right_tid = compiler.resolved_table_id(&right_br.table_name);
    let prefix = "right_";
    let right_alias_lc = right_br.alias.to_ascii_lowercase();
    let right_table_lc = right_br.table_name.to_ascii_lowercase();
    let left_schema = left_br.schema.as_ref().expect("left schema");
    let right_schema = right_br.schema.as_ref().expect("right schema");

    let (key_columns, join_residuals) = crate::sql_window::extract_join_keys_and_residuals(
        join,
        &right_alias_lc,
        &right_table_lc,
        left_schema,
        right_schema,
        asof.map(|a| a.timestamp_column.as_str()),
    )?;

    let map_col = |c: &Column| -> Result<String, PlanError> {
        let is_right = match &c.relation {
            Some(rel) => { let r_lc = rel.table().to_ascii_lowercase(); r_lc == right_alias_lc || r_lc == right_table_lc }
            None => left_schema.index_of(&c.name).is_err() && right_schema.index_of(&c.name).is_ok(),
        };
        Ok(if is_right { format!("{prefix}{}", c.name) } else { c.name.clone() })
    };

    let mut post_pred_exprs = Vec::new();
    for f in post_filters.into_iter().chain(join_residuals) {
        post_pred_exprs.push(from_df_expr_with_col_map(f, &map_col).map_err(|e| PlanError::SqlCompile(e.to_string()))?);
    }
    let mut final_projs = Vec::new();
    if let Some(exprs) = post_projs {
        for e in exprs {
            final_projs.push(NamedExpr {
                expr: from_df_expr_with_col_map(e, &map_col).map_err(|er| PlanError::SqlCompile(er.to_string()))?,
                alias: expr_output_alias(e),
            });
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
            matched_ts_column: Some(format!("{prefix}{}", asof_spec.timestamp_column)),
            max_lookback: asof_spec.max_lookback, max_history_per_key: 4096,
            right_table_id: Some(right_tid), side_column: None, right_side_value: None,
        };
        let op = CausalAsOfJoinCartridge::new(cfg.clone()).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        let (r, w) = op.resolved_columns();
        let payload = serde_json::to_vec(&cfg).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        dag.push_node("causal_asof_join", r, w, false, payload);
    } else {
        let right_val_cols: Vec<String> = right_schema.fields().iter().map(|f| f.name().clone()).collect();
        let right_val_types: Vec<String> = right_schema.fields().iter().map(|f| format_canonical_type(f.data_type())).collect::<Result<_, _>>()?;
        let left_pks = compiler.resolved_pk_columns(&left_br.table_name, &key_columns);
        let right_pks = compiler.resolved_pk_columns(&right_br.table_name, &key_columns);
        let cfg = StreamJoinConfig {
            key_columns, left_pk_columns: left_pks, right_pk_columns: right_pks,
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
