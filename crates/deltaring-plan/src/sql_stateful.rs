//! Stateful SQL LogicalPlan Lowering Dispatcher (`SELECT`, `INNER/LEFT JOIN`, `AS OF JOIN`,
//! `TUMBLE`/`HOP`, `ROW_NUMBER() = 1`) targeting DeltaRing's linear `PipelineTopology` Protobuf DAG.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, deterministic `BTreeSet`.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::{Expr as DfExpr, LogicalPlan, Operator};

use crate::error::PlanError;
use crate::expr::{BinaryOp, DlqSafeExpr, NamedExpr, VectorProjectFilterConfig};
use crate::proto::{CartridgeSpec, ChannelEdge, OperatorNode, PartitionStrategy, PipelineTopology};
use crate::sql_asof::ValidatedAsOfSpec;
use crate::sql_compiler::SqlCompiler;
use crate::sql_expr_bridge::from_df_expr;
use crate::sql_join_lower::lower_join_plan;
use crate::sql_window::{lower_row_number_plan, lower_window_agg_plan};
use crate::stdlib_sync::VectorProjectFilterCartridge;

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
    wildcard_explicit_aliases: Option<&BTreeSet<String>>,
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
        return lower_row_number_plan(plan, wildcard_explicit_aliases, pipeline_id, pipeline_name, schema_version);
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

pub(crate) fn contains_window_bound_expr(expr: &DfExpr) -> bool {
    expr.exists(|node| {
        Ok(match node {
            DfExpr::ScalarFunction(sf) => matches!(
                sf.func.name().to_ascii_lowercase().as_str(),
                "tumble" | "hop" | "tumble_start" | "tumble_end" | "hop_start" | "hop_end"
            ),
            DfExpr::Column(c) => {
                let lc = c.name.to_ascii_lowercase();
                lc.starts_with("tumble_start(")
                    || lc.starts_with("hop_start(")
                    || lc.starts_with("tumble(")
                    || lc.starts_with("hop(")
                    || lc.starts_with("tumble_end(")
                    || lc.starts_with("hop_end(")
            }
            _ => false,
        })
    })
    .unwrap_or(false)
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

fn ingest_scan_pred<'a>(
    pred: &'a DfExpr,
    out: &mut ScanBranch,
    defer: &dyn Fn(&DfExpr) -> bool,
    deferred: &mut Vec<&'a DfExpr>,
) -> Result<(), PlanError> {
    let mut conjs = Vec::new();
    split_and_conjuncts(pred, &mut conjs);
    for conj in conjs {
        if defer(conj) {
            deferred.push(conj);
        } else {
            let p = from_df_expr(conj).map_err(|e| PlanError::SqlCompile(e.to_string()))?;
            p.referenced_columns(&mut out.pruned_columns);
            out.predicates.push(p);
        }
    }
    Ok(())
}

pub(crate) fn extract_scan_branch(plan: &LogicalPlan, out: &mut ScanBranch) -> Result<(), PlanError> {
    let mut ignored = Vec::new();
    extract_scan_branch_with_deferred(plan, out, &|_| false, &mut ignored)
}

pub(crate) fn extract_scan_branch_with_deferred<'a>(
    plan: &'a LogicalPlan,
    out: &mut ScanBranch,
    defer: &dyn Fn(&DfExpr) -> bool,
    deferred: &mut Vec<&'a DfExpr>,
) -> Result<(), PlanError> {
    match plan {
        LogicalPlan::SubqueryAlias(a) => {
            if out.alias.is_empty() { out.alias = a.alias.table().to_ascii_lowercase(); }
            extract_scan_branch_with_deferred(&a.input, out, defer, deferred)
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
            extract_scan_branch_with_deferred(&proj.input, out, defer, deferred)
        }
        LogicalPlan::Filter(f) => {
            ingest_scan_pred(&f.predicate, out, defer, deferred)?;
            extract_scan_branch_with_deferred(&f.input, out, defer, deferred)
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
                ingest_scan_pred(pushed, out, defer, deferred)?;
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
