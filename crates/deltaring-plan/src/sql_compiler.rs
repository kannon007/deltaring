//! Feature-gated (`sql-compiler`) ANSI SQL pipeline compiler.
//!
//! Uses `datafusion-sql` and `datafusion-optimizer` (column pruning + predicate pushdown)
//! strictly at compile time without pulling in DataFusion's pull-based `ExecutionPlan` runtime.
//! All symbol tables and column sets use `BTreeMap`/`BTreeSet` for bit-exact Protobuf output.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::{DataType, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{DataFusionError, TableReference};
use datafusion_expr::logical_plan::builder::LogicalTableSource;
use datafusion_expr::{
    AggregateUDF, Expr as DfExpr, HigherOrderUDF, LogicalPlan, ScalarUDF, TableSource, WindowUDF,
};
use datafusion_optimizer::optimize_projections::OptimizeProjections;
use datafusion_optimizer::push_down_filter::PushDownFilter;
use datafusion_optimizer::{Optimizer, OptimizerContext};
use datafusion_sql::planner::{ContextProvider, SqlToRel};
use datafusion_sql::sqlparser::ast::Statement;
use datafusion_sql::sqlparser::dialect::GenericDialect;
use datafusion_sql::sqlparser::parser::Parser;

use crate::error::PlanError;
use crate::expr::{BinaryOp, DlqSafeExpr, NamedExpr, VectorProjectFilterConfig};
use crate::proto::{CartridgeSpec, OperatorNode, PipelineTopology};

/// Compile-time ANSI SQL compiler targeting DeltaRing's `PipelineTopology` Protobuf DAG.
#[derive(Clone, Debug, Default)]
pub struct SqlCompiler {
    tables: BTreeMap<String, SchemaRef>,
}

impl SqlCompiler {
    /// Creates an empty SQL compiler with no registered tables.
    pub fn new() -> Self {
        Self {
            tables: BTreeMap::new(),
        }
    }

    /// Registers a table schema under `name` (stored deterministically in a `BTreeMap`).
    pub fn register_table(&mut self, name: impl Into<String>, schema: SchemaRef) -> &mut Self {
        self.tables.insert(name.into(), schema);
        self
    }

    /// Parses a single ANSI SQL `SELECT` statement, runs DataFusion logical optimization
    /// (`PushDownFilter` + `OptimizeProjections`), and emits a deterministic `PipelineTopology`.
    pub fn compile_sql(
        &self,
        pipeline_id: u32,
        pipeline_name: impl Into<String>,
        schema_version: u32,
        sql: &str,
    ) -> Result<PipelineTopology, PlanError> {
        let mut statements = Parser::parse_sql(&GenericDialect {}, sql)
            .map_err(|e| PlanError::SqlCompile(format!("SQL parse error: {e}")))?;
        if statements.len() != 1 {
            return Err(PlanError::SqlCompile(format!(
                "expected exactly 1 SQL statement, got {}",
                statements.len()
            )));
        }
        let stmt = statements.remove(0);
        if !matches!(stmt, Statement::Query(_)) {
            return Err(PlanError::SqlCompile(
                "only SELECT query statements are supported".to_string(),
            ));
        }

        let provider = InMemoryContextProvider::new(&self.tables);
        let sql_to_rel = SqlToRel::new(&provider);
        let raw_plan = sql_to_rel
            .sql_statement_to_plan(stmt)
            .map_err(|e| PlanError::SqlCompile(format!("SQL logical planning failed: {e}")))?;

        let optimizer = Optimizer::with_rules(vec![
            Arc::new(PushDownFilter::new()),
            Arc::new(OptimizeProjections::new()),
        ]);
        let opt_ctx = OptimizerContext::new();
        let optimized = optimizer
            .optimize(raw_plan, &opt_ctx, |_plan, _rule| {})
            .map_err(|e| PlanError::SqlCompile(format!("logical optimization failed: {e}")))?;

        let mut acc = LoweringAcc::default();
        lower_logical_plan(&optimized, &mut acc)?;

        let pruned_columns: Vec<String> = acc.pruned_columns.into_iter().collect();
        let predicate = acc.predicates.into_iter().reduce(|acc_expr, next| {
            DlqSafeExpr::Binary {
                left: Box::new(acc_expr),
                op: BinaryOp::And,
                right: Box::new(next),
            }
        });

        let projections = match acc.projections {
            Some(projs) => projs,
            None => acc
                .scan_columns_ordered
                .iter()
                .map(|c| NamedExpr {
                    expr: DlqSafeExpr::Column(c.clone()),
                    alias: c.clone(),
                })
                .collect(),
        };

        let write_columns: Vec<String> = projections.iter().map(|p| p.alias.clone()).collect();
        let config = VectorProjectFilterConfig {
            pruned_columns: pruned_columns.clone(),
            predicate,
            projections,
        };
        crate::stdlib_sync::VectorProjectFilterCartridge::new(config.clone())
            .map_err(|e| PlanError::SqlCompile(e.to_string()))?;
        let config_payload = serde_json::to_vec(&config)
            .map_err(|e| PlanError::SqlCompile(format!("config serialization failed: {e}")))?;

        Ok(PipelineTopology {
            pipeline_id,
            name: pipeline_name.into(),
            schema_version,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: "vector_project_filter".to_string(),
                contract: Some(CartridgeSpec {
                    name: "vector_project_filter".to_string(),
                    read_columns: pruned_columns,
                    write_columns,
                    is_associative: true,
                    is_deterministic: true,
                }),
                config_payload,
                wasm_module: None,
            }],
            edges: vec![],
        })
    }
}

#[derive(Default)]
struct LoweringAcc {
    pruned_columns: BTreeSet<String>,
    scan_columns_ordered: Vec<String>,
    predicates: Vec<DlqSafeExpr>,
    projections: Option<Vec<NamedExpr>>,
}

fn lower_logical_plan(plan: &LogicalPlan, acc: &mut LoweringAcc) -> Result<(), PlanError> {
    match plan {
        LogicalPlan::Projection(proj) => {
            if acc.projections.is_some() || !acc.predicates.is_empty() {
                return Err(PlanError::SqlCompile(
                    "nested projections / subqueries are not supported".to_string(),
                ));
            }
            let mut out = Vec::with_capacity(proj.expr.len());
            for expr in &proj.expr {
                let alias = match expr {
                    DfExpr::Alias(a) => a.name.clone(),
                    DfExpr::Column(c) => c.name.clone(),
                    other => other.schema_name().to_string(),
                };
                let lowered = DlqSafeExpr::from_df_expr(expr)
                    .map_err(|e| PlanError::SqlCompile(e.to_string()))?;
                out.push(NamedExpr { expr: lowered, alias });
            }
            acc.projections = Some(out);
            lower_logical_plan(&proj.input, acc)
        }
        LogicalPlan::Filter(filter) => {
            let pred = DlqSafeExpr::from_df_expr(&filter.predicate)
                .map_err(|e| PlanError::SqlCompile(e.to_string()))?;
            acc.predicates.push(pred);
            lower_logical_plan(&filter.input, acc)
        }
        LogicalPlan::SubqueryAlias(alias) => lower_logical_plan(&alias.input, acc),
        LogicalPlan::TableScan(scan) => {
            let schema = scan.source.schema();
            if let Some(ref indices) = scan.projection {
                for &idx in indices {
                    let field = schema.fields().get(idx).ok_or_else(|| {
                        PlanError::SqlCompile(format!(
                            "table scan projection index {idx} out of bounds"
                        ))
                    })?;
                    let col_name = field.name().clone();
                    acc.scan_columns_ordered.push(col_name.clone());
                    acc.pruned_columns.insert(col_name);
                }
            } else {
                for field in schema.fields() {
                    let col_name = field.name().clone();
                    acc.scan_columns_ordered.push(col_name.clone());
                    acc.pruned_columns.insert(col_name);
                }
            }

            for pushed in &scan.filters {
                let pred = DlqSafeExpr::from_df_expr(pushed)
                    .map_err(|e| PlanError::SqlCompile(e.to_string()))?;
                pred.referenced_columns(&mut acc.pruned_columns);
                acc.predicates.push(pred);
            }
            Ok(())
        }
        other => Err(PlanError::SqlCompile(format!(
            "unsupported SQL logical plan construct: {}",
            other.display()
        ))),
    }
}

struct InMemoryContextProvider<'a> {
    tables: &'a BTreeMap<String, SchemaRef>,
    options: ConfigOptions,
}

impl<'a> InMemoryContextProvider<'a> {
    fn new(tables: &'a BTreeMap<String, SchemaRef>) -> Self {
        Self {
            tables,
            options: ConfigOptions::default(),
        }
    }
}

impl ContextProvider for InMemoryContextProvider<'_> {
    fn get_table_source(
        &self,
        name: TableReference,
    ) -> datafusion_common::Result<Arc<dyn TableSource>> {
        let table_name = name.table();
        let schema = self
            .tables
            .get(table_name)
            .or_else(|| {
                self.tables
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(table_name))
                    .map(|(_, v)| v)
            })
            .ok_or_else(|| {
                DataFusionError::Plan(format!("table '{table_name}' is not registered"))
            })?;
        Ok(Arc::new(LogicalTableSource::new(Arc::clone(schema))))
    }

    fn get_function_meta(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
        None
    }

    fn get_aggregate_meta(&self, _name: &str) -> Option<Arc<AggregateUDF>> {
        None
    }

    fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
        None
    }

    fn get_higher_order_meta(&self, _name: &str) -> Option<Arc<HigherOrderUDF>> {
        None
    }

    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
        None
    }

    fn options(&self) -> &ConfigOptions {
        &self.options
    }

    fn udf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udaf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn udwf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn higher_order_function_names(&self) -> Vec<String> {
        Vec::new()
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::expr::LiteralValue;
    use crate::proto::{decode_topology, encode_topology};

    fn ticks_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("price", DataType::Float64, false),
            Field::new("volume", DataType::Float64, false),
            Field::new("unused_a", DataType::Utf8View, true),
            Field::new("unused_b", DataType::Int64, true),
        ]))
    }

    #[test]
    fn sql_compiler_prunes_columns_pushes_predicates_and_emits_deterministic_protobuf() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("ticks", ticks_schema());

        let sql = "SELECT symbol, price / volume AS unit_px FROM ticks WHERE volume > 0.0 AND symbol != 'BAD'";
        let topo1 = compiler
            .compile_sql(7, "tick_sql_v1", 2, sql)
            .expect("compile sql");
        let topo2 = compiler
            .compile_sql(7, "tick_sql_v1", 2, sql)
            .expect("compile sql deterministically");

        let wire1 = encode_topology(&topo1);
        let wire2 = encode_topology(&topo2);
        assert_eq!(wire1, wire2, "repeated compilation must produce bit-exact protobuf bytes");

        let decoded = decode_topology(&wire1).expect("decode topology");
        assert_eq!(decoded, topo1);
        assert_eq!(decoded.nodes.len(), 1);

        let node = &decoded.nodes[0];
        assert_eq!(node.operator_kind, "vector_project_filter");
        let contract = node.contract.as_ref().expect("contract present");
        assert_eq!(
            contract.read_columns,
            vec!["price".to_string(), "symbol".to_string(), "volume".to_string()],
            "column pruning must exclude id, unused_a, unused_b"
        );
        assert_eq!(
            contract.write_columns,
            vec!["symbol".to_string(), "unit_px".to_string()]
        );

        let cfg: VectorProjectFilterConfig =
            serde_json::from_slice(&node.config_payload).expect("valid config json");
        assert_eq!(cfg.pruned_columns, contract.read_columns);
        let pred = cfg.predicate.expect("predicate must be pushed down and preserved");
        let mut pred_cols = BTreeSet::new();
        pred.referenced_columns(&mut pred_cols);
        assert_eq!(
            pred_cols.into_iter().collect::<Vec<_>>(),
            vec!["symbol".to_string(), "volume".to_string()]
        );
        // Verify string literal was lowered cleanly from ScalarValue::Utf8 -> LiteralValue::Utf8
        let expected_pred = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("volume".to_string())),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
            }),
            op: BinaryOp::And,
            right: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("symbol".to_string())),
                op: BinaryOp::NotEq,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Utf8("BAD".to_string()))),
            }),
        };
        assert_eq!(pred, expected_pred);
    }

    #[test]
    fn sql_compiler_rejects_unsupported_clauses_and_ddl() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("a", ticks_schema());
        compiler.register_table("b", ticks_schema());

        let join_err = compiler
            .compile_sql(1, "join", 1, "SELECT a.symbol FROM a JOIN b ON a.id = b.id")
            .expect_err("JOIN must be rejected");
        assert!(matches!(join_err, PlanError::SqlCompile(_)));

        let ddl_err = compiler
            .compile_sql(1, "ddl", 1, "DROP TABLE a")
            .expect_err("DDL must be rejected");
        assert!(matches!(ddl_err, PlanError::SqlCompile(_)));

        let agg_err = compiler
            .compile_sql(1, "agg", 1, "SELECT symbol FROM a GROUP BY symbol")
            .expect_err("GROUP BY must be rejected");
        assert!(matches!(agg_err, PlanError::SqlCompile(_)));

        let subquery_err = compiler
            .compile_sql(
                1,
                "subquery",
                1,
                "SELECT x * 2.0 AS y FROM (SELECT price + 1.0 AS x FROM a) t",
            )
            .expect_err("derived-table subquery with nested projection must be rejected");
        assert!(matches!(subquery_err, PlanError::SqlCompile(_)));

        let cte_err = compiler
            .compile_sql(
                1,
                "cte",
                1,
                "WITH t AS (SELECT price + 1.0 AS x FROM a) SELECT x AS y FROM t",
            )
            .expect_err("CTE with nested projection must be rejected");
        assert!(matches!(cte_err, PlanError::SqlCompile(_)));
    }

    #[test]
    fn sql_compiler_select_star_preserves_table_column_order() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("ticks", ticks_schema());

        let topo = compiler
            .compile_sql(8, "select_star", 1, "SELECT * FROM ticks WHERE volume > 0.0")
            .expect("compile SELECT *");
        let node = &topo.nodes[0];
        let contract = node.contract.as_ref().expect("contract present");
        assert_eq!(
            contract.write_columns,
            vec![
                "id".to_string(),
                "symbol".to_string(),
                "price".to_string(),
                "volume".to_string(),
                "unused_a".to_string(),
                "unused_b".to_string(),
            ],
            "SELECT * must preserve exact TableScan field order"
        );
        let cfg: VectorProjectFilterConfig =
            serde_json::from_slice(&node.config_payload).expect("valid config");
        let proj_aliases: Vec<&str> = cfg.projections.iter().map(|p| p.alias.as_str()).collect();
        assert_eq!(
            proj_aliases,
            vec!["id", "symbol", "price", "volume", "unused_a", "unused_b"]
        );
    }

    #[test]
    fn sql_compiler_supports_case_insensitive_table_lookup() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("MarketTicks", ticks_schema());

        let topo_lower = compiler
            .compile_sql(9, "ci_lower", 1, "SELECT symbol FROM marketticks WHERE volume > 1.0")
            .expect("lowercase lookup must match MarketTicks");
        let topo_upper = compiler
            .compile_sql(9, "ci_lower", 1, "SELECT symbol FROM MARKETTICKS WHERE volume > 1.0")
            .expect("uppercase lookup must match MarketTicks");

        assert_eq!(encode_topology(&topo_lower), encode_topology(&topo_upper));
    }
}
