//! Feature-gated (`sql-compiler`) ANSI SQL pipeline compiler.
//!
//! Uses `datafusion-sql` and `datafusion-optimizer` (column pruning + predicate pushdown)
//! strictly at compile time without pulling in DataFusion's pull-based `ExecutionPlan` runtime.
//! Supports stateless `SELECT` plus stateful `INNER/LEFT JOIN`, causal `AS OF JOIN`,
//! `TUMBLE`/`HOP` event-time window `GROUP BY`, and `ROW_NUMBER() = 1` deduplication (NO custom DDL).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion_optimizer::optimize_projections::OptimizeProjections;
use datafusion_optimizer::push_down_filter::PushDownFilter;
use datafusion_optimizer::{Optimizer, OptimizerContext, OptimizerRule};
use datafusion_sql::planner::SqlToRel;
use datafusion_sql::sqlparser::ast::{Expr as SqlExpr, Ident, SelectItem, SetExpr, Statement};
use datafusion_sql::sqlparser::dialect::GenericDialect;
use datafusion_sql::sqlparser::parser::Parser;

use crate::error::PlanError;
use crate::proto::PipelineTopology;
use crate::sql_asof::{extract_and_validate_asof_ast, preprocess_asof_sql};
use crate::sql_stateful::lower_plan_to_topology;
use crate::sql_stubs::InMemoryContextProvider;
use crate::sql_validate::{
    collect_used_sql_idents, disambiguate_wildcard_rn_dedup, rewrite_qualify_if_present,
};

/// Compile-time ANSI SQL compiler targeting DeltaRing's linear `PipelineTopology` Protobuf DAG.
#[derive(Clone, Debug, Default)]
pub struct SqlCompiler {
    tables: BTreeMap<String, SchemaRef>,
    table_ids: BTreeMap<String, u32>,
    table_pks: BTreeMap<String, Vec<String>>,
}

impl SqlCompiler {
    /// Creates an empty SQL compiler with no registered tables.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table schema under `name` (stored deterministically in a `BTreeMap`).
    pub fn register_table(&mut self, name: impl Into<String>, schema: SchemaRef) -> &mut Self {
        self.tables.insert(name.into(), schema);
        self
    }

    /// Registers a table schema with an explicit deterministic `table_id` for multi-table joins.
    pub fn register_table_with_id(
        &mut self,
        name: impl Into<String>,
        table_id: u32,
        schema: SchemaRef,
    ) -> &mut Self {
        let key = name.into();
        self.tables.insert(key.clone(), schema);
        self.table_ids.insert(key, table_id);
        self
    }

    /// Registers a table schema with explicit `table_id` and primary-key columns for `StreamJoin`.
    pub fn register_table_with_pk(
        &mut self,
        name: impl Into<String>,
        table_id: u32,
        schema: SchemaRef,
        pk_columns: Vec<String>,
    ) -> &mut Self {
        let key = name.into();
        self.tables.insert(key.clone(), schema);
        self.table_ids.insert(key.clone(), table_id);
        if !pk_columns.is_empty() {
            self.table_pks.insert(key, pk_columns);
        }
        self
    }

    pub(crate) fn table_schema(&self, name: &str) -> Option<&SchemaRef> {
        self.tables
            .get(name)
            .or_else(|| self.tables.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
    }

    /// Returns the explicit `table_id` or deterministic 1-based `BTreeMap` registration ordinal.
    pub fn resolved_table_id(&self, name: &str) -> u32 {
        if let Some(&id) = self
            .table_ids
            .get(name)
            .or_else(|| self.table_ids.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
        {
            return id;
        }
        for (idx, k) in self.tables.keys().enumerate() {
            if k.eq_ignore_ascii_case(name) {
                return (idx as u32) + 1;
            }
        }
        1
    }

    pub(crate) fn resolved_pk_columns(&self, name: &str, fallback_keys: &[String]) -> Vec<String> {
        if let Some(pks) = self
            .table_pks
            .get(name)
            .or_else(|| self.table_pks.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
        {
            return pks.clone();
        }
        if let Some(schema) = self.table_schema(name) {
            if schema.index_of("id").is_ok() {
                return vec!["id".to_string()];
            }
            if let Some(first) = schema.fields().first() {
                if !fallback_keys.contains(first.name()) {
                    return vec![first.name().clone()];
                }
            }
        }
        fallback_keys.to_vec()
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
        let (norm_sql, is_asof) = preprocess_asof_sql(sql);
        let mut statements = Parser::parse_sql(&GenericDialect {}, &norm_sql)
            .map_err(|e| PlanError::SqlCompile(format!("SQL parse error: {e}")))?;
        if statements.len() != 1 {
            return Err(PlanError::SqlCompile(format!(
                "expected exactly 1 SQL statement, got {}",
                statements.len()
            )));
        }
        let mut stmt = statements.remove(0);
        if !matches!(stmt, Statement::Query(_)) {
            return Err(PlanError::SqlCompile(
                "only SELECT query statements are supported".to_string(),
            ));
        }

        let asof_spec = if is_asof {
            Some(extract_and_validate_asof_ast(&mut stmt)?)
        } else {
            None
        };
        let mut used = collect_used_sql_idents(&self.tables, &stmt);
        stmt = rewrite_qualify_if_present(stmt, &used)?;
        used = collect_used_sql_idents(&self.tables, &stmt);
        disambiguate_wildcard_rn_dedup(&mut stmt, &used);
        let wildcard_explicit_aliases = outer_wildcard_explicit_aliases(&stmt);

        let provider = InMemoryContextProvider::new(&self.tables);
        let sql_to_rel = SqlToRel::new(&provider);
        let raw_plan = sql_to_rel
            .sql_statement_to_plan(stmt)
            .map_err(|e| PlanError::SqlCompile(format!("SQL logical planning failed: {e}")))?;

        // Skip PushDownFilter for AS OF JOIN: pushing right-side WHERE predicates below ASOF
        // corrupts causal lookback (matching stale quotes) and rewrites LEFT JOIN -> INNER JOIN.
        let rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> = if asof_spec.is_some() {
            vec![Arc::new(OptimizeProjections::new())]
        } else {
            vec![
                Arc::new(PushDownFilter::new()),
                Arc::new(OptimizeProjections::new()),
            ]
        };
        let optimizer = Optimizer::with_rules(rules);
        let opt_ctx = OptimizerContext::new();
        let optimized = optimizer
            .optimize(raw_plan, &opt_ctx, |_plan, _rule| {})
            .map_err(|e| PlanError::SqlCompile(format!("logical optimization failed: {e}")))?;

        lower_plan_to_topology(
            self,
            &optimized,
            asof_spec.as_ref(),
            wildcard_explicit_aliases.as_ref(),
            pipeline_id,
            pipeline_name.into(),
            schema_version,
        )
    }
}

pub(crate) fn sql_ident_key(id: &Ident) -> String {
    if id.quote_style.is_some() { id.value.clone() } else { id.value.to_ascii_lowercase() }
}

/// Returns `Some(explicit_aliases)` when the top-level `SELECT` contains `*` or `q.*`,
/// recording every explicitly named projection item written alongside the wildcard so
/// wildcard-expanded `rn` (including optimizer-folded `win_col AS rn`) is stripped without
/// dropping explicit `rn AS rank_one` or `1 AS rn`.
fn outer_wildcard_explicit_aliases(stmt: &Statement) -> Option<BTreeSet<String>> {
    let Statement::Query(q) = stmt else { return None; };
    let SetExpr::Select(sel) = q.body.as_ref() else { return None; };
    let has_wc = sel.projection.iter().any(|item| {
        matches!(item, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _))
    });
    if !has_wc { return None; }
    let mut explicit = BTreeSet::new();
    for item in &sel.projection {
        match item {
            SelectItem::ExprWithAlias { alias, .. } => { explicit.insert(sql_ident_key(alias)); }
            SelectItem::UnnamedExpr(SqlExpr::Identifier(id)) => { explicit.insert(sql_ident_key(id)); }
            SelectItem::UnnamedExpr(SqlExpr::CompoundIdentifier(parts)) => {
                if let Some(last) = parts.last() { explicit.insert(sql_ident_key(last)); }
            }
            _ => {}
        }
    }
    Some(explicit)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::expr::{BinaryOp, DlqSafeExpr, LiteralValue, VectorProjectFilterConfig};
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
        let topo1 = compiler.compile_sql(7, "tick_sql_v1", 2, sql).expect("compile sql");
        let topo2 = compiler.compile_sql(7, "tick_sql_v1", 2, sql).expect("compile sql det");
        assert_eq!(encode_topology(&topo1), encode_topology(&topo2));

        let decoded = decode_topology(&encode_topology(&topo1)).expect("decode");
        assert_eq!(decoded, topo1);
        assert_eq!(decoded.nodes.len(), 1);
        let node = &decoded.nodes[0];
        assert_eq!(node.operator_kind, "vector_project_filter");
        let contract = node.contract.as_ref().expect("contract");
        assert_eq!(contract.read_columns, vec!["price", "symbol", "volume"]);
        assert_eq!(contract.write_columns, vec!["symbol", "unit_px"]);

        let cfg: VectorProjectFilterConfig = serde_json::from_slice(&node.config_payload).expect("cfg");
        let pred = cfg.predicate.expect("pred");
        let mut pred_cols = BTreeSet::new();
        pred.referenced_columns(&mut pred_cols);
        assert_eq!(pred_cols.into_iter().collect::<Vec<_>>(), vec!["symbol", "volume"]);
        let expected = DlqSafeExpr::Binary {
            left: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("volume".into())),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
            }),
            op: BinaryOp::And,
            right: Box::new(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("symbol".into())),
                op: BinaryOp::NotEq,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Utf8("BAD".into()))),
            }),
        };
        assert_eq!(pred, expected);
    }

    #[test]
    fn sql_compiler_rejects_unsupported_clauses_and_ddl() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("a", ticks_schema());
        compiler.register_table("b", ticks_schema());

        let full_join = compiler
            .compile_sql(1, "fj", 1, "SELECT a.symbol FROM a FULL OUTER JOIN b ON a.id = b.id")
            .expect_err("FULL OUTER JOIN must be rejected");
        assert!(matches!(full_join, PlanError::SqlCompile(_)));

        let ddl_err = compiler
            .compile_sql(1, "ddl", 1, "DROP TABLE a")
            .expect_err("DDL must be rejected");
        assert!(matches!(ddl_err, PlanError::SqlCompile(_)));

        let agg_err = compiler
            .compile_sql(1, "agg", 1, "SELECT symbol FROM a GROUP BY symbol")
            .expect_err("non-window GROUP BY must be rejected");
        assert!(matches!(agg_err, PlanError::SqlCompile(_)));

        let subquery_err = compiler
            .compile_sql(1, "subquery", 1, "SELECT x * 2.0 AS y FROM (SELECT price + 1.0 AS x FROM a) t")
            .expect_err("nested projection must be rejected");
        assert!(matches!(subquery_err, PlanError::SqlCompile(_)));
    }

    #[test]
    fn sql_compiler_select_star_and_case_insensitive_lookup() {
        let mut compiler = SqlCompiler::new();
        compiler.register_table("MarketTicks", ticks_schema());

        let topo = compiler
            .compile_sql(8, "select_star", 1, "SELECT * FROM marketticks WHERE volume > 0.0")
            .expect("compile SELECT *");
        let contract = topo.nodes[0].contract.as_ref().expect("contract");
        assert_eq!(contract.write_columns, vec!["id", "symbol", "price", "volume", "unused_a", "unused_b"]);

        let upper = compiler
            .compile_sql(8, "select_star", 1, "SELECT * FROM MARKETTICKS WHERE volume > 0.0")
            .expect("compile uppercase");
        assert_eq!(encode_topology(&topo), encode_topology(&upper));
    }
}
