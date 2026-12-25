//! `VectorProjectFilterCartridge` — DLQ-safe vectorized projection and predicate filter.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and batch-invariant
//! output schema nullability across stream (`batch=64`) and batch (`batch=16,384`) modes.
//! Evaluates predicates first and prunes unneeded columns BEFORE calling `filter_deltaring_batch`,
//! while caching schema-bound [`BoundExpr`]s and output `SchemaRef` across batches.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, VectorProjectFilterConfig};
use crate::expr_eval::{eval_bound_filter_mask, evaluate_bound_root};
use crate::expr_val::BoundExpr;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    filter_deltaring_batch, parse_strict_config, resolve_column_indices,
};

struct CachedProjectFilter {
    in_schema: SchemaRef,
    bound_predicate: Option<BoundExpr>,
    /// Columns required AFTER predicate evaluation; when shorter than `in_schema`, we project
    /// zero-copy onto `(pre_filter_schema, pre_filter_indices)` BEFORE `filter_deltaring_batch`.
    pre_filter_indices: Option<Vec<usize>>,
    pre_filter_schema: Option<SchemaRef>,
    /// Used when `projections.is_empty()` and `pruned_columns` is non-empty.
    pruned_indices: Option<Vec<usize>>,
    pruned_schema: Option<SchemaRef>,
    /// Projection expressions bound against `in_schema` (when no pre-filter projection ran).
    bound_projs_full: Vec<BoundExpr>,
    /// Projection expressions bound against `pre_filter_schema` (when pre-filter projection ran).
    bound_projs_pruned: Vec<BoundExpr>,
    proj_nullable: Vec<bool>,
    out_schema: Option<SchemaRef>,
}

/// Vectorized filter + projection cartridge evaluating schema-bound [`DlqSafeExpr`] trees.
pub struct VectorProjectFilterCartridge {
    config: VectorProjectFilterConfig,
    proj_needed_cols: Vec<String>,
    cache: Option<CachedProjectFilter>,
}

impl VectorProjectFilterCartridge {
    /// Validates and constructs a [`VectorProjectFilterCartridge`].
    pub fn new(config: VectorProjectFilterConfig) -> Result<Self, PlanError> {
        let mut pruned_set = BTreeSet::new();
        for col in &config.pruned_columns {
            if col.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "pruned_columns entry must be non-empty".to_string(),
                ));
            }
            if !pruned_set.insert(col.as_str()) {
                return Err(PlanError::ExprEval(format!(
                    "duplicate pruned column '{col}'"
                )));
            }
        }

        let mut seen_aliases = BTreeSet::new();
        let mut proj_refs = BTreeSet::new();
        for proj in &config.projections {
            if proj.alias.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "projection alias must be non-empty".to_string(),
                ));
            }
            if !seen_aliases.insert(proj.alias.as_str()) {
                return Err(PlanError::ExprEval(format!(
                    "duplicate projection alias '{}'",
                    proj.alias
                )));
            }
            proj.expr.referenced_columns(&mut proj_refs);
        }

        if !config.pruned_columns.is_empty() {
            let mut referenced = proj_refs.clone();
            if let Some(ref pred) = config.predicate {
                pred.referenced_columns(&mut referenced);
            }
            for col in &referenced {
                if !pruned_set.contains(col.as_str()) {
                    return Err(PlanError::ExprEval(format!(
                        "referenced column '{col}' is missing from pruned_columns"
                    )));
                }
            }
        }

        let proj_needed_cols = proj_refs.into_iter().collect();
        Ok(Self { config, proj_needed_cols, cache: None })
    }

    /// Returns deterministically sorted `(read_columns, write_columns)` derived from config.
    pub fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let read_columns: Vec<String> = if !self.config.pruned_columns.is_empty() {
            self.config
                .pruned_columns
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        } else {
            let mut refs = BTreeSet::new();
            if let Some(ref pred) = self.config.predicate {
                pred.referenced_columns(&mut refs);
            }
            for col in &self.proj_needed_cols {
                refs.insert(col.clone());
            }
            refs.into_iter().collect()
        };

        let write_columns: Vec<String> = if !self.config.projections.is_empty() {
            self.config
                .projections
                .iter()
                .map(|p| p.alias.clone())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        } else {
            self.config
                .pruned_columns
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        };

        (read_columns, write_columns)
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: VectorProjectFilterConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    fn ensure_cache<'a>(
        config: &VectorProjectFilterConfig,
        proj_needed_cols: &[String],
        slot: &'a mut Option<CachedProjectFilter>,
        in_schema: &SchemaRef,
    ) -> Result<&'a mut CachedProjectFilter, CoreError> {
        if slot.as_ref().is_some_and(|c| Arc::ptr_eq(&c.in_schema, in_schema)) {
            return Ok(slot.as_mut().expect("cached"));
        }
        let map_err = |e: PlanError| CoreError::Arrow(ArrowError::ComputeError(e.to_string()));
        let bound_predicate = config
            .predicate
            .as_ref()
            .map(|p| BoundExpr::bind(p, in_schema.as_ref()))
            .transpose()
            .map_err(map_err)?;

        let (pruned_indices, pruned_schema) =
            if config.projections.is_empty() && !config.pruned_columns.is_empty() {
                let idxs = resolve_column_indices(in_schema.as_ref(), &config.pruned_columns)?;
                let sch = Arc::new(project_schema(in_schema.as_ref(), &idxs));
                (Some(idxs), Some(sch))
            } else {
                (None, None)
            };

        let (pre_filter_indices, pre_filter_schema) = if !config.projections.is_empty() {
            let idxs = resolve_column_indices(in_schema.as_ref(), proj_needed_cols)?;
            if idxs.len() < in_schema.fields().len() {
                let sch = Arc::new(project_schema(in_schema.as_ref(), &idxs));
                (Some(idxs), Some(sch))
            } else {
                (None, None)
            }
        } else if let (Some(idxs), Some(sch)) = (&pruned_indices, &pruned_schema) {
            let identity = idxs.len() == in_schema.fields().len()
                && idxs.iter().enumerate().all(|(i, &idx)| i == idx);
            if !identity {
                (Some(idxs.clone()), Some(Arc::clone(sch)))
            } else {
                (None, None)
            }
        } else {
            (None, None)
        };

        let mut bound_projs_full = Vec::with_capacity(config.projections.len());
        let mut bound_projs_pruned = Vec::with_capacity(config.projections.len());
        let mut proj_nullable = Vec::with_capacity(config.projections.len());
        for proj in &config.projections {
            bound_projs_full.push(BoundExpr::bind(&proj.expr, in_schema.as_ref()).map_err(map_err)?);
            if let Some(ref ps) = pre_filter_schema {
                bound_projs_pruned.push(BoundExpr::bind(&proj.expr, ps.as_ref()).map_err(map_err)?);
            }
            let nullable = match &proj.expr {
                DlqSafeExpr::Column(name) => in_schema
                    .field_with_name(name)
                    .map_or(true, |f| f.is_nullable()),
                _ => true,
            };
            proj_nullable.push(nullable);
        }

        *slot = Some(CachedProjectFilter {
            in_schema: Arc::clone(in_schema),
            bound_predicate,
            pre_filter_indices,
            pre_filter_schema,
            pruned_indices,
            pruned_schema,
            bound_projs_full,
            bound_projs_pruned,
            proj_nullable,
            out_schema: None,
        });
        Ok(slot.as_mut().expect("just populated"))
    }
}

fn project_schema(schema: &Schema, indices: &[usize]) -> Schema {
    let fields: Vec<Arc<Field>> = indices.iter().map(|&i| Arc::clone(&schema.fields()[i])).collect();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

fn project_payload_zero_copy(
    payload: &RecordBatch,
    schema: &SchemaRef,
    indices: &[usize],
) -> Result<RecordBatch, CoreError> {
    let cols: Vec<ArrayRef> = indices.iter().map(|&i| Arc::clone(payload.column(i))).collect();
    let opts = RecordBatchOptions::new().with_row_count(Some(payload.num_rows()));
    Ok(RecordBatch::try_new_with_options(Arc::clone(schema), cols, &opts)?)
}

impl OperatorCartridge for VectorProjectFilterCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "vector_project_filter",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        Self::resolved_columns(self)
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if let Some(tid) = self.config.table_id_filter {
            if batch.envelope.table_id != tid {
                return Ok(batch);
            }
        }
        let src_schema = batch.payload.schema();
        let cache = Self::ensure_cache(&self.config, &self.proj_needed_cols, &mut self.cache, &src_schema)?;
        let mut pre_projected = false;

        if let Some(ref pred) = cache.bound_predicate {
            let (keep_mask, dropped_valid) = eval_bound_filter_mask(pred, &mut batch)
                .map_err(|e| CoreError::Arrow(ArrowError::ComputeError(e.to_string())))?;
            if dropped_valid > 0 {
                ctx.filtered_rows += dropped_valid;
                // Prune unneeded columns zero-copy BEFORE filtering so wide tables skip copying dead cols.
                if let (Some(ref idxs), Some(ref ps)) = (&cache.pre_filter_indices, &cache.pre_filter_schema) {
                    batch.payload = project_payload_zero_copy(&batch.payload, ps, idxs)?;
                    pre_projected = true;
                }
                batch = filter_deltaring_batch(&batch, &keep_mask)?;
            }
        }

        if self.config.projections.is_empty() {
            if pre_projected {
                return Ok(batch);
            }
            if let (Some(ref idxs), Some(ref ps)) = (&cache.pruned_indices, &cache.pruned_schema) {
                batch.payload = project_payload_zero_copy(&batch.payload, ps, idxs)?;
            }
            return Ok(batch);
        }

        let rows = batch.num_rows();
        let bound_projs = if pre_projected { &cache.bound_projs_pruned } else { &cache.bound_projs_full };
        let mut out_cols = Vec::with_capacity(bound_projs.len());

        for expr in bound_projs {
            let evaluated = evaluate_bound_root(expr, &mut batch)
                .map_err(|e| CoreError::Arrow(ArrowError::ComputeError(e.to_string())))?;
            let normalized: ArrayRef = match evaluated.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => cast(&evaluated, &DataType::Utf8View)?,
                DataType::Binary | DataType::LargeBinary => cast(&evaluated, &DataType::BinaryView)?,
                _ => evaluated,
            };
            out_cols.push(normalized);
        }

        let schema_matches = cache.out_schema.as_ref().is_some_and(|s| {
            s.fields().len() == out_cols.len()
                && s.fields()
                    .iter()
                    .zip(&out_cols)
                    .all(|(f, c)| f.data_type() == c.data_type())
        });
        let out_schema = if schema_matches {
            Arc::clone(cache.out_schema.as_ref().expect("cached out_schema"))
        } else {
            let out_fields: Vec<Arc<Field>> = self
                .config
                .projections
                .iter()
                .zip(&out_cols)
                .zip(&cache.proj_nullable)
                .map(|((proj, col), &nullable)| {
                    Arc::new(Field::new(&proj.alias, col.data_type().clone(), nullable))
                })
                .collect();
            let built = Arc::new(Schema::new_with_metadata(
                out_fields,
                src_schema.metadata().clone(),
            ));
            cache.out_schema = Some(Arc::clone(&built));
            built
        };

        let opts = RecordBatchOptions::new().with_row_count(Some(rows));
        let out_payload = RecordBatch::try_new_with_options(out_schema, out_cols, &opts)?;

        let mut out = DeltaBatch::try_new(
            batch.envelope,
            out_payload,
            batch.dlq_mask,
            batch.z_weights,
        )?;
        out.dlq_entries = batch.dlq_entries;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Float64Array, Int64Array};
    use deltaring_core::FrameEnvelope;

    use super::*;
    use crate::expr::{BinaryOp, LiteralValue, NamedExpr};

    #[test]
    fn validates_pruned_columns_and_projects_when_projections_empty() {
        assert!(VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["  ".to_string()],
            predicate: None,
            projections: vec![],
            table_id_filter: None,
        })
        .is_err());

        assert!(VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["a".to_string(), "a".to_string()],
            predicate: None,
            projections: vec![],
            table_id_filter: None,
        })
        .is_err());

        assert!(VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["a".to_string()],
            predicate: Some(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("b".to_string())),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(0.0))),
            }),
            projections: vec![],
            table_id_filter: None,
        })
        .is_err());

        let mut op = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["price".to_string(), "id".to_string()],
            predicate: Some(DlqSafeExpr::Binary {
                left: Box::new(DlqSafeExpr::Column("price".to_string())),
                op: BinaryOp::Gt,
                right: Box::new(DlqSafeExpr::Literal(LiteralValue::Float64(10.0))),
            }),
            projections: vec![],
            table_id_filter: None,
        })
        .expect("valid pruned config");

        assert_eq!(
            op.resolved_columns(),
            (
                vec!["id".to_string(), "price".to_string()],
                vec!["id".to_string(), "price".to_string()],
            )
        );

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("price", DataType::Float64, false),
            Field::new("unused", DataType::Int64, false),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![5.0, 25.0])),
                Arc::new(Int64Array::from(vec![99, 100])),
            ],
        )
        .unwrap();
        let qb = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2),
            rb,
            None,
            None,
        )
        .unwrap();
        let mut ctx = EvalContext {
            epoch_id: 1,
            watermark_ts: 100,
            filtered_rows: 0,
            synthesized_rows: 0,
        };
        let mut state = VNodeState::new(0);
        let out = op.process(&mut ctx, qb, &mut state).expect("process");
        assert_eq!(ctx.filtered_rows, 1);
        assert_eq!(out.num_rows(), 1);
        assert_eq!(out.payload.num_columns(), 2);
        assert_eq!(out.payload.schema().field(0).name(), "price");
        assert_eq!(out.payload.schema().field(1).name(), "id");

        let op2 = VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec![],
            predicate: Some(DlqSafeExpr::Column("flag".to_string())),
            projections: vec![NamedExpr {
                expr: DlqSafeExpr::Column("alpha".to_string()),
                alias: "z_out".to_string(),
            }],
            table_id_filter: None,
        })
        .expect("valid");
        assert_eq!(
            op2.resolved_columns(),
            (
                vec!["alpha".to_string(), "flag".to_string()],
                vec!["z_out".to_string()],
            )
        );
    }
}
