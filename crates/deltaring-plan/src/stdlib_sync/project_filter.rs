//! `VectorProjectFilterCartridge` — DLQ-safe vectorized projection and predicate filter.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and batch-invariant
//! output schema nullability across stream (`batch=64`) and batch (`batch=16,384`) modes.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_cast::cast;
use arrow_schema::{ArrowError, DataType, Field, Schema};
use deltaring_core::{CartridgeContract, CoreError, DeltaBatch};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

use crate::error::PlanError;
use crate::expr::{DlqSafeExpr, VectorProjectFilterConfig};
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{
    filter_deltaring_batch, parse_strict_config, resolve_column_indices,
};

/// Vectorized filter + projection cartridge evaluating [`DlqSafeExpr`] trees.
pub struct VectorProjectFilterCartridge {
    config: VectorProjectFilterConfig,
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
        }

        if !config.pruned_columns.is_empty() {
            let mut referenced = BTreeSet::new();
            if let Some(ref pred) = config.predicate {
                pred.referenced_columns(&mut referenced);
            }
            for proj in &config.projections {
                proj.expr.referenced_columns(&mut referenced);
            }
            for col in &referenced {
                if !pruned_set.contains(col.as_str()) {
                    return Err(PlanError::ExprEval(format!(
                        "referenced column '{col}' is missing from pruned_columns"
                    )));
                }
            }
        }

        Ok(Self { config })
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
            for proj in &self.config.projections {
                proj.expr.referenced_columns(&mut refs);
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
        if let Some(ref pred) = self.config.predicate {
            let (keep_mask, dropped_valid) = pred
                .eval_filter_mask(&mut batch)
                .map_err(|e| CoreError::Arrow(ArrowError::ComputeError(e.to_string())))?;
            if dropped_valid > 0 {
                ctx.filtered_rows += dropped_valid;
                batch = filter_deltaring_batch(&batch, &keep_mask)?;
            }
        }

        if self.config.projections.is_empty() {
            if self.config.pruned_columns.is_empty() {
                return Ok(batch);
            }
            let indices =
                resolve_column_indices(batch.payload.schema().as_ref(), &self.config.pruned_columns)?;
            let out_payload = batch.payload.project(&indices)?;
            let mut out = DeltaBatch::try_new(
                batch.envelope,
                out_payload,
                batch.dlq_mask,
                batch.z_weights,
            )?;
            out.dlq_entries = batch.dlq_entries;
            return Ok(out);
        }

        let rows = batch.num_rows();
        let src_schema = batch.payload.schema();
        let mut out_fields = Vec::with_capacity(self.config.projections.len());
        let mut out_cols = Vec::with_capacity(self.config.projections.len());

        for proj in &self.config.projections {
            let evaluated = proj
                .expr
                .evaluate(&mut batch)
                .map_err(|e| CoreError::Arrow(ArrowError::ComputeError(e.to_string())))?;
            let normalized: ArrayRef = match evaluated.data_type() {
                DataType::Utf8 | DataType::LargeUtf8 => cast(&evaluated, &DataType::Utf8View)?,
                DataType::Binary | DataType::LargeBinary => {
                    cast(&evaluated, &DataType::BinaryView)?
                }
                _ => evaluated,
            };

            // Explicit batch-invariant nullability so batch=64 and batch=16,384 schemas never drift.
            let nullable = match &proj.expr {
                DlqSafeExpr::Column(name) => src_schema
                    .field_with_name(name)
                    .map_or(true, |f| f.is_nullable()),
                _ => true,
            };
            out_fields.push(Arc::new(Field::new(
                &proj.alias,
                normalized.data_type().clone(),
                nullable,
            )));
            out_cols.push(normalized);
        }

        let out_schema = Arc::new(Schema::new_with_metadata(
            out_fields,
            src_schema.metadata().clone(),
        ));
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
        // Empty pruned column name rejected
        assert!(VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["  ".to_string()],
            predicate: None,
            projections: vec![],
            table_id_filter: None,
        })
        .is_err());

        // Duplicate pruned column rejected
        assert!(VectorProjectFilterCartridge::new(VectorProjectFilterConfig {
            pruned_columns: vec!["a".to_string(), "a".to_string()],
            predicate: None,
            projections: vec![],
            table_id_filter: None,
        })
        .is_err());

        // Missing referenced column in predicate rejected when pruned_columns is non-empty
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

        // Valid pruned_columns with empty projections projects payload onto pruned_columns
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

        // resolved_columns with projections and empty pruned_columns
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
