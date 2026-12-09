//! `StringViewJsonExtractCartridge` — zero-DOM JSON path extractor over `StringViewArray` slices.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads. Malformed JSON rows
//! set 1-bit `dlq_mask` (`DlqErrorCode::MalformedPayload`) without aborting the batch.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::builder::StringViewBuilder;
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::parse_strict_config;
use crate::stdlib_sync::json_scanner::extract_json_object_paths;

const DEFAULT_REDACT_REPLACEMENT: &str = "[REDACTED]";

/// Single field extraction specification for [`StringViewJsonExtractCartridge`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonExtractField {
    pub path: String,
    pub alias: String,
    #[serde(default)]
    pub redact: bool,
    #[serde(default)]
    pub redact_replacement: Option<String>,
}

/// Strict JSON configuration for `string_view_json_extract` / `json_extract`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StringViewJsonExtractConfig {
    pub source_column: String,
    pub fields: Vec<JsonExtractField>,
    #[serde(default)]
    pub drop_source: bool,
}

/// Zero-DOM JSON path extractor over `Utf8View` columns with optional redaction.
pub struct StringViewJsonExtractCartridge {
    config: StringViewJsonExtractConfig,
    parsed_paths: Vec<Vec<String>>,
}

impl StringViewJsonExtractCartridge {
    /// Validates configuration and constructs a [`StringViewJsonExtractCartridge`].
    pub fn new(config: StringViewJsonExtractConfig) -> Result<Self, PlanError> {
        if config.source_column.trim().is_empty() {
            return Err(PlanError::ExprEval(
                "source_column must be non-empty".to_string(),
            ));
        }
        if config.fields.is_empty() {
            return Err(PlanError::ExprEval(
                "fields must contain at least one extraction target".to_string(),
            ));
        }

        let mut aliases = BTreeSet::new();
        let mut parsed_paths = Vec::with_capacity(config.fields.len());
        for field in &config.fields {
            if field.alias.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "json extract field alias must be non-empty".to_string(),
                ));
            }
            if !aliases.insert(field.alias.as_str()) {
                return Err(PlanError::ExprEval(format!(
                    "duplicate json extract alias '{}'",
                    field.alias
                )));
            }
            if field.path.is_empty() {
                return Err(PlanError::ExprEval(format!(
                    "empty json path for alias '{}'",
                    field.alias
                )));
            }
            let segments: Vec<String> = field.path.split('.').map(str::to_string).collect();
            if segments.iter().any(|s| s.is_empty()) {
                return Err(PlanError::ExprEval(format!(
                    "invalid json path '{}' containing empty segment",
                    field.path
                )));
            }
            parsed_paths.push(segments);
        }

        Ok(Self {
            config,
            parsed_paths,
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: StringViewJsonExtractConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }
}

impl OperatorCartridge for StringViewJsonExtractCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "string_view_json_extract",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let write: BTreeSet<String> = self.config.fields.iter().map(|f| f.alias.clone()).collect();
        (
            vec![self.config.source_column.clone()],
            write.into_iter().collect(),
        )
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let rows = batch.num_rows();
        let src = batch.col_str_view(&self.config.source_column)?;
        let path_refs: Vec<Vec<&str>> = self
            .parsed_paths
            .iter()
            .map(|segs| segs.iter().map(String::as_str).collect())
            .collect();

        let mut builders: Vec<StringViewBuilder> = (0..self.config.fields.len())
            .map(|_| StringViewBuilder::with_capacity(rows))
            .collect();
        let mut dlq = LazyDlqBuilder::new(rows);

        for r in 0..rows {
            if !batch.is_row_valid(r) || src.is_null(r) {
                for b in &mut builders {
                    b.append_null();
                }
                continue;
            }

            match extract_json_object_paths(src.value(r), &path_refs) {
                Ok(values) => {
                    for (field, (builder, val)) in self
                        .config
                        .fields
                        .iter()
                        .zip(builders.iter_mut().zip(values))
                    {
                        match val {
                            None => builder.append_null(),
                            Some(v) => {
                                if field.redact {
                                    let repl = field
                                        .redact_replacement
                                        .as_deref()
                                        .unwrap_or(DEFAULT_REDACT_REPLACEMENT);
                                    builder.append_value(repl);
                                } else {
                                    builder.append_value(v.as_ref());
                                }
                            }
                        }
                    }
                }
                Err(()) => {
                    dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
                    for b in &mut builders {
                        b.append_null();
                    }
                }
            }
        }

        let (added_mask, mut added_entries) = dlq.finish();
        if added_mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), added_mask.as_ref())?;
            batch.dlq_entries.append(&mut added_entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }

        let orig_schema = batch.payload.schema();
        let mut out_fields: Vec<Arc<Field>> = Vec::with_capacity(
            orig_schema.fields().len() + self.config.fields.len(),
        );
        let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(
            batch.payload.num_columns() + self.config.fields.len(),
        );

        for (field, col) in orig_schema.fields().iter().zip(batch.payload.columns()) {
            if self.config.drop_source && field.name() == &self.config.source_column {
                continue;
            }
            out_fields.push(Arc::clone(field));
            out_cols.push(Arc::clone(col));
        }

        for (spec, mut builder) in self.config.fields.iter().zip(builders) {
            let arr: ArrayRef = Arc::new(builder.finish());
            // Explicit nullable=true guarantees schema invariance across batch=64 vs batch=16,384.
            let new_field = Arc::new(Field::new(&spec.alias, DataType::Utf8View, true));
            if let Some(pos) = out_fields.iter().position(|f| f.name() == &spec.alias) {
                out_fields[pos] = new_field;
                out_cols[pos] = arr;
            } else {
                out_fields.push(new_field);
                out_cols.push(arr);
            }
        }

        let out_schema = Arc::new(Schema::new_with_metadata(
            out_fields,
            orig_schema.metadata().clone(),
        ));
        let opts = RecordBatchOptions::new().with_row_count(Some(rows));
        batch.payload = RecordBatch::try_new_with_options(out_schema, out_cols, &opts)?;
        Ok(batch)
    }
}
