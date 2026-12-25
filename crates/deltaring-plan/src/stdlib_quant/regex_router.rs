//! `MultiTableRegexRouter` — single-ring multi-table dispatcher routing `FrameEnvelope.table_id`
//! catalog names or per-row `Utf8View` table names via precompiled `regex` rules.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero per-table threads, zero runtime regex recompilation,
//! preserves upstream dirty rows for `Aux DLQ`, and emits a batch-invariant non-null schema.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::make_view;
use arrow_array::{
    Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, StringViewArray, UInt32Array,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;
use regex::RegexSet;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::proto::OperatorNode;
use crate::stdlib_sync::common::{filter_deltaring_batch, parse_strict_config};

fn default_route_column() -> String { "_route_name".into() }
fn default_route_id_column() -> Option<String> { Some("_route_id".into()) }

/// A single compiled regex routing rule.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegexRouteRule {
    pub pattern: String,
    pub route_name: String,
    #[serde(default)]
    pub target_pipeline_id: u32,
}

/// Policy applied when a table name or `table_id` matches no regex rule.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum UnmatchedRouteAction {
    #[default]
    Drop,
    Dlq,
    DefaultRoute {
        route_name: String,
        #[serde(default)]
        target_pipeline_id: u32,
    },
}

/// Strict JSON configuration for `multi_table_regex_router` / `regex_router`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MultiTableRegexRouterConfig {
    #[serde(default)]
    pub table_catalog: BTreeMap<u32, String>,
    #[serde(default)]
    pub table_name_column: Option<String>,
    pub routes: Vec<RegexRouteRule>,
    #[serde(default)]
    pub unmatched_action: UnmatchedRouteAction,
    #[serde(default = "default_route_column")]
    pub route_column: String,
    #[serde(default = "default_route_id_column")]
    pub route_id_column: Option<String>,
}

struct CachedRouterSchema {
    in_schema: SchemaRef,
    out_schema: SchemaRef,
    route_col_idx: Option<usize>,
    id_col_idx: Option<usize>,
}

/// Single-ring multi-table regex dispatcher cartridge.
pub struct MultiTableRegexRouter {
    config: MultiTableRegexRouterConfig,
    regex_set: RegexSet,
    /// Precomputed `(StringView u128 view, target_pipeline_id)` per route rule.
    route_targets: Vec<(u128, u32)>,
    /// Shared single string buffer for all out-of-line (`> 12B`) route names.
    shared_buffers: Vec<Buffer>,
    empty_view: u128,
    default_target: Option<(u128, u32)>,
    catalog_cache: BTreeMap<u32, Option<usize>>,
    schema_cache: Option<CachedRouterSchema>,
}

fn intern_route_view(name: &str, backing: &mut Vec<u8>) -> u128 {
    let bytes = name.as_bytes();
    if bytes.len() <= 12 {
        make_view(bytes, 0, 0)
    } else {
        let offset = u32::try_from(backing.len()).expect("route names fit in u32");
        backing.extend_from_slice(bytes);
        make_view(bytes, 0, offset)
    }
}

impl MultiTableRegexRouter {
    /// Validates configuration, compiles regexes once into a `RegexSet`, and pre-resolves `table_catalog`.
    pub fn new(config: MultiTableRegexRouterConfig) -> Result<Self, PlanError> {
        if config.routes.is_empty() || config.route_column.trim().is_empty() {
            return Err(PlanError::ExprEval(
                "multi_table_regex_router requires non-empty routes and route_column".into(),
            ));
        }
        if config.route_id_column.as_deref().is_some_and(|s| s.trim().is_empty())
            || config.table_name_column.as_deref().is_some_and(|s| s.trim().is_empty())
        {
            return Err(PlanError::ExprEval(
                "multi_table_regex_router optional column names must be non-empty".into(),
            ));
        }
        if config.route_id_column.as_deref() == Some(config.route_column.as_str()) {
            return Err(PlanError::ExprEval(
                "multi_table_regex_router route_id_column must differ from route_column".into(),
            ));
        }
        if let UnmatchedRouteAction::DefaultRoute { ref route_name, .. } = config.unmatched_action {
            if route_name.trim().is_empty() {
                return Err(PlanError::ExprEval("default route_name must be non-empty".into()));
            }
        }

        let mut patterns = Vec::with_capacity(config.routes.len());
        let mut backing = Vec::new();
        let mut route_targets = Vec::with_capacity(config.routes.len());
        for rule in &config.routes {
            if rule.pattern.is_empty() || rule.route_name.trim().is_empty() {
                return Err(PlanError::ExprEval(
                    "regex route rule requires non-empty pattern and route_name".to_string(),
                ));
            }
            patterns.push(rule.pattern.as_str());
            let view = intern_route_view(&rule.route_name, &mut backing);
            route_targets.push((view, rule.target_pipeline_id));
        }
        let regex_set = RegexSet::new(patterns).map_err(|err| {
            PlanError::ExprEval(format!("invalid regex in routes: {err}"))
        })?;
        let default_target = match &config.unmatched_action {
            UnmatchedRouteAction::DefaultRoute { route_name, target_pipeline_id } => {
                Some((intern_route_view(route_name, &mut backing), *target_pipeline_id))
            }
            _ => None,
        };
        let shared_buffers = if backing.is_empty() {
            Vec::new()
        } else {
            vec![Buffer::from_vec(backing)]
        };

        let mut catalog_cache = BTreeMap::new();
        for (&table_id, name) in &config.table_catalog {
            let matched = regex_set.matches(name).into_iter().next();
            catalog_cache.insert(table_id, matched);
        }

        Ok(Self {
            config,
            regex_set,
            route_targets,
            shared_buffers,
            empty_view: make_view(b"", 0, 0),
            default_target,
            catalog_cache,
            schema_cache: None,
        })
    }

    pub(crate) fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: MultiTableRegexRouterConfig = parse_strict_config(node)?;
        let op = Self::new(cfg).map_err(|err| PlanError::InvalidConfig {
            node_id: node.node_id,
            kind: node.operator_kind.clone(),
            reason: err.to_string(),
        })?;
        Ok(Box::new(op))
    }

    #[inline]
    fn match_name(&self, name: &str) -> Option<(u128, u32)> {
        self.regex_set
            .matches(name)
            .into_iter()
            .next()
            .map(|idx| self.route_targets[idx])
    }

    fn resolve_table_id(&self, table_id: u32) -> Option<(u128, u32)> {
        if let Some(cached) = self.catalog_cache.get(&table_id) {
            return cached.map(|idx| self.route_targets[idx]);
        }
        let fallback = table_id.to_string();
        self.match_name(&fallback)
    }

    fn cached_schema_plan(&mut self, src_schema: &SchemaRef) -> (SchemaRef, Option<usize>, Option<usize>) {
        if let Some(ref c) = self.schema_cache {
            if Arc::ptr_eq(&c.in_schema, src_schema) {
                return (Arc::clone(&c.out_schema), c.route_col_idx, c.id_col_idx);
            }
        }
        let mut fields: Vec<Arc<Field>> = src_schema.fields().iter().cloned().collect();
        let route_col_idx = fields.iter().position(|f| f.name() == &self.config.route_column);
        let route_field = Arc::new(Field::new(&self.config.route_column, DataType::Utf8View, false));
        if let Some(pos) = route_col_idx { fields[pos] = route_field; } else { fields.push(route_field); }
        let mut id_col_idx = None;
        if let Some(ref id_col) = self.config.route_id_column {
            let id_field = Arc::new(Field::new(id_col, DataType::UInt32, false));
            id_col_idx = fields.iter().position(|f| f.name() == id_col);
            if let Some(pos) = id_col_idx { fields[pos] = id_field; } else { fields.push(id_field); }
        }
        let out_schema = Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()));
        self.schema_cache = Some(CachedRouterSchema {
            in_schema: Arc::clone(src_schema), out_schema: Arc::clone(&out_schema), route_col_idx, id_col_idx,
        });
        (out_schema, route_col_idx, id_col_idx)
    }

    fn attach_route_views(&mut self, mut batch: DeltaBatch, route_views: Vec<u128>, route_ids: Vec<u32>) -> Result<DeltaBatch, CoreError> {
        let src_schema = batch.payload.schema();
        let (out_schema, route_col_idx, id_col_idx) = self.cached_schema_plan(&src_schema);
        let mut cols: Vec<ArrayRef> = batch.payload.columns().to_vec();
        let buffers = if route_views.is_empty() { Vec::new() } else { self.shared_buffers.clone() };
        let name_arr: ArrayRef = Arc::new(StringViewArray::try_new(ScalarBuffer::from(route_views), buffers, None)?);
        if let Some(idx) = route_col_idx { cols[idx] = name_arr; } else { cols.push(name_arr); }
        if self.config.route_id_column.is_some() {
            let id_arr: ArrayRef = Arc::new(UInt32Array::from(route_ids));
            if let Some(idx) = id_col_idx { cols[idx] = id_arr; } else { cols.push(id_arr); }
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        batch.payload = RecordBatch::try_new_with_options(out_schema, cols, &opts)?;
        Ok(batch)
    }

    fn process_frame_level(&mut self, ctx: &mut EvalContext, mut batch: DeltaBatch) -> Result<DeltaBatch, CoreError> {
        let rows = batch.num_rows();
        if let Some((rview, pid)) = self.resolve_table_id(batch.envelope.table_id) {
            if pid != 0 { batch.envelope.pipeline_id = pid; }
            return self.attach_route_views(batch, vec![rview; rows], vec![pid; rows]);
        }
        match self.config.unmatched_action {
            UnmatchedRouteAction::DefaultRoute { .. } => {
                let (rview, pid) = self.default_target.expect("default target");
                if pid != 0 { batch.envelope.pipeline_id = pid; }
                self.attach_route_views(batch, vec![rview; rows], vec![pid; rows])
            }
            UnmatchedRouteAction::Dlq => {
                let mut dlq = LazyDlqBuilder::new(rows);
                for r in 0..rows { if batch.is_row_valid(r) { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); } }
                let (mask, mut entries) = dlq.finish();
                if mask.is_some() {
                    batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), mask.as_ref())?;
                    batch.dlq_entries.append(&mut entries);
                    batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
                }
                let ev = self.empty_view;
                self.attach_route_views(batch, vec![ev; rows], vec![0u32; rows])
            }
            UnmatchedRouteAction::Drop => {
                let (mut keep, mut dropped_valid) = (Vec::with_capacity(rows), 0u64);
                for r in 0..rows {
                    if batch.is_row_valid(r) { keep.push(false); dropped_valid += 1; } else { keep.push(true); }
                }
                ctx.filtered_rows += dropped_valid;
                let kept_batch = filter_deltaring_batch(&batch, &BooleanArray::from(keep))?;
                let (kept_rows, ev) = (kept_batch.num_rows(), self.empty_view);
                self.attach_route_views(kept_batch, vec![ev; kept_rows], vec![0u32; kept_rows])
            }
        }
    }
}

impl OperatorCartridge for MultiTableRegexRouter {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "multi_table_regex_router",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let read: Vec<String> = self.config.table_name_column.iter().cloned().collect();
        let mut write: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        write.insert(self.config.route_column.clone());
        if let Some(ref id_col) = self.config.route_id_column {
            write.insert(id_col.clone());
        }
        (read, write.into_iter().collect())
    }

    fn process(
        &mut self,
        ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let rows = batch.num_rows();
        if rows == 0 {
            if let Some(ref tbl_col) = self.config.table_name_column {
                let _ = batch.col_str_view(tbl_col)?;
            }
            return self.attach_route_views(batch, vec![], vec![]);
        }

        let Some(ref tbl_col_name) = self.config.table_name_column else {
            return self.process_frame_level(ctx, batch);
        };

        let tbl_col = batch.col_str_view(tbl_col_name)?;
        let mut keep = Vec::with_capacity(rows);
        let mut route_views: Vec<u128> = Vec::with_capacity(rows);
        let mut route_ids: Vec<u32> = Vec::with_capacity(rows);
        let mut dlq = LazyDlqBuilder::new(rows);
        let mut dropped_valid = 0u64;
        let ev = self.empty_view;

        for r in 0..rows {
            if !batch.is_row_valid(r) {
                keep.push(true); route_views.push(ev); route_ids.push(0);
                continue;
            }
            if tbl_col.is_null(r) {
                dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                keep.push(true); route_views.push(ev); route_ids.push(0);
                continue;
            }
            if let Some((rview, pid)) = self.match_name(tbl_col.value(r)) {
                keep.push(true); route_views.push(rview); route_ids.push(pid);
            } else {
                match self.config.unmatched_action {
                    UnmatchedRouteAction::Drop => {
                        keep.push(false);
                        dropped_valid += 1;
                    }
                    UnmatchedRouteAction::Dlq => {
                        dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation);
                        keep.push(true); route_views.push(ev); route_ids.push(0);
                    }
                    UnmatchedRouteAction::DefaultRoute { .. } => {
                        let (rview, pid) = self.default_target.expect("default target");
                        keep.push(true); route_views.push(rview); route_ids.push(pid);
                    }
                }
            }
        }

        let (mask, mut entries) = dlq.finish();
        if mask.is_some() {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), mask.as_ref())?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }

        let out_batch = if dropped_valid > 0 {
            ctx.filtered_rows += dropped_valid;
            filter_deltaring_batch(&batch, &BooleanArray::from(keep))?
        } else {
            batch
        };
        self.attach_route_views(out_batch, route_views, route_ids)
    }
}
