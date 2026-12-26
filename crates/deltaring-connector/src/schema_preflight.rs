//! Pipeline Preflight Capability Validation & Dynamic Document Column Capper
//! (`deltaring-connector::schema_preflight`).

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::model::{
    with_logical_type, CommitGuarantee, ConnectorError, LogicalType, SinkCapabilities,
    SourceCapabilities, TableSpec, WriteMode,
};
use crate::schema_planner::{is_safe_arrow_widening, OVERFLOW_JSON_COLUMN};

pub fn preflight_validate_pipeline(
    source_caps: SourceCapabilities,
    sink_caps: SinkCapabilities,
    spec: &TableSpec,
    write_mode: &WriteMode,
    has_cdc_mutations: bool,
    require_exact_once: bool,
) -> Result<(), ConnectorError> {
    if matches!(write_mode, WriteMode::OverwritePartition(_))
        && !sink_caps.supports_partition_overwrite
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}': WriteMode::OverwritePartition requires sink capability supports_partition_overwrite",
            spec.id
        )));
    }
    if has_cdc_mutations
        && !source_caps.emits_unchanged_large_cols
        && !sink_caps.supports_partial_column_update
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}': source omits unchanged large/TOAST columns while sink requires full-row rewrite; \
             enable full row image (e.g. REPLICA IDENTITY FULL / updateLookup) or partial update",
            spec.id
        )));
    }
    if has_cdc_mutations
        && *write_mode == WriteMode::Upsert
        && sink_caps.accepts_ordered_op_stream
        && !sink_caps.supports_upsert
        && !source_caps.emits_full_before_image
    {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}': WriteMode::Upsert into ordered-op sink without native upsert \
             (e.g. *CollapsingMergeTree) requires source full before-image (emits_full_before_image=true)",
            spec.id
        )));
    }
    if has_cdc_mutations && spec.pk_columns.is_empty() && *write_mode == WriteMode::Upsert {
        if !source_caps.emits_full_before_image {
            return Err(ConnectorError::PreflightRejected(format!(
                "keyless table '{}' with CDC UPDATE/DELETE requires source full before-image",
                spec.id
            )));
        }
        if !sink_caps.supports_exact_keyless_delete {
            let hint = if sink_caps.accepts_ordered_op_stream {
                "switch to WriteMode::Append (ordered changelog) or define a primary key"
            } else {
                "define a primary key or use a sink supporting ordered changelog / exact keyless deletes"
            };
            return Err(ConnectorError::PreflightRejected(format!(
                "keyless table '{}' cannot execute UPDATE/DELETE without exact duplicate deletion; {hint}",
                spec.id
            )));
        }
    }
    if require_exact_once && sink_caps.commit_guarantee == CommitGuarantee::AtLeastOnce {
        return Err(ConnectorError::PreflightRejected(format!(
            "table '{}' on sink providing only CommitGuarantee::AtLeastOnce cannot satisfy require_exact_once=true",
            spec.id
        )));
    }
    Ok(())
}

pub fn cap_dynamic_document_columns(
    existing_cols: &[Field],
    discovered_fields: &[Field],
    max_expanded_columns: usize,
) -> (SchemaRef, Vec<String>) {
    let cap = max_expanded_columns.max(1);
    let mut kept: Vec<Field> = existing_cols
        .iter()
        .filter(|f| f.name() != OVERFLOW_JSON_COLUMN)
        .cloned()
        .collect();
    let mut by_name: HashMap<String, DataType> = kept
        .iter()
        .map(|f| (f.name().clone(), f.data_type().clone()))
        .collect();
    let mut overflowed_keys = Vec::new();
    let mut needs_overflow_col = existing_cols.iter().any(|f| f.name() == OVERFLOW_JSON_COLUMN);

    for cand in discovered_fields {
        if cand.name() == OVERFLOW_JSON_COLUMN {
            needs_overflow_col = true;
            continue;
        }
        if let Some(existing_dt) = by_name.get(cand.name()) {
            if existing_dt != cand.data_type()
                && !is_safe_arrow_widening(existing_dt, cand.data_type())
            {
                overflowed_keys.push(cand.name().clone());
                needs_overflow_col = true;
            }
        } else if kept.len() < cap {
            by_name.insert(cand.name().clone(), cand.data_type().clone());
            kept.push(
                Field::new(cand.name(), cand.data_type().clone(), true)
                    .with_metadata(cand.metadata().clone()),
            );
        } else {
            overflowed_keys.push(cand.name().clone());
            needs_overflow_col = true;
        }
    }
    if needs_overflow_col {
        kept.push(with_logical_type(
            Field::new(OVERFLOW_JSON_COLUMN, DataType::Utf8View, true),
            LogicalType::Json,
        ));
    }
    (Arc::new(Schema::new(kept)), overflowed_keys)
}
