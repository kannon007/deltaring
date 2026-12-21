//! Privacy Mask Cartridge Construction & Zero-Row Schema Probing Helpers for `DefaultJobHost`
//! (`deltaringd::privacy_host`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{lookup_table_config, ConnectorError, PrivacyJobConfig, TableId};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_plan::{PrivacyColumnRule, PrivacyMaskCartridge, PrivacyMaskConfig};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

pub(crate) struct BuiltPrivacyStage {
    pub(crate) cartridge: Box<dyn OperatorCartridge>,
    pub(crate) fail_closed_cols: Arc<RwLock<BTreeSet<String>>>,
    pub(crate) rule_cols: BTreeSet<String>,
    pub(crate) config: PrivacyMaskConfig,
}

/// Builds a stateless [`PrivacyMaskCartridge`] for `table` when `transform.privacy` has a resolved
/// key, returning the operator, its fail-closed column handle, static rule columns, and config.
pub(crate) fn build_privacy_cartridge_for_table(
    priv_cfg: &PrivacyJobConfig,
    table: &TableId,
) -> Result<Option<BuiltPrivacyStage>, ConnectorError> {
    let raw_rules = priv_cfg.rules_for_table(table);
    let mut rules: Vec<PrivacyColumnRule> = Vec::new();
    if let Some(list) = raw_rules {
        for v in list {
            let parsed: PrivacyColumnRule = serde_json::from_value(v.clone()).map_err(|e| {
                ConnectorError::InvalidInput(format!(
                    "invalid transform.privacy rule for '{}': {e}",
                    table.qualified_name()
                ))
            })?;
            rules.push(parsed);
        }
    }
    let Some(key) = priv_cfg.resolve_key()? else {
        return Ok(None);
    };
    let rule_cols: BTreeSet<String> = rules.iter().map(|r| r.column.clone()).collect();
    let config = PrivacyMaskConfig {
        key,
        default_domain: priv_cfg.default_domain.clone(),
        rules,
    };
    let cart = PrivacyMaskCartridge::new(config.clone())
        .map_err(|e| ConnectorError::InvalidInput(format!("init privacy_mask: {e}")))?;
    let fail_closed_cols = cart.fail_closed_columns_handle();
    Ok(Some(BuiltPrivacyStage {
        cartridge: Box::new(cart),
        fail_closed_cols,
        rule_cols,
        config,
    }))
}

/// Builds a stateless [`PrivacyMaskCartridge`] for a 2-table `join_route` stage.
pub(crate) fn build_privacy_cartridge_for_join(
    priv_cfg: &PrivacyJobConfig,
    left: &TableId,
    right: &TableId,
    raw_target: Option<&TableId>,
    target_tbl: Option<&TableId>,
) -> Result<Option<BuiltPrivacyStage>, ConnectorError> {
    let Some(key) = priv_cfg.resolve_key()? else {
        return Ok(None);
    };
    let mut rules: Vec<PrivacyColumnRule> = Vec::new();
    let mut push_list =
        |list: Option<&Vec<serde_json::Value>>, label: &str| -> Result<(), ConnectorError> {
            for v in list.into_iter().flatten() {
                rules.push(serde_json::from_value(v.clone()).map_err(|e| {
                    ConnectorError::InvalidInput(format!(
                        "invalid transform.privacy rule for '{label}': {e}"
                    ))
                })?);
            }
            Ok(())
        };
    push_list(priv_cfg.rules.get("*"), "*")?;
    push_list(lookup_table_config(&priv_cfg.rules, left), &left.qualified_name())?;
    push_list(lookup_table_config(&priv_cfg.rules, right), &right.qualified_name())?;
    if let Some(rt) = raw_target {
        push_list(lookup_table_config(&priv_cfg.rules, rt), &rt.qualified_name())?;
    }
    if let Some(tt) = target_tbl.filter(|t| Some(*t) != raw_target) {
        push_list(lookup_table_config(&priv_cfg.rules, tt), &tt.qualified_name())?;
    }
    let rule_cols: BTreeSet<String> = rules.iter().map(|r| r.column.clone()).collect();
    let config = PrivacyMaskConfig {
        key,
        default_domain: priv_cfg.default_domain.clone(),
        rules,
    };
    let cart = PrivacyMaskCartridge::new(config.clone())
        .map_err(|e| ConnectorError::InvalidInput(format!("init join privacy_mask: {e}")))?;
    let fail_closed_cols = cart.fail_closed_columns_handle();
    Ok(Some(BuiltPrivacyStage {
        cartridge: Box::new(cart),
        fail_closed_cols,
        rule_cols,
        config,
    }))
}

/// Executes a zero-row [`PrivacyMaskCartridge`] probe sharing the stage's live
/// `fail_closed_columns` handle so `output_table_spec` reflects exact masked Arrow types and
/// nullability (incl. `NewColumnPolicy::MaskDefault` promotions like `Int32 -> Int64`).
pub(crate) fn probe_privacy_schema(
    cfg: &PrivacyMaskConfig,
    shared_fc: &Arc<RwLock<BTreeSet<String>>>,
    in_schema: &SchemaRef,
) -> Result<SchemaRef, ConnectorError> {
    let mut cart = PrivacyMaskCartridge::new(cfg.clone())
        .map_err(|e| ConnectorError::Protocol(format!("probe privacy_mask: {e}")))?;
    {
        let cur = shared_fc.read().unwrap_or_else(|p| p.into_inner()).clone();
        if !cur.is_empty() {
            *cart.fail_closed_columns_handle().write().unwrap_or_else(|p| p.into_inner()) = cur;
        }
    }
    let frame = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 0),
        RecordBatch::new_empty(Arc::clone(in_schema)),
        None,
        None,
    )?;
    let mut ctx = EvalContext { epoch_id: 1, watermark_ts: 0, filtered_rows: 0, synthesized_rows: 0 };
    let mut state = VNodeState::new(0);
    let out = cart.process(&mut ctx, frame, &mut state)?;
    Ok(out.payload.schema())
}
