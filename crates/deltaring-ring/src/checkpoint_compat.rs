//! Startup snapshot upgrade compatibility preflight and pipeline slot-limit validation.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeSet;

use deltaring_core::CoreError;
use deltaring_state::MAX_PIPELINE_SLOTS;

use crate::checkpoint_manifest::{CheckpointManifest, OperatorStateSchema};
use crate::executor::DeterministicRingRuntime;
use crate::export::import_schema_from_parquet;
use crate::operator::OperatorCartridge;

/// Enforces the hard top-level `VNodeState` operator slot bound (`MAX_PIPELINE_SLOTS = 64`).
pub(crate) fn validate_pipeline_slot_limit(op_count: usize) -> Result<(), CoreError> {
    if op_count > MAX_PIPELINE_SLOTS {
        return Err(CoreError::SchemaConflict {
            reason: format!(
                "pipeline operator count {op_count} exceeds MAX_PIPELINE_SLOTS ({MAX_PIPELINE_SLOTS})"
            ),
        });
    }
    Ok(())
}

/// Collects structural state schema fingerprints paired with each operator's exact pipeline `slot_id`.
pub(crate) fn collect_operator_fingerprints(
    operators: &[Box<dyn OperatorCartridge>],
) -> Vec<OperatorStateSchema> {
    operators
        .iter()
        .enumerate()
        .filter_map(|(i, op)| {
            op.state_schema_signature().map(|mut s| {
                s.slot_id = i as u16;
                s
            })
        })
        .collect()
}

/// Validates that `runtime`'s stateful operator topology and optional initial schema are
/// upgrade-compatible with a persisted `manifest` before restoring state.
pub fn validate_manifest_upgrade_compat(
    manifest: &CheckpointManifest,
    runtime: &DeterministicRingRuntime,
) -> Result<(), CoreError> {
    if !manifest.operator_state_fingerprints.is_empty() {
        let new_fps = runtime.collect_state_schema_fingerprints();
        validate_operator_fingerprints(&manifest.operator_state_fingerprints, &new_fps)?;
    }
    if let (Some(last_schema), Some((init_schema, init_ver))) =
        (manifest.schema_history.last(), runtime.initial_schema())
    {
        let ref_entry = if *init_ver >= last_schema.schema_ver {
            Some(last_schema)
        } else {
            manifest
                .schema_history
                .iter()
                .find(|e| e.schema_ver == *init_ver)
        };
        if let Some(target_entry) = ref_entry {
            let persisted = import_schema_from_parquet(&target_entry.schema_parquet_bytes)?;
            for old_field in persisted.fields() {
                let Some(new_field) = init_schema
                    .fields()
                    .iter()
                    .find(|f| f.name() == old_field.name())
                else {
                    return Err(CoreError::SchemaConflict {
                        reason: format!(
                            "upgrade preflight rejected: persisted schema column '{}' missing in new runtime",
                            old_field.name()
                        ),
                    });
                };
                if new_field.data_type() != old_field.data_type() {
                    return Err(CoreError::SchemaConflict {
                        reason: format!(
                            "upgrade preflight rejected: column '{}' type changed {:?} -> {:?}",
                            old_field.name(),
                            old_field.data_type(),
                            new_field.data_type()
                        ),
                    });
                }
            }
        }
    }
    Ok(())
}

/// Pure structural compatibility check between persisted and candidate stateful operator schemas.
///
/// Fails closed if operator count, pipeline `slot_id`, `operator_kind`, `key_columns`,
/// `config_compat_hash`, or persisted `state_columns` changed.
pub fn validate_operator_fingerprints(
    persisted: &[OperatorStateSchema],
    candidate: &[OperatorStateSchema],
) -> Result<(), CoreError> {
    if persisted.len() != candidate.len() {
        return Err(CoreError::SchemaConflict {
            reason: format!(
                "upgrade preflight rejected: stateful operator count changed {} -> {}",
                persisted.len(),
                candidate.len()
            ),
        });
    }
    for (idx, (old, new)) in persisted.iter().zip(candidate.iter()).enumerate() {
        if old.slot_id != new.slot_id {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: stateful operator '{}' slot_id changed {} -> {} (index {idx})",
                    old.operator_kind, old.slot_id, new.slot_id
                ),
            });
        }
        if old.operator_kind != new.operator_kind {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: stateful slot {idx} kind changed '{}' -> '{}'",
                    old.operator_kind, new.operator_kind
                ),
            });
        }
        if old.key_columns != new.key_columns {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: '{}' key_columns changed {:?} -> {:?}",
                    old.operator_kind, old.key_columns, new.key_columns
                ),
            });
        }
        if old.config_compat_hash != new.config_compat_hash {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "upgrade preflight rejected: '{}' structural config hash changed {:#018x} -> {:#018x}",
                    old.operator_kind, old.config_compat_hash, new.config_compat_hash
                ),
            });
        }
        let new_cols: BTreeSet<&str> = new.state_columns.iter().map(String::as_str).collect();
        for old_col in &old.state_columns {
            if !new_cols.contains(old_col.as_str()) {
                return Err(CoreError::SchemaConflict {
                    reason: format!(
                        "upgrade preflight rejected: '{}' state column '{}' removed or type changed",
                        old.operator_kind, old_col
                    ),
                });
            }
        }
    }
    Ok(())
}
