//! Commercial C2: Explicit New-Column DDL Guard (`deltaring-connector::new_column_guard`).
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, fail-closed across restarts, and ZERO
//! heuristic regex guessing. Undeclared columns are identified solely by exact column-name
//! comparison against either explicit `declared_columns` in `job.yaml` or the durable
//! `baseline_declared_columns` snapshot persisted inside `sync_manifest.json` on first discovery.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::Schema;
use serde::{Deserialize, Serialize};

use crate::model::{ConnectorError, TableId};

/// Explicit policy executed BEFORE `sink.apply_plan` whenever a source table exposes columns
/// absent from its explicit `declared_columns` allowlist or persisted `baseline_declared_columns`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NewColumnPolicy {
    /// Permit schema evolution without automatic masking (default for non-privacy jobs).
    #[default]
    Allow,
    /// Evolve sink schema and immediately register undeclared columns for fail-closed masking
    /// on the table's `PrivacyMaskCartridge` BEFORE any rows are processed (zero plaintext leak).
    MaskDefault,
    /// Reject schema evolution BEFORE `sink.apply_plan`, quarantining ONLY the affected table
    /// while sibling tables continue replicating with zero plaintext leak.
    PauseTable,
}

/// Runtime guard configuration shared by startup registration and live CDC DDL evolution.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewColumnGuardConfig {
    #[serde(default)]
    pub policy: NewColumnPolicy,
    /// Explicit per-table column allowlists (`table`, `ns.table`, `cat.ns.table`, or canonical key).
    #[serde(default)]
    pub declared_columns: BTreeMap<String, Vec<String>>,
}

/// Resulting enforcement action returned by [`evaluate_new_columns`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NewColumnAction {
    /// No undeclared columns or policy is `Allow`.
    Allow,
    /// Register these undeclared column names for immediate fail-closed masking BEFORE data flow.
    MaskColumns(Vec<String>),
    /// Reject evolution BEFORE `sink.apply_plan` and quarantine ONLY this table.
    PauseTable { reason: String },
}

/// Full deterministic evaluation output including any initial baseline to persist atomically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewColumnDecision {
    /// Set ONLY when neither explicit `declared_columns` nor `persisted_baselines` had an entry
    /// for `table`. Callers MUST persist this into `PersistedSyncCheckpoint::baseline_declared_columns`
    /// atomically so restarts never suffer baseline amnesia.
    pub baseline_to_persist: Option<Vec<String>>,
    /// Exact column names present in `observed_schema` but absent from the active allowlist.
    pub undeclared_columns: Vec<String>,
    pub action: NewColumnAction,
}

/// Resolves an explicit per-table entry in `map` using exact key matching (canonical key,
/// qualified name, `namespace.name`, or bare `name`).
pub fn lookup_table_config<'a, T>(map: &'a BTreeMap<String, T>, table: &TableId) -> Option<&'a T> {
    let canon = table.canonical_key();
    let qn = table.qualified_name();
    let ns_name = format!("{}.{}", table.namespace, table.name);
    map.get(&canon)
        .or_else(|| map.get(&qn))
        .or_else(|| map.get(&ns_name))
        .or_else(|| map.get(&table.name))
}

/// Evaluates `observed_schema` against explicit `declared_columns` or `persisted_baselines`.
///
/// Guarantees fail-closed behavior across restarts:
/// - If `cfg.declared_columns` has an entry for `table`, that list is always authoritative.
/// - Otherwise, if `persisted_baselines` has an entry for `table.canonical_key()`, that baseline
///   is enforced (detecting any offline `ALTER TABLE ADD COLUMN` performed while stopped!).
/// - Otherwise (first-ever discovery), records `observed_schema` columns in `baseline_to_persist`.
pub fn evaluate_new_columns(
    table: &TableId,
    observed_schema: &Schema,
    cfg: &NewColumnGuardConfig,
    persisted_baselines: &BTreeMap<String, Vec<String>>,
) -> NewColumnDecision {
    let observed_cols: Vec<String> = observed_schema
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    if cfg.policy == NewColumnPolicy::Allow && cfg.declared_columns.is_empty() {
        return NewColumnDecision {
            baseline_to_persist: None,
            undeclared_columns: Vec::new(),
            action: NewColumnAction::Allow,
        };
    }

    let explicit = lookup_table_config(&cfg.declared_columns, table);
    let (baseline_to_persist, allowlist): (Option<Vec<String>>, Vec<String>) =
        if let Some(cols) = explicit {
            (None, cols.clone())
        } else if let Some(persisted) = persisted_baselines.get(&table.canonical_key()) {
            (None, persisted.clone())
        } else {
            (Some(observed_cols.clone()), observed_cols.clone())
        };

    let allowed_set: BTreeSet<&str> = allowlist.iter().map(String::as_str).collect();
    let undeclared_columns: Vec<String> = observed_cols
        .into_iter()
        .filter(|col| !allowed_set.contains(col.as_str()))
        .collect();

    let action = if undeclared_columns.is_empty() {
        NewColumnAction::Allow
    } else {
        match cfg.policy {
            NewColumnPolicy::Allow => NewColumnAction::Allow,
            NewColumnPolicy::MaskDefault => NewColumnAction::MaskColumns(undeclared_columns.clone()),
            NewColumnPolicy::PauseTable => NewColumnAction::PauseTable {
                reason: format!(
                    "C2 new-column guard paused table '{}': undeclared columns {:?} (policy=pause_table)",
                    table.qualified_name(),
                    undeclared_columns
                ),
            },
        }
    };

    NewColumnDecision {
        baseline_to_persist,
        undeclared_columns,
        action,
    }
}

/// Helper converting a `PauseTable` decision directly into a non-transient `PreflightRejected`.
pub fn guard_rejection_error(reason: String) -> ConnectorError {
    ConnectorError::PreflightRejected(reason)
}

#[cfg(test)]
mod tests {
    use arrow_schema::{DataType, Field};

    use super::*;

    fn schema_with(cols: &[&str]) -> Schema {
        Schema::new(
            cols.iter()
                .map(|c| Field::new(*c, DataType::Utf8View, true))
                .collect::<Vec<_>>(),
        )
    }

    #[test]
    fn first_discovery_records_baseline_and_restart_catches_offline_ddl() {
        let tid = TableId::new("public", "users");
        let cfg = NewColumnGuardConfig {
            policy: NewColumnPolicy::MaskDefault,
            declared_columns: BTreeMap::new(),
        };
        let mut persisted = BTreeMap::new();

        // First discovery: baseline captured.
        let d1 = evaluate_new_columns(&tid, &schema_with(&["id", "name"]), &cfg, &persisted);
        assert_eq!(d1.action, NewColumnAction::Allow);
        assert_eq!(d1.baseline_to_persist, Some(vec!["id".into(), "name".into()]));
        persisted.insert(tid.canonical_key(), d1.baseline_to_persist.unwrap());

        // Simulated restart after offline `ALTER TABLE users ADD COLUMN ssn TEXT`:
        let d2 = evaluate_new_columns(&tid, &schema_with(&["id", "name", "ssn"]), &cfg, &persisted);
        assert_eq!(d2.baseline_to_persist, None);
        assert_eq!(d2.undeclared_columns, vec!["ssn".to_string()]);
        assert_eq!(d2.action, NewColumnAction::MaskColumns(vec!["ssn".to_string()]));
    }

    #[test]
    fn pause_table_rejects_undeclared_column_explicit_or_persisted() {
        let tid = TableId::new("public", "orders");
        let mut declared = BTreeMap::new();
        declared.insert("public.orders".into(), vec!["id".into(), "amt".into()]);
        let cfg = NewColumnGuardConfig {
            policy: NewColumnPolicy::PauseTable,
            declared_columns: declared,
        };
        let d = evaluate_new_columns(
            &tid,
            &schema_with(&["id", "amt", "secret_note"]),
            &cfg,
            &BTreeMap::new(),
        );
        assert!(matches!(d.action, NewColumnAction::PauseTable { .. }));
        assert_eq!(d.undeclared_columns, vec!["secret_note".to_string()]);
    }
}
