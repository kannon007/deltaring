//! Commercial C2: Zero-Copy Cross-Table Privacy Masking Cartridge (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, ZERO L0/L1 core
//! changes. Untouched Arrow columns are passed through via O(1) `Arc::clone`; masked string
//! columns emit Arrow `StringViewArray`; dynamic fail-closed columns can be injected by the
//! connector's `NewColumnPolicy::MaskDefault` via a shared `Arc<RwLock<BTreeSet<String>>>`.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, RwLock};

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{frame_flags, CartridgeContract, CoreError, DeltaBatch, LazyDlqBuilder};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::privacy_eval::{fail_closed_default_rule, mask_column_with_rule};
use crate::proto::OperatorNode;

fn default_privacy_domain() -> String {
    "default".to_string()
}

fn default_mask_char() -> char {
    '*'
}

/// JSON path field rule for in-place zero-DOM JSON masking.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JsonFieldMaskRule {
    pub path: String,
    pub kind: Box<MaskRuleKind>,
}

/// Declarative per-column masking rule (no heuristic guessing).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MaskRuleKind {
    /// Deterministic keyed HMAC-SHA256 tokenization (`tok_<hex>`), preserving cross-table `JOIN`s.
    HmacToken {
        #[serde(default)]
        domain: Option<String>,
        #[serde(default)]
        prefix: Option<String>,
        #[serde(default)]
        hex_len: Option<usize>,
    },
    /// Deterministic keyed HMAC-SHA256 63-bit integer token, preserving `Int64` FK/PK `JOIN`s.
    HmacInt64 {
        #[serde(default)]
        domain: Option<String>,
    },
    Phone,
    IdCard,
    BankCard,
    Email {
        #[serde(default)]
        hash_local: bool,
        #[serde(default)]
        domain: Option<String>,
    },
    KeepPrefixSuffix {
        prefix: usize,
        suffix: usize,
        #[serde(default = "default_mask_char")]
        mask_char: char,
    },
    Constant {
        value: String,
    },
    RedactNull,
    NumericPerturb {
        max_pct: f64,
        #[serde(default)]
        domain: Option<String>,
    },
    JsonPaths {
        paths: Vec<JsonFieldMaskRule>,
    },
}

/// Explicit rule binding a column name to a [`MaskRuleKind`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PrivacyColumnRule {
    pub column: String,
    #[serde(flatten)]
    pub kind: MaskRuleKind,
}

/// Configuration for [`PrivacyMaskCartridge`]. Redacts `key` in `Debug` output.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct PrivacyMaskConfig {
    /// Secret HMAC key material (never logged or emitted in `Debug`).
    pub key: String,
    #[serde(default = "default_privacy_domain")]
    pub default_domain: String,
    #[serde(default)]
    pub rules: Vec<PrivacyColumnRule>,
}

impl fmt::Debug for PrivacyMaskConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrivacyMaskConfig")
            .field("key", &"[REDACTED]")
            .field("default_domain", &self.default_domain)
            .field("rules", &self.rules)
            .finish()
    }
}

/// Stateless, zero-copy cross-table privacy masking operator (`OperatorCartridge`).
pub struct PrivacyMaskCartridge {
    config: PrivacyMaskConfig,
    rules_by_col: BTreeMap<String, MaskRuleKind>,
    fail_closed_columns: Arc<RwLock<BTreeSet<String>>>,
}

impl PrivacyMaskCartridge {
    pub fn new(config: PrivacyMaskConfig) -> Result<Self, PlanError> {
        if config.key.is_empty() {
            return Err(PlanError::InvalidConfig {
                node_id: 0,
                kind: "privacy_mask".into(),
                reason: "privacy masking key must be non-empty".into(),
            });
        }
        let mut rules_by_col = BTreeMap::new();
        for rule in &config.rules {
            if rule.column.trim().is_empty() {
                return Err(PlanError::InvalidConfig {
                    node_id: 0,
                    kind: "privacy_mask".into(),
                    reason: "privacy rule column name must be non-empty".into(),
                });
            }
            validate_rule_kind(&rule.kind)?;
            rules_by_col.insert(rule.column.clone(), rule.kind.clone());
        }
        Ok(Self {
            config,
            rules_by_col,
            fail_closed_columns: Arc::new(RwLock::new(BTreeSet::new())),
        })
    }

    pub fn from_node(node: &OperatorNode) -> Result<Box<dyn OperatorCartridge>, PlanError> {
        let cfg: PrivacyMaskConfig = serde_json::from_slice(&node.config_payload).map_err(|e| {
            PlanError::InvalidConfig {
                node_id: node.node_id,
                kind: node.operator_kind.clone(),
                reason: e.to_string(),
            }
        })?;
        Ok(Box::new(Self::new(cfg)?))
    }

    /// Returns a shared thread-safe handle for dynamic fail-closed column registration
    /// (`NewColumnPolicy::MaskDefault`) without altering L0/L1 traits.
    pub fn fail_closed_columns_handle(&self) -> Arc<RwLock<BTreeSet<String>>> {
        Arc::clone(&self.fail_closed_columns)
    }

    /// Registers undeclared columns for immediate fail-closed masking.
    pub fn add_fail_closed_columns(&self, cols: &[String]) {
        let mut guard = self
            .fail_closed_columns
            .write()
            .unwrap_or_else(|p| p.into_inner());
        for c in cols {
            guard.insert(c.clone());
        }
    }
}

fn validate_rule_kind(kind: &MaskRuleKind) -> Result<(), PlanError> {
    match kind {
        MaskRuleKind::NumericPerturb { max_pct, .. } => {
            if !max_pct.is_finite() || *max_pct < 0.0 || *max_pct > 1.0 {
                return Err(PlanError::InvalidConfig {
                    node_id: 0,
                    kind: "privacy_mask".into(),
                    reason: format!("numeric_perturb max_pct must be in [0.0, 1.0], got {max_pct}"),
                });
            }
        }
        MaskRuleKind::JsonPaths { paths } => {
            if paths.is_empty() {
                return Err(PlanError::InvalidConfig {
                    node_id: 0,
                    kind: "privacy_mask".into(),
                    reason: "json_paths rule requires at least one path".into(),
                });
            }
            for p in paths {
                if p.path.trim().is_empty() {
                    return Err(PlanError::InvalidConfig {
                        node_id: 0,
                        kind: "privacy_mask".into(),
                        reason: "json_paths path must be non-empty".into(),
                    });
                }
                if matches!(*p.kind, MaskRuleKind::JsonPaths { .. }) {
                    return Err(PlanError::InvalidConfig {
                        node_id: 0,
                        kind: "privacy_mask".into(),
                        reason: "nested json_paths inside json_paths is not supported".into(),
                    });
                }
                validate_rule_kind(&p.kind)?;
            }
        }
        _ => {}
    }
    Ok(())
}

impl OperatorCartridge for PrivacyMaskCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "privacy_mask",
            read_columns: &[],
            write_columns: &[],
            is_associative: true,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        let cols: Vec<String> = self.rules_by_col.keys().cloned().collect();
        (cols.clone(), cols)
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let dynamic_fc = self
            .fail_closed_columns
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if self.rules_by_col.is_empty() && dynamic_fc.is_empty() {
            return Ok(batch);
        }

        let schema = batch.payload.schema();
        let rows = batch.num_rows();
        let mut dlq = LazyDlqBuilder::new(rows);
        let mut fields: Vec<Arc<Field>> = Vec::with_capacity(schema.fields().len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
        let key = self.config.key.as_bytes();
        let mut any_changed = false;

        for (idx, field) in schema.fields().iter().enumerate() {
            let col = batch.payload.column(idx);
            let rule_opt = self.rules_by_col.get(field.name()).cloned().or_else(|| {
                dynamic_fc
                    .contains(field.name())
                    .then(|| fail_closed_default_rule(field.data_type()))
            });
            if let Some(rule) = rule_opt {
                let (masked_arr, out_dt) = mask_column_with_rule(
                    col,
                    &rule,
                    key,
                    &self.config.default_domain,
                    &batch,
                    &mut dlq,
                )?;
                fields.push(Arc::new(Field::new(field.name(), out_dt, true)));
                arrays.push(masked_arr);
                any_changed = true;
            } else {
                fields.push(Arc::clone(field));
                arrays.push(Arc::clone(col));
            }
        }

        if any_changed {
            batch.payload =
                RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(CoreError::Arrow)?;
        }
        let (added_mask, mut entries) = dlq.finish();
        if let Some(ref mask) = added_mask {
            if mask.count_set_bits() > 0 {
                batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), Some(mask))?;
                batch.dlq_entries.append(&mut entries);
                batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
            }
        }
        Ok(batch)
    }
}
