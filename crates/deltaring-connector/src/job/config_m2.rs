//! M2 Declarative Job Configuration Blocks (`B4.2` Watermark, `B5.1` State Retention,
//! `B5.2` OS RSS / Disk-Full Resource Guard, `P1` Wasm ABI v2 columns, `B4.1` Join Routing,
//! and Commercial `C2` Privacy Masking).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero concrete DB/plan crate deps, and secret redaction.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use arrow_array::{
    Array, Int64Array, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use deltaring_core::DeltaBatch;
use deltaring_state::MirrorErrorPolicy;
use serde::{Deserialize, Serialize};

use crate::job::endpoints::RedactedString;
use crate::job::endpoints_m2::S3EndpointSpec;
use crate::model::{ConnectorError, TableId};
use crate::new_column_guard::{lookup_table_config, NewColumnGuardConfig, NewColumnPolicy};

fn d_retain_checkpoints() -> usize {
    3
}

fn d_true() -> bool {
    true
}

fn d_min_free_disk_bytes() -> u64 {
    256 * 1024 * 1024
}

fn d_sample_interval_ms() -> u64 {
    500
}

fn d_default_domain() -> String {
    "default".to_string()
}

/// Event-time watermark extraction config (`B4.2`, strictly `FrameEnvelope.watermark_ts`, zero wall-clock).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatermarkConfig {
    pub event_time_column: String,
    #[serde(default)]
    pub max_out_of_orderness_ms: i64,
}

impl WatermarkConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.event_time_column.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "transform.watermark.event_time_column must be non-empty".into(),
            ));
        }
        if self.max_out_of_orderness_ms < 0 {
            return Err(ConnectorError::InvalidInput(
                "transform.watermark.max_out_of_orderness_ms must be >= 0".into(),
            ));
        }
        Ok(())
    }

    /// Scans valid non-null rows in `frame` for the maximum event timestamp and returns
    /// `(max_ts, scaled_out_of_orderness)` using zero wall-clock reads.
    pub fn extract_batch_max_event_ts(&self, frame: &DeltaBatch) -> Option<(i64, i64)> {
        let col = frame.payload.column_by_name(&self.event_time_column)?;
        let rows = frame.num_rows();
        let mut best: Option<i64> = None;
        let mut ood = self.max_out_of_orderness_ms;
        if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
            for r in 0..rows { if frame.is_row_valid(r) && !a.is_null(r) { best = Some(best.map_or(a.value(r), |b| b.max(a.value(r)))); } }
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampMicrosecondArray>() {
            ood = self.max_out_of_orderness_ms.saturating_mul(1_000);
            for r in 0..rows { if frame.is_row_valid(r) && !a.is_null(r) { best = Some(best.map_or(a.value(r), |b| b.max(a.value(r)))); } }
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampMillisecondArray>() {
            for r in 0..rows { if frame.is_row_valid(r) && !a.is_null(r) { best = Some(best.map_or(a.value(r), |b| b.max(a.value(r)))); } }
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampSecondArray>() {
            ood = self.max_out_of_orderness_ms / 1_000;
            for r in 0..rows { if frame.is_row_valid(r) && !a.is_null(r) { best = Some(best.map_or(a.value(r), |b| b.max(a.value(r)))); } }
        } else if let Some(a) = col.as_any().downcast_ref::<TimestampNanosecondArray>() {
            ood = self.max_out_of_orderness_ms.saturating_mul(1_000_000);
            for r in 0..rows { if frame.is_row_valid(r) && !a.is_null(r) { best = Some(best.map_or(a.value(r), |b| b.max(a.value(r)))); } }
        }
        best.map(|ts| (ts, ood))
    }
}

/// Bounded checkpoint & PG orphan staging-table GC configuration (`B5.1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateRetentionConfig {
    #[serde(default = "d_retain_checkpoints")]
    pub retain_checkpoints: usize,
    #[serde(default = "d_true")]
    pub gc_orphan_staging_tables: bool,
}

impl Default for StateRetentionConfig {
    fn default() -> Self {
        Self {
            retain_checkpoints: d_retain_checkpoints(),
            gc_orphan_staging_tables: true,
        }
    }
}

impl StateRetentionConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if !(1..=64).contains(&self.retain_checkpoints) {
            return Err(ConnectorError::InvalidInput(format!(
                "state.retention.retain_checkpoints must be in 1..=64, got {}",
                self.retain_checkpoints
            )));
        }
        Ok(())
    }
}

/// Real OS physical RSS & local checkpoint disk headroom guard configuration (`B5.2`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceGuardConfig {
    #[serde(default)]
    pub max_rss_bytes: Option<u64>,
    #[serde(default = "d_min_free_disk_bytes")]
    pub min_free_disk_bytes: u64,
    #[serde(default = "d_sample_interval_ms")]
    pub sample_interval_ms: u64,
}

impl Default for ResourceGuardConfig {
    fn default() -> Self {
        Self {
            max_rss_bytes: None,
            min_free_disk_bytes: d_min_free_disk_bytes(),
            sample_interval_ms: d_sample_interval_ms(),
        }
    }
}

impl ResourceGuardConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.max_rss_bytes == Some(0) {
            return Err(ConnectorError::InvalidInput(
                "limits.resource_guard.max_rss_bytes must be >= 1 when set".into(),
            ));
        }
        if self.sample_interval_ms < 50 {
            return Err(ConnectorError::InvalidInput(
                "limits.resource_guard.sample_interval_ms must be >= 50".into(),
            ));
        }
        Ok(())
    }
}

/// Declarative Arrow C ABI v2 output column descriptor in `transform.wasm.output_columns` (`P1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WasmV2ColumnConfig {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
    #[serde(default)]
    pub precision: Option<u8>,
    #[serde(default)]
    pub scale: Option<i8>,
}

/// Declarative 2-table streaming join routing config sharing ONE `sink_ord` & `RingTransformStage` (`B4.1`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JoinRouteConfig {
    /// Exactly 2 source table names (`[left_table, right_table]`).
    pub tables: Vec<String>,
    /// Shared target sink table name (`target_table` or `ns.target_table`).
    pub target_table: String,
}

impl JoinRouteConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.tables.len() != 2 {
            return Err(ConnectorError::InvalidInput(
                "transform.join_route.tables must specify exactly 2 source tables [left, right]".into(),
            ));
        }
        if self.tables[0].trim().is_empty()
            || self.tables[1].trim().is_empty()
            || self.tables[0] == self.tables[1]
        {
            return Err(ConnectorError::InvalidInput(
                "transform.join_route.tables must contain 2 distinct non-empty table names".into(),
            ));
        }
        if self.target_table.trim().is_empty() {
            return Err(ConnectorError::InvalidInput(
                "transform.join_route.target_table must be non-empty".into(),
            ));
        }
        Ok(())
    }
}

pub fn validate_transform_m2(
    tr: &crate::job::spec::TransformSpec,
) -> Result<(), ConnectorError> {
    if tr.sql.is_some() && tr.topology_pb.is_some() {
        return Err(ConnectorError::InvalidInput(
            "transform.sql and transform.topology_pb are mutually exclusive".into(),
        ));
    }
    if tr.sql.is_none()
        && tr.wasm.is_none()
        && tr.topology_pb.is_none()
        && tr.privacy.is_none()
        && tr.callout.is_none()
    {
        return Err(ConnectorError::InvalidInput(
            "transform block must specify sql, wasm, topology_pb, privacy, or callout".into(),
        ));
    }
    if tr.wasm.as_ref().is_some_and(|w| w.max_memory_mb == 0) {
        return Err(ConnectorError::InvalidInput(
            "transform.wasm.max_memory_mb must be >= 1".into(),
        ));
    }
    if let Some(ref wm) = tr.watermark {
        wm.validate()?;
    }
    if let Some(ref jr) = tr.join_route {
        jr.validate()?;
    }
    if let Some(ref pr) = tr.privacy {
        pr.validate()?;
    }
    if let Some(ref co) = tr.callout {
        co.validate()?;
    }
    Ok(())
}

/// Returns `true` iff two differing [`TransformSpec`]s differ ONLY in `wasm` while both keep `wasm` active.
pub(crate) fn transform_only_wasm_changed(a: &crate::job::spec::TransformSpec, b: &crate::job::spec::TransformSpec) -> bool {
    a.table == b.table && a.sql == b.sql && a.topology_pb == b.topology_pb && a.watermark == b.watermark
        && a.join_route == b.join_route && a.privacy == b.privacy && a.callout == b.callout
        && a.wasm.is_some() && b.wasm.is_some()
}

/// Commercial C2 privacy masking & explicit new-column DDL guard block under `transform.privacy`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivacyJobConfig {
    #[serde(default)]
    pub key: Option<RedactedString>,
    #[serde(default)]
    pub key_file: Option<PathBuf>,
    #[serde(default = "d_default_domain")]
    pub default_domain: String,
    #[serde(default)]
    pub new_column_policy: NewColumnPolicy,
    #[serde(default)]
    pub declared_columns: BTreeMap<String, Vec<String>>,
    /// Explicit per-table rule definitions (JSON objects matching `PrivacyColumnRule`).
    #[serde(default)]
    pub rules: BTreeMap<String, Vec<serde_json::Value>>,
}

impl PrivacyJobConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        if self.key.is_some() && self.key_file.is_some() {
            return Err(ConnectorError::InvalidInput(
                "transform.privacy.key and transform.privacy.key_file are mutually exclusive".into(),
            ));
        }
        let needs_key = !self.rules.is_empty()
            || self.new_column_policy == NewColumnPolicy::MaskDefault;
        if needs_key && self.key.is_none() && self.key_file.is_none() {
            return Err(ConnectorError::InvalidInput(
                "transform.privacy requires 'key' (via ${ENV:...}) or 'key_file' when rules or mask_default are active".into(),
            ));
        }
        if let Some(ref k) = self.key {
            if k.as_str().is_empty() {
                return Err(ConnectorError::InvalidInput(
                    "transform.privacy.key must be non-empty".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn resolve_key(&self) -> Result<Option<String>, ConnectorError> {
        if let Some(ref k) = self.key {
            return Ok(Some(k.as_str().to_string()));
        }
        if let Some(ref path) = self.key_file {
            let raw = fs::read_to_string(path).map_err(|e| {
                ConnectorError::InvalidInput(format!(
                    "read transform.privacy.key_file '{}': {e}",
                    path.display()
                ))
            })?;
            let trimmed = raw.trim().to_string();
            if trimmed.is_empty() {
                return Err(ConnectorError::InvalidInput(format!(
                    "transform.privacy.key_file '{}' is empty",
                    path.display()
                )));
            }
            return Ok(Some(trimmed));
        }
        Ok(None)
    }

    pub fn guard_config(&self) -> NewColumnGuardConfig {
        NewColumnGuardConfig {
            policy: self.new_column_policy,
            declared_columns: self.declared_columns.clone(),
        }
    }

    pub fn rules_for_table(&self, table: &TableId) -> Option<&Vec<serde_json::Value>> {
        lookup_table_config(&self.rules, table)
            .or_else(|| self.rules.get("*"))
    }
}

/// Optional S2 secondary checkpoint mirror (`state.checkpoint_mirror`) for read-repair & local-disk loss recovery.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckpointMirrorConfig {
    /// Local secondary-disk mirror directory (physical hosts without object storage).
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Dedicated S3/MinIO object-store mirror endpoint.
    #[serde(default)]
    pub s3: Option<S3EndpointSpec>,
    /// Reuse the job sink's S3 endpoint under `_deltaring_checkpoints/<job_name>`.
    #[serde(default)]
    pub use_sink_s3: bool,
    /// Failure handling when mirror writes fail (`warn` default | `fail_closed`).
    #[serde(default)]
    pub on_mirror_error: MirrorErrorPolicy,
}

impl CheckpointMirrorConfig {
    pub fn validate(&self) -> Result<(), ConnectorError> {
        let count = usize::from(self.dir.is_some())
            + usize::from(self.s3.is_some())
            + usize::from(self.use_sink_s3);
        if count == 0 {
            return Err(ConnectorError::InvalidInput(
                "state.checkpoint_mirror requires one of 'dir', 's3', or 'use_sink_s3: true'".into(),
            ));
        }
        if count > 1 {
            return Err(ConnectorError::InvalidInput(
                "state.checkpoint_mirror 'dir', 's3', and 'use_sink_s3' are mutually exclusive".into(),
            ));
        }
        if let Some(ref s3) = self.s3 {
            s3.validate("state.checkpoint_mirror.s3")?;
        }
        Ok(())
    }
}

pub(crate) fn push_mirror_secrets<'a>(
    cfg: Option<&'a CheckpointMirrorConfig>,
    out: &mut Vec<&'a str>,
) {
    if let Some(s3) = cfg.and_then(|m| m.s3.as_ref()) {
        if let Some(ref sec) = s3.secret_key {
            if !sec.as_str().is_empty() {
                out.push(sec.as_str());
            }
        }
        if let Some(ref tok) = s3.session_token {
            if !tok.as_str().is_empty() {
                out.push(tok.as_str());
            }
        }
    }
}
