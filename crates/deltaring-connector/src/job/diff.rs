//! Offline Job Configuration Diff & Checkpoint / Ring Snapshot Compatibility Validator (`B1.4`).

use std::fs;
use std::path::Path;

use bytes::Bytes;
use deltaring_ring::CheckpointManifest;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;

use crate::job::spec::{JobReadMode, JobSpec};
use crate::model::{ConnectorError, SyncPhase, TableId};
use crate::runner::{FsSyncCheckpointStore, SyncCheckpointStore};

#[derive(Copy, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiffImpact {
    ReloadSafe,
    RestartRequired,
    BreakingRequiresReset,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DiffEntry {
    pub field: String,
    pub impact: DiffImpact,
    pub detail: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RingSnapshotCompat {
    pub table_dir: String,
    pub committed_epoch: u64,
    pub active_schema_ver: u32,
    pub schema_columns: Vec<String>,
    pub operator_fingerprints: Vec<String>,
    pub compatible: bool,
    pub note: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct JobDiffReport {
    pub compatible: bool,
    pub max_impact: DiffImpact,
    pub changes: Vec<DiffEntry>,
    pub checkpoint_present: bool,
    pub checkpoint_pipeline_id: Option<u32>,
    pub checkpoint_committed_epoch: Option<u64>,
    pub retained_tables: Vec<String>,
    pub removed_tables: Vec<String>,
    pub quarantined_tables: Vec<String>,
    pub pending_2pc_tokens: usize,
    pub ring_snapshots: Vec<RingSnapshotCompat>,
}

/// Compares `old` vs `new` completely offline, additionally checking any persisted
/// `sync_manifest.json` and `ring/t*/manifest.json` under `old.state.checkpoint_dir`.
pub fn diff_job_specs(old: &JobSpec, new: &JobSpec) -> Result<JobDiffReport, ConnectorError> {
    let mut changes = Vec::new();

    if old.resolved_pipeline_id() != new.resolved_pipeline_id() {
        changes.push(DiffEntry {
            field: "pipeline_id".into(),
            impact: DiffImpact::BreakingRequiresReset,
            detail: format!("{} -> {}", old.resolved_pipeline_id(), new.resolved_pipeline_id()),
        });
    }
    if old.read_mode != new.read_mode {
        let impact = if matches!(
            (old.read_mode, new.read_mode),
            (JobReadMode::SnapshotThenCdc, JobReadMode::CdcOnly)
                | (JobReadMode::CdcOnly, JobReadMode::SnapshotThenCdc)
        ) {
            DiffImpact::RestartRequired
        } else {
            DiffImpact::BreakingRequiresReset
        };
        changes.push(DiffEntry {
            field: "read_mode".into(),
            impact,
            detail: format!("{} -> {}", old.read_mode.as_str(), new.read_mode.as_str()),
        });
    }
    if old.write_mode != new.write_mode {
        changes.push(DiffEntry {
            field: "write_mode".into(),
            impact: DiffImpact::RestartRequired,
            detail: format!("'{}' -> '{}'", old.write_mode.0, new.write_mode.0),
        });
    }
    if old.source != new.source {
        let same_kind = std::mem::discriminant(&old.source) == std::mem::discriminant(&new.source);
        changes.push(DiffEntry {
            field: "source".into(),
            impact: if same_kind { DiffImpact::RestartRequired } else { DiffImpact::BreakingRequiresReset },
            detail: if same_kind {
                "source endpoint/options changed (requires restart)".into()
            } else {
                "source connector kind changed (requires fresh checkpoint)".into()
            },
        });
    }
    if old.sink != new.sink {
        let same_kind = std::mem::discriminant(&old.sink) == std::mem::discriminant(&new.sink);
        changes.push(DiffEntry {
            field: "sink".into(),
            impact: if same_kind { DiffImpact::RestartRequired } else { DiffImpact::BreakingRequiresReset },
            detail: if same_kind {
                "sink endpoint/commit options changed (requires restart)".into()
            } else {
                "sink connector kind changed (requires fresh checkpoint)".into()
            },
        });
    }
    if old.state.checkpoint_dir != new.state.checkpoint_dir {
        changes.push(DiffEntry {
            field: "state.checkpoint_dir".into(),
            impact: DiffImpact::BreakingRequiresReset,
            detail: format!("{} -> {}", old.state.checkpoint_dir.display(), new.state.checkpoint_dir.display()),
        });
    }
    if old.tables != new.tables {
        let has_join_route = old.transform.as_ref().is_some_and(|t| t.join_route.is_some())
            || new.transform.as_ref().is_some_and(|t| t.join_route.is_some());
        changes.push(DiffEntry {
            field: "tables".into(),
            impact: if has_join_route { DiffImpact::RestartRequired } else { DiffImpact::ReloadSafe },
            detail: format!(
                "include {:?} -> {:?}, exclude {:?} -> {:?}, namespaces {:?} -> {:?}{}",
                old.tables.include, new.tables.include, old.tables.exclude, new.tables.exclude,
                old.tables.namespaces, new.tables.namespaces,
                if has_join_route { " (join_route active: requires restart)" } else { "" }
            ),
        });
    }
    if old.transform != new.transform {
        let only_wasm = matches!(
            (&old.transform, &new.transform),
            (Some(a), Some(b)) if crate::job::config_m2::transform_only_wasm_changed(a, b)
        );
        changes.push(DiffEntry {
            field: "transform".into(),
            impact: if only_wasm { DiffImpact::ReloadSafe } else { DiffImpact::RestartRequired },
            detail: if only_wasm {
                "wasm module/limits changed (SIGHUP hot-reload safe)".into()
            } else {
                "transform SQL/topology/privacy/callout/join/target changed".into()
            },
        });
    }
    if old.limits != new.limits {
        changes.push(DiffEntry {
            field: "limits".into(),
            impact: DiffImpact::RestartRequired,
            detail: "limits configuration changed".into(),
        });
    }
    if old.observability != new.observability {
        changes.push(DiffEntry {
            field: "observability".into(),
            impact: DiffImpact::RestartRequired,
            detail: "observability endpoints/thresholds changed".into(),
        });
    }
    if old.reconcile != new.reconcile {
        changes.push(DiffEntry {
            field: "reconcile".into(),
            impact: DiffImpact::RestartRequired,
            detail: "reconcile fingerprint/checksum config changed".into(),
        });
    }

    let mut report = JobDiffReport {
        compatible: true,
        max_impact: DiffImpact::ReloadSafe,
        changes,
        checkpoint_present: false,
        checkpoint_pipeline_id: None,
        checkpoint_committed_epoch: None,
        retained_tables: Vec::new(),
        removed_tables: Vec::new(),
        quarantined_tables: Vec::new(),
        pending_2pc_tokens: 0,
        ring_snapshots: Vec::new(),
    };

    let ckpt_dir = &old.state.checkpoint_dir;
    if ckpt_dir.join("sync_manifest.json").exists() {
        let store = FsSyncCheckpointStore::new(ckpt_dir)?;
        if let Some(ckpt) = store.load()? {
            report.checkpoint_present = true;
            report.checkpoint_pipeline_id = Some(ckpt.pipeline_id);
            report.checkpoint_committed_epoch = Some(ckpt.committed_epoch);
            report.pending_2pc_tokens = ckpt.state.pending_sink_tokens.len();
            if ckpt.pipeline_id != new.resolved_pipeline_id() {
                report.changes.push(DiffEntry {
                    field: "checkpoint.pipeline_id".into(),
                    impact: DiffImpact::BreakingRequiresReset,
                    detail: format!(
                        "existing sync_manifest.json has pipeline_id={}, new job has {}",
                        ckpt.pipeline_id, new.resolved_pipeline_id()
                    ),
                });
            }
            for (canon_key, prog) in &ckpt.state.table_progress {
                if let Some(tid) = parse_canonical_table_key(canon_key) {
                    let qn = tid.qualified_name();
                    if matches!(prog.phase, SyncPhase::Quarantined { .. }) {
                        report.quarantined_tables.push(qn.clone());
                    }
                    if new.tables.matches(&tid) {
                        report.retained_tables.push(qn);
                    } else {
                        report.removed_tables.push(qn);
                    }
                }
            }
        }
    }

    inspect_ring_snapshots(ckpt_dir, old, new, &mut report)?;

    for ch in &report.changes {
        if ch.impact > report.max_impact {
            report.max_impact = ch.impact;
        }
    }
    if report.ring_snapshots.iter().any(|r| !r.compatible) {
        report.max_impact = DiffImpact::BreakingRequiresReset;
    }
    report.compatible = report.max_impact != DiffImpact::BreakingRequiresReset;
    Ok(report)
}

fn inspect_ring_snapshots(
    ckpt_dir: &Path,
    old: &JobSpec,
    new: &JobSpec,
    report: &mut JobDiffReport,
) -> Result<(), ConnectorError> {
    let ring_root = ckpt_dir.join("ring");
    if !ring_root.is_dir() {
        return Ok(());
    }
    let mut dirs: Vec<_> = fs::read_dir(&ring_root)?
        .filter_map(Result::ok)
        .filter(|e| e.path().is_dir())
        .collect();
    dirs.sort_by_key(|e| e.file_name());

    let sql_or_topo_changed = old.transform.as_ref().map(|t| (&t.sql, &t.topology_pb))
        != new.transform.as_ref().map(|t| (&t.sql, &t.topology_pb));
    let removed_transform = new.transform.is_none();

    for entry in dirs {
        let mpath = entry.path().join("manifest.json");
        if !mpath.exists() {
            continue;
        }
        let dir_name = entry.file_name().to_string_lossy().into_owned();
        let raw = fs::read(&mpath)?;
        let manifest: CheckpointManifest = serde_json::from_slice(&raw)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt ring/{dir_name}/manifest.json: {e}")))?;
        manifest.verify_checksum()?;
        let cols = match manifest.schema_history.last() {
            Some(sh) => ParquetRecordBatchReaderBuilder::try_new(Bytes::from(sh.schema_parquet_bytes.clone()))
                .map_err(|e| ConnectorError::Protocol(format!("decode ring schema parquet: {e}")))?
                .schema()
                .fields()
                .iter()
                .map(|f| format!("{}:{:?}", f.name(), f.data_type()))
                .collect(),
            None => Vec::new(),
        };
        let (compat, note) = if manifest.pipeline_id != new.resolved_pipeline_id() {
            (false, format!("ring pipeline_id={} mismatches new {}", manifest.pipeline_id, new.resolved_pipeline_id()))
        } else if removed_transform {
            (false, "existing stateful ring snapshot present but new job removes transform".into())
        } else if sql_or_topo_changed {
            (false, "stateful transform SQL/topology changed with active ring snapshot on disk; clear ring/ or reset checkpoint".into())
        } else {
            (true, "ring snapshot checksum & transform topology compatible".into())
        };
        let op_fps: Vec<String> = manifest
            .operator_state_fingerprints
            .iter()
            .map(|fp| {
                format!(
                    "slot{}:{}:{:016x}",
                    fp.slot_id, fp.operator_kind, fp.config_compat_hash
                )
            })
            .collect();
        report.ring_snapshots.push(RingSnapshotCompat {
            table_dir: dir_name,
            committed_epoch: manifest.committed_epoch,
            active_schema_ver: manifest.active_schema_ver,
            schema_columns: cols,
            operator_fingerprints: op_fps,
            compatible: compat,
            note,
        });
    }
    Ok(())
}

/// Parses [`TableId::canonical_key`] (`c-|n<len>:<ns>|t<len>:<name>` or `c<len>:<cat>|...`).
pub fn parse_canonical_table_key(key: &str) -> Option<TableId> {
    let (cat, rest) = if let Some(r) = key.strip_prefix("c-|") {
        (None, r)
    } else {
        let r = key.strip_prefix('c')?;
        let colon = r.find(':')?;
        let len: usize = r[..colon].parse().ok()?;
        let after = &r[colon + 1..];
        let cat_s = after.get(..len)?.to_string();
        let rem = after.get(len..)?.strip_prefix('|')?;
        (Some(cat_s), rem)
    };
    let r = rest.strip_prefix('n')?;
    let colon = r.find(':')?;
    let nlen: usize = r[..colon].parse().ok()?;
    let after = &r[colon + 1..];
    let ns = after.get(..nlen)?.to_string();
    let rem = after.get(nlen..)?.strip_prefix("|t")?;
    let colon2 = rem.find(':')?;
    let tlen: usize = rem[..colon2].parse().ok()?;
    let name = rem[colon2 + 1..].get(..tlen)?.to_string();
    Some(match cat {
        Some(c) => TableId::with_catalog(c, ns, name),
        None => TableId::new(ns, name),
    })
}
