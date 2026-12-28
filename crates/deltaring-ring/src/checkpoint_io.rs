use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;

use arrow_array::RecordBatch;
use bytes::Bytes;
use deltaring_core::{deterministic_hash64, CoreError, DeterministicHasher64};
use deltaring_state::checkpoint_fs::normalize_checkpoint_file_rel_path;
use deltaring_state::CheckpointFs;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::checkpoint::{
    CheckpointManifest, EpochFileMeta, SchemaHistoryEntry, SkewCombinerSnapshot, SkewHistoryEntry,
};
use crate::executor::DeterministicRingRuntime;
use crate::export::{
    export_batches_to_parquet, export_schema_to_parquet, import_batches_from_parquet,
};

const HASH_STREAM_BUF_BYTES: usize = 64 * 1024;

pub(crate) fn write_file_atomic(
    fs: &dyn CheckpointFs,
    rel_path: &str,
    bytes: &[u8],
) -> Result<(), CoreError> {
    fs.write_atomic(rel_path, bytes)
        .map_err(|e| CoreError::StateStore(format!("atomic write {rel_path}: {e}")))
}

/// Reads and verifies `CheckpointManifest` JSON + checksum via `fs.read_verified` (auto-repairs
/// from mirror replica when backed by `MirroredCheckpointFs`).
pub(crate) fn read_verified_manifest(
    fs: &dyn CheckpointFs,
    rel_path: &str,
) -> Result<CheckpointManifest, CoreError> {
    let raw = fs
        .read_latest_verified(rel_path, &|bytes| {
            let m: CheckpointManifest = serde_json::from_slice(bytes)
                .map_err(|e| format!("parse {rel_path}: {e}"))?;
            m.verify_checksum().map_err(|e| e.to_string())?;
            Ok(m.committed_epoch)
        })
        .map_err(|e| CoreError::StateStore(format!("read {rel_path}: {e}")))?;
    let manifest: CheckpointManifest = serde_json::from_slice(&raw)
        .map_err(|e| CoreError::StateStore(format!("parse {rel_path}: {e}")))?;
    manifest.verify_checksum()?;
    Ok(manifest)
}

/// Verifies `expected_checksum` of `rel_path`.
///
/// For local non-mirrored filesystems, streams through a fixed 64 KiB buffer in O(1) RAM.
/// For mirrored or remote filesystems, routes through `fs.read_verified` so corrupt primary
/// files trigger automatic read-repair from the mirror replica.
pub(crate) fn verify_file_checksum(
    fs: &dyn CheckpointFs,
    rel_path: &str,
    expected_checksum: u64,
) -> Result<u64, CoreError> {
    if !fs.is_mirrored() {
        if let Some(root) = fs.local_root() {
            let norm = normalize_checkpoint_file_rel_path(rel_path).map_err(|e| {
                CoreError::StateStore(format!("invalid checkpoint path '{rel_path}': {e}"))
            })?;
            let path = root.join(norm);
            let mut f = File::open(&path)
                .map_err(|e| CoreError::StateStore(format!("open {}: {e}", path.display())))?;
            let mut hasher = DeterministicHasher64::new();
            let mut buf = vec![0u8; HASH_STREAM_BUF_BYTES];
            let mut total_bytes = 0u64;
            loop {
                let n = f
                    .read(&mut buf)
                    .map_err(|e| CoreError::StateStore(format!("read {}: {e}", path.display())))?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                total_bytes = total_bytes
                    .checked_add(n as u64)
                    .ok_or_else(|| CoreError::StateStore("file length overflow".into()))?;
            }
            let actual = hasher.finish();
            if actual != expected_checksum {
                return Err(CoreError::StateStore(format!(
                    "checksum mismatch for {}: stored={expected_checksum:#018x}, actual={actual:#018x}",
                    path.display()
                )));
            }
            return Ok(total_bytes);
        }
    }
    let bytes = read_verified_file(fs, rel_path, expected_checksum)?;
    Ok(bytes.len() as u64)
}

pub(crate) fn read_verified_file(
    fs: &dyn CheckpointFs,
    rel_path: &str,
    expected_checksum: u64,
) -> Result<Vec<u8>, CoreError> {
    fs.read_verified(rel_path, &|bytes| {
        let actual = deterministic_hash64(bytes);
        if actual != expected_checksum {
            return Err(format!(
                "checksum mismatch for {rel_path}: stored={expected_checksum:#018x}, actual={actual:#018x}"
            ));
        }
        Ok(())
    })
    .map_err(|e| CoreError::StateStore(format!("read {rel_path}: {e}")))
}

/// Verifies `deterministic_hash64` checksums of every persisted epoch Parquet file.
pub(crate) fn verify_epoch_files(
    fs: &dyn CheckpointFs,
    files: &[EpochFileMeta],
) -> Result<(), CoreError> {
    for ef in files {
        let _ = verify_file_checksum(fs, &ef.parquet_file, ef.checksum_u64)?;
    }
    Ok(())
}

/// Integrity check specification for a pinned file during primary-to-mirror sync.
#[derive(Clone, Copy, Debug)]
enum PinnedVerifySpec {
    DataChecksum(u64),
    Manifest { expected_epoch: u64, expected_checksum: u64 },
}

fn collect_manifest_verify_specs(
    manifest: &CheckpointManifest,
    specs: &mut BTreeMap<String, PinnedVerifySpec>,
) {
    for meta in manifest.groups.iter().flatten() {
        if !meta.parquet_file.is_empty() {
            specs.insert(meta.parquet_file.clone(), PinnedVerifySpec::DataChecksum(meta.checksum_u64));
        }
    }
    for meta in &manifest.committed_epoch_files {
        if !meta.parquet_file.is_empty() {
            specs.insert(meta.parquet_file.clone(), PinnedVerifySpec::DataChecksum(meta.checksum_u64));
        }
    }
    for meta in &manifest.dlq_epoch_files {
        if !meta.parquet_file.is_empty() {
            specs.insert(meta.parquet_file.clone(), PinnedVerifySpec::DataChecksum(meta.checksum_u64));
        }
    }
}

fn verify_pinned_bytes(
    specs: &BTreeMap<String, PinnedVerifySpec>,
    rel_path: &str,
    bytes: &[u8],
) -> Result<(), String> {
    let Some(&spec) = specs.get(rel_path) else {
        return Err(format!("unregistered checkpoint path '{rel_path}'"));
    };
    match spec {
        PinnedVerifySpec::DataChecksum(expected) => {
            let actual = deterministic_hash64(bytes);
            if actual != expected {
                return Err(format!(
                    "checksum mismatch for {rel_path}: stored={expected:#018x}, actual={actual:#018x}"
                ));
            }
            Ok(())
        }
        PinnedVerifySpec::Manifest { expected_epoch, expected_checksum } => {
            let m: CheckpointManifest =
                serde_json::from_slice(bytes).map_err(|e| format!("parse {rel_path}: {e}"))?;
            m.verify_checksum().map_err(|e| e.to_string())?;
            if m.committed_epoch != expected_epoch || m.checksum_u64 != expected_checksum {
                return Err(format!(
                    "manifest mismatch for {rel_path}: expected epoch={expected_epoch} checksum={expected_checksum:#018x}, got epoch={} checksum={:#018x}",
                    m.committed_epoch, m.checksum_u64
                ));
            }
            Ok(())
        }
    }
}

/// Verifies every pinned data & manifest file before syncing from primary to mirror so primary
/// bit-rot can never overwrite a healthy mirror replica.
pub(crate) fn sync_manifest_to_mirror(
    fs: &dyn CheckpointFs,
    manifest: &CheckpointManifest,
    manifest_rel: Option<&str>,
    extra_committed: Option<&CheckpointManifest>,
    only_if_lagging: bool,
) -> std::io::Result<usize> {
    let mut specs = BTreeMap::new();
    if let Some(prev) = extra_committed {
        if prev.committed_epoch > 0 {
            collect_manifest_verify_specs(prev, &mut specs);
            specs.insert(
                "manifest.json".to_string(),
                PinnedVerifySpec::Manifest {
                    expected_epoch: prev.committed_epoch,
                    expected_checksum: prev.checksum_u64,
                },
            );
        }
    }
    collect_manifest_verify_specs(manifest, &mut specs);
    if let Some(rel) = manifest_rel {
        specs.insert(
            rel.to_string(),
            PinnedVerifySpec::Manifest {
                expected_epoch: manifest.committed_epoch,
                expected_checksum: manifest.checksum_u64,
            },
        );
    }
    let paths: Vec<String> = specs.keys().cloned().collect();
    let verify = |rel: &str, bytes: &[u8]| verify_pinned_bytes(&specs, rel, bytes);
    if only_if_lagging {
        fs.catchup_mirror_verified(&paths, &verify)
    } else {
        fs.ensure_mirror_has_verified(&paths, &verify)
    }
}

/// Verifies checksums of all persisted committed epoch Parquet files, appends any unpersisted
/// in-memory tail batches, and exports unified deterministic Zstd Parquet bytes.
pub(crate) fn export_all_committed_parquet(
    fs: &dyn CheckpointFs,
    files: &[EpochFileMeta],
    unpersisted_tail: &[RecordBatch],
) -> Result<Vec<u8>, CoreError> {
    let mut batches = Vec::with_capacity(files.len() + unpersisted_tail.len());
    for ef in files {
        let bytes = read_verified_file(fs, &ef.parquet_file, ef.checksum_u64)?;
        batches.extend(import_batches_from_parquet(&bytes)?);
    }
    batches.extend(unpersisted_tail.iter().cloned());
    export_batches_to_parquet(&batches)
}

/// Verifies checksums of all persisted epoch Parquet files and sums row counts from Parquet footers.
pub(crate) fn count_verified_epoch_rows(
    fs: &dyn CheckpointFs,
    files: &[EpochFileMeta],
    unpersisted_tail: &[RecordBatch],
) -> Result<usize, CoreError> {
    let mut total: usize = 0;
    for ef in files {
        let raw_rows = if !fs.is_mirrored() && fs.local_root().is_some() {
            let norm = normalize_checkpoint_file_rel_path(&ef.parquet_file).map_err(|e| {
                CoreError::StateStore(format!("invalid checkpoint path '{}': {e}", ef.parquet_file))
            })?;
            let len = verify_file_checksum(fs, &norm, ef.checksum_u64)?;
            if len == 0 {
                continue;
            }
            let path = fs.local_root().expect("local root").join(&norm);
            let file = File::open(&path)
                .map_err(|e| CoreError::StateStore(format!("open {}: {e}", path.display())))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)
                .map_err(|e| CoreError::StateStore(format!("invalid epoch parquet footer: {e}")))?;
            builder.metadata().file_metadata().num_rows()
        } else {
            let bytes = read_verified_file(fs, &ef.parquet_file, ef.checksum_u64)?;
            if bytes.is_empty() {
                continue;
            }
            let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .map_err(|e| CoreError::StateStore(format!("invalid epoch parquet footer: {e}")))?;
            builder.metadata().file_metadata().num_rows()
        };
        let file_rows = usize::try_from(raw_rows)
            .map_err(|_| CoreError::StateStore(format!("negative parquet row count: {raw_rows}")))?;
        total = total
            .checked_add(file_rows)
            .ok_or_else(|| CoreError::StateStore("epoch row count overflow".into()))?;
    }
    for batch in unpersisted_tail {
        total = total
            .checked_add(batch.num_rows())
            .ok_or_else(|| CoreError::StateStore("unpersisted row count overflow".into()))?;
    }
    Ok(total)
}

pub(crate) fn update_schema_history(
    next_manifest: &mut CheckpointManifest,
    runtime: &DeterministicRingRuntime,
    epoch_id: u64,
) -> Result<(), CoreError> {
    if next_manifest.schema_history.is_empty() && next_manifest.committed_epoch == 0 {
        if let Some((init_schema, init_ver)) = runtime.initial_schema() {
            next_manifest.schema_history.push(SchemaHistoryEntry {
                epoch_id: 0,
                schema_ver: *init_ver,
                schema_parquet_bytes: export_schema_to_parquet(init_schema)?,
            });
            next_manifest.active_schema_ver = *init_ver;
        }
    }
    for (&ep, meta) in runtime.barrier_meta() {
        if ep > epoch_id {
            break;
        }
        if let Some((ref schema, ver)) = meta.schema {
            if next_manifest.schema_history.last().map(|e| e.schema_ver) != Some(ver) {
                next_manifest.schema_history.push(SchemaHistoryEntry {
                    epoch_id: ep,
                    schema_ver: ver,
                    schema_parquet_bytes: export_schema_to_parquet(schema)?,
                });
            }
            next_manifest.active_schema_ver = ver;
        }
    }
    let min_ep = next_manifest.min_group_epoch();
    if let Some(pos) = next_manifest.schema_history.iter().rposition(|e| e.epoch_id <= min_ep) {
        next_manifest.schema_history.drain(..pos);
    }
    Ok(())
}

pub(crate) fn update_skew_history(
    next_manifest: &mut CheckpointManifest,
    runtime: &DeterministicRingRuntime,
    epoch_id: u64,
) {
    if next_manifest.skew_history.is_empty()
        && next_manifest.committed_epoch == 0
        && runtime.skew_combiner().is_some()
    {
        next_manifest.skew_history.push(SkewHistoryEntry {
            epoch_id: 0,
            snapshot: SkewCombinerSnapshot::default(),
        });
    }
    for (&ep, meta) in runtime.barrier_meta() {
        if ep > epoch_id {
            break;
        }
        if let Some(ref snap) = meta.skew {
            if next_manifest.skew_history.last().map(|e| e.epoch_id) != Some(ep) {
                next_manifest
                    .skew_history
                    .push(SkewHistoryEntry { epoch_id: ep, snapshot: snap.clone() });
            }
        }
    }
    let min_ep = next_manifest.min_group_epoch();
    if let Some(pos) = next_manifest.skew_history.iter().rposition(|e| e.epoch_id <= min_ep) {
        next_manifest.skew_history.drain(..pos);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaring_state::{LocalCheckpointFs, ScopedTempDir};

    #[test]
    fn count_verified_epoch_rows_rejects_traversal_drive_prefix_and_nul() {
        let outer = ScopedTempDir::new("ckpt_io_local_path_guard");
        let ckpt_dir = outer.join("ckpt");
        std::fs::create_dir_all(&ckpt_dir).unwrap();
        let outside = b"outside-file";
        std::fs::write(outer.join("escape.parquet"), outside).unwrap();
        let hash = deterministic_hash64(outside);
        let fs = LocalCheckpointFs::new(&ckpt_dir);

        for bad in ["../escape.parquet", "C:/escape.parquet", "C:\\escape.parquet", "a\0b.parquet"] {
            let err = count_verified_epoch_rows(
                &fs,
                &[EpochFileMeta {
                    epoch_id: 1,
                    parquet_file: bad.to_string(),
                    checksum_u64: hash,
                }],
                &[],
            )
            .unwrap_err();
            assert!(
                matches!(err, CoreError::StateStore(ref msg) if msg.contains("invalid checkpoint path")),
                "expected invalid checkpoint path for '{bad}', got {err:?}"
            );
        }
    }
}
