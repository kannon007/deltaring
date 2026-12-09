use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use arrow_array::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltaring_core::{deterministic_hash64, CoreError};

use crate::checkpoint::EpochFileMeta;
use crate::export::{export_batches_to_parquet, import_batches_from_parquet};

pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), CoreError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| CoreError::StateStore(format!("mkdir {}: {e}", parent.display())))?;
    }
    let mut tmp_os = path.as_os_str().to_os_string();
    tmp_os.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp_os);
    {
        let mut f = File::create(&tmp)
            .map_err(|e| CoreError::StateStore(format!("create {}: {e}", tmp.display())))?;
        f.write_all(bytes)
            .map_err(|e| CoreError::StateStore(format!("write {}: {e}", tmp.display())))?;
        f.sync_all()
            .map_err(|e| CoreError::StateStore(format!("sync {}: {e}", tmp.display())))?;
    }
    fs::rename(&tmp, path)
        .map_err(|e| CoreError::StateStore(format!("rename {}: {e}", path.display())))?;
    Ok(())
}

pub(crate) fn read_verified_file(path: &Path, expected_checksum: u64) -> Result<Vec<u8>, CoreError> {
    let bytes =
        fs::read(path).map_err(|e| CoreError::StateStore(format!("read {}: {e}", path.display())))?;
    let actual = deterministic_hash64(&bytes);
    if actual != expected_checksum {
        return Err(CoreError::StateStore(format!(
            "checksum mismatch for {}: stored={expected_checksum:#018x}, actual={actual:#018x}",
            path.display()
        )));
    }
    Ok(bytes)
}

/// Verifies `deterministic_hash64` checksums of every persisted epoch Parquet file on disk
/// without retaining decoded Arrow batches in RAM.
pub(crate) fn verify_epoch_files(
    checkpoint_dir: &Path,
    files: &[EpochFileMeta],
) -> Result<(), CoreError> {
    for ef in files {
        let _ = read_verified_file(&checkpoint_dir.join(&ef.parquet_file), ef.checksum_u64)?;
    }
    Ok(())
}

/// Verifies checksums of all persisted committed epoch Parquet files, appends any unpersisted
/// in-memory tail batches, and exports unified deterministic Zstd Parquet bytes.
pub(crate) fn export_all_committed_parquet(
    checkpoint_dir: &Path,
    files: &[EpochFileMeta],
    unpersisted_tail: &[RecordBatch],
) -> Result<Vec<u8>, CoreError> {
    let mut batches = Vec::with_capacity(files.len() + unpersisted_tail.len());
    for ef in files {
        let bytes = read_verified_file(&checkpoint_dir.join(&ef.parquet_file), ef.checksum_u64)?;
        batches.extend(import_batches_from_parquet(&bytes)?);
    }
    batches.extend(unpersisted_tail.iter().cloned());
    export_batches_to_parquet(&batches)
}

/// Verifies checksums of all persisted epoch Parquet files and sums row counts using O(1)
/// Parquet footer metadata reads (zero column decompression), plus `unpersisted_tail` rows.
pub(crate) fn count_verified_epoch_rows(
    checkpoint_dir: &Path,
    files: &[EpochFileMeta],
    unpersisted_tail: &[RecordBatch],
) -> Result<usize, CoreError> {
    let mut total: usize = 0;
    for ef in files {
        let bytes = read_verified_file(&checkpoint_dir.join(&ef.parquet_file), ef.checksum_u64)?;
        if bytes.is_empty() {
            continue;
        }
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
            .map_err(|e| CoreError::StateStore(format!("invalid epoch parquet footer: {e}")))?;
        let raw_rows = builder.metadata().file_metadata().num_rows();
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
