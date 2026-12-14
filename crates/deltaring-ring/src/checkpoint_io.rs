use std::fs::{self, File};
use std::io::Read;
use std::path::Path;

use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltaring_core::{deterministic_hash64, CoreError, DeterministicHasher64};

use crate::checkpoint::EpochFileMeta;
use crate::export::{export_batches_to_parquet, import_batches_from_parquet};

const HASH_STREAM_BUF_BYTES: usize = 64 * 1024;

pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), CoreError> {
    deltaring_state::write_file_atomic(path, bytes)
        .map_err(|e| CoreError::StateStore(format!("atomic write {}: {e}", path.display())))
}

/// Streams a file through a fixed 64 KiB stack/heap buffer to verify `expected_checksum`
/// in O(1) RAM, returning the file length in bytes.
pub(crate) fn verify_file_checksum(path: &Path, expected_checksum: u64) -> Result<u64, CoreError> {
    let mut f = File::open(path)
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
    Ok(total_bytes)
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
/// in O(1) RAM without loading whole files into heap.
pub(crate) fn verify_epoch_files(
    checkpoint_dir: &Path,
    files: &[EpochFileMeta],
) -> Result<(), CoreError> {
    for ef in files {
        let _ = verify_file_checksum(&checkpoint_dir.join(&ef.parquet_file), ef.checksum_u64)?;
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

/// Verifies checksums of all persisted epoch Parquet files via 64 KiB streaming I/O and sums
/// row counts using O(1) `File`-backed Parquet footer seeks (zero whole-file heap loads).
pub(crate) fn count_verified_epoch_rows(
    checkpoint_dir: &Path,
    files: &[EpochFileMeta],
    unpersisted_tail: &[RecordBatch],
) -> Result<usize, CoreError> {
    let mut total: usize = 0;
    for ef in files {
        let path = checkpoint_dir.join(&ef.parquet_file);
        let len = verify_file_checksum(&path, ef.checksum_u64)?;
        if len == 0 {
            continue;
        }
        let file = File::open(&path)
            .map_err(|e| CoreError::StateStore(format!("open {}: {e}", path.display())))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)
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
