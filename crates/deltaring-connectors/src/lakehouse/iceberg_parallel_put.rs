//! Cancellable Parallel Parquet & Immutable Artifact Uploads with Partial-Failure Cleanup
//! (`deltaring-connectors::lakehouse::iceberg_parallel_put`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use arrow_select::take::take_record_batch;
use deltaring_connector::ConnectorError;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{ManifestDataFile, ManifestEntryRecord};
use crate::lakehouse::iceberg_model::IcebergTableState;
use crate::lakehouse::iceberg_partition::{
    group_partition_indices, IcebergPartitionField, PartitionValue,
};
use crate::lakehouse::iceberg_stats::extract_iceberg_file_stats;
use crate::lakehouse::iceberg_stats_fast::fast_content_hash64;
use crate::lakehouse::iceberg_stream_writer::{IcebergStreamWriter, IcebergStreamWriterConfig};
use crate::lakehouse::storage::SyncObjectBackend;

pub(crate) struct WrittenPartitionedData {
    pub mf_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)>,
    pub tuples: Vec<Vec<PartitionValue>>,
    pub added_bytes: u64,
    pub hash_mix: u64,
    pub first_data_rel: String,
    pub written_rels: Vec<String>,
}

type EncodedPart = (ManifestEntryRecord, Vec<PartitionValue>, u64, u64, String);

#[allow(clippy::too_many_arguments)]
fn encode_and_put_partition(
    backend: &dyn SyncObjectBackend,
    trimmed_loc: &str,
    field_ids: &[i32],
    file_tag: &str,
    float_encoding: ParquetFloatEncoding,
    pi: usize,
    tuple: Vec<PartitionValue>,
    dir: String,
    sub: RecordBatch,
    cancel: &AtomicBool,
    attempted_rels: &Mutex<Vec<String>>,
) -> Result<Option<EncodedPart>, LakehouseError> {
    if cancel.load(Ordering::Acquire) {
        return Ok(None);
    }
    let slice = [sub];
    let (pbytes, pmeta) = export_batches_to_parquet_with_metadata(&slice, float_encoding, true)?
        .ok_or_else(|| LakehouseError::InvalidInput("empty parquet".into()))?;
    if cancel.load(Ordering::Acquire) {
        return Ok(None);
    }
    let ch = fast_content_hash64(&pbytes);
    let stats = extract_iceberg_file_stats(&slice, field_ids, &pmeta)?;
    let rel = if dir.is_empty() {
        format!("data/{file_tag}_{pi:04}_{ch:016x}.parquet")
    } else {
        format!("data/{dir}/{file_tag}_{pi:04}_{ch:016x}.parquet")
    };
    attempted_rels.lock().unwrap_or_else(|e| e.into_inner()).push(rel.clone());
    backend.put(&rel, &pbytes)?;
    let entry = ManifestEntryRecord {
        status: 1,
        snapshot_id: None,
        sequence_number: None,
        file_sequence_number: None,
        data_file: ManifestDataFile {
            content: 0,
            file_path: format!("{trimmed_loc}/{rel}"),
            file_format: "PARQUET".into(),
            record_count: slice[0].num_rows() as i64,
            file_size_in_bytes: pbytes.len() as i64,
            column_sizes: (!stats.column_sizes.is_empty()).then_some(stats.column_sizes),
            value_counts: (!stats.value_counts.is_empty()).then_some(stats.value_counts),
            null_value_counts: (!stats.null_value_counts.is_empty()).then_some(stats.null_value_counts),
            nan_value_counts: (!stats.nan_value_counts.is_empty()).then_some(stats.nan_value_counts),
            lower_bounds: (!stats.lower_bounds.is_empty()).then_some(stats.lower_bounds),
            upper_bounds: (!stats.upper_bounds.is_empty()).then_some(stats.upper_bounds),
            key_metadata: None,
            split_offsets: (!stats.split_offsets.is_empty()).then_some(stats.split_offsets),
            equality_ids: None,
            sort_order_id: Some(0),
        },
    };
    Ok(Some((entry, tuple, pbytes.len() as u64, ch, rel)))
}

enum PartSlice { Range(usize, usize), Indices(Vec<u32>) }

fn build_partition_tasks(
    combined: &RecordBatch,
    part_fields: &[IcebergPartitionField],
    chunk_rows: usize,
) -> Result<Vec<(Vec<PartitionValue>, String, PartSlice)>, LakehouseError> {
    let min_split = chunk_rows.saturating_mul(2);
    let mut out = Vec::new();
    if part_fields.is_empty() {
        let total = combined.num_rows();
        if chunk_rows == 0 || total < min_split {
            out.push((Vec::new(), String::new(), PartSlice::Range(0, total)));
        } else {
            let mut off = 0usize;
            while off < total {
                let len = (total - off).min(chunk_rows);
                out.push((Vec::new(), String::new(), PartSlice::Range(off, len)));
                off += len;
            }
        }
        return Ok(out);
    }
    for (tuple, dir, idxs) in group_partition_indices(combined, part_fields)? {
        if chunk_rows == 0 || idxs.len() < min_split {
            out.push((tuple, dir, PartSlice::Indices(idxs)));
        } else {
            for ch in idxs.chunks(chunk_rows) {
                out.push((tuple.clone(), dir.clone(), PartSlice::Indices(ch.to_vec())));
            }
        }
    }
    Ok(out)
}

fn cleanup_rels(backend: &dyn SyncObjectBackend, rels: &[String]) {
    for rel in rels {
        let _ = backend.delete(rel);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn write_partitioned_parquet_files(
    backend: &dyn SyncObjectBackend,
    trimmed_loc: &str,
    combined: &RecordBatch,
    field_ids: &[i32],
    part_fields: &[IcebergPartitionField],
    file_tag: &str,
    float_encoding: ParquetFloatEncoding,
    seed_mix: u64,
    parallel_chunk_rows: usize,
    max_workers: usize,
) -> Result<WrittenPartitionedData, LakehouseError> {
    let parts = build_partition_tasks(combined, part_fields, parallel_chunk_rows)?;
    let n = parts.len();
    let eff_workers = if max_workers == 0 {
        std::thread::available_parallelism().map_or(8, |p| p.get()).min(16)
    } else {
        max_workers
    };
    let cancel = AtomicBool::new(false);
    let attempted_rels: Mutex<Vec<String>> = Mutex::new(Vec::with_capacity(n));
    let run_one = |pi: usize, tuple: Vec<PartitionValue>, dir: String, slice: PartSlice| {
        if cancel.load(Ordering::Acquire) {
            return Ok(None);
        }
        let sub = match slice {
            PartSlice::Range(o, l) => combined.slice(o, l),
            PartSlice::Indices(idxs) => match take_record_batch(combined, &UInt32Array::from(idxs)) {
                Ok(b) => b,
                Err(e) => {
                    cancel.store(true, Ordering::Release);
                    return Err(LakehouseError::from(e));
                }
            },
        };
        let r = encode_and_put_partition(
            backend, trimmed_loc, field_ids, file_tag, float_encoding, pi, tuple, dir, sub,
            &cancel, &attempted_rels,
        );
        if r.is_err() {
            cancel.store(true, Ordering::Release);
        }
        r
    };
    let ordered_res = if n <= 1 || eff_workers <= 1 {
        parts
            .into_iter()
            .enumerate()
            .map(|(pi, (t, d, s))| {
                run_one(pi, t, d, s)?.ok_or_else(|| {
                    LakehouseError::Transport("parallel partition upload cancelled".into())
                })
            })
            .collect::<Result<Vec<_>, _>>()
    } else {
        type PartInput = (Vec<PartitionValue>, String, PartSlice);
        type PartOutput = Option<EncodedPart>;
        let tasks: Mutex<Vec<Option<PartInput>>> = Mutex::new(parts.into_iter().map(Some).collect());
        let results: Mutex<Vec<Option<Result<PartOutput, LakehouseError>>>> = Mutex::new((0..n).map(|_| None).collect());
        let cursor = AtomicUsize::new(0);
        let workers = n.min(eff_workers);
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| loop {
                    if cancel.load(Ordering::Acquire) {
                        break;
                    }
                    let pi = cursor.fetch_add(1, Ordering::Relaxed);
                    if pi >= n {
                        break;
                    }
                    let Some((t, d, sl)) = tasks.lock().unwrap_or_else(|e| e.into_inner())[pi].take() else {
                        continue;
                    };
                    let res = run_one(pi, t, d, sl);
                    results.lock().unwrap_or_else(|e| e.into_inner())[pi] = Some(res);
                });
            }
        });
        let slots = results.into_inner().unwrap_or_else(|e| e.into_inner());
        let mut first_err: Option<LakehouseError> = None;
        let mut ok_out = Vec::with_capacity(n);
        for slot in slots {
            match slot {
                Some(Ok(Some(v))) => ok_out.push(v),
                Some(Err(e)) if first_err.is_none() => first_err = Some(e),
                Some(Err(_)) | Some(Ok(None)) | None => {}
            }
        }
        if let Some(e) = first_err {
            Err(e)
        } else if ok_out.len() != n {
            Err(LakehouseError::Transport("missing partition upload result".into()))
        } else {
            Ok(ok_out)
        }
    };
    let ordered = match ordered_res {
        Ok(v) => v,
        Err(e) => {
            let rels = attempted_rels.into_inner().unwrap_or_else(|p| p.into_inner());
            cleanup_rels(backend, &rels);
            return Err(e);
        }
    };

    let (mut mf_entries, mut tuples, mut written_rels) =
        (Vec::with_capacity(n), Vec::with_capacity(n), Vec::with_capacity(n));
    let (mut added_bytes, mut hash_mix) = (0u64, seed_mix);
    let mut first_data_rel = String::new();
    for (pi, (entry, tuple, len, ch, rel)) in ordered.into_iter().enumerate() {
        hash_mix ^= ch.rotate_left((pi as u32) % 31);
        if first_data_rel.is_empty() {
            first_data_rel = rel.clone();
        }
        written_rels.push(rel);
        added_bytes += len;
        tuples.push(tuple.clone());
        mf_entries.push((entry, tuple));
    }
    Ok(WrittenPartitionedData {
        mf_entries,
        tuples,
        added_bytes,
        hash_mix,
        first_data_rel,
        written_rels,
    })
}

pub(crate) fn put_immutable_files_parallel(
    backend: &dyn SyncObjectBackend,
    files: &[(&str, &[u8])],
) -> Result<(), LakehouseError> {
    if files.len() <= 1 {
        for &(rel, bytes) in files {
            if let Err(e) = backend.put(rel, bytes) {
                let _ = backend.delete(rel);
                return Err(e);
            }
        }
        return Ok(());
    }
    let cancel = AtomicBool::new(false);
    let attempted: Mutex<Vec<String>> = Mutex::new(Vec::with_capacity(files.len()));
    let results: Vec<Result<(), LakehouseError>> = std::thread::scope(|scope| {
        let handles: Vec<_> = files
            .iter()
            .map(|&(rel, bytes)| {
                let cancel_r = &cancel;
                let att_r = &attempted;
                scope.spawn(move || {
                    if cancel_r.load(Ordering::Acquire) {
                        return Ok(());
                    }
                    att_r.lock().unwrap_or_else(|e| e.into_inner()).push(rel.to_string());
                    let res = backend.put(rel, bytes);
                    if res.is_err() {
                        cancel_r.store(true, Ordering::Release);
                    }
                    res
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_else(|_| Err(LakehouseError::Transport("upload thread panicked".into()))))
            .collect()
    });
    let mut first_err = None;
    for r in results {
        if let Err(e) = r {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    if first_err.is_none() && cancel.load(Ordering::Acquire) {
        first_err = Some(LakehouseError::Transport("parallel immutable upload cancelled".into()));
    }
    if let Some(err) = first_err {
        let rels = attempted.into_inner().unwrap_or_else(|p| p.into_inner());
        cleanup_rels(backend, &rels);
        return Err(err);
    }
    Ok(())
}

pub(crate) fn write_initial_load_parallel(
    backend: &Arc<dyn SyncObjectBackend>,
    norm: &[RecordBatch],
    writer_schema: &SchemaRef,
    base_prefix: &str,
    cfg: &IcebergStreamWriterConfig,
    workers: usize,
) -> Result<Vec<ManifestDataFile>, ConnectorError> {
    let cancel = AtomicBool::new(false);
    let (base, rem) = (norm.len() / workers, norm.len() % workers);
    let mut results: Vec<Result<Vec<ManifestDataFile>, ConnectorError>> = Vec::with_capacity(workers);
    std::thread::scope(|s| {
        let mut handles = Vec::with_capacity(workers);
        let mut start = 0usize;
        for idx in 0..workers {
            let len = base + usize::from(idx < rem);
            let slice = &norm[start..start + len];
            start += len;
            let (be, schema, wcfg) = (Arc::clone(backend), Arc::clone(writer_schema), cfg.clone());
            let prefix = format!("{base_prefix}_w{idx}");
            let cancel_r = &cancel;
            handles.push(s.spawn(move || -> Result<Vec<ManifestDataFile>, ConnectorError> {
                let mut writer = IcebergStreamWriter::new(be, schema, "data", prefix, wcfg)?;
                for b in slice {
                    if cancel_r.load(Ordering::Acquire) {
                        return Ok(Vec::new());
                    }
                    if let Err(e) = writer.push_batch(b) {
                        cancel_r.store(true, Ordering::Release);
                        return Err(e.into());
                    }
                }
                if cancel_r.load(Ordering::Acquire) {
                    return Ok(Vec::new());
                }
                writer.finish().map_err(|e| {
                    cancel_r.store(true, Ordering::Release);
                    e.into()
                })
            }));
        }
        for h in handles {
            results.push(
                h.join().unwrap_or_else(|_| Err(ConnectorError::Transport("initial-load parquet worker panicked".into()))),
            );
        }
    });
    let mut all_files = Vec::new();
    let mut first_err: Option<ConnectorError> = None;
    for res in results {
        match res {
            Ok(files) => all_files.extend(files),
            Err(e) if first_err.is_none() => first_err = Some(e),
            Err(_) => {}
        }
    }
    if first_err.is_none() && cancel.load(Ordering::Acquire) {
        first_err = Some(ConnectorError::Transport("initial-load parquet worker cancelled".into()));
    }
    if let Some(err) = first_err {
        let root_uri = backend.root_uri();
        for df in &all_files {
            if let Ok(rel) = IcebergTableState::manifest_rel_path_from_uri(root_uri, &df.file_path) {
                let _ = backend.delete(&rel);
            }
        }
        if let Ok(objs) = backend.list_prefix(&format!("data/{base_prefix}_")) {
            for obj in objs {
                let _ = backend.delete(&obj.key);
            }
        }
        return Err(err);
    }
    Ok(all_files)
}
