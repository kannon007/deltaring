//! Parallel Bounded-Wave Iceberg v2 Partition Compaction & Fast Typed Equality-Delete Filter
//! (`deltaring-connectors::lakehouse::iceberg_compact_exec`).

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray, StringViewArray, UInt32Array,
};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use bytes::Bytes;
use deltaring_ring::ParquetFloatEncoding;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::ManifestEntryRecord;
use crate::lakehouse::iceberg_compact::{LiveDataFile, LiveDeleteFile};
use crate::lakehouse::iceberg_compact_gc::flush_compacted_chunk;
use crate::lakehouse::iceberg_model::{IcebergTableState, PARQUET_FIELD_ID_KEY};
use crate::lakehouse::iceberg_parquet_scan::project_parquet_batch_by_field_id;
use crate::lakehouse::iceberg_partition::PartitionValue;
use crate::lakehouse::iceberg_stats_fast::fast_content_hash64;
use crate::lakehouse::iceberg_stream_writer::{IcebergStreamWriter, IcebergStreamWriterConfig};
use crate::lakehouse::storage::SyncObjectBackend;

pub(crate) const COMPACT_PARQUET_BATCH_SIZE: usize = 32_768;
const MAX_COMPACT_READ_WORKERS: usize = 4;

enum EqDeleteKind {
    Int64 { col_idx: usize, map: HashMap<i64, i64>, null_seq: Option<i64> },
    Int32 { col_idx: usize, map: HashMap<i32, i64>, null_seq: Option<i64> },
    Utf8View { col_idx: usize, map: HashMap<String, i64>, null_seq: Option<i64> },
    Utf8 { col_idx: usize, map: HashMap<String, i64>, null_seq: Option<i64> },
    Composite { col_indices: Vec<usize>, conv: RowConverter, map: HashMap<Vec<u8>, i64> },
}

/// Partition-scoped equality-delete lookup with fast typed single-column maps (`Int64`, `Int32`,
/// `Utf8`, `Utf8View`) and `RowConverter` fallback for composite or other key types.
pub(crate) struct EqDeleteFilter {
    del_target: SchemaRef,
    max_del_seq: i64,
    kind: EqDeleteKind,
}

impl EqDeleteFilter {
    fn new_for_eq_ids(eq_ids: &[i32], target_schema: &SchemaRef) -> Result<Self, LakehouseError> {
        let (mut idxes, mut dfields) = (Vec::with_capacity(eq_ids.len()), Vec::with_capacity(eq_ids.len()));
        for &fid in eq_ids {
            let (idx, f) = target_schema
                .fields()
                .iter()
                .enumerate()
                .find(|(_, f)| {
                    f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) == Some(fid)
                })
                .ok_or_else(|| LakehouseError::InvalidInput(format!("eq field_id {fid} missing")))?;
            idxes.push(idx);
            dfields.push((**f).clone());
        }
        let kind = if idxes.len() == 1 {
            match dfields[0].data_type() {
                DataType::Int64 => EqDeleteKind::Int64 { col_idx: idxes[0], map: HashMap::new(), null_seq: None },
                DataType::Int32 => EqDeleteKind::Int32 { col_idx: idxes[0], map: HashMap::new(), null_seq: None },
                DataType::Utf8View => EqDeleteKind::Utf8View { col_idx: idxes[0], map: HashMap::new(), null_seq: None },
                DataType::Utf8 => EqDeleteKind::Utf8 { col_idx: idxes[0], map: HashMap::new(), null_seq: None },
                dt => EqDeleteKind::Composite {
                    col_indices: idxes, conv: RowConverter::new(vec![SortField::new(dt.clone())])?, map: HashMap::new(),
                },
            }
        } else {
            let sfields = dfields.iter().map(|f| SortField::new(f.data_type().clone())).collect();
            EqDeleteKind::Composite { col_indices: idxes, conv: RowConverter::new(sfields)?, map: HashMap::new() }
        };
        Ok(Self { del_target: Arc::new(Schema::new(dfields)), max_del_seq: i64::MIN, kind })
    }

    fn is_empty(&self) -> bool {
        match &self.kind {
            EqDeleteKind::Int64 { map, null_seq, .. } => map.is_empty() && null_seq.is_none(),
            EqDeleteKind::Int32 { map, null_seq, .. } => map.is_empty() && null_seq.is_none(),
            EqDeleteKind::Utf8View { map, null_seq, .. }
            | EqDeleteKind::Utf8 { map, null_seq, .. } => map.is_empty() && null_seq.is_none(),
            EqDeleteKind::Composite { map, .. } => map.is_empty(),
        }
    }
}

fn check_del_mem(del_mem: &mut u64, add: u64, mem_budget: u64) -> Result<(), LakehouseError> {
    *del_mem = del_mem.saturating_add(add);
    if *del_mem > mem_budget {
        return Err(LakehouseError::InvalidInput(format!(
            "compaction memory budget exceeded: delete-key map {} > {} bytes", *del_mem, mem_budget
        )));
    }
    Ok(())
}

pub(crate) fn stream_delete_file_into_map(
    backend: &dyn SyncObjectBackend,
    d: &LiveDeleteFile,
    target_schema: &SchemaRef,
    by_eq: &mut BTreeMap<Vec<i32>, EqDeleteFilter>,
    del_mem_bytes: &mut u64,
    mem_budget: u64,
) -> Result<(), LakehouseError> {
    let filter = match by_eq.entry(d.equality_ids.clone()) {
        std::collections::btree_map::Entry::Occupied(o) => o.into_mut(),
        std::collections::btree_map::Entry::Vacant(v) => v.insert(EqDeleteFilter::new_for_eq_ids(&d.equality_ids, target_schema)?),
    };
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(backend.get(&d.rel_path)?))?
        .with_batch_size(COMPACT_PARQUET_BATCH_SIZE)
        .build()?;
    let mut saw_any = false;
    macro_rules! load_prim {
        ($arr_ty:ty, $val_ty:ty, $map:expr, $null_seq:expr, $proj:expr) => {{
            let a = $proj.column(0).as_any().downcast_ref::<$arr_ty>().unwrap();
            let cost = (std::mem::size_of::<($val_ty, i64)>() + 16) as u64;
            for r in 0..a.len() {
                if a.is_null(r) {
                    if $null_seq.is_none() { check_del_mem(del_mem_bytes, 16, mem_budget)?; }
                    *$null_seq = Some($null_seq.map_or(d.del_seq, |p| p.max(d.del_seq)));
                } else {
                    let k = a.value(r);
                    if let Some(prev) = $map.get_mut(&k) { *prev = (*prev).max(d.del_seq); }
                    else { check_del_mem(del_mem_bytes, cost, mem_budget)?; $map.insert(k, d.del_seq); }
                }
            }
        }};
    }
    macro_rules! load_str {
        ($arr_ty:ty, $map:expr, $null_seq:expr, $proj:expr) => {{
            let a = $proj.column(0).as_any().downcast_ref::<$arr_ty>().unwrap();
            let overhead = (std::mem::size_of::<(String, i64)>() + 16) as u64;
            for r in 0..a.len() {
                if a.is_null(r) {
                    if $null_seq.is_none() { check_del_mem(del_mem_bytes, 16, mem_budget)?; }
                    *$null_seq = Some($null_seq.map_or(d.del_seq, |p| p.max(d.del_seq)));
                } else {
                    let s = a.value(r);
                    if let Some(prev) = $map.get_mut(s) { *prev = (*prev).max(d.del_seq); }
                    else { check_del_mem(del_mem_bytes, s.len() as u64 + overhead, mem_budget)?; $map.insert(s.to_string(), d.del_seq); }
                }
            }
        }};
    }
    for rb in reader {
        let proj = project_parquet_batch_by_field_id(&rb?, &filter.del_target)?;
        if proj.num_rows() == 0 { continue; }
        saw_any = true;
        match &mut filter.kind {
            EqDeleteKind::Int64 { map, null_seq, .. } => load_prim!(Int64Array, i64, map, null_seq, proj),
            EqDeleteKind::Int32 { map, null_seq, .. } => load_prim!(Int32Array, i32, map, null_seq, proj),
            EqDeleteKind::Utf8View { map, null_seq, .. } => load_str!(StringViewArray, map, null_seq, proj),
            EqDeleteKind::Utf8 { map, null_seq, .. } => load_str!(StringArray, map, null_seq, proj),
            EqDeleteKind::Composite { conv, map, .. } => {
                let overhead = (std::mem::size_of::<(Vec<u8>, i64)>() + 16) as u64;
                let rows = conv.convert_columns(proj.columns())?;
                for r in 0..proj.num_rows() {
                    let row = rows.row(r);
                    let key = row.as_ref();
                    if let Some(prev) = map.get_mut(key) { *prev = (*prev).max(d.del_seq); }
                    else { check_del_mem(del_mem_bytes, key.len() as u64 + overhead, mem_budget)?; map.insert(key.to_vec(), d.del_seq); }
                }
            }
        }
    }
    if saw_any { filter.max_del_seq = filter.max_del_seq.max(d.del_seq); }
    Ok(())
}

fn filter_batch_by_eq_deletes(
    mut batch: RecordBatch,
    data_seq: i64,
    filters: &[EqDeleteFilter],
) -> Result<Option<RecordBatch>, LakehouseError> {
    macro_rules! keep_prim {
        ($arr:expr, $map:expr, $null_seq:expr, $keep:expr) => {{
            let del_null = $null_seq.is_some_and(|ds| ds > data_seq);
            if $arr.null_count() == 0 {
                for (r, &v) in $arr.values().iter().enumerate() {
                    if !$map.get(&v).is_some_and(|&ds| ds > data_seq) { $keep.push(r as u32); }
                }
            } else {
                for r in 0..$arr.len() {
                    let del = if $arr.is_null(r) { del_null } else { $map.get(&$arr.value(r)).is_some_and(|&ds| ds > data_seq) };
                    if !del { $keep.push(r as u32); }
                }
            }
        }};
    }
    macro_rules! keep_str {
        ($arr:expr, $map:expr, $null_seq:expr, $keep:expr) => {{
            let del_null = $null_seq.is_some_and(|ds| ds > data_seq);
            if $arr.null_count() == 0 {
                for r in 0..$arr.len() {
                    if !$map.get($arr.value(r)).is_some_and(|&ds| ds > data_seq) { $keep.push(r as u32); }
                }
            } else {
                for r in 0..$arr.len() {
                    let del = if $arr.is_null(r) { del_null } else { $map.get($arr.value(r)).is_some_and(|&ds| ds > data_seq) };
                    if !del { $keep.push(r as u32); }
                }
            }
        }};
    }
    for f in filters {
        if batch.num_rows() == 0 || f.is_empty() || f.max_del_seq <= data_seq { continue; }
        let mut keep = Vec::with_capacity(batch.num_rows());
        match &f.kind {
            EqDeleteKind::Int64 { col_idx, map, null_seq } => {
                keep_prim!(batch.column(*col_idx).as_any().downcast_ref::<Int64Array>().unwrap(), map, null_seq, keep);
            }
            EqDeleteKind::Int32 { col_idx, map, null_seq } => {
                keep_prim!(batch.column(*col_idx).as_any().downcast_ref::<Int32Array>().unwrap(), map, null_seq, keep);
            }
            EqDeleteKind::Utf8View { col_idx, map, null_seq } => {
                keep_str!(batch.column(*col_idx).as_any().downcast_ref::<StringViewArray>().unwrap(), map, null_seq, keep);
            }
            EqDeleteKind::Utf8 { col_idx, map, null_seq } => {
                keep_str!(batch.column(*col_idx).as_any().downcast_ref::<StringArray>().unwrap(), map, null_seq, keep);
            }
            EqDeleteKind::Composite { col_indices, conv, map } => {
                let kcols: Vec<ArrayRef> = col_indices.iter().map(|&i| Arc::clone(batch.column(i))).collect();
                let rows = conv.convert_columns(&kcols)?;
                for r in 0..batch.num_rows() {
                    if !map.get(rows.row(r).as_ref()).is_some_and(|&ds| ds > data_seq) { keep.push(r as u32); }
                }
            }
        }
        if keep.is_empty() { return Ok(None); }
        if keep.len() < batch.num_rows() { batch = take_record_batch(&batch, &UInt32Array::from(keep))?; }
    }
    Ok((batch.num_rows() > 0).then_some(batch))
}

fn read_and_filter_file(
    backend: &dyn SyncObjectBackend,
    df: &LiveDataFile,
    target_schema: &SchemaRef,
    filters: &[EqDeleteFilter],
    cancel: Option<&AtomicBool>,
    mut emit: impl FnMut(RecordBatch) -> Result<(), LakehouseError>,
) -> Result<(), LakehouseError> {
    if cancel.is_some_and(|c| c.load(Ordering::Acquire)) { return Ok(()); }
    let raw = Bytes::from(backend.get(&df.rel_path)?);
    let reader = ParquetRecordBatchReaderBuilder::try_new(raw)?
        .with_batch_size(COMPACT_PARQUET_BATCH_SIZE)
        .build()?;
    for rb in reader {
        if cancel.is_some_and(|c| c.load(Ordering::Acquire)) { return Ok(()); }
        let proj = project_parquet_batch_by_field_id(&rb?, target_schema)?;
        if let Some(filtered) = filter_batch_by_eq_deletes(proj, df.data_seq, filters)? { emit(filtered)?; }
    }
    Ok(())
}

fn drive_partition_waves(
    backend: &dyn SyncObjectBackend,
    cands: &[LiveDataFile],
    target_schema: &SchemaRef,
    filters: &[EqDeleteFilter],
    wave_byte_cap: u64,
    mut emit: impl FnMut(RecordBatch) -> Result<(), LakehouseError>,
) -> Result<(), LakehouseError> {
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get()).clamp(1, MAX_COMPACT_READ_WORKERS);
    let mut pos = 0usize;
    while pos < cands.len() {
        let mut wave_len = 1usize;
        if workers > 1 && pos + 1 < cands.len() && cands[pos].size_bytes <= wave_byte_cap {
            let mut acc_bytes = cands[pos].size_bytes;
            while wave_len < workers && pos + wave_len < cands.len() {
                let next_sz = cands[pos + wave_len].size_bytes;
                if acc_bytes.saturating_add(next_sz) > wave_byte_cap { break; }
                acc_bytes = acc_bytes.saturating_add(next_sz);
                wave_len += 1;
            }
        }
        if wave_len <= 1 {
            read_and_filter_file(backend, &cands[pos], target_schema, filters, None, &mut emit)?;
            pos += 1;
            continue;
        }
        let wave = &cands[pos..pos + wave_len];
        let cancel = AtomicBool::new(false);
        let wave_results: Vec<Result<Vec<RecordBatch>, LakehouseError>> = std::thread::scope(|s| {
            let handles: Vec<_> = wave.iter().map(|df| {
                let cancel_r = &cancel;
                s.spawn(move || {
                    let mut out = Vec::new();
                    let res = read_and_filter_file(backend, df, target_schema, filters, Some(cancel_r), |b| { out.push(b); Ok(()) });
                    if res.is_err() { cancel_r.store(true, Ordering::Release); }
                    res.map(|()| out)
                })
            }).collect();
            handles.into_iter().map(|h| {
                h.join().unwrap_or_else(|_| Err(LakehouseError::Transport("compaction read worker panicked".into())))
            }).collect()
        });
        let mut slots = Vec::with_capacity(wave_results.len());
        for slot in wave_results { slots.push(slot?); }
        for batches in slots {
            for batch in batches { emit(batch)?; }
        }
        pos += wave_len;
    }
    Ok(())
}

pub(crate) struct PartitionCompactCtx<'a> {
    pub backend: &'a Arc<dyn SyncObjectBackend>, pub trimmed_loc: &'a str, pub data_spec_id: i32,
    pub pvals: &'a [PartitionValue], pub pdir: &'a str, pub cands: &'a [LiveDataFile],
    pub part_del_maps: &'a [EqDeleteFilter], pub target_schema: &'a SchemaRef,
    pub field_ids: &'a [i32], pub sort_by: &'a [String], pub target_file_size_bytes: u64,
    pub mem_budget: u64, pub del_mem_bytes: u64, pub next_v: u64, pub part_idx: usize, pub attempt_tag: u64,
}

/// Compacts all candidate data files for one partition using bounded parallel input waves
/// (strictly preserving deterministic file order for DST) and streaming output via
/// [`IcebergStreamWriter`] when `sort_by.is_empty()` (zero 128 MiB `concat_batches` copy).
pub(crate) fn compact_partition_files(
    ctx: PartitionCompactCtx<'_>, out_idx: &mut u32, uploaded_rels: &mut Vec<String>,
    new_data_entries: &mut Vec<(i32, ManifestEntryRecord, Vec<PartitionValue>)>,
) -> Result<(u64, u64, u64), LakehouseError> {
    let rem_mem = ctx.mem_budget.saturating_sub(ctx.del_mem_bytes).max(64 * 1024);
    let wave_byte_cap = (rem_mem / 16).max(64 * 1024);
    let (mut output_rows, mut bytes_after, mut hash_mix) = (0u64, 0u64, 0u64);

    if ctx.sort_by.is_empty() {
        let data_prefix = if ctx.pdir.is_empty() { "data".to_string() } else { format!("data/{}", ctx.pdir) };
        let eff_target = if ctx.target_file_size_bytes == 0 {
            rem_mem / 2
        } else {
            ctx.target_file_size_bytes.min(rem_mem / 2)
        }.max(64 * 1024);
        let wcfg = IcebergStreamWriterConfig {
            row_group_rows: 65_536, target_file_bytes: eff_target, float_encoding: ParquetFloatEncoding::ByteStreamSplit,
        };
        let mut writer = IcebergStreamWriter::new(
            Arc::clone(ctx.backend), Arc::clone(ctx.target_schema), data_prefix,
            format!("compact_v{}_{:016x}_p{:04}", ctx.next_v, ctx.attempt_tag, ctx.part_idx), wcfg,
        )?;
        let run_res = (|| -> Result<_, LakehouseError> {
            drive_partition_waves(ctx.backend.as_ref(), ctx.cands, ctx.target_schema, ctx.part_del_maps, wave_byte_cap, |b| writer.push_batch(&b))?;
            writer.flush_and_take_files()
        })();
        let finished = match run_res {
            Ok(dfs) => dfs,
            Err(e) => {
                for df in writer.finished_files() {
                    if let Ok(rel) = IcebergTableState::manifest_rel_path_from_uri(ctx.trimmed_loc, &df.file_path) { uploaded_rels.push(rel); }
                }
                return Err(e);
            }
        };
        for df in finished {
            let rel = IcebergTableState::manifest_rel_path_from_uri(ctx.trimmed_loc, &df.file_path)?;
            let (nrows, nbytes) = (df.record_count.max(0) as u64, df.file_size_in_bytes.max(0) as u64);
            let ch = fast_content_hash64(df.file_path.as_bytes());
            *out_idx += 1; output_rows += nrows; bytes_after += nbytes;
            hash_mix ^= ch.rotate_left(*out_idx % 31);
            uploaded_rels.push(rel);
            let ent = ManifestEntryRecord { status: 1, snapshot_id: None, sequence_number: None, file_sequence_number: None, data_file: df };
            new_data_entries.push((ctx.data_spec_id, ent, ctx.pvals.to_vec()));
        }
        return Ok((output_rows, bytes_after, hash_mix));
    }

    let flush_budget = ctx.target_file_size_bytes.min(rem_mem / 2).max(64 * 1024);
    let (mut buffered, mut buf_bytes) = (Vec::new(), 0u64);
    let mut flush_now = |buf: &mut Vec<RecordBatch>| -> Result<(), LakehouseError> {
        let (ent, rel, nbytes, nrows, ch) = flush_compacted_chunk(
            ctx.backend.as_ref(), ctx.trimmed_loc, ctx.pdir, ctx.target_schema,
            ctx.field_ids, ctx.sort_by, buf, ctx.next_v, ctx.attempt_tag, *out_idx,
        )?;
        *out_idx += 1; output_rows += nrows; bytes_after += nbytes;
        hash_mix ^= ch.rotate_left(*out_idx % 31);
        uploaded_rels.push(rel);
        new_data_entries.push((ctx.data_spec_id, ent, ctx.pvals.to_vec()));
        Ok(())
    };
    drive_partition_waves(ctx.backend.as_ref(), ctx.cands, ctx.target_schema, ctx.part_del_maps, wave_byte_cap, |b| {
        buf_bytes += b.get_array_memory_size() as u64;
        buffered.push(b);
        if buf_bytes >= flush_budget { flush_now(&mut buffered)?; buf_bytes = 0; }
        Ok(())
    })?;
    if !buffered.is_empty() { flush_now(&mut buffered)?; }
    Ok((output_rows, bytes_after, hash_mix))
}
