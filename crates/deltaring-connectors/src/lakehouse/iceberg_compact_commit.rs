//! Commercial C4 — Iceberg Compaction Manifest & Replace Snapshot Builder
//! (`deltaring-connectors::lakehouse::iceberg_compact_commit`).

use std::cmp::Ordering;
use std::collections::BTreeMap;

use arrow_schema::{DataType, SchemaRef, TimeUnit};
use deltaring_core::deterministic_hash64;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{encode_manifest_list, ManifestEntryRecord, ManifestListEntry};
use crate::lakehouse::iceberg_compact::{LiveDataFile, LiveDeleteFile};
use crate::lakehouse::iceberg_meta::hash_commit_artifact;
use crate::lakehouse::iceberg_model::{
    IcebergMetadataLogEntry, IcebergPartitionSpec, IcebergSnapshot, IcebergSnapshotLogEntry,
    IcebergSnapshotRef, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, encode_partitioned_manifest_file, IcebergPartitionField,
    PartitionValue,
};
use crate::lakehouse::storage::SyncObjectBackend;

pub(crate) struct CompactSnapshotInput<'a> {
    pub cur_v: u64,
    pub meta: &'a TableMetadataV2,
    pub active_schema_json: &'a str,
    pub pspec: &'a IcebergPartitionSpec,
    pub part_fields: &'a [IcebergPartitionField],
    pub new_seq: i64,
    pub ts_ms: i64,
    pub hash_mix: u64,
    pub input_files: usize,
    pub output_rows: u64,
    pub bytes_after: u64,
    pub uncompacted_data: Vec<LiveDataFile>,
    pub new_data_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)>,
    pub retained_dels: &'a [LiveDeleteFile],
}

pub(crate) struct BuiltCompactCommit {
    pub snap_id: i64,
    pub added_files_cnt: usize,
    pub next_meta: TableMetadataV2,
    pub meta_json: Vec<u8>,
}

pub(crate) fn write_compaction_manifests_and_metadata(
    backend: &dyn SyncObjectBackend,
    inp: CompactSnapshotInput<'_>,
    uploaded_rels: &mut Vec<String>,
) -> Result<BuiltCompactCommit, LakehouseError> {
    let parent_sid = inp.meta.current_snapshot_id;
    let trimmed_loc = inp.meta.location.trim_end_matches('/');

    let mut seed = inp.meta.table_uuid.as_bytes().to_vec();
    seed.extend_from_slice(&inp.new_seq.to_le_bytes());
    seed.extend_from_slice(&inp.hash_mix.to_le_bytes());
    let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
    if snap_id == 0 || Some(snap_id) == parent_sid {
        snap_id = snap_id.saturating_add(1);
    }

    let mut final_data_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)> =
        Vec::with_capacity(inp.uncompacted_data.len() + inp.new_data_entries.len());
    let (mut existing_rows, mut existing_bytes) = (0u64, 0u64);
    for mut u in inp.uncompacted_data {
        u.entry.status = 0; // EXISTING, preserving original sequence_number & snapshot_id
        existing_rows += u.record_count;
        existing_bytes += u.size_bytes;
        final_data_entries.push((u.entry, u.pvals));
    }
    let added_files_cnt = inp.new_data_entries.len();
    let existing_files_cnt = final_data_entries.len() as i32;
    for (mut e, pvals) in inp.new_data_entries {
        e.snapshot_id = Some(snap_id);
        e.sequence_number = Some(inp.new_seq);
        e.file_sequence_number = Some(inp.new_seq);
        final_data_entries.push((e, pvals));
    }

    let mut new_ml: Vec<ManifestListEntry> = Vec::new();
    if !final_data_entries.is_empty() {
        let tuples: Vec<Vec<PartitionValue>> = final_data_entries.iter().map(|(_, p)| p.clone()).collect();
        let min_seq = final_data_entries.iter().filter_map(|(e, _)| e.sequence_number).min().unwrap_or(inp.new_seq);
        let mf_avro = encode_partitioned_manifest_file(
            &final_data_entries, inp.active_schema_json, inp.meta.current_schema_id, inp.pspec.spec_id, inp.part_fields, b"data",
        );
        let mf_hash = hash_commit_artifact(b"mf-c:", &inp.meta.table_uuid, inp.new_seq, snap_id, &mf_avro);
        let mf_rel = format!("metadata/{mf_hash:016x}-mc0.avro");
        backend.put(&mf_rel, &mf_avro)?;
        uploaded_rels.push(mf_rel.clone());
        new_ml.push(ManifestListEntry {
            manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
            partition_spec_id: inp.pspec.spec_id, content: 0, sequence_number: inp.new_seq, min_sequence_number: min_seq,
            added_snapshot_id: snap_id, added_files_count: added_files_cnt as i32,
            existing_files_count: existing_files_cnt, deleted_files_count: 0,
            added_rows_count: inp.output_rows as i64, existing_rows_count: existing_rows as i64, deleted_rows_count: 0,
            partitions: Some(compute_partition_summaries(&tuples, inp.part_fields)), key_metadata: None,
        });
    }

    let mut total_del_rows = 0u64;
    if !inp.retained_dels.is_empty() {
        let mut part_dels = Vec::new();
        let mut global_dels = Vec::new();
        for d in inp.retained_dels {
            let mut e = d.entry.clone();
            e.status = 0; // EXISTING: preserves original del_seq < new_seq
            total_del_rows += e.data_file.record_count.max(0) as u64;
            if !inp.part_fields.is_empty() && d.pvals.is_empty() {
                global_dels.push((e, Vec::new(), d.del_seq));
            } else {
                part_dels.push((e, d.pvals.clone(), d.del_seq));
            }
        }
        let unpart_spec_id = inp
            .meta
            .partition_specs
            .iter()
            .find(|s| s.fields.is_empty())
            .map_or(0, |s| s.spec_id);
        let groups: [(_, i32, &[IcebergPartitionField], &[u8], &str); 2] = [
            (part_dels, inp.pspec.spec_id, inp.part_fields, b"dmf-c:", "dmc0"),
            (global_dels, unpart_spec_id, &[], b"dmf-cg:", "dmcg0"),
        ];
        for (items, spec_id, pfields, tag, suffix) in groups {
            if items.is_empty() { continue; }
            let min_dseq = items.iter().map(|(_, _, q)| *q).min().unwrap_or(inp.new_seq);
            let rows_sum: u64 = items.iter().map(|(e, _, _)| e.data_file.record_count.max(0) as u64).sum();
            let del_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)> =
                items.into_iter().map(|(e, p, _)| (e, p)).collect();
            let tuples: Vec<Vec<PartitionValue>> = del_entries.iter().map(|(_, p)| p.clone()).collect();
            let dmf_avro = encode_partitioned_manifest_file(
                &del_entries, inp.active_schema_json, inp.meta.current_schema_id, spec_id, pfields, b"deletes",
            );
            let dmf_hash = hash_commit_artifact(tag, &inp.meta.table_uuid, inp.new_seq, snap_id, &dmf_avro);
            let dmf_rel = format!("metadata/{dmf_hash:016x}-{suffix}.avro");
            backend.put(&dmf_rel, &dmf_avro)?;
            uploaded_rels.push(dmf_rel.clone());
            new_ml.push(ManifestListEntry {
                manifest_path: format!("{trimmed_loc}/{dmf_rel}"), manifest_length: dmf_avro.len() as i64,
                partition_spec_id: spec_id, content: 1, sequence_number: inp.new_seq, min_sequence_number: min_dseq,
                added_snapshot_id: snap_id, added_files_count: 0, existing_files_count: del_entries.len() as i32,
                deleted_files_count: 0, added_rows_count: 0, existing_rows_count: rows_sum as i64, deleted_rows_count: 0,
                partitions: Some(compute_partition_summaries(&tuples, pfields)), key_metadata: None,
            });
        }
    }

    let ml_avro = encode_manifest_list(&new_ml, snap_id, parent_sid, inp.new_seq);
    let ml_hash = hash_commit_artifact(b"ml-c:", &inp.meta.table_uuid, inp.new_seq, snap_id, &ml_avro);
    let ml_rel = format!("metadata/snap-{snap_id}-1-{ml_hash:016x}.avro");
    backend.put(&ml_rel, &ml_avro)?;
    uploaded_rels.push(ml_rel.clone());

    let summary = BTreeMap::from([
        ("operation".into(), "replace".into()),
        ("added-data-files".into(), added_files_cnt.to_string()),
        ("deleted-data-files".into(), inp.input_files.to_string()),
        ("added-records".into(), inp.output_rows.to_string()),
        ("total-data-files".into(), final_data_entries.len().to_string()),
        ("total-delete-files".into(), inp.retained_dels.len().to_string()),
        ("total-records".into(), (existing_rows + inp.output_rows).to_string()),
        ("total-equality-deletes".into(), total_del_rows.to_string()),
        ("total-files-size".into(), (existing_bytes + inp.bytes_after).to_string()),
    ]);
    let mut next_meta = inp.meta.clone();
    next_meta.last_sequence_number = inp.new_seq;
    next_meta.last_updated_ms = inp.ts_ms;
    next_meta.current_snapshot_id = Some(snap_id);
    next_meta.refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: snap_id, ref_type: "branch".into() });
    next_meta.snapshots.push(IcebergSnapshot {
        snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: inp.new_seq,
        timestamp_ms: inp.ts_ms, manifest_list: format!("{trimmed_loc}/{ml_rel}"),
        summary, schema_id: inp.meta.current_schema_id,
    });
    next_meta.snapshot_log.push(IcebergSnapshotLogEntry { timestamp_ms: inp.ts_ms, snapshot_id: snap_id });
    next_meta.metadata_log.push(IcebergMetadataLogEntry {
        timestamp_ms: inp.meta.last_updated_ms,
        metadata_file: format!("{trimmed_loc}/metadata/v{}.metadata.json", inp.cur_v),
    });
    let meta_json = serde_json::to_vec_pretty(&next_meta)?;
    Ok(BuiltCompactCommit { snap_id, added_files_cnt, next_meta, meta_json })
}

fn decode_iceberg_decimal(b: &[u8]) -> Option<i128> {
    if b.is_empty() || b.len() > 16 { return None; }
    let mut buf = [if (b[0] & 0x80) != 0 { 0xFF } else { 0x00 }; 16];
    buf[16 - b.len()..].copy_from_slice(b);
    Some(i128::from_be_bytes(buf))
}

fn cmp_iceberg_bound(dt: &DataType, a: &[u8], b: &[u8]) -> Option<Ordering> {
    match dt {
        DataType::Boolean if a.len() == 1 && b.len() == 1 => Some(a[0].cmp(&b[0])),
        DataType::Int32 | DataType::Date32 => Some(i32::from_le_bytes(a.try_into().ok()?).cmp(&i32::from_le_bytes(b.try_into().ok()?))),
        DataType::Int64 | DataType::Time64(TimeUnit::Microsecond) | DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Some(i64::from_le_bytes(a.try_into().ok()?).cmp(&i64::from_le_bytes(b.try_into().ok()?)))
        }
        DataType::Float32 => Some(f32::from_le_bytes(a.try_into().ok()?).total_cmp(&f32::from_le_bytes(b.try_into().ok()?))),
        DataType::Float64 => Some(f64::from_le_bytes(a.try_into().ok()?).total_cmp(&f64::from_le_bytes(b.try_into().ok()?))),
        DataType::Decimal128(_, _) => Some(decode_iceberg_decimal(a)?.cmp(&decode_iceberg_decimal(b)?)),
        DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 | DataType::BinaryView | DataType::Binary | DataType::LargeBinary => Some(a.cmp(b)),
        _ => None,
    }
}

pub(crate) fn delete_pruned_by_bounds(d: &LiveDeleteFile, cands: &[LiveDataFile], schema: &SchemaRef) -> bool {
    let active: Vec<&LiveDataFile> = cands.iter().filter(|df| d.del_seq > df.data_seq).collect();
    if active.is_empty() { return true; }
    if d.equality_ids.len() != 1 { return false; }
    let fid = d.equality_ids[0];
    let Some(dt) = schema.fields().iter()
        .find(|f| f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) == Some(fid))
        .map(|f| f.data_type()) else { return false; };
    let is_float = matches!(dt, DataType::Float32 | DataType::Float64);
    let ddf = &d.entry.data_file;
    let (Some(&d_nulls), Some(d_lo), Some(d_hi)) = (
        ddf.null_value_counts.as_ref().and_then(|m| m.get(&fid)),
        ddf.lower_bounds.as_ref().and_then(|m| m.get(&fid)),
        ddf.upper_bounds.as_ref().and_then(|m| m.get(&fid)),
    ) else { return false; };
    let d_nans = if is_float {
        let Some(&v) = ddf.nan_value_counts.as_ref().and_then(|m| m.get(&fid)) else { return false; };
        v
    } else { 0 };
    active.iter().all(|df| {
        let fdf = &df.entry.data_file;
        let Some(&f_nulls) = fdf.null_value_counts.as_ref().and_then(|m| m.get(&fid)) else { return false; };
        if d_nulls > 0 && f_nulls > 0 { return false; }
        if is_float {
            let Some(&f_nans) = fdf.nan_value_counts.as_ref().and_then(|m| m.get(&fid)) else { return false; };
            if d_nans > 0 && f_nans > 0 { return false; }
        }
        let (Some(f_lo), Some(f_hi)) = (
            fdf.lower_bounds.as_ref().and_then(|m| m.get(&fid)),
            fdf.upper_bounds.as_ref().and_then(|m| m.get(&fid)),
        ) else { return false; };
        cmp_iceberg_bound(dt, d_hi, f_lo) == Some(Ordering::Less)
            || cmp_iceberg_bound(dt, d_lo, f_hi) == Some(Ordering::Greater)
    })
}
