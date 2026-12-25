//! Partition-Aware Parquet & Manifest Encoding Helpers for Equality Upserts/Deletes
//! (`deltaring-connectors::lakehouse::iceberg_delete_part`).

#![forbid(unsafe_code)]

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use deltaring_connector::IcebergPartitionFieldSpec;
use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{ManifestDataFile, ManifestEntryRecord, ManifestListEntry};
use crate::lakehouse::iceberg_meta::hash_commit_artifact;
use crate::lakehouse::iceberg_model::{IcebergPartitionSpec, IcebergSchema, TableMetadataV2};
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, parse_partition_fields_from_spec_with_schemas,
    resolve_partition_fields, split_batch_by_partition, try_encode_partitioned_manifest_file,
    IcebergPartitionField, PartitionValue,
};
use crate::lakehouse::iceberg_stats::{extract_iceberg_file_stats, IcebergFileStats};
use crate::lakehouse::iceberg_stats_fast::fast_content_hash64;

pub(crate) struct ResolvedPartitionPlan {
    pub default_spec_id: i32,
    pub partition_specs: Vec<IcebergPartitionSpec>,
    pub last_partition_id: i32,
    pub part_fields: Vec<IcebergPartitionField>,
}

pub(crate) fn resolve_table_partition_plan(
    prev: Option<&TableMetadataV2>,
    active_schema: &IcebergSchema,
    init_partition_specs: &[IcebergPartitionFieldSpec],
) -> Result<ResolvedPartitionPlan, LakehouseError> {
    if let Some(pm) = prev {
        let pspec = pm
            .partition_specs
            .iter()
            .find(|s| s.spec_id == pm.default_spec_id)
            .cloned()
            .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
        let part_fields = parse_partition_fields_from_spec_with_schemas(active_schema, &pm.schemas, &pspec)?;
        Ok(ResolvedPartitionPlan {
            default_spec_id: pm.default_spec_id,
            partition_specs: pm.partition_specs.clone(),
            last_partition_id: pm.last_partition_id,
            part_fields,
        })
    } else {
        let (part_fields, pspec, last_pid) = resolve_partition_fields(active_schema, init_partition_specs)?;
        let default_spec_id = pspec.spec_id;
        Ok(ResolvedPartitionPlan {
            default_spec_id,
            partition_specs: vec![pspec],
            last_partition_id: last_pid,
            part_fields,
        })
    }
}

pub(crate) fn ensure_unpartitioned_spec(pspecs: &mut Vec<IcebergPartitionSpec>) -> i32 {
    if let Some(existing) = pspecs.iter().find(|s| s.fields.is_empty()) {
        return existing.spec_id;
    }
    let next_id = pspecs.iter().map(|s| s.spec_id).max().unwrap_or(0).saturating_add(1);
    pspecs.push(IcebergPartitionSpec { spec_id: next_id, fields: Vec::new() });
    next_id
}

pub(crate) struct EncodedFilePart {
    pub rel: String,
    pub bytes: Vec<u8>,
    pub stats: IcebergFileStats,
    pub rows: u64,
    pub content_hash: u64,
    pub pvals: Vec<PartitionValue>,
}

pub(crate) fn encode_batches_by_partition(
    batches: &[RecordBatch],
    target_schema: &SchemaRef,
    field_ids: &[i32],
    part_fields: &[IcebergPartitionField],
    file_prefix: &str,
    float_encoding: ParquetFloatEncoding,
) -> Result<Vec<EncodedFilePart>, LakehouseError> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    if part_fields.is_empty() {
        let rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
        let (bytes, pmeta) = export_batches_to_parquet_with_metadata(batches, float_encoding, true)?
            .ok_or_else(|| LakehouseError::InvalidInput("empty parquet".into()))?;
        let content_hash = fast_content_hash64(&bytes);
        let stats = extract_iceberg_file_stats(batches, field_ids, &pmeta)?;
        let rel = format!("data/{file_prefix}_{content_hash:016x}.parquet");
        return Ok(vec![EncodedFilePart {
            rel, bytes, stats, rows, content_hash, pvals: Vec::new(),
        }]);
    }
    let combined = if batches.len() == 1 {
        batches[0].clone()
    } else {
        concat_batches(target_schema, batches)?
    };
    let split = split_batch_by_partition(&combined, part_fields)?;
    let mut out = Vec::with_capacity(split.len());
    for (pi, (pvals, pdir, sub)) in split.into_iter().enumerate() {
        if sub.num_rows() == 0 {
            continue;
        }
        let rows = sub.num_rows() as u64;
        let slice = [sub];
        let (bytes, pmeta) = export_batches_to_parquet_with_metadata(&slice, float_encoding, true)?
            .ok_or_else(|| LakehouseError::InvalidInput("empty partitioned parquet".into()))?;
        let content_hash = fast_content_hash64(&bytes);
        let stats = extract_iceberg_file_stats(&slice, field_ids, &pmeta)?;
        let rel = if pdir.is_empty() {
            format!("data/{file_prefix}_{pi:04}_{content_hash:016x}.parquet")
        } else {
            format!("data/{pdir}/{file_prefix}_{pi:04}_{content_hash:016x}.parquet")
        };
        out.push(EncodedFilePart { rel, bytes, stats, rows, content_hash, pvals });
    }
    Ok(out)
}

pub(crate) type BuiltPartManifest =
    (Vec<(String, Vec<u8>)>, String, Vec<u8>, ManifestListEntry, u64);

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_manifest_for_parts(
    parts: Vec<EncodedFilePart>,
    trimmed_loc: &str,
    table_uuid: &str,
    snapshot_id: i64,
    sequence_number: i64,
    schema_json: &str,
    schema_id: i32,
    spec_id: i32,
    part_fields: &[IcebergPartitionField],
    content_code: i32,
    equality_ids: Option<&[i32]>,
) -> Result<BuiltPartManifest, LakehouseError> {
    let mut raw_files = Vec::with_capacity(parts.len());
    let mut entries = Vec::with_capacity(parts.len());
    let mut tuples = Vec::with_capacity(parts.len());
    let (mut total_bytes, mut total_rows) = (0u64, 0u64);
    for p in parts {
        let len = p.bytes.len() as u64;
        total_bytes = total_bytes.saturating_add(len);
        total_rows = total_rows.saturating_add(p.rows);
        let entry = ManifestEntryRecord {
            status: 1,
            snapshot_id: Some(snapshot_id),
            sequence_number: None,
            file_sequence_number: None,
            data_file: ManifestDataFile {
                content: content_code,
                file_path: format!("{trimmed_loc}/{}", p.rel),
                file_format: "PARQUET".into(),
                record_count: p.rows as i64,
                file_size_in_bytes: len as i64,
                column_sizes: (!p.stats.column_sizes.is_empty()).then_some(p.stats.column_sizes),
                value_counts: (!p.stats.value_counts.is_empty()).then_some(p.stats.value_counts),
                null_value_counts: (!p.stats.null_value_counts.is_empty()).then_some(p.stats.null_value_counts),
                nan_value_counts: (!p.stats.nan_value_counts.is_empty()).then_some(p.stats.nan_value_counts),
                lower_bounds: (!p.stats.lower_bounds.is_empty()).then_some(p.stats.lower_bounds),
                upper_bounds: (!p.stats.upper_bounds.is_empty()).then_some(p.stats.upper_bounds),
                key_metadata: None,
                split_offsets: (!p.stats.split_offsets.is_empty()).then_some(p.stats.split_offsets),
                equality_ids: equality_ids.map(<[i32]>::to_vec),
                sort_order_id: (content_code == 0).then_some(0),
            },
        };
        raw_files.push((p.rel, p.bytes));
        tuples.push(p.pvals.clone());
        entries.push((entry, p.pvals));
    }
    let (content_kind, hash_tag, suffix, mle_content) = if content_code == 0 {
        (b"data".as_slice(), b"mf-d:".as_slice(), "m0", 0)
    } else {
        (b"deletes".as_slice(), b"mf-eq:".as_slice(), "dm0", 1)
    };
    let mf_avro = try_encode_partitioned_manifest_file(
        &entries, schema_json, schema_id, spec_id, part_fields, content_kind,
    )?;
    let mf_hash = hash_commit_artifact(hash_tag, table_uuid, sequence_number, snapshot_id, &mf_avro);
    let mf_rel = format!("metadata/{mf_hash:016x}-{suffix}.avro");
    let mle = ManifestListEntry {
        manifest_path: format!("{trimmed_loc}/{mf_rel}"),
        manifest_length: mf_avro.len() as i64,
        partition_spec_id: spec_id,
        content: mle_content,
        sequence_number,
        min_sequence_number: sequence_number,
        added_snapshot_id: snapshot_id,
        added_files_count: entries.len() as i32,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: total_rows as i64,
        existing_rows_count: 0,
        deleted_rows_count: 0,
        partitions: Some(compute_partition_summaries(&tuples, part_fields)),
        key_metadata: None,
    };
    Ok((raw_files, mf_rel, mf_avro, mle, total_bytes))
}
