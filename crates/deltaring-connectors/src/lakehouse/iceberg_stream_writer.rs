//! Streaming 128 MiB Parquet Writer & Atomic Single-Snapshot Initial-Load Committer
//! (`deltaring-connectors::lakehouse::iceberg_stream_writer`).

#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::io::{self, Write};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use deltaring_core::deterministic_hash64;
use deltaring_ring::ParquetFloatEncoding;
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, arrow_writer::ArrowWriterOptions, ArrowWriter};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::{metadata::ParquetMetaData, properties::{WriterProperties, WriterVersion}};
use parquet::schema::types::ColumnPath;

use crate::error::LakehouseError;
use crate::lakehouse::avro_ocf::{encode_manifest_list, ManifestDataFile, ManifestEntryRecord, ManifestListEntry};
use crate::lakehouse::iceberg_backend::SyncIcebergV2Committer;
use crate::lakehouse::iceberg_backend_stage::MonotonicPkTracker;
use crate::lakehouse::iceberg_meta::{align_batch_to_schema, deterministic_uuid, evolve_fields_from_specs, hash_commit_artifact};
use crate::lakehouse::iceberg_model::{
    default_sort_orders, IcebergCommitReceipt, IcebergField, IcebergMetadataLogEntry, IcebergPartitionSpec, IcebergSchema,
    IcebergSnapshot, IcebergSnapshotLogEntry, IcebergSnapshotRef, IcebergTableState, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
use crate::lakehouse::iceberg_partition::{
    compute_partition_summaries, parse_partition_fields_from_spec_with_schemas,
    resolve_partition_fields, try_encode_partitioned_manifest_file, PartitionValue,
};
use crate::lakehouse::iceberg_stats::{
    arrow_type_to_iceberg, encode_iceberg_decimal_unscaled, extract_iceberg_file_stats, normalize_batch_for_iceberg,
    normalize_schema_for_iceberg, IcebergFileStats,
};
use crate::lakehouse::storage::SyncObjectBackend;

/// Configuration for [`IcebergStreamWriter`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IcebergStreamWriterConfig {
    pub row_group_rows: usize,
    pub target_file_bytes: u64,
    pub float_encoding: ParquetFloatEncoding,
}

impl Default for IcebergStreamWriterConfig {
    fn default() -> Self {
        Self { row_group_rows: 65_536, target_file_bytes: 128 * 1024 * 1024, float_encoding: ParquetFloatEncoding::ByteStreamSplit }
    }
}

struct SharedBuf(Arc<Mutex<Vec<u8>>>);
impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> { self.0.lock().unwrap_or_else(|e| e.into_inner()).extend_from_slice(buf); Ok(buf.len()) }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

enum ColMinMax { Bool(bool, bool), I32(i32, i32), I64(i64, i64), F32(f32, f32), F64(f64, f64), Dec(i128, i128), Bytes(Vec<u8>, Vec<u8>) }

impl ColMinMax {
    fn to_bounds(&self) -> (Vec<u8>, Vec<u8>) {
        match self {
            Self::Bool(l, h) => (vec![u8::from(*l)], vec![u8::from(*h)]),
            Self::I32(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::I64(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::F32(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::F64(l, h) => (l.to_le_bytes().to_vec(), h.to_le_bytes().to_vec()),
            Self::Dec(l, h) => (encode_iceberg_decimal_unscaled(*l), encode_iceberg_decimal_unscaled(*h)),
            Self::Bytes(l, h) => (l.clone(), h.clone()),
        }
    }
}

#[derive(Default)]
struct StreamingStatsAcc {
    value_counts: BTreeMap<i32, i64>, null_value_counts: BTreeMap<i32, i64>,
    nan_value_counts: BTreeMap<i32, i64>, bounds: BTreeMap<i32, ColMinMax>,
}

impl StreamingStatsAcc {
    fn update(&mut self, batch: &RecordBatch, field_ids: &[i32]) -> Result<(), LakehouseError> {
        macro_rules! ord { ($fid:expr, $a:expr, $v:ident) => { for i in 0..$a.len() { if !$a.is_null(i) { let x = $a.value(i);
            self.bounds.entry($fid).and_modify(|m| if let ColMinMax::$v(l, h) = m { *l = (*l).min(x); *h = (*h).max(x); }).or_insert(ColMinMax::$v(x, x));
        }} }; }
        macro_rules! flt { ($fid:expr, $a:expr, $v:ident) => {{ let nans = self.nan_value_counts.entry($fid).or_insert(0);
            for i in 0..$a.len() { if !$a.is_null(i) { let x = $a.value(i); if x.is_nan() { *nans += 1; continue; }
                self.bounds.entry($fid).and_modify(|m| if let ColMinMax::$v(l, h) = m {
                    if x.total_cmp(l) == Ordering::Less { *l = x; } if x.total_cmp(h) == Ordering::Greater { *h = x; }
                }).or_insert(ColMinMax::$v(x, x));
            }} }}; }
        macro_rules! bytes { ($fid:expr, $a:expr, $f:expr) => { for i in 0..$a.len() { if !$a.is_null(i) { let b: &[u8] = $f($a.value(i));
            self.bounds.entry($fid).and_modify(|m| if let ColMinMax::Bytes(l, h) = m {
                if b < l.as_slice() { l.clear(); l.extend_from_slice(b); } if b > h.as_slice() { h.clear(); h.extend_from_slice(b); }
            }).or_insert_with(|| ColMinMax::Bytes(b.to_vec(), b.to_vec()));
        }} }; }
        let rows = batch.num_rows() as i64;
        for (ci, (&fid, field)) in field_ids.iter().zip(batch.schema().fields().iter()).enumerate() {
            let col = batch.column(ci);
            *self.value_counts.entry(fid).or_insert(0) += rows;
            *self.null_value_counts.entry(fid).or_insert(0) += col.null_count() as i64;
            match field.data_type() {
                DataType::Boolean => ord!(fid, col.as_any().downcast_ref::<BooleanArray>().unwrap(), Bool),
                DataType::Int32 => ord!(fid, col.as_any().downcast_ref::<Int32Array>().unwrap(), I32),
                DataType::Date32 => ord!(fid, col.as_any().downcast_ref::<Date32Array>().unwrap(), I32),
                DataType::Int64 => ord!(fid, col.as_any().downcast_ref::<Int64Array>().unwrap(), I64),
                DataType::Time64(TimeUnit::Microsecond) => ord!(fid, col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap(), I64),
                DataType::Timestamp(TimeUnit::Microsecond, _) => ord!(fid, col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap(), I64),
                DataType::Float32 => flt!(fid, col.as_any().downcast_ref::<Float32Array>().unwrap(), F32),
                DataType::Float64 => flt!(fid, col.as_any().downcast_ref::<Float64Array>().unwrap(), F64),
                DataType::Decimal128(_, _) => ord!(fid, col.as_any().downcast_ref::<Decimal128Array>().unwrap(), Dec),
                DataType::Utf8View => bytes!(fid, col.as_any().downcast_ref::<StringViewArray>().unwrap(), str::as_bytes),
                DataType::BinaryView => bytes!(fid, col.as_any().downcast_ref::<BinaryViewArray>().unwrap(), std::convert::identity::<&[u8]>),
                other => return Err(LakehouseError::InvalidInput(format!("unsupported Iceberg stats type: {other:?}"))),
            }
        }
        Ok(())
    }

    fn finalize(self, field_ids: &[i32], pmeta: &ParquetMetaData) -> Result<IcebergFileStats, LakehouseError> {
        let mut s = extract_iceberg_file_stats(&[], field_ids, pmeta)?;
        s.value_counts = self.value_counts;
        s.null_value_counts = self.null_value_counts;
        s.nan_value_counts = self.nan_value_counts;
        for (fid, mm) in self.bounds { let (l, h) = mm.to_bounds(); s.lower_bounds.insert(fid, l); s.upper_bounds.insert(fid, h); }
        Ok(s)
    }
}

fn build_writer_options(schema: &Schema, cfg: &IcebergStreamWriterConfig) -> ArrowWriterOptions {
    let (enc, created_by) = match cfg.float_encoding {
        ParquetFloatEncoding::ByteStreamSplit => (Encoding::BYTE_STREAM_SPLIT, "DeltaRing-v0.4.0-StreamParquet"),
        ParquetFloatEncoding::Plain => (Encoding::PLAIN, "DeltaRing-v0.4.0-StreamParquet"),
        ParquetFloatEncoding::Alp => (Encoding::ALP, "DeltaRing-v0.4.0-StreamParquet-ALP"),
    };
    let mut b = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0).set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by(created_by.to_string());
    for f in schema.fields() {
        if matches!(f.data_type(), DataType::Float32 | DataType::Float64) {
            let p = ColumnPath::from(f.name().as_str());
            b = b.set_column_dictionary_enabled(p.clone(), false).set_column_encoding(p, enc);
        }
    }
    ArrowWriterOptions::new().with_properties(b.build()).with_skip_arrow_metadata(true)
}

type ActiveParquetWriter = (ArrowWriter<SharedBuf>, Arc<Mutex<Vec<u8>>>);

/// Streaming Iceberg v2 Parquet writer that flushes RowGroups incrementally and rolls
/// files automatically when buffered bytes reach `target_file_bytes` (default 128 MiB).
pub struct IcebergStreamWriter {
    backend: Arc<dyn SyncObjectBackend>, schema: SchemaRef, field_ids: Vec<i32>,
    data_prefix: String, file_prefix: String, cfg: IcebergStreamWriterConfig,
    active: Option<ActiveParquetWriter>, stats: StreamingStatsAcc,
    file_rows: i64, rg_rows: usize, file_seq: usize, finished_files: Vec<ManifestDataFile>,
}

impl IcebergStreamWriter {
    pub fn new(
        backend: Arc<dyn SyncObjectBackend>, schema: SchemaRef,
        data_prefix: impl Into<String>, file_prefix: impl Into<String>, cfg: IcebergStreamWriterConfig,
    ) -> Result<Self, LakehouseError> {
        let norm = normalize_schema_for_iceberg(&schema)?;
        let (mut fields, mut field_ids) = (Vec::with_capacity(norm.fields().len()), Vec::with_capacity(norm.fields().len()));
        for (i, f) in norm.fields().iter().enumerate() {
            let fid = f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()).unwrap_or((i as i32) + 1);
            let mut meta = f.metadata().clone();
            meta.insert(PARQUET_FIELD_ID_KEY, fid.to_string());
            fields.push(Arc::new(Field::new(f.name(), f.data_type().clone(), f.is_nullable()).with_metadata(meta)));
            field_ids.push(fid);
        }
        Ok(Self {
            backend, schema: Arc::new(Schema::new_with_metadata(fields, norm.metadata().clone())),
            field_ids, data_prefix: data_prefix.into(), file_prefix: file_prefix.into(), cfg,
            active: None, stats: StreamingStatsAcc::default(), file_rows: 0, rg_rows: 0, file_seq: 0, finished_files: Vec::new(),
        })
    }

    pub fn schema(&self) -> &SchemaRef { &self.schema }

    /// Appends one batch, flushing RowGroups at `row_group_rows` and rolling files at `target_file_bytes`.
    pub fn push_batch(&mut self, batch: &RecordBatch) -> Result<(), LakehouseError> {
        if batch.num_rows() == 0 { return Ok(()); }
        let aligned = align_batch_to_schema(&normalize_batch_for_iceberg(batch)?, &self.schema)?;
        if self.active.is_none() {
            let buf = Arc::new(Mutex::new(Vec::new()));
            let opts = build_writer_options(&self.schema, &self.cfg);
            let w = ArrowWriter::try_new_with_options(SharedBuf(Arc::clone(&buf)), Arc::clone(&self.schema), opts)?;
            self.active = Some((w, buf));
        }
        self.stats.update(&aligned, &self.field_ids)?;
        let (writer, buf) = self.active.as_mut().expect("active writer");
        writer.write(&aligned)?;
        self.file_rows += aligned.num_rows() as i64;
        self.rg_rows += aligned.num_rows();
        if self.rg_rows >= self.cfg.row_group_rows.max(1) { writer.flush()?; self.rg_rows = 0; }
        let buffered = buf.lock().unwrap_or_else(|e| e.into_inner()).len() as u64 + writer.in_progress_size() as u64;
        if self.cfg.target_file_bytes > 0 && buffered >= self.cfg.target_file_bytes { self.roll_file()?; }
        Ok(())
    }

    fn roll_file(&mut self) -> Result<(), LakehouseError> {
        let Some((writer, buf)) = self.active.take() else { return Ok(()); };
        let (rows, stats_acc) = (self.file_rows, std::mem::take(&mut self.stats));
        self.file_rows = 0; self.rg_rows = 0;
        if rows == 0 { return Ok(()); }
        let pmeta = writer.close()?;
        let pbytes = Arc::try_unwrap(buf).map(|m| m.into_inner().unwrap_or_else(|e| e.into_inner()))
            .unwrap_or_else(|a| a.lock().unwrap_or_else(|e| e.into_inner()).clone());
        let (ch, stats) = (deterministic_hash64(&pbytes), stats_acc.finalize(&self.field_ids, &pmeta)?);
        let prefix = self.data_prefix.trim_matches('/');
        let rel = if prefix.is_empty() { format!("{}_{:04}_{ch:016x}.parquet", self.file_prefix, self.file_seq) }
            else { format!("{prefix}/{}_{:04}_{ch:016x}.parquet", self.file_prefix, self.file_seq) };
        self.file_seq += 1;
        self.backend.put(&rel, &pbytes)?;
        let trimmed_loc = self.backend.root_uri().trim_end_matches('/');
        self.finished_files.push(ManifestDataFile {
            content: 0, file_path: format!("{trimmed_loc}/{rel}"), file_format: "PARQUET".into(),
            record_count: rows, file_size_in_bytes: pbytes.len() as i64,
            column_sizes: (!stats.column_sizes.is_empty()).then_some(stats.column_sizes),
            value_counts: (!stats.value_counts.is_empty()).then_some(stats.value_counts),
            null_value_counts: (!stats.null_value_counts.is_empty()).then_some(stats.null_value_counts),
            nan_value_counts: (!stats.nan_value_counts.is_empty()).then_some(stats.nan_value_counts),
            lower_bounds: (!stats.lower_bounds.is_empty()).then_some(stats.lower_bounds),
            upper_bounds: (!stats.upper_bounds.is_empty()).then_some(stats.upper_bounds),
            key_metadata: None, split_offsets: (!stats.split_offsets.is_empty()).then_some(stats.split_offsets),
            equality_ids: None, sort_order_id: Some(0),
        });
        Ok(())
    }

    /// Closes any trailing open Parquet file and returns all committed [`ManifestDataFile`] entries.
    pub fn finish(mut self) -> Result<Vec<ManifestDataFile>, LakehouseError> { self.roll_file()?; Ok(self.finished_files) }
}

/// Atomically commits pre-written Parquet [`ManifestDataFile`]s into 1 Avro Manifest +
/// 1 CAS `v{N+1}.metadata.json` snapshot (rejects non-empty table when `require_empty_table == true`).
///
/// Passing `in_memory_schema: Some(&schema)` avoids re-downloading the first Parquet file from
/// object storage just to read its Arrow schema.
pub fn commit_initial_load_files_atomic(
    committer: &mut SyncIcebergV2Committer, data_files: Vec<ManifestDataFile>,
    in_memory_schema: Option<&SchemaRef>, epoch_id: u64, require_empty_table: bool,
) -> Result<IcebergCommitReceipt, LakehouseError> {
    if let Some(ex) = committer.find_epoch_snapshot(epoch_id) {
        let v = committer.current_version();
        return Ok(IcebergCommitReceipt {
            metadata_version: v, snapshot_id: ex.snapshot_id, sequence_number: ex.sequence_number,
            data_file_path: String::new(), manifest_file_path: String::new(),
            manifest_list_path: ex.manifest_list.clone(), metadata_file_path: format!("metadata/v{v}.metadata.json"),
            added_records: 0, added_file_size_bytes: 0,
        });
    }
    if require_empty_table && committer.current_metadata().and_then(|m| m.current_snapshot_id).is_some() {
        return Err(LakehouseError::InvalidInput("DisjointInitialLoad rejected: target Iceberg table is non-empty".into()));
    }
    if data_files.is_empty() { return Err(LakehouseError::InvalidInput("cannot commit zero data files".into())); }

    let trimmed_loc = committer.state.location.trim_end_matches('/').to_string();
    let prev = committer.state.current_metadata.as_ref();
    let (schemas, cur_sid, last_col_id, part_fields, pspec_list, last_pid, def_spec_id) = if let Some(pm) = prev {
        let active_ice = pm.schemas.iter().find(|s| s.schema_id == pm.current_schema_id)
            .ok_or_else(|| LakehouseError::InvalidInput("missing active Iceberg schema".into()))?;
        let ps = pm.partition_specs.iter().find(|s| s.spec_id == pm.default_spec_id).cloned()
            .unwrap_or(IcebergPartitionSpec { spec_id: 0, fields: Vec::new() });
        let pfs = parse_partition_fields_from_spec_with_schemas(active_ice, &pm.schemas, &ps)?;
        (pm.schemas.clone(), pm.current_schema_id, pm.last_column_id, pfs, pm.partition_specs.clone(), pm.last_partition_id, pm.default_spec_id)
    } else {
        let arrow_schema = match in_memory_schema {
            Some(s) => Arc::clone(s),
            None => {
                let first_rel = IcebergTableState::manifest_rel_path_from_uri(&trimmed_loc, &data_files[0].file_path)?;
                ParquetRecordBatchReaderBuilder::try_new(Bytes::from(committer.backend.get(&first_rel)?))?.schema().clone()
            }
        };
        let norm = normalize_schema_for_iceberg(&arrow_schema)?;
        let parsed_ids: Option<Vec<i32>> = norm.fields().iter()
            .map(|f| f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()).filter(|&id| id > 0))
            .collect();
        let (ice_fields, last_cid) = if let Some(ids) = parsed_ids
            .filter(|ids| !ids.is_empty() && ids.iter().copied().collect::<HashSet<_>>().len() == ids.len())
        {
            let mut fields = Vec::with_capacity(norm.fields().len());
            let mut max_id = 0i32;
            for (f, id) in norm.fields().iter().zip(ids) {
                max_id = max_id.max(id);
                fields.push(IcebergField { id, name: f.name().clone(), required: !f.is_nullable(), field_type: arrow_type_to_iceberg(f.data_type())? });
            }
            (fields, max_id)
        } else {
            let specs: Vec<_> = norm.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect();
            let (_, ice_fields, _, last_cid) = evolve_fields_from_specs(None, specs)?;
            (ice_fields, last_cid)
        };
        let ice_schema = IcebergSchema { schema_type: "struct".into(), schema_id: 0, fields: ice_fields };
        let (pfs, ps, lp) = resolve_partition_fields(&ice_schema, &committer.partition_specs)?;
        (vec![ice_schema], 0, last_cid, pfs, vec![ps], lp, 0)
    };
    if !part_fields.is_empty() {
        return Err(LakehouseError::InvalidInput("commit_initial_load_files_atomic does not support partitioned tables yet".into()));
    }
    let active_schema_json = serde_json::to_string(schemas.iter().find(|s| s.schema_id == cur_sid).expect("active schema"))?;
    let (next_v, seq) = (committer.state.current_version + 1, prev.map_or(1, |m| m.last_sequence_number + 1));
    let table_uuid = prev.map_or_else(|| deterministic_uuid(&committer.state.table_name, &committer.state.location), |m| m.table_uuid.clone());
    let parent_sid = prev.and_then(|m| m.current_snapshot_id);
    let committed_at_ms = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64;

    let (mut total_rows, mut added_bytes, mut hash_mix) = (0u64, 0u64, epoch_id);
    for (i, df) in data_files.iter().enumerate() {
        total_rows = total_rows.saturating_add(df.record_count.max(0) as u64);
        added_bytes = added_bytes.saturating_add(df.file_size_in_bytes.max(0) as u64);
        hash_mix ^= deterministic_hash64(df.file_path.as_bytes()).rotate_left((i as u32) % 31);
    }
    let mut seed = [table_uuid.as_bytes(), &seq.to_le_bytes(), &hash_mix.to_le_bytes()].concat();
    let mut snap_id = (deterministic_hash64(&seed) & (i64::MAX as u64)) as i64;
    seed.clear();
    if snap_id == 0 || Some(snap_id) == parent_sid { snap_id = snap_id.saturating_add(1); }

    let first_data_rel = IcebergTableState::manifest_rel_path_from_uri(&trimmed_loc, &data_files[0].file_path).unwrap_or_else(|_| data_files[0].file_path.clone());
    let added_files = data_files.len() as u64;
    let mf_entries: Vec<(ManifestEntryRecord, Vec<PartitionValue>)> = data_files.into_iter()
        .map(|df| (ManifestEntryRecord { status: 1, snapshot_id: Some(snap_id), sequence_number: None, file_sequence_number: None, data_file: df }, Vec::new()))
        .collect();
    let mf_avro = try_encode_partitioned_manifest_file(&mf_entries, &active_schema_json, cur_sid, def_spec_id, &part_fields, b"data")?;
    let mf_rel = format!("metadata/{:016x}-m0.avro", hash_commit_artifact(b"mf:", &table_uuid, seq, snap_id, &mf_avro));
    let mut active_manifests = committer.state.active_manifests.clone();
    active_manifests.push(ManifestListEntry {
        manifest_path: format!("{trimmed_loc}/{mf_rel}"), manifest_length: mf_avro.len() as i64,
        partition_spec_id: def_spec_id, content: 0, sequence_number: seq, min_sequence_number: seq,
        added_snapshot_id: snap_id, added_files_count: added_files as i32, existing_files_count: 0,
        deleted_files_count: 0, added_rows_count: total_rows as i64, existing_rows_count: 0, deleted_rows_count: 0,
        partitions: Some(compute_partition_summaries(&vec![Vec::new(); mf_entries.len()], &part_fields)), key_metadata: None,
    });
    let ml_avro = encode_manifest_list(&active_manifests, snap_id, parent_sid, seq);
    let ml_rel = format!("metadata/snap-{snap_id}-1-{:016x}.avro", hash_commit_artifact(b"ml:", &table_uuid, seq, snap_id, &ml_avro));
    committer.backend.put(&mf_rel, &mf_avro)?;
    if let Err(e) = committer.backend.put(&ml_rel, &ml_avro) { let _ = committer.backend.delete(&mf_rel); return Err(e); }

    let parent_snap = prev.and_then(|m| parent_sid.and_then(|pid| m.snapshots.iter().find(|s| s.snapshot_id == pid)));
    let psum = |k: &str| parent_snap.and_then(|s| s.summary.get(k)).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
    let summary = BTreeMap::from([
        ("operation".into(), "append".into()), ("added-data-files".into(), added_files.to_string()),
        ("added-records".into(), total_rows.to_string()), ("added-files-size".into(), added_bytes.to_string()),
        ("total-data-files".into(), psum("total-data-files").saturating_add(added_files).to_string()),
        ("total-delete-files".into(), psum("total-delete-files").to_string()),
        ("total-records".into(), psum("total-records").saturating_add(total_rows).to_string()),
        ("total-equality-deletes".into(), psum("total-equality-deletes").to_string()),
        ("total-files-size".into(), psum("total-files-size").saturating_add(added_bytes).to_string()),
        ("deltaring.epoch_id".into(), epoch_id.to_string()),
    ]);
    let mut snapshots = prev.map_or_else(Vec::new, |m| m.snapshots.clone());
    snapshots.push(IcebergSnapshot { snapshot_id: snap_id, parent_snapshot_id: parent_sid, sequence_number: seq, timestamp_ms: committed_at_ms, manifest_list: format!("{trimmed_loc}/{ml_rel}"), summary, schema_id: cur_sid });
    let mut slog = prev.map_or_else(Vec::new, |m| m.snapshot_log.clone());
    slog.push(IcebergSnapshotLogEntry { timestamp_ms: committed_at_ms, snapshot_id: snap_id });
    let mut mlog = prev.map_or_else(Vec::new, |m| m.metadata_log.clone());
    if let Some(pm) = prev { mlog.push(IcebergMetadataLogEntry { timestamp_ms: pm.last_updated_ms, metadata_file: format!("{trimmed_loc}/metadata/v{}.metadata.json", committer.state.current_version) }); }
    let mut refs = prev.map_or_else(BTreeMap::new, |m| m.refs.clone());
    refs.insert("main".into(), IcebergSnapshotRef { snapshot_id: snap_id, ref_type: "branch".into() });
    let metadata = TableMetadataV2 {
        format_version: 2, table_uuid, location: trimmed_loc, last_sequence_number: seq,
        last_updated_ms: committed_at_ms, last_column_id: last_col_id, current_schema_id: cur_sid, schemas,
        default_spec_id: def_spec_id, partition_specs: pspec_list, last_partition_id: last_pid,
        default_sort_order_id: prev.map_or(0, |m| m.default_sort_order_id),
        sort_orders: prev.map_or_else(default_sort_orders, |m| m.sort_orders.clone()),
        properties: prev.map_or_else(BTreeMap::new, |m| m.properties.clone()),
        current_snapshot_id: Some(snap_id), refs, snapshots, snapshot_log: slog, metadata_log: mlog,
    };
    let (meta_rel, meta_json) = (format!("metadata/v{next_v}.metadata.json"), serde_json::to_vec_pretty(&metadata)?);
    if let Err(e) = committer.backend.put_if_absent(&meta_rel, &meta_json, committer.state.current_version, next_v) {
        let _ = committer.backend.delete(&mf_rel); let _ = committer.backend.delete(&ml_rel); return Err(e);
    }
    committer.state.apply_commit(next_v, metadata, active_manifests);
    committer.monotonic_pk = MonotonicPkTracker::Disabled;
    let _ = committer.backend.put("metadata/version-hint.text", format!("{next_v}\n").as_bytes());
    Ok(IcebergCommitReceipt {
        metadata_version: next_v, snapshot_id: snap_id, sequence_number: seq, data_file_path: first_data_rel,
        manifest_file_path: mf_rel, manifest_list_path: ml_rel, metadata_file_path: meta_rel,
        added_records: total_rows, added_file_size_bytes: added_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float64Array, Int64Array, StringArray};
    use deltaring_connector::{SourceMetadata, SplitEnumerator, SplitReader, TableId};

    use crate::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
    use crate::lakehouse::storage::LocalFsBackend;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
        p.push(format!("deltaring_stream_writer_{tag}_{}_{nanos}", std::process::id()));
        std::fs::create_dir_all(&p).expect("create temp dir");
        p
    }

    fn make_batch(start_id: i64, count: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("score", DataType::Float64, false),
        ]));
        let ids: Vec<i64> = (start_id..start_id + count as i64).collect();
        let names: Vec<String> = ids.iter().map(|i| {
            let h1 = deterministic_hash64(&i.to_le_bytes());
            let h2 = deterministic_hash64(&h1.to_le_bytes());
            format!("{h1:016x}_{h2:016x}_{i:08}")
        }).collect();
        let scores: Vec<f64> = ids.iter().map(|i| (*i as f64) * 1.37 + 0.1234567).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(Float64Array::from(scores)),
            ],
        )
        .expect("batch")
    }

    #[test]
    fn streaming_writer_rolls_multiple_files_and_preserves_every_row() {
        let dir = temp_dir("roll");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let b0 = make_batch(0, 100);
        let cfg = IcebergStreamWriterConfig {
            row_group_rows: 100,
            target_file_bytes: 512,
            float_encoding: ParquetFloatEncoding::ByteStreamSplit,
        };
        let mut writer = IcebergStreamWriter::new(
            Arc::clone(&backend), b0.schema(), "data", "init", cfg,
        ).unwrap();

        let total_batches = 6usize;
        let rows_per_batch = 200usize;
        for bi in 0..total_batches {
            let b = make_batch((bi * rows_per_batch) as i64, rows_per_batch);
            writer.push_batch(&b).unwrap();
        }
        let files = writer.finish().unwrap();
        assert!(files.len() >= 2, "expected multiple rolled Parquet files, got {}", files.len());

        let total_rows: i64 = files.iter().map(|f| f.record_count).sum();
        assert_eq!(total_rows, (total_batches * rows_per_batch) as i64);

        let mut read_ids = Vec::new();
        for df in &files {
            assert!(df.lower_bounds.as_ref().is_some_and(|m| m.contains_key(&1)));
            assert!(df.upper_bounds.as_ref().is_some_and(|m| m.contains_key(&1)));
            let rel = IcebergTableState::manifest_rel_path_from_uri(backend.root_uri(), &df.file_path).unwrap();
            let raw = Bytes::from(backend.get(&rel).unwrap());
            let reader = ParquetRecordBatchReaderBuilder::try_new(raw).unwrap().build().unwrap();
            for rb in reader {
                let b = rb.unwrap();
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                read_ids.extend_from_slice(ids.values());
            }
        }
        let expected: Vec<i64> = (0..(total_batches * rows_per_batch) as i64).collect();
        assert_eq!(read_ids, expected);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_initial_load_commits_single_snapshot_and_rejects_non_empty_table() {
        let dir = temp_dir("atomic_commit");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let b0 = make_batch(1, 200);
        let b1 = make_batch(201, 200);
        let b2 = make_batch(401, 200);

        let cfg = IcebergStreamWriterConfig {
            row_group_rows: 100,
            target_file_bytes: 2_048,
            float_encoding: ParquetFloatEncoding::ByteStreamSplit,
        };
        let mut writer = IcebergStreamWriter::new(
            Arc::clone(&backend), b0.schema(), "data", "bulk", cfg,
        ).unwrap();
        writer.push_batch(&b0).unwrap();
        writer.push_batch(&b1).unwrap();
        writer.push_batch(&b2).unwrap();
        let files = writer.finish().unwrap();
        assert!(files.len() >= 2, "expected >= 2 files for single-snapshot test, got {}", files.len());

        let mut committer = SyncIcebergV2Committer::open_or_create(
            Arc::clone(&backend), "orders", Vec::new(),
        ).unwrap();
        let receipt = commit_initial_load_files_atomic(&mut committer, files.clone(), Some(&b0.schema()), 1, true).unwrap();
        assert_eq!(receipt.metadata_version, 1);
        assert_eq!(receipt.added_records, 600);
        assert_eq!(committer.active_manifests().len(), 1);
        assert_eq!(committer.current_metadata().unwrap().snapshots.len(), 1);

        let tid = TableId::new("default", "orders");
        let mut src = SyncIcebergV2Source::open(Arc::clone(&backend), tid.clone()).unwrap();
        let spec = src.table_spec(&tid).unwrap();
        let mut cursor = None;
        let mut got_ids = Vec::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cursor.as_ref(), 100_000).unwrap() {
            for item in src.read_split(&spec, &split).unwrap() {
                let db = item.unwrap();
                let ids = db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                got_ids.extend_from_slice(ids.values());
            }
            cursor = Some(next_cur);
        }
        got_ids.sort_unstable();
        assert_eq!(got_ids, (1..=600).collect::<Vec<i64>>());

        let err = commit_initial_load_files_atomic(&mut committer, files, Some(&b0.schema()), 2, true).unwrap_err();
        assert!(
            matches!(err, LakehouseError::InvalidInput(ref msg) if msg.contains("DisjointInitialLoad rejected: target Iceberg table is non-empty")),
            "unexpected error: {err:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_initial_load_rejects_partitioned_table() {
        let dir = temp_dir("reject_part");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let b0 = make_batch(1, 50);
        let mut writer = IcebergStreamWriter::new(
            Arc::clone(&backend), b0.schema(), "data", "bulk", IcebergStreamWriterConfig::default(),
        ).unwrap();
        writer.push_batch(&b0).unwrap();
        let files = writer.finish().unwrap();

        let pspec = vec![deltaring_connector::IcebergPartitionFieldSpec {
            column: "id".into(),
            transform: "identity".into(),
            name: None,
        }];
        let mut committer = SyncIcebergV2Committer::open_or_create(
            Arc::clone(&backend), "orders_part", pspec,
        ).unwrap();
        let err = commit_initial_load_files_atomic(&mut committer, files, Some(&b0.schema()), 1, true).unwrap_err();
        assert!(
            matches!(err, LakehouseError::InvalidInput(ref msg) if msg.contains("does not support partitioned tables yet")),
            "expected partitioned table rejection, got {err:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_initial_load_idempotent_retry_precedes_non_empty_rejection() {
        let dir = temp_dir("idempotent_order");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let b0 = make_batch(1, 50);
        let mut writer = IcebergStreamWriter::new(
            Arc::clone(&backend), b0.schema(), "data", "bulk", IcebergStreamWriterConfig::default(),
        ).unwrap();
        writer.push_batch(&b0).unwrap();
        let files = writer.finish().unwrap();

        let mut committer = SyncIcebergV2Committer::open_or_create(
            Arc::clone(&backend), "orders_idem", Vec::new(),
        ).unwrap();
        let first = commit_initial_load_files_atomic(&mut committer, files.clone(), Some(&b0.schema()), 7, true).unwrap();
        assert_eq!(first.metadata_version, 1);
        assert_eq!(first.added_records, 50);

        // Retry with same epoch_id after CAS succeeded must return idempotent Ok instead of rejecting non-empty table.
        let retry = commit_initial_load_files_atomic(&mut committer, files.clone(), Some(&b0.schema()), 7, true).unwrap();
        assert_eq!(retry.metadata_version, first.metadata_version);
        assert_eq!(retry.snapshot_id, first.snapshot_id);
        assert_eq!(retry.added_records, 0);

        // A new epoch_id on the now non-empty table must still be rejected.
        let err = commit_initial_load_files_atomic(&mut committer, files, Some(&b0.schema()), 8, true).unwrap_err();
        assert!(
            matches!(err, LakehouseError::InvalidInput(ref msg) if msg.contains("DisjointInitialLoad rejected: target Iceberg table is non-empty")),
            "expected non-empty rejection for new epoch, got {err:?}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_initial_load_preserves_non_contiguous_parquet_field_ids() {
        let dir = temp_dir("preserve_fids");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir).unwrap());
        let f_id = Field::new("id", DataType::Int64, false)
            .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "10".into())]));
        let f_name = Field::new("name", DataType::Utf8, false)
            .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "25".into())]));
        let f_score = Field::new("score", DataType::Float64, false)
            .with_metadata(std::collections::HashMap::from([(PARQUET_FIELD_ID_KEY.into(), "42".into())]));
        let schema = Arc::new(Schema::new(vec![f_id, f_name, f_score]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3])),
                Arc::new(StringArray::from(vec!["a", "b", "c"])),
                Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])),
            ],
        ).unwrap();

        let mut writer = IcebergStreamWriter::new(
            Arc::clone(&backend), schema, "data", "fids", IcebergStreamWriterConfig::default(),
        ).unwrap();
        let writer_schema = writer.schema().clone();
        writer.push_batch(&batch).unwrap();
        let files = writer.finish().unwrap();

        let mut committer = SyncIcebergV2Committer::open_or_create(
            Arc::clone(&backend), "orders_fids", Vec::new(),
        ).unwrap();
        commit_initial_load_files_atomic(&mut committer, files, Some(&writer_schema), 1, true).unwrap();
        let meta = committer.current_metadata().unwrap();
        assert_eq!(meta.last_column_id, 42);
        let ids: Vec<i32> = meta.schemas[0].fields.iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![10, 25, 42]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn atomic_initial_load_with_in_memory_schema_does_zero_parquet_gets() {
        use crate::lakehouse::storage::ObjectMetaInfo;
        #[derive(Debug)]
        struct NoGetBackend { inner: LocalFsBackend, gets: Mutex<Vec<String>> }
        impl SyncObjectBackend for NoGetBackend {
            fn root_uri(&self) -> &str { self.inner.root_uri() }
            fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
                self.gets.lock().unwrap().push(rel.to_string());
                self.inner.get(rel)
            }
            fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
            fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
            fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
            fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
                self.inner.put_if_absent(rel, bytes, ev, nv)
            }
            fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
            fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
        }
        let dir = temp_dir("zero_get");
        let spy = Arc::new(NoGetBackend { inner: LocalFsBackend::open_or_create(&dir).unwrap(), gets: Mutex::new(Vec::new()) });
        let be: Arc<dyn SyncObjectBackend> = spy.clone();
        let b0 = make_batch(1, 32);
        let mut writer = IcebergStreamWriter::new(Arc::clone(&be), b0.schema(), "data", "zero", IcebergStreamWriterConfig::default()).unwrap();
        let wschema = writer.schema().clone();
        writer.push_batch(&b0).unwrap();
        let files = writer.finish().unwrap();
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "zero_tbl", Vec::new()).unwrap();
        commit_initial_load_files_atomic(&mut committer, files, Some(&wschema), 1, true).unwrap();
        assert!(spy.gets.lock().unwrap().is_empty(), "expected zero GETs during atomic initial load commit");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
