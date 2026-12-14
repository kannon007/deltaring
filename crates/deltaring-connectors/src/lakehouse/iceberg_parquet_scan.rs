//! Iceberg v2 Schema-to-Arrow Decoder, `PARQUET:field_id` Batch Projection & Equality-Delete Filter Loader.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use deltaring_connector::{with_logical_type, ConnectorError, LogicalType, LOGICAL_TYPE_META_KEY};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::error::LakehouseError;
use crate::lakehouse::iceberg_model::{IcebergSchema, PARQUET_FIELD_ID_KEY};
use crate::lakehouse::iceberg_source::{IcebergDataFileTask, IcebergEqDeleteRef};

/// Converts an Iceberg v2 primitive type string back into canonical Arrow [`DataType`].
pub fn iceberg_type_to_arrow(raw: &str) -> Result<(DataType, Option<LogicalType>), LakehouseError> {
    let s = raw.trim();
    if let Some(inner) = s.strip_prefix("decimal(").and_then(|r| r.strip_suffix(')')) {
        if let Some((ps, ss)) = inner.split_once(',') {
            if let (Ok(p), Ok(sc)) = (ps.trim().parse::<u8>(), ss.trim().parse::<i8>()) {
                if (1..=38).contains(&p) && sc >= 0 && (sc as u8) <= p {
                    return Ok((DataType::Decimal128(p, sc), None));
                }
            }
        }
    }
    match s {
        "boolean" => Ok((DataType::Boolean, None)),
        "int" => Ok((DataType::Int32, None)),
        "long" => Ok((DataType::Int64, None)),
        "float" => Ok((DataType::Float32, None)),
        "double" => Ok((DataType::Float64, None)),
        "string" => Ok((DataType::Utf8View, None)),
        "uuid" => Ok((DataType::Utf8View, Some(LogicalType::Uuid))),
        "binary" => Ok((DataType::BinaryView, None)),
        "date" => Ok((DataType::Date32, None)),
        "time" => Ok((DataType::Time64(TimeUnit::Microsecond), None)),
        "timestamp" => Ok((DataType::Timestamp(TimeUnit::Microsecond, None), None)),
        "timestamptz" => Ok((DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), None)),
        other => Err(LakehouseError::InvalidInput(format!("unsupported Iceberg v2 type '{other}'"))),
    }
}

pub fn iceberg_schema_to_arrow(schema: &IcebergSchema) -> Result<SchemaRef, LakehouseError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    for f in &schema.fields {
        let (dt, lt) = iceberg_type_to_arrow(&f.field_type)?;
        let mut af = Field::new(&f.name, dt, !f.required);
        let mut meta = HashMap::from([(PARQUET_FIELD_ID_KEY.to_string(), f.id.to_string())]);
        if let Some(l) = lt {
            meta.insert(LOGICAL_TYPE_META_KEY.to_string(), l.to_meta_value());
            af = with_logical_type(af, l);
        }
        af.set_metadata(meta);
        fields.push(af);
    }
    Ok(Arc::new(Schema::new(fields)))
}

pub(crate) fn project_parquet_batch_by_field_id(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, LakehouseError> {
    let src_schema = batch.schema();
    let mut by_id: HashMap<i32, usize> = HashMap::with_capacity(src_schema.fields().len());
    for (i, f) in src_schema.fields().iter().enumerate() {
        if let Some(id) = f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) {
            by_id.insert(id, i);
        }
    }
    let rows = batch.num_rows();
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        let src_idx = tf
            .metadata()
            .get(PARQUET_FIELD_ID_KEY)
            .and_then(|v| v.parse::<i32>().ok())
            .and_then(|id| by_id.get(&id).copied())
            .or_else(|| src_schema.index_of(tf.name()).ok());
        if let Some(i) = src_idx {
            let c = batch.column(i);
            if c.data_type() == tf.data_type() {
                cols.push(Arc::clone(c));
            } else {
                cols.push(
                    cast_with_options(c, tf.data_type(), &cast_opts).map_err(|e| {
                        LakehouseError::InvalidInput(format!("cast Iceberg column '{}': {e}", tf.name()))
                    })?,
                );
            }
        } else {
            cols.push(new_null_array(tf.data_type(), rows));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(target), cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))
}

pub(crate) type LoadedEqDeleteSet = (Vec<usize>, RowConverter, HashSet<Vec<u8>>);

pub(crate) fn load_eq_delete_set(
    table_root: &Path,
    del_ref: &IcebergEqDeleteRef,
    table_schema: &SchemaRef,
) -> Result<LoadedEqDeleteSet, LakehouseError> {
    let mut col_indices = Vec::with_capacity(del_ref.equality_ids.len());
    let mut del_fields = Vec::with_capacity(del_ref.equality_ids.len());
    let mut sort_fields = Vec::with_capacity(del_ref.equality_ids.len());
    for &fid in &del_ref.equality_ids {
        let (idx, f) = table_schema
            .fields()
            .iter()
            .enumerate()
            .find(|(_, f)| {
                f.metadata().get(PARQUET_FIELD_ID_KEY).and_then(|v| v.parse::<i32>().ok()) == Some(fid)
            })
            .ok_or_else(|| {
                LakehouseError::InvalidInput(format!("equality field_id {fid} missing from table schema"))
            })?;
        col_indices.push(idx);
        del_fields.push((**f).clone());
        sort_fields.push(SortField::new(f.data_type().clone()));
    }
    let del_target = Arc::new(Schema::new(del_fields));
    let conv = RowConverter::new(sort_fields).map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
    let file = File::open(table_root.join(&del_ref.rel_path))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut keys = HashSet::new();
    for rb in reader {
        let projected = project_parquet_batch_by_field_id(&rb?, &del_target)?;
        let rows = conv
            .convert_columns(projected.columns())
            .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
        for r in 0..projected.num_rows() {
            keys.insert(rows.row(r).as_ref().to_vec());
        }
    }
    Ok((col_indices, conv, keys))
}

/// Deduplicates `aligned_upserts` by `eq_schema` (last-row-wins) and removes any key present in
/// `explicit_deletes` so a single Iceberg v2 snapshot never writes duplicate or deleted PKs at `seq = S`.
pub(crate) fn sanitize_upserts_against_deletes(
    aligned_upserts: &[RecordBatch],
    explicit_deletes: Option<&RecordBatch>,
    eq_schema: &SchemaRef,
) -> Result<Vec<RecordBatch>, LakehouseError> {
    if aligned_upserts.is_empty() {
        return Ok(Vec::new());
    }
    let target_schema = aligned_upserts[0].schema();
    let combined = concat_batches(&target_schema, aligned_upserts)?;
    if combined.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let sort_fields: Vec<SortField> =
        eq_schema.fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let conv = RowConverter::new(sort_fields)?;

    let mut del_set: HashSet<Vec<u8>> = HashSet::new();
    if let Some(del_rb) = explicit_deletes {
        let drows = conv.convert_columns(del_rb.columns())?;
        for r in 0..del_rb.num_rows() {
            del_set.insert(drows.row(r).as_ref().to_vec());
        }
    }

    let mut key_cols: Vec<ArrayRef> = Vec::with_capacity(eq_schema.fields().len());
    for ef in eq_schema.fields() {
        let idx = target_schema.index_of(ef.name()).map_err(|_| {
            LakehouseError::InvalidInput(format!("equality column '{}' missing", ef.name()))
        })?;
        key_cols.push(Arc::clone(combined.column(idx)));
    }
    let urows = conv.convert_columns(&key_cols)?;
    let mut last_by_pk: std::collections::BTreeMap<Vec<u8>, u32> = std::collections::BTreeMap::new();
    for r in 0..combined.num_rows() {
        let row = urows.row(r);
        let k = row.as_ref();
        if !del_set.contains(k) {
            last_by_pk.insert(k.to_vec(), r as u32);
        }
    }
    if last_by_pk.is_empty() {
        return Ok(Vec::new());
    }
    let mut keep: Vec<u32> = last_by_pk.into_values().collect();
    keep.sort_unstable();
    Ok(vec![take_record_batch(&combined, &UInt32Array::from(keep))?])
}

/// Lazy streaming Iceberg split iterator decoding one Parquet file & row-group batch at a time
/// in `O(batch_size)` RAM instead of materializing full splits.
pub(crate) struct IcebergSplitIter {
    table_root: PathBuf,
    target_schema: SchemaRef,
    batch_size: usize,
    split_id: u64,
    seq: u32,
    pending_files: VecDeque<IcebergDataFileTask>,
    active: Option<(ParquetRecordBatchReader, Vec<LoadedEqDeleteSet>)>,
    finished: bool,
}

impl IcebergSplitIter {
    pub(crate) fn new(
        table_root: PathBuf,
        target_schema: SchemaRef,
        batch_size: usize,
        split_id: u64,
        files: Vec<IcebergDataFileTask>,
    ) -> Self {
        Self {
            table_root,
            target_schema,
            batch_size,
            split_id,
            seq: 1,
            pending_files: VecDeque::from(files),
            active: None,
            finished: false,
        }
    }

    fn open_next_file(&mut self) -> Result<bool, ConnectorError> {
        let Some(task) = self.pending_files.pop_front() else {
            return Ok(false);
        };
        let mut del_filters = Vec::with_capacity(task.equality_deletes.len());
        for d in &task.equality_deletes {
            del_filters.push(load_eq_delete_set(&self.table_root, d, &self.target_schema)?);
        }
        let file = File::open(self.table_root.join(&task.data_rel_path))?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)
            .map_err(LakehouseError::from)?
            .with_batch_size(self.batch_size)
            .build()
            .map_err(LakehouseError::from)?;
        self.active = Some((reader, del_filters));
        Ok(true)
    }

    fn apply_deletes_and_wrap(
        &mut self,
        raw: RecordBatch,
        del_filters: &[LoadedEqDeleteSet],
    ) -> Result<Option<DeltaBatch>, ConnectorError> {
        let mut batch = project_parquet_batch_by_field_id(&raw, &self.target_schema)?;
        for (col_indices, conv, del_keys) in del_filters {
            if batch.num_rows() == 0 || del_keys.is_empty() {
                continue;
            }
            let key_cols: Vec<ArrayRef> =
                col_indices.iter().map(|&i| Arc::clone(batch.column(i))).collect();
            let rows = conv.convert_columns(&key_cols)?;
            let mut keep = Vec::with_capacity(batch.num_rows());
            for r in 0..batch.num_rows() {
                if !del_keys.contains(rows.row(r).as_ref()) {
                    keep.push(r as u32);
                }
            }
            if keep.len() < batch.num_rows() {
                batch = take_record_batch(&batch, &UInt32Array::from(keep))?;
            }
        }
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let env = FrameEnvelope::new_data(
            1,
            1,
            0,
            self.split_id.saturating_add(1),
            0,
            self.seq,
            batch.num_rows() as u32,
        );
        self.seq = self.seq.saturating_add(1);
        Ok(Some(DeltaBatch::try_new(env, batch, None, None)?))
    }
}

impl Iterator for IcebergSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            if self.active.is_none() {
                match self.open_next_file() {
                    Ok(true) => {}
                    Ok(false) => {
                        self.finished = true;
                        return None;
                    }
                    Err(e) => {
                        self.finished = true;
                        return Some(Err(e));
                    }
                }
            }
            let (mut reader, del_filters) = self.active.take().expect("active reader");
            match reader.next() {
                Some(Ok(rb)) => {
                    let res = self.apply_deletes_and_wrap(rb, &del_filters);
                    self.active = Some((reader, del_filters));
                    match res {
                        Ok(Some(qb)) => return Some(Ok(qb)),
                        Ok(None) => continue,
                        Err(e) => {
                            self.finished = true;
                            return Some(Err(e));
                        }
                    }
                }
                Some(Err(e)) => {
                    self.finished = true;
                    return Some(Err(LakehouseError::from(e).into()));
                }
                None => continue,
            }
        }
    }
}
