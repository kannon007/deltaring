//! StarRocks / Apache Doris Live `DESCRIBE` Schema Reflection & Ordered `__op` Batch Builder.
//!
//! Eliminates restart amnesia by reconstructing [`TableSpec`] (`SchemaRef` + `LogicalType` +
//! `pk_columns` vs `DUPLICATE KEY`) from `DESCRIBE` rows, and translates [`ChangelogBatch`] /
//! `DeleteByKey` into aligned Arrow batches carrying `__op` (`0 = Upsert, 1 = Delete`) with zero PK HashMap.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, RecordBatch, RecordBatchOptions, StringViewArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat;
use arrow_select::take::{take, take_record_batch};
use deltaring_connector::{
    with_logical_type, ChangelogBatch, LogicalType, RowKind, TableId, TableSpec, ORDERED_OP_COLUMN,
};
use deltaring_core::split_valid_and_dlq_with_weights;

use crate::error::LakehouseError;
use crate::olap::olap_ddl::OlapDialect;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OlapKeyModel {
    Primary,
    Unique,
    Duplicate,
    Aggregate,
    LegacyInfer,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OlapDescribeRow {
    pub field: String,
    pub col_type: String,
    pub null: String,
    pub key: String,
}

impl OlapDescribeRow {
    pub fn new(
        field: impl Into<String>,
        col_type: impl Into<String>,
        null: impl Into<String>,
        key: impl Into<String>,
    ) -> Self {
        Self { field: field.into(), col_type: col_type.into(), null: null.into(), key: key.into() }
    }
}

pub fn parse_olap_sql_type(name: &str, raw_type: &str, nullable: bool) -> Result<Field, LakehouseError> {
    parse_olap_sql_type_for_dialect(name, raw_type, nullable, OlapDialect::Doris)
}

pub fn parse_olap_sql_type_for_dialect(
    name: &str,
    raw_type: &str,
    nullable: bool,
    dialect: OlapDialect,
) -> Result<Field, LakehouseError> {
    let norm = raw_type.trim().to_ascii_lowercase();
    let (base, arg_str) = match norm.find('(') {
        Some(idx) if norm.ends_with(')') => (&norm[..idx], Some(&norm[idx + 1..norm.len() - 1])),
        _ => (norm.as_str(), None),
    };
    let parse_u32 = |s: Option<&str>| -> Option<u32> { s.and_then(|v| v.trim().parse::<u32>().ok()) };

    match base.trim() {
        "boolean" | "bool" => Ok(Field::new(name, DataType::Boolean, nullable)),
        "tinyint" => Ok(Field::new(
            name,
            if parse_u32(arg_str) == Some(1) { DataType::Boolean } else { DataType::Int8 },
            nullable,
        )),
        "smallint" => Ok(Field::new(name, DataType::Int16, nullable)),
        "int" | "integer" => Ok(Field::new(name, DataType::Int32, nullable)),
        "bigint" => Ok(Field::new(name, DataType::Int64, nullable)),
        "largeint" => Ok(Field::new(name, DataType::Decimal128(38, 0), nullable)),
        "float" => Ok(Field::new(name, DataType::Float32, nullable)),
        "double" => Ok(Field::new(name, DataType::Float64, nullable)),
        "decimal" | "decimalv2" | "decimalv3" | "decimal32" | "decimal64" | "decimal128" => {
            let (p, s) = match arg_str.and_then(|a| a.split_once(',')) {
                Some((ps, ss)) => (ps.trim().parse::<u8>().unwrap_or(38), ss.trim().parse::<i8>().unwrap_or(0)),
                None => (parse_u32(arg_str).unwrap_or(38) as u8, 0),
            };
            if !(1..=38).contains(&p) || s < 0 || (s as u8) > p {
                return Err(LakehouseError::InvalidInput(format!("invalid OLAP DECIMAL({p}, {s}) on '{name}'")));
            }
            Ok(Field::new(name, DataType::Decimal128(p, s), nullable))
        }
        "date" | "datev2" => Ok(Field::new(name, DataType::Date32, nullable)),
        "datetime" | "datetimev2" => {
            let unit = match parse_u32(arg_str) {
                None => match dialect {
                    OlapDialect::StarRocks => TimeUnit::Microsecond,
                    OlapDialect::Doris => TimeUnit::Second,
                },
                Some(0) => TimeUnit::Second,
                Some(1..=3) => TimeUnit::Millisecond,
                _ => TimeUnit::Microsecond,
            };
            Ok(Field::new(name, DataType::Timestamp(unit, None), nullable))
        }
        "varchar" => {
            let f = Field::new(name, DataType::Utf8View, nullable);
            Ok(match parse_u32(arg_str) {
                Some(n) if n > 0 && n < 65_533 => with_logical_type(f, LogicalType::Varchar(n)),
                _ => f,
            })
        }
        "char" => {
            let f = Field::new(name, DataType::Utf8View, nullable);
            Ok(match parse_u32(arg_str) {
                Some(n) if n > 0 => with_logical_type(f, LogicalType::Char(n)),
                _ => f,
            })
        }
        "json" | "jsonb" => Ok(with_logical_type(Field::new(name, DataType::Utf8View, nullable), LogicalType::Json)),
        "variant" => Ok(with_logical_type(Field::new(name, DataType::Utf8View, nullable), LogicalType::Variant)),
        "varbinary" | "binary" => Ok(Field::new(name, DataType::BinaryView, nullable)),
        "string" | "text" => Ok(Field::new(name, DataType::Utf8View, nullable)),
        other => Err(LakehouseError::InvalidInput(format!("unsupported OLAP DESCRIBE type '{other}' on '{name}'"))),
    }
}

pub fn parse_olap_describe_table(
    table_id: TableId,
    rows: &[OlapDescribeRow],
) -> Result<TableSpec, LakehouseError> {
    parse_olap_describe_table_with_meta(table_id, OlapDialect::Doris, OlapKeyModel::LegacyInfer, rows)
}

pub fn parse_olap_describe_table_with_meta(
    table_id: TableId,
    dialect: OlapDialect,
    key_model: OlapKeyModel,
    rows: &[OlapDescribeRow],
) -> Result<TableSpec, LakehouseError> {
    if rows.is_empty() {
        return Err(LakehouseError::InvalidInput(format!("empty DESCRIBE result for '{table_id}'")));
    }
    let mut fields = Vec::with_capacity(rows.len());
    let mut pk_columns = Vec::new();
    let mut saw_dup_key = false;

    for r in rows {
        let nullable = !matches!(r.null.trim().to_ascii_uppercase().as_str(), "NO" | "FALSE" | "N");
        fields.push(parse_olap_sql_type_for_dialect(r.field.trim(), &r.col_type, nullable, dialect)?);
        let key_up = r.key.trim().to_ascii_uppercase();
        match key_model {
            OlapKeyModel::Primary | OlapKeyModel::Unique => {
                if matches!(key_up.as_str(), "TRUE" | "PRI" | "UNI") {
                    pk_columns.push(r.field.trim().to_string());
                }
            }
            OlapKeyModel::Duplicate | OlapKeyModel::Aggregate => {}
            OlapKeyModel::LegacyInfer => match key_up.as_str() {
                "TRUE" | "PRI" | "UNI" => pk_columns.push(r.field.trim().to_string()),
                "DUP" | "AGG" => saw_dup_key = true,
                _ => {}
            },
        }
    }
    let mut properties = BTreeMap::new();
    let km = match key_model {
        OlapKeyModel::Primary => Some("primary"),
        OlapKeyModel::Unique => Some("unique"),
        OlapKeyModel::Duplicate => Some("duplicate"),
        OlapKeyModel::Aggregate => Some("aggregate"),
        OlapKeyModel::LegacyInfer if !pk_columns.is_empty() => Some("unique"),
        OlapKeyModel::LegacyInfer if saw_dup_key => Some("duplicate"),
        OlapKeyModel::LegacyInfer => None,
    };
    if let Some(k) = km { properties.insert("olap.key_model".into(), k.into()); }
    Ok(TableSpec { id: table_id, schema: Arc::new(Schema::new(fields)), pk_columns, partition_columns: Vec::new(), properties })
}

fn non_null_placeholder_array(dt: &DataType, rows: usize) -> Result<ArrayRef, LakehouseError> {
    use DataType as D;
    Ok(match dt {
        D::Boolean => Arc::new(BooleanArray::from(vec![false; rows])),
        D::Int8 => Arc::new(Int8Array::from(vec![0i8; rows])),
        D::Int16 => Arc::new(Int16Array::from(vec![0i16; rows])),
        D::Int32 => Arc::new(Int32Array::from(vec![0i32; rows])),
        D::Int64 => Arc::new(Int64Array::from(vec![0i64; rows])),
        D::UInt8 => Arc::new(UInt8Array::from(vec![0u8; rows])),
        D::UInt16 => Arc::new(UInt16Array::from(vec![0u16; rows])),
        D::UInt32 => Arc::new(UInt32Array::from(vec![0u32; rows])),
        D::UInt64 => Arc::new(UInt64Array::from(vec![0u64; rows])),
        D::Float32 => Arc::new(Float32Array::from(vec![0.0f32; rows])),
        D::Float64 => Arc::new(Float64Array::from(vec![0.0f64; rows])),
        D::Date32 => Arc::new(Date32Array::from(vec![0i32; rows])),
        D::Date64 => Arc::new(Date64Array::from(vec![0i64; rows])),
        D::Time32(TimeUnit::Second) => Arc::new(Time32SecondArray::from(vec![0i32; rows])),
        D::Time32(TimeUnit::Millisecond) => Arc::new(Time32MillisecondArray::from(vec![0i32; rows])),
        D::Time64(TimeUnit::Microsecond) => Arc::new(Time64MicrosecondArray::from(vec![0i64; rows])),
        D::Time64(TimeUnit::Nanosecond) => Arc::new(Time64NanosecondArray::from(vec![0i64; rows])),
        D::Decimal128(p, s) => Arc::new(
            Decimal128Array::from(vec![0i128; rows])
                .with_precision_and_scale(*p, *s)
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?,
        ),
        D::Timestamp(TimeUnit::Second, tz) => Arc::new(TimestampSecondArray::from(vec![0i64; rows]).with_timezone_opt(tz.clone())),
        D::Timestamp(TimeUnit::Millisecond, tz) => Arc::new(TimestampMillisecondArray::from(vec![0i64; rows]).with_timezone_opt(tz.clone())),
        D::Timestamp(TimeUnit::Microsecond, tz) => Arc::new(TimestampMicrosecondArray::from(vec![0i64; rows]).with_timezone_opt(tz.clone())),
        D::Timestamp(TimeUnit::Nanosecond, tz) => Arc::new(TimestampNanosecondArray::from(vec![0i64; rows]).with_timezone_opt(tz.clone())),
        D::FixedSizeBinary(w) => Arc::new(
            FixedSizeBinaryArray::try_from_iter(std::iter::repeat_n(vec![0u8; *w as usize], rows))
                .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?,
        ),
        D::Utf8View | D::Utf8 | D::LargeUtf8 => {
            let sv: ArrayRef = Arc::new(StringViewArray::from(vec![""; rows]));
            if dt == &D::Utf8View { sv } else { cast_with_options(&sv, dt, &CastOptions::default())? }
        }
        D::BinaryView | D::Binary | D::LargeBinary => {
            let bv: ArrayRef = Arc::new(BinaryViewArray::from(vec![&[][..]; rows]));
            if dt == &D::BinaryView { bv } else { cast_with_options(&bv, dt, &CastOptions::default())? }
        }
        other => return Err(LakehouseError::InvalidInput(format!("unsupported NOT NULL delete placeholder type {other:?}"))),
    })
}

pub fn align_record_batch(src_batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, LakehouseError> {
    align_batch_inner(src_batch, target, false, None)
}

/// Aligns a PK-only `DeleteByKey` batch onto `target` schema, filling any omitted `NOT NULL`
/// non-PK columns with valid type-matched zero placeholders before attaching `__op = 1`.
pub fn build_delete_by_key_op_batch(
    keys: &RecordBatch,
    target: Option<&SchemaRef>,
) -> Result<RecordBatch, LakehouseError> {
    let aligned = match target {
        Some(t) => align_batch_inner(keys, t, true, None)?,
        None => keys.clone(),
    };
    append_op_col(&aligned, Arc::new(UInt8Array::from(vec![1u8; aligned.num_rows()])))
}

fn align_batch_inner(
    src_batch: &RecordBatch,
    target: &SchemaRef,
    all_deletes: bool,
    delete_ops: Option<&[u8]>,
) -> Result<RecordBatch, LakehouseError> {
    let (src, rows) = (src_batch.schema(), src_batch.num_rows());
    let cast_opts = CastOptions { safe: false, ..CastOptions::default() };
    let is_del = |r: usize| all_deletes || delete_ops.is_some_and(|ops| ops.get(r).copied() == Some(1));
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for tf in target.fields() {
        if let Ok(idx) = src.index_of(tf.name()) {
            let col = src_batch.column(idx);
            let mut casted = if col.data_type() == tf.data_type() {
                Arc::clone(col)
            } else {
                cast_with_options(col, tf.data_type(), &cast_opts)
                    .map_err(|e| LakehouseError::InvalidInput(format!("align '{}': {e}", tf.name())))?
            };
            if !tf.is_nullable() && casted.null_count() > 0 && (0..rows).any(&is_del) {
                let single_ph = non_null_placeholder_array(tf.data_type(), 1)?;
                let merged = concat(&[casted.as_ref(), single_ph.as_ref()])
                    .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
                let take_idx = UInt32Array::from_iter_values((0..rows).map(|r| {
                    if casted.is_null(r) && is_del(r) { rows as u32 } else { r as u32 }
                }));
                casted = take(merged.as_ref(), &take_idx, None)
                    .map_err(|e| LakehouseError::InvalidInput(e.to_string()))?;
            }
            cols.push(casted);
        } else if !tf.is_nullable() && (all_deletes || (rows > 0 && (0..rows).all(&is_del))) {
            cols.push(non_null_placeholder_array(tf.data_type(), rows)?);
        } else {
            cols.push(new_null_array(tf.data_type(), rows));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(target), cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(format!("olap align batch failed: {e}")))
}

fn strip_op_col(batch: &RecordBatch, op_idx: usize) -> Result<RecordBatch, LakehouseError> {
    let mut fields = Vec::with_capacity(batch.num_columns().saturating_sub(1));
    let mut cols = Vec::with_capacity(batch.num_columns().saturating_sub(1));
    for (i, f) in batch.schema().fields().iter().enumerate() {
        if i != op_idx {
            fields.push(Arc::clone(f));
            cols.push(Arc::clone(batch.column(i)));
        }
    }
    let opts = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(e.to_string()))
}

pub fn build_ordered_op_batch(
    cb: &ChangelogBatch,
    target_schema: Option<&SchemaRef>,
) -> Result<Option<RecordBatch>, LakehouseError> {
    let raw = &cb.batch;
    // Path 1: Batch already carries `__op` (with or without `dlq_mask` / `z_weights`!)
    if let Ok(op_idx) = raw.payload.schema().index_of(ORDERED_OP_COLUMN) {
        let mut keep_idx = Vec::with_capacity(raw.payload.num_rows());
        for r in 0..raw.payload.num_rows() {
            if raw.dlq_mask.as_ref().is_some_and(|m| m.value(r))
                || raw.z_weights.as_ref().is_some_and(|ws| ws.get(r).copied() == Some(0))
            { continue; }
            keep_idx.push(r as u32);
        }
        if keep_idx.is_empty() { return Ok(None); }
        let filtered = if keep_idx.len() == raw.payload.num_rows() { raw.payload.clone() }
            else { take_record_batch(&raw.payload, &UInt32Array::from(keep_idx))? };
        let op_col = Arc::clone(filtered.column(op_idx));
        let op_slice = op_col.as_any().downcast_ref::<UInt8Array>().map(|a| a.values().as_ref());
        let base = match target_schema {
            Some(target) => align_batch_inner(&filtered, target, false, op_slice)?,
            None => strip_op_col(&filtered, op_idx)?,
        };
        return append_op_col(&base, op_col).map(Some);
    }

    // Path 2: `row_kinds` (`-U/-D -> 1`, `+I/+U -> 0`), honouring `dlq_mask` & `z_weights == 0`
    if let Some(ref kinds) = cb.row_kinds {
        if kinds.len() != raw.payload.num_rows() {
            return Err(LakehouseError::InvalidInput("ChangelogBatch row_kinds length mismatch".into()));
        }
        let mut keep_idx = Vec::with_capacity(raw.payload.num_rows());
        let mut ops = Vec::with_capacity(raw.payload.num_rows());
        for (r, &rk) in kinds.iter().enumerate() {
            if raw.dlq_mask.as_ref().is_some_and(|m| m.value(r))
                || raw.z_weights.as_ref().is_some_and(|ws| ws.get(r).copied() == Some(0))
            { continue; }
            let op = match rk {
                x if x == RowKind::Insert as u8 || x == RowKind::UpdateAfter as u8 => 0u8,
                x if x == RowKind::UpdateBefore as u8 || x == RowKind::Delete as u8 => 1u8,
                other => return Err(LakehouseError::InvalidInput(format!("invalid RowKind {other}"))),
            };
            keep_idx.push(r as u32);
            ops.push(op);
        }
        if keep_idx.is_empty() { return Ok(None); }
        let clean = if keep_idx.len() == raw.payload.num_rows() { raw.payload.clone() }
            else { take_record_batch(&raw.payload, &UInt32Array::from(keep_idx))? };
        let aligned = match target_schema {
            Some(target) => align_batch_inner(&clean, target, false, Some(&ops))?,
            None => clean,
        };
        return append_op_col(&aligned, Arc::new(UInt8Array::from(ops))).map(Some);
    }

    // Path 3: `z_weights` (`w > 0 -> 0`, `w < 0 -> 1`, `w == 0` dropped, `|w| > 1` expanded)
    let (valid, valid_w, _dlq) =
        split_valid_and_dlq_with_weights(&raw.payload, raw.dlq_mask.as_ref(), raw.z_weights.as_ref())?;
    if valid.num_rows() == 0 { return Ok(None); }
    let (expanded, ops): (RecordBatch, Vec<u8>) = match valid_w {
        None => { let n = valid.num_rows(); (valid, vec![0u8; n]) }
        Some(ws) if ws.iter().all(|&w| w == 1 || w == -1) => (valid, ws.iter().map(|&w| if w < 0 { 1u8 } else { 0u8 }).collect()),
        Some(ws) => {
            let mut idx = Vec::with_capacity(valid.num_rows());
            let mut ops = Vec::with_capacity(valid.num_rows());
            for (r, &w) in ws.iter().enumerate() {
                if w == 0 { continue; }
                let op = if w < 0 { 1u8 } else { 0u8 };
                let mag = i64::from(w).unsigned_abs() as usize;
                if mag > 1_048_576 {
                    return Err(LakehouseError::InvalidInput(format!("single-row |z_weight| {mag} exceeds expansion bound")));
                }
                for _ in 0..mag { idx.push(r as u32); ops.push(op); }
            }
            if idx.is_empty() { return Ok(None); }
            (take_record_batch(&valid, &UInt32Array::from(idx))?, ops)
        }
    };
    let aligned = match target_schema {
        Some(target) => align_batch_inner(&expanded, target, false, Some(&ops))?,
        None => expanded,
    };
    append_op_col(&aligned, Arc::new(UInt8Array::from(ops))).map(Some)
}

fn append_op_col(base: &RecordBatch, op_col: ArrayRef) -> Result<RecordBatch, LakehouseError> {
    let mut fields: Vec<Arc<Field>> = base.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false)));
    let mut cols: Vec<ArrayRef> = base.columns().to_vec();
    cols.push(op_col);
    let opts = RecordBatchOptions::new().with_row_count(Some(base.num_rows()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &opts)
        .map_err(|e| LakehouseError::InvalidInput(format!("attach __op failed: {e}")))
}
