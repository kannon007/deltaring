//! Typed Batch-Allocated Arrow Column Builders & Zero-DOM Row Writers (`formats::columnar`).
//!
//! Allocates Arrow builders ONCE per micro-batch, relaxes nullability safely when a row is
//! DLQ-nulled (`1-bit dlq_mask`), and serializes Arrow cells directly into `Vec<u8>` / `String`
//! with zero `serde_json::Value` heap allocations.

pub(crate) mod ext;
#[cfg(feature = "cloud_dw")]
pub(crate) use super::scalar_parse::format_timestamp_trunc_us;

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::{
    ArrayBuilder, BinaryViewBuilder, BooleanBuilder, Date32Builder, Date64Builder,
    Decimal128Builder, Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder,
    Int8Builder, StringViewBuilder, Time64MicrosecondBuilder, UInt16Builder, UInt32Builder,
    UInt64Builder, UInt8Builder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array,
    LargeBinaryArray, LargeStringArray, RecordBatch, RecordBatchOptions, StringArray,
    StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ChangelogBatch, ConnectorError};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use super::scalar_parse::{
    format_binary_hex, format_date32, format_decimal128, format_time64_us, format_timestamp,
    parse_binary_text, parse_date32, parse_decimal128, parse_time64_us, parse_timestamp,
};
use crate::common_util::write_json_escaped_str;

pub(crate) enum ColumnBuilder {
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    U8(UInt8Builder),
    U16(UInt16Builder),
    U32(UInt32Builder),
    U64(UInt64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Decimal { builder: Decimal128Builder, precision: u8, scale: i8 },
    Date32(Date32Builder),
    Date64(Date64Builder),
    Time64Us(Time64MicrosecondBuilder),
    Timestamp { unit: TimeUnit, tz: Option<Arc<str>>, values: Vec<Option<i64>> },
    Utf8View(StringViewBuilder),
    BinaryView(BinaryViewBuilder),
    Ext(ext::ExtColumnBuilder),
}

impl ColumnBuilder {
    pub(crate) fn new(dt: &DataType, cap: usize) -> Result<Self, ConnectorError> {
        Ok(match dt {
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(cap)),
            DataType::Int8 => Self::I8(Int8Builder::with_capacity(cap)),
            DataType::Int16 => Self::I16(Int16Builder::with_capacity(cap)),
            DataType::Int32 => Self::I32(Int32Builder::with_capacity(cap)),
            DataType::Int64 => Self::I64(Int64Builder::with_capacity(cap)),
            DataType::UInt8 => Self::U8(UInt8Builder::with_capacity(cap)),
            DataType::UInt16 => Self::U16(UInt16Builder::with_capacity(cap)),
            DataType::UInt32 => Self::U32(UInt32Builder::with_capacity(cap)),
            DataType::UInt64 => Self::U64(UInt64Builder::with_capacity(cap)),
            DataType::Float32 => Self::F32(Float32Builder::with_capacity(cap)),
            DataType::Float64 => Self::F64(Float64Builder::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Decimal { builder: Decimal128Builder::with_capacity(cap).with_precision_and_scale(*p, *s)?, precision: *p, scale: *s },
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(cap)),
            DataType::Date64 => Self::Date64(Date64Builder::with_capacity(cap)),
            DataType::Time64(TimeUnit::Microsecond) => Self::Time64Us(Time64MicrosecondBuilder::with_capacity(cap)),
            DataType::Timestamp(u, tz) => Self::Timestamp { unit: *u, tz: tz.clone(), values: Vec::with_capacity(cap) },
            DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => Self::Utf8View(StringViewBuilder::with_capacity(cap)),
            DataType::BinaryView | DataType::Binary | DataType::LargeBinary => Self::BinaryView(BinaryViewBuilder::with_capacity(cap)),
            other => Self::Ext(ext::ExtColumnBuilder::try_new(other, cap)?.ok_or_else(|| ConnectorError::InvalidInput(format!("unsupported format column DataType: {other:?}")))?),
        })
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Bool(b) => b.len(),
            Self::I8(b) => b.len(),
            Self::I16(b) => b.len(),
            Self::I32(b) => b.len(),
            Self::I64(b) => b.len(),
            Self::U8(b) => b.len(),
            Self::U16(b) => b.len(),
            Self::U32(b) => b.len(),
            Self::U64(b) => b.len(),
            Self::F32(b) => b.len(),
            Self::F64(b) => b.len(),
            Self::Decimal { builder, .. } => builder.len(),
            Self::Date32(b) => b.len(),
            Self::Date64(b) => b.len(),
            Self::Time64Us(b) => b.len(),
            Self::Timestamp { values, .. } => values.len(),
            Self::Utf8View(b) => b.len(),
            Self::BinaryView(b) => b.len(),
            Self::Ext(b) => b.len(),
        }
    }

    pub(crate) fn append_null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(),
            Self::I8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::U8(b) => b.append_null(),
            Self::U16(b) => b.append_null(),
            Self::U32(b) => b.append_null(),
            Self::U64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::Decimal { builder, .. } => builder.append_null(),
            Self::Date32(b) => b.append_null(),
            Self::Date64(b) => b.append_null(),
            Self::Time64Us(b) => b.append_null(),
            Self::Timestamp { values, .. } => values.push(None),
            Self::Utf8View(b) => b.append_null(),
            Self::BinaryView(b) => b.append_null(),
            Self::Ext(b) => b.append_null(),
        }
    }

    /// Parses a textual cell into the column's native Arrow type; appends null & returns `false` on error.
    pub(crate) fn append_str(&mut self, s: &str) -> bool {
        let t = s.trim();
        match self {
            Self::Bool(b) => match t {
                "true" | "TRUE" | "True" | "t" | "1" => { b.append_value(true); true }
                "false" | "FALSE" | "False" | "f" | "0" => { b.append_value(false); true }
                _ => { b.append_null(); false }
            },
            Self::I8(b) => match t.parse::<i8>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::I16(b) => match t.parse::<i16>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::I32(b) => match t.parse::<i32>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::I64(b) => match t.parse::<i64>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::U8(b) => match t.parse::<u8>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::U16(b) => match t.parse::<u16>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::U32(b) => match t.parse::<u32>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::U64(b) => match t.parse::<u64>() { Ok(v) => { b.append_value(v); true } Err(_) => { b.append_null(); false } },
            Self::F32(b) => match t.parse::<f32>().ok().filter(|v| v.is_finite()) {
                Some(v) => { b.append_value(v); true } None => { b.append_null(); false }
            },
            Self::F64(b) => match t.parse::<f64>().ok().filter(|v| v.is_finite()) {
                Some(v) => { b.append_value(v); true } None => { b.append_null(); false }
            },
            Self::Decimal { builder, precision, scale } => match parse_decimal128(t, *precision, *scale) {
                Some(v) => { builder.append_value(v); true } None => { builder.append_null(); false }
            },
            Self::Date32(b) => match parse_date32(t) {
                Some(v) => { b.append_value(v); true } None => { b.append_null(); false }
            },
            Self::Date64(b) => match t.parse::<i64>().ok().or_else(|| parse_date32(t).map(|d| i64::from(d) * 86_400_000)) {
                Some(v) => { b.append_value(v); true } None => { b.append_null(); false }
            },
            Self::Time64Us(b) => match parse_time64_us(t) {
                Some(v) => { b.append_value(v); true } None => { b.append_null(); false }
            },
            Self::Timestamp { unit, values, .. } => match parse_timestamp(t, *unit) {
                Some(v) => { values.push(Some(v)); true } None => { values.push(None); false }
            },
            Self::Utf8View(b) => { b.append_value(s); true }
            Self::BinaryView(b) => match parse_binary_text(t) {
                Some(bytes) => { b.append_value(&bytes); true } None => { b.append_null(); false }
            },
            Self::Ext(b) => b.append_str(t),
        }
    }

    pub(crate) fn append_bool(&mut self, v: bool) -> bool {
        match self {
            Self::Bool(b) => { b.append_value(v); true }
            Self::Utf8View(b) => { b.append_value(if v { "true" } else { "false" }); true }
            _ => { self.append_null(); false }
        }
    }

    pub(crate) fn append_bytes(&mut self, bytes: &[u8]) -> bool {
        match self {
            Self::BinaryView(b) => { b.append_value(bytes); true }
            Self::Utf8View(b) => match std::str::from_utf8(bytes) {
                Ok(s) => { b.append_value(s); true } Err(_) => { b.append_null(); false }
            },
            Self::Ext(b) => b.append_bytes(bytes),
            _ => { self.append_null(); false }
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Bool(mut b) => Arc::new(b.finish()),
            Self::I8(mut b) => Arc::new(b.finish()),
            Self::I16(mut b) => Arc::new(b.finish()),
            Self::I32(mut b) => Arc::new(b.finish()),
            Self::I64(mut b) => Arc::new(b.finish()),
            Self::U8(mut b) => Arc::new(b.finish()),
            Self::U16(mut b) => Arc::new(b.finish()),
            Self::U32(mut b) => Arc::new(b.finish()),
            Self::U64(mut b) => Arc::new(b.finish()),
            Self::F32(mut b) => Arc::new(b.finish()),
            Self::F64(mut b) => Arc::new(b.finish()),
            Self::Decimal { mut builder, .. } => Arc::new(builder.finish()),
            Self::Date32(mut b) => Arc::new(b.finish()),
            Self::Date64(mut b) => Arc::new(b.finish()),
            Self::Time64Us(mut b) => Arc::new(b.finish()),
            Self::Timestamp { unit, tz, values } => match unit {
                TimeUnit::Second => Arc::new(TimestampSecondArray::from(values).with_timezone_opt(tz)),
                TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(values).with_timezone_opt(tz)),
                TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(values).with_timezone_opt(tz)),
                TimeUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from(values).with_timezone_opt(tz)),
            },
            Self::Utf8View(mut b) => Arc::new(b.finish()),
            Self::BinaryView(mut b) => Arc::new(b.finish()),
            Self::Ext(b) => b.finish(),
        }
    }
}

/// Batch-allocated builder producing a [`ChangelogBatch`] with 1-bit `dlq_mask` row isolation.
pub(crate) struct RowBatchBuilder {
    pub(crate) schema: SchemaRef,
    pub(crate) cols: Vec<ColumnBuilder>,
    pub(crate) rows: usize,
    pub(crate) dlq_indices: Vec<(usize, DlqErrorCode)>,
}

impl RowBatchBuilder {
    pub(crate) fn new(schema: &SchemaRef, cap: usize) -> Result<Self, ConnectorError> {
        let mut cols = Vec::with_capacity(schema.fields().len());
        for f in schema.fields() {
            cols.push(ColumnBuilder::new(f.data_type(), cap)?);
        }
        Ok(Self { schema: Arc::clone(schema), cols, rows: 0, dlq_indices: Vec::new() })
    }

    pub(crate) fn push_null_row(&mut self, dlq_code: Option<DlqErrorCode>) {
        let idx = self.rows;
        for c in &mut self.cols { c.append_null(); }
        self.rows += 1;
        if let Some(code) = dlq_code { self.dlq_indices.push((idx, code)); }
    }

    pub(crate) fn pad_current_row(&mut self, dirty: bool) {
        let (idx, expected) = (self.rows, self.rows + 1);
        for c in &mut self.cols { while c.len() < expected { c.append_null(); } }
        self.rows = expected;
        if dirty { self.dlq_indices.push((idx, DlqErrorCode::ParseError)); }
    }

    pub(crate) fn finish(
        self,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
        watermark_ts: i64,
        z_weights: Option<Vec<i32>>,
        row_kinds: Option<Vec<u8>>,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let mut arrays = Vec::with_capacity(self.cols.len());
        let mut out_fields = Vec::with_capacity(self.cols.len());
        for (f, builder) in self.schema.fields().iter().zip(self.cols) {
            let arr = builder.finish();
            let nullable = f.is_nullable() || arr.null_count() > 0;
            out_fields.push(Arc::new(
                Field::new(f.name(), arr.data_type().clone(), nullable).with_metadata(f.metadata().clone()),
            ));
            arrays.push(arr);
        }
        let out_schema = Arc::new(Schema::new_with_metadata(out_fields, self.schema.metadata().clone()));
        let opts = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let payload = RecordBatch::try_new_with_options(out_schema, arrays, &opts)?;
        let mut dlq = LazyDlqBuilder::new(self.rows);
        for (row_idx, code) in self.dlq_indices {
            dlq.mark_dirty(row_idx, code);
        }
        let (dlq_mask, dlq_entries) = dlq.finish();
        let env = FrameEnvelope::new_data(pipeline_id, table_id, 0, epoch_id, watermark_ts, 1, self.rows as u32);
        let mut db = DeltaBatch::try_new(env, payload, dlq_mask, z_weights.map(ScalarBuffer::from))?;
        db.dlq_entries = dlq_entries;
        let mut cb = ChangelogBatch::from_deltaring(db);
        if let Some(rk) = row_kinds {
            cb = cb.with_row_kinds(ScalarBuffer::from(rk));
        }
        Ok(cb)
    }
}

/// Zero-DOM writer emitting a single Arrow cell as a JSON value directly into `out`.
pub(crate) fn write_arrow_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> Result<(), ConnectorError> {
    if arr.is_null(row) {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    let mut tmp = String::new();
    match arr.data_type() {
        DataType::Boolean => out.extend_from_slice(if arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { b"true" } else { b"false" }),
        DataType::Int8 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::Int16 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::Int32 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::Int64 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::UInt8 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::UInt16 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::UInt32 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::UInt64 => { let _ = write!(&mut tmp, "{}", arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)); out.extend_from_slice(tmp.as_bytes()); }
        DataType::Float32 => {
            let v = arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if v.is_finite() { let _ = write!(&mut tmp, "{v}"); out.extend_from_slice(tmp.as_bytes()); } else { out.extend_from_slice(b"null"); }
        }
        DataType::Float64 => {
            let v = arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if v.is_finite() { let _ = write!(&mut tmp, "{v}"); out.extend_from_slice(tmp.as_bytes()); } else { out.extend_from_slice(b"null"); }
        }
        DataType::Decimal128(_, s) => write_json_escaped_str(out, &format_decimal128(arr.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *s)),
        DataType::Date32 => write_json_escaped_str(out, &format_date32(arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Date64 => write_json_escaped_str(out, &format_date32(arr.as_any().downcast_ref::<Date64Array>().unwrap().value(row).div_euclid(86_400_000) as i32)),
        DataType::Time64(TimeUnit::Microsecond) => write_json_escaped_str(out, &format_time64_us(arr.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row))),
        DataType::Timestamp(u, tz) => {
            let v = read_ts_value(arr, row, *u);
            write_json_escaped_str(out, &format_timestamp(v, *u, tz.is_some()));
        }
        DataType::Utf8View => write_json_escaped_str(out, arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Utf8 => write_json_escaped_str(out, arr.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => write_json_escaped_str(out, arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::BinaryView => write_json_escaped_str(out, &format_binary_hex(arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::Binary => write_json_escaped_str(out, &format_binary_hex(arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => write_json_escaped_str(out, &format_binary_hex(arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        other if ext::write_ext_cell_json(out, arr, row) => { let _ = other; }
        other => return Err(ConnectorError::InvalidInput(format!("unsupported Arrow JSON encode type: {other:?}"))),
    }
    Ok(())
}

/// Formats a non-null Arrow cell into plain UTF-8 text (used for CSV & PK key extraction).
pub(crate) fn write_arrow_cell_text(out: &mut String, arr: &dyn Array, row: usize) -> Result<bool, ConnectorError> {
    if arr.is_null(row) {
        return Ok(false);
    }
    match arr.data_type() {
        DataType::Boolean => out.push_str(if arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { "true" } else { "false" }),
        DataType::Int8 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row)); }
        DataType::Int16 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row)); }
        DataType::Int32 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row)); }
        DataType::Int64 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row)); }
        DataType::UInt8 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)); }
        DataType::UInt16 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)); }
        DataType::UInt32 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)); }
        DataType::UInt64 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)); }
        DataType::Float32 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row)); }
        DataType::Float64 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row)); }
        DataType::Decimal128(_, s) => out.push_str(&format_decimal128(arr.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *s)),
        DataType::Date32 => out.push_str(&format_date32(arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Date64 => out.push_str(&format_date32(arr.as_any().downcast_ref::<Date64Array>().unwrap().value(row).div_euclid(86_400_000) as i32)),
        DataType::Time64(TimeUnit::Microsecond) => out.push_str(&format_time64_us(arr.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row))),
        DataType::Timestamp(u, tz) => out.push_str(&format_timestamp(read_ts_value(arr, row, *u), *u, tz.is_some())),
        DataType::Utf8View => out.push_str(arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Utf8 => out.push_str(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => out.push_str(arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::BinaryView => out.push_str(&format_binary_hex(arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        DataType::Binary => out.push_str(&format_binary_hex(arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => out.push_str(&format_binary_hex(arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        _ if ext::write_ext_cell_text(out, arr, row) => {}
        other => return Err(ConnectorError::InvalidInput(format!("unsupported Arrow text encode type: {other:?}"))),
    }
    Ok(true)
}

#[inline]
fn read_ts_value(arr: &dyn Array, row: usize, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row),
        TimeUnit::Millisecond => arr.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row),
        TimeUnit::Microsecond => arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row),
        TimeUnit::Nanosecond => arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row),
    }
}
