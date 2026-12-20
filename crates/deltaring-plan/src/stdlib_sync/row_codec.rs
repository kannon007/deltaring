//! Self-describing `arrow-row` batch codec & DDL schema registry stored in `VNodeState`.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, zero extra crates.

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use deltaring_core::CoreError;
use deltaring_state::VNodeState;
use serde::{Deserialize, Serialize};

pub(crate) use crate::stdlib_sync::row_restore::{relax_dict_nullability, restore_decoded_column};

pub(crate) const META_ROW_SCHEMAS: &str = "__row_schemas";
pub(crate) const COL_ROW_BLOB: &str = "__row_blob";

pub(crate) type SchemaDesc = Vec<(String, DataType, bool)>;

/// Contiguous byte buffer of emitted `[schema_id, row_bytes]` records for single-pass decoding.
pub(crate) struct EmittedRowBuf {
    cur_schema_id: u32,
    all_cur: bool,
    bytes: Vec<u8>,
    ranges: Vec<(u32, usize, usize)>,
}

impl EmittedRowBuf {
    pub(crate) fn with_capacity(cur_schema_id: u32, cap_rows: usize) -> Self {
        Self {
            cur_schema_id,
            all_cur: true,
            bytes: Vec::with_capacity(cap_rows.saturating_mul(32)),
            ranges: Vec::with_capacity(cap_rows),
        }
    }
    #[inline]
    pub(crate) fn len(&self) -> usize { self.ranges.len() }
    #[inline]
    pub(crate) fn is_empty(&self) -> bool { self.ranges.is_empty() }
    #[inline]
    pub(crate) fn push(&mut self, schema_id: u32, row_bytes: &[u8]) {
        if schema_id != self.cur_schema_id {
            self.all_cur = false;
        }
        let start = self.bytes.len();
        self.bytes.extend_from_slice(row_bytes);
        self.ranges.push((schema_id, start, self.bytes.len()));
    }
}

fn schema_to_desc(schema: &Schema) -> SchemaDesc {
    schema.fields().iter().map(|f| (f.name().clone(), f.data_type().clone(), f.is_nullable())).collect()
}

fn converter_for_types(types: impl IntoIterator<Item = DataType>) -> Result<RowConverter, CoreError> {
    Ok(RowConverter::new(types.into_iter().map(SortField::new).collect())?)
}

fn decode_converter_for_types(types: impl IntoIterator<Item = DataType>) -> Result<RowConverter, CoreError> {
    Ok(RowConverter::new(
        types
            .into_iter()
            .map(|dt| SortField::new(relax_dict_nullability(&dt)))
            .collect(),
    )?)
}

/// Encodes all columns of `payload` in a single vectorized `RowConverter::convert_columns` call.
pub(crate) fn encode_full_rows(payload: &RecordBatch) -> Result<Rows, CoreError> {
    let conv = converter_for_types(payload.schema().fields().iter().map(|f| f.data_type().clone()))?;
    Ok(conv.convert_columns(payload.columns())?)
}

/// Packs `[schema_id: u32 LE | row_bytes]` into `buf` for storage in `VNodeBlobColumn`.
#[inline]
pub(crate) fn pack_row_blob(schema_id: u32, row_bytes: &[u8], buf: &mut Vec<u8>) {
    buf.clear();
    buf.reserve(4 + row_bytes.len());
    buf.extend_from_slice(&schema_id.to_le_bytes());
    buf.extend_from_slice(row_bytes);
}

/// Unpacks `[schema_id: u32 LE | row_bytes]` read from `VNodeBlobColumn`.
#[inline]
pub(crate) fn unpack_row_blob(blob: &[u8]) -> Result<(u32, &[u8]), CoreError> {
    if blob.len() < 4 {
        return Err(corrupt_err("__row_blob shorter than 4-byte schema_id header"));
    }
    Ok((u32::from_le_bytes([blob[0], blob[1], blob[2], blob[3]]), &blob[4..]))
}

/// Registers `schema` in `state.meta_blobs["__row_schemas"]`, returning its deterministic `schema_id`.
pub(crate) fn register_schema(state: &mut VNodeState, schema: &Schema) -> Result<u32, CoreError> {
    let desc = schema_to_desc(schema);
    let mut schemas = load_schemas(state)?;
    if let Some(idx) = schemas.iter().position(|s| s == &desc) {
        return Ok(idx as u32);
    }
    let id = schemas.len() as u32;
    schemas.push(desc);
    let dtos: Vec<Vec<FieldDto>> = schemas
        .iter()
        .map(|s| s.iter().map(|(n, dt, u)| Ok(FieldDto { n: n.clone(), t: DtDto::from_dt(dt)?, u: *u })).collect())
        .collect::<Result<_, CoreError>>()?;
    let encoded = serde_json::to_vec(&dtos).map_err(|e| corrupt_err(&e.to_string()))?;
    state.set_meta_blob(META_ROW_SCHEMAS, Arc::from(encoded));
    Ok(id)
}

/// Decodes emitted rows into one `RecordBatch` matching `target_schema` (fast path when uniform).
pub(crate) fn decode_emitted_rows(
    state: &VNodeState,
    target_schema: &SchemaRef,
    emitted: &EmittedRowBuf,
) -> Result<RecordBatch, CoreError> {
    if emitted.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(target_schema)));
    }
    if emitted.all_cur {
        let conv = decode_converter_for_types(target_schema.fields().iter().map(|f| f.data_type().clone()))?;
        let parser = conv.parser();
        let parsed: Vec<_> = emitted.ranges.iter().map(|&(_, s, e)| parser.parse(&emitted.bytes[s..e])).collect();
        let cols = conv
            .convert_rows(parsed)?
            .into_iter()
            .zip(target_schema.fields())
            .map(|(col, tf)| restore_decoded_column(col, tf))
            .collect::<Result<Vec<_>, _>>()?;
        let opts = RecordBatchOptions::new().with_row_count(Some(emitted.len()));
        return Ok(RecordBatch::try_new_with_options(Arc::clone(target_schema), cols, &opts)?);
    }

    let schemas = load_schemas(state)?;
    let mut cache: BTreeMap<u32, (&SchemaDesc, RowConverter)> = BTreeMap::new();
    let mut run_batches: Vec<RecordBatch> = Vec::new();
    let mut i = 0;

    while i < emitted.ranges.len() {
        let sid = emitted.ranges[i].0;
        let mut end = i + 1;
        while end < emitted.ranges.len() && emitted.ranges[end].0 == sid {
            end += 1;
        }
        let (desc, conv) = match cache.entry(sid) {
            Entry::Occupied(e) => e.into_mut(),
            Entry::Vacant(e) => {
                let desc = schemas
                    .get(sid as usize)
                    .ok_or_else(|| corrupt_err(&format!("unknown schema_id {sid} in __row_schemas")))?;
                let conv = decode_converter_for_types(desc.iter().map(|(_, dt, _)| dt.clone()))?;
                e.insert((desc, conv))
            }
        };
        let parser = conv.parser();
        let parsed: Vec<_> = emitted.ranges[i..end].iter().map(|&(_, s, e)| parser.parse(&emitted.bytes[s..e])).collect();
        let decoded_cols = conv.convert_rows(parsed)?;
        let run_len = end - i;
        let mut aligned: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
        for tf in target_schema.fields() {
            if let Some(src_idx) = desc.iter().position(|(name, _, _)| name == tf.name()) {
                aligned.push(restore_decoded_column(Arc::clone(&decoded_cols[src_idx]), tf)?);
            } else if tf.is_nullable() {
                aligned.push(new_null_array(tf.data_type(), run_len));
            } else {
                return Err(CoreError::ColumnNotFound(tf.name().clone()));
            }
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(run_len));
        run_batches.push(RecordBatch::try_new_with_options(Arc::clone(target_schema), aligned, &opts)?);
        i = end;
    }

    if run_batches.len() == 1 {
        Ok(run_batches.pop().expect("len == 1"))
    } else {
        Ok(concat_batches(target_schema, &run_batches)?)
    }
}

/// Serializes a `Schema` into compact JSON bytes for `VNodeState::meta_blobs`.
pub(crate) fn encode_schema_json(schema: &Schema) -> Result<Vec<u8>, CoreError> {
    let dtos: Vec<FieldDto> = schema
        .fields()
        .iter()
        .map(|f| {
            Ok(FieldDto {
                n: f.name().clone(),
                t: DtDto::from_dt(f.data_type())?,
                u: f.is_nullable(),
            })
        })
        .collect::<Result<_, CoreError>>()?;
    serde_json::to_vec(&dtos).map_err(|e| corrupt_err(&e.to_string()))
}

/// Deserializes a compact JSON `Schema` previously written by [`encode_schema_json`].
pub(crate) fn decode_schema_json(raw: &[u8]) -> Result<SchemaRef, CoreError> {
    let dtos: Vec<FieldDto> =
        serde_json::from_slice(raw).map_err(|e| corrupt_err(&e.to_string()))?;
    let fields: Vec<Arc<Field>> = dtos
        .into_iter()
        .map(|f| Arc::new(Field::new(f.n, f.t.into_dt(), f.u)))
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

fn load_schemas(state: &VNodeState) -> Result<Vec<SchemaDesc>, CoreError> {
    let Some(raw) = state.get_meta_blob(META_ROW_SCHEMAS) else {
        return Ok(Vec::new());
    };
    let dtos: Vec<Vec<FieldDto>> = serde_json::from_slice(raw).map_err(|e| corrupt_err(&e.to_string()))?;
    Ok(dtos.into_iter().map(|s| s.into_iter().map(|f| (f.n, f.t.into_dt(), f.u)).collect()).collect())
}

fn corrupt_err(msg: &str) -> CoreError {
    CoreError::Arrow(ArrowError::InvalidArgumentError(msg.to_string()))
}

#[derive(Serialize, Deserialize)]
struct FieldDto { n: String, t: DtDto, u: bool }

#[derive(Serialize, Deserialize)]
enum UnitDto { S, Ms, Us, Ns }

impl UnitDto {
    fn from_u(u: &TimeUnit) -> Self {
        match u { TimeUnit::Second => Self::S, TimeUnit::Millisecond => Self::Ms, TimeUnit::Microsecond => Self::Us, TimeUnit::Nanosecond => Self::Ns }
    }
    fn into_u(self) -> TimeUnit {
        match self { Self::S => TimeUnit::Second, Self::Ms => TimeUnit::Millisecond, Self::Us => TimeUnit::Microsecond, Self::Ns => TimeUnit::Nanosecond }
    }
}

#[derive(Serialize, Deserialize)]
enum DtDto {
    Null, Bool, I8, I16, I32, I64, U8, U16, U32, U64, F16, F32, F64,
    Utf8, LargeUtf8, Utf8View, Bin, LargeBin, BinView, FixedBin(i32), Date32, Date64,
    Ts(UnitDto, Option<String>), T32(UnitDto), T64(UnitDto), Dur(UnitDto),
    Dec128(u8, i8), Dec256(u8, i8), Dict(Box<DtDto>, Box<DtDto>),
    List(Box<FieldDto>), LargeList(Box<FieldDto>), FixedList(Box<FieldDto>, i32), Struct(Vec<FieldDto>),
}

impl DtDto {
    fn from_dt(dt: &DataType) -> Result<Self, CoreError> {
        use DataType as D;
        let f_dto = |f: &Field| -> Result<FieldDto, CoreError> {
            Ok(FieldDto { n: f.name().clone(), t: Self::from_dt(f.data_type())?, u: f.is_nullable() })
        };
        Ok(match dt {
            D::Null => Self::Null, D::Boolean => Self::Bool,
            D::Int8 => Self::I8, D::Int16 => Self::I16, D::Int32 => Self::I32, D::Int64 => Self::I64,
            D::UInt8 => Self::U8, D::UInt16 => Self::U16, D::UInt32 => Self::U32, D::UInt64 => Self::U64,
            D::Float16 => Self::F16, D::Float32 => Self::F32, D::Float64 => Self::F64,
            D::Utf8 => Self::Utf8, D::LargeUtf8 => Self::LargeUtf8, D::Utf8View => Self::Utf8View,
            D::Binary => Self::Bin, D::LargeBinary => Self::LargeBin, D::BinaryView => Self::BinView,
            D::FixedSizeBinary(n) => Self::FixedBin(*n), D::Date32 => Self::Date32, D::Date64 => Self::Date64,
            D::Timestamp(u, tz) => Self::Ts(UnitDto::from_u(u), tz.as_deref().map(str::to_string)),
            D::Time32(u) => Self::T32(UnitDto::from_u(u)), D::Time64(u) => Self::T64(UnitDto::from_u(u)),
            D::Duration(u) => Self::Dur(UnitDto::from_u(u)),
            D::Decimal128(p, s) => Self::Dec128(*p, *s), D::Decimal256(p, s) => Self::Dec256(*p, *s),
            D::Dictionary(k, v) => Self::Dict(Box::new(Self::from_dt(k)?), Box::new(Self::from_dt(v)?)),
            D::List(f) => Self::List(Box::new(f_dto(f)?)), D::LargeList(f) => Self::LargeList(Box::new(f_dto(f)?)),
            D::FixedSizeList(f, n) => Self::FixedList(Box::new(f_dto(f)?), *n),
            D::Struct(fs) => Self::Struct(fs.iter().map(|f| f_dto(f)).collect::<Result<_, _>>()?),
            other => return Err(CoreError::Arrow(ArrowError::NotYetImplemented(format!("row_codec unsupported DataType: {other:?}")))),
        })
    }

    fn into_dt(self) -> DataType {
        use DataType as D;
        let to_f = |f: FieldDto| Arc::new(Field::new(f.n, f.t.into_dt(), f.u));
        match self {
            Self::Null => D::Null, Self::Bool => D::Boolean,
            Self::I8 => D::Int8, Self::I16 => D::Int16, Self::I32 => D::Int32, Self::I64 => D::Int64,
            Self::U8 => D::UInt8, Self::U16 => D::UInt16, Self::U32 => D::UInt32, Self::U64 => D::UInt64,
            Self::F16 => D::Float16, Self::F32 => D::Float32, Self::F64 => D::Float64,
            Self::Utf8 => D::Utf8, Self::LargeUtf8 => D::LargeUtf8, Self::Utf8View => D::Utf8View,
            Self::Bin => D::Binary, Self::LargeBin => D::LargeBinary, Self::BinView => D::BinaryView,
            Self::FixedBin(n) => D::FixedSizeBinary(n), Self::Date32 => D::Date32, Self::Date64 => D::Date64,
            Self::Ts(u, tz) => D::Timestamp(u.into_u(), tz.map(Arc::from)),
            Self::T32(u) => D::Time32(u.into_u()), Self::T64(u) => D::Time64(u.into_u()),
            Self::Dur(u) => D::Duration(u.into_u()),
            Self::Dec128(p, s) => D::Decimal128(p, s), Self::Dec256(p, s) => D::Decimal256(p, s),
            Self::Dict(k, v) => D::Dictionary(Box::new(k.into_dt()), Box::new(v.into_dt())),
            Self::List(f) => D::List(to_f(*f)), Self::LargeList(f) => D::LargeList(to_f(*f)),
            Self::FixedList(f, n) => D::FixedSizeList(to_f(*f), n),
            Self::Struct(fs) => D::Struct(Fields::from(fs.into_iter().map(to_f).collect::<Vec<_>>())),
        }
    }
}
