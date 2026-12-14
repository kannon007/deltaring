//! Low-Level Protobuf Wire Encoding/Decoding Primitives (`formats::protobuf_wire`).

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray, UInt32Array,
    UInt64Array,
};
use arrow_schema::DataType;
use deltaring_connector::ConnectorError;
use prost_types::field_descriptor_proto::Type as PbType;

use super::columnar::ColumnBuilder;

#[derive(Clone, Debug)]
pub(super) struct ProtoFieldDef {
    pub(super) number: u32,
    pub(super) name: String,
    pub(super) pb_type: PbType,
    pub(super) arrow_type: DataType,
    pub(super) nullable: bool,
}

#[derive(Clone, Debug)]
pub(super) enum DecodedVal<'a> {
    Bool(bool),
    I32(i32),
    I64(i64),
    U32(u32),
    U64(u64),
    F32(f32),
    F64(f64),
    Str(&'a str),
    Bytes(&'a [u8]),
}

pub(super) fn pb_type_to_arrow(t: PbType) -> Result<DataType, ConnectorError> {
    Ok(match t {
        PbType::Bool => DataType::Boolean,
        PbType::Int32 | PbType::Sint32 | PbType::Sfixed32 | PbType::Enum => DataType::Int32,
        PbType::Int64 | PbType::Sint64 | PbType::Sfixed64 => DataType::Int64,
        PbType::Uint32 | PbType::Fixed32 => DataType::UInt32,
        PbType::Uint64 | PbType::Fixed64 => DataType::UInt64,
        PbType::Float => DataType::Float32,
        PbType::Double => DataType::Float64,
        PbType::String => DataType::Utf8View,
        PbType::Bytes | PbType::Message => DataType::BinaryView,
        PbType::Group => {
            return Err(ConnectorError::InvalidInput("legacy proto2 groups are unsupported".into()));
        }
    })
}

pub(super) fn read_varint(buf: &[u8], pos: &mut usize) -> Result<u64, ()> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for _ in 0..10 {
        let b = *buf.get(*pos).ok_or(())?;
        *pos += 1;
        val |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
    }
    Err(())
}

pub(super) fn write_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

pub(super) fn skip_wire_field(buf: &[u8], pos: &mut usize, wire_type: u8) -> Result<(), ()> {
    match wire_type {
        0 => { let _ = read_varint(buf, pos)?; Ok(()) }
        1 => { if *pos + 8 > buf.len() { return Err(()); } *pos += 8; Ok(()) }
        2 => {
            let len = usize::try_from(read_varint(buf, pos)?).map_err(|_| ())?;
            if *pos + len > buf.len() { return Err(()); }
            *pos += len;
            Ok(())
        }
        5 => { if *pos + 4 > buf.len() { return Err(()); } *pos += 4; Ok(()) }
        _ => Err(()),
    }
}

pub(super) fn decode_wire_value<'a>(
    buf: &'a [u8],
    pos: &mut usize,
    wire_type: u8,
    pb_type: PbType,
) -> Result<DecodedVal<'a>, ()> {
    match (pb_type, wire_type) {
        (PbType::Bool, 0) => Ok(DecodedVal::Bool(read_varint(buf, pos)? != 0)),
        (PbType::Int32 | PbType::Enum, 0) => Ok(DecodedVal::I32(read_varint(buf, pos)? as i32)),
        (PbType::Int64, 0) => Ok(DecodedVal::I64(read_varint(buf, pos)? as i64)),
        (PbType::Uint32, 0) => Ok(DecodedVal::U32(read_varint(buf, pos)? as u32)),
        (PbType::Uint64, 0) => Ok(DecodedVal::U64(read_varint(buf, pos)?)),
        (PbType::Sint32, 0) => {
            let n = read_varint(buf, pos)? as u32;
            Ok(DecodedVal::I32(((n >> 1) as i32) ^ -((n & 1) as i32)))
        }
        (PbType::Sint64, 0) => {
            let n = read_varint(buf, pos)?;
            Ok(DecodedVal::I64(((n >> 1) as i64) ^ -((n & 1) as i64)))
        }
        (PbType::Fixed32, 5) => Ok(DecodedVal::U32(u32::from_le_bytes(take_fixed::<4>(buf, pos)?))),
        (PbType::Sfixed32, 5) => Ok(DecodedVal::I32(i32::from_le_bytes(take_fixed::<4>(buf, pos)?))),
        (PbType::Float, 5) => Ok(DecodedVal::F32(f32::from_le_bytes(take_fixed::<4>(buf, pos)?))),
        (PbType::Fixed64, 1) => Ok(DecodedVal::U64(u64::from_le_bytes(take_fixed::<8>(buf, pos)?))),
        (PbType::Sfixed64, 1) => Ok(DecodedVal::I64(i64::from_le_bytes(take_fixed::<8>(buf, pos)?))),
        (PbType::Double, 1) => Ok(DecodedVal::F64(f64::from_le_bytes(take_fixed::<8>(buf, pos)?))),
        (PbType::String, 2) => {
            let len = usize::try_from(read_varint(buf, pos)?).map_err(|_| ())?;
            let end = pos.checked_add(len).ok_or(())?;
            let slice = buf.get(*pos..end).ok_or(())?;
            *pos = end;
            Ok(DecodedVal::Str(std::str::from_utf8(slice).map_err(|_| ())?))
        }
        (PbType::Bytes | PbType::Message, 2) => {
            let len = usize::try_from(read_varint(buf, pos)?).map_err(|_| ())?;
            let end = pos.checked_add(len).ok_or(())?;
            let slice = buf.get(*pos..end).ok_or(())?;
            *pos = end;
            Ok(DecodedVal::Bytes(slice))
        }
        _ => Err(()),
    }
}

fn take_fixed<const N: usize>(buf: &[u8], pos: &mut usize) -> Result<[u8; N], ()> {
    let end = pos.checked_add(N).ok_or(())?;
    let slice = buf.get(*pos..end).ok_or(())?;
    *pos = end;
    let mut arr = [0u8; N];
    arr.copy_from_slice(slice);
    Ok(arr)
}

pub(super) fn append_decoded_val(col: &mut ColumnBuilder, val: &DecodedVal<'_>) -> bool {
    match val {
        DecodedVal::Bool(v) => col.append_bool(*v),
        DecodedVal::I32(v) => col.append_str(&v.to_string()),
        DecodedVal::I64(v) => col.append_str(&v.to_string()),
        DecodedVal::U32(v) => col.append_str(&v.to_string()),
        DecodedVal::U64(v) => col.append_str(&v.to_string()),
        DecodedVal::F32(v) => col.append_str(&v.to_string()),
        DecodedVal::F64(v) => col.append_str(&v.to_string()),
        DecodedVal::Str(s) => col.append_str(s),
        DecodedVal::Bytes(b) => col.append_bytes(b),
    }
}

pub(super) fn append_zero_default(col: &mut ColumnBuilder, dt: &DataType) -> bool {
    match dt {
        DataType::Boolean => col.append_bool(false),
        DataType::Utf8View => col.append_str(""),
        DataType::BinaryView => col.append_bytes(&[]),
        _ => col.append_str("0"),
    }
}

pub(super) fn encode_arrow_field(
    out: &mut Vec<u8>,
    arr: &dyn Array,
    row: usize,
    def: &ProtoFieldDef,
) -> Result<(), ConnectorError> {
    let tag_base = u64::from(def.number) << 3;
    match def.pb_type {
        PbType::Bool => {
            let v = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, u64::from(v));
        }
        PbType::Int32 | PbType::Enum => {
            let v = arr.as_any().downcast_ref::<Int32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, i64::from(v) as u64);
        }
        PbType::Sint32 => {
            let v = arr.as_any().downcast_ref::<Int32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, u64::from(((v << 1) ^ (v >> 31)) as u32));
        }
        PbType::Sfixed32 => {
            let v = arr.as_any().downcast_ref::<Int32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Int64 => {
            let v = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, v as u64);
        }
        PbType::Sint64 => {
            let v = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, ((v << 1) ^ (v >> 63)) as u64);
        }
        PbType::Sfixed64 => {
            let v = arr.as_any().downcast_ref::<Int64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Uint32 => {
            let v = arr.as_any().downcast_ref::<UInt32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, u64::from(v));
        }
        PbType::Fixed32 => {
            let v = arr.as_any().downcast_ref::<UInt32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Uint64 => {
            let v = arr.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, v);
        }
        PbType::Fixed64 => {
            let v = arr.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Float => {
            let v = arr.as_any().downcast_ref::<Float32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Double => {
            let v = arr.as_any().downcast_ref::<Float64Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::String => {
            let s = read_str_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 2);
            write_varint(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        PbType::Bytes | PbType::Message => {
            let b = read_bytes_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 2);
            write_varint(out, b.len() as u64);
            out.extend_from_slice(b);
        }
        PbType::Group => return Err(mismatch(def)),
    }
    Ok(())
}

fn read_str_cell(arr: &dyn Array, row: usize) -> Option<&str> {
    if let Some(a) = arr.as_any().downcast_ref::<StringViewArray>() { return Some(a.value(row)); }
    if let Some(a) = arr.as_any().downcast_ref::<StringArray>() { return Some(a.value(row)); }
    if let Some(a) = arr.as_any().downcast_ref::<LargeStringArray>() { return Some(a.value(row)); }
    None
}

fn read_bytes_cell(arr: &dyn Array, row: usize) -> Option<&[u8]> {
    if let Some(a) = arr.as_any().downcast_ref::<BinaryViewArray>() { return Some(a.value(row)); }
    if let Some(a) = arr.as_any().downcast_ref::<BinaryArray>() { return Some(a.value(row)); }
    if let Some(a) = arr.as_any().downcast_ref::<LargeBinaryArray>() { return Some(a.value(row)); }
    None
}

fn mismatch(def: &ProtoFieldDef) -> ConnectorError {
    ConnectorError::InvalidInput(format!("Arrow column type mismatch for protobuf field '{}'", def.name))
}
