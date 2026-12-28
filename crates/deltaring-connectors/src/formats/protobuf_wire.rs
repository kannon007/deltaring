//! Low-Level Protobuf Wire Encoding/Decoding Primitives (`formats::protobuf_wire`).

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int16Array,
    Int32Array, Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, StringArray,
    StringViewArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use deltaring_connector::ConnectorError;
use prost_types::field_descriptor_proto::Type as PbType;

use super::columnar::{write_arrow_cell_text, ColumnBuilder};

#[derive(Clone, Debug)]
pub(super) struct ProtoFieldDef {
    pub(super) number: u32, pub(super) name: String, pub(super) pb_type: PbType,
    pub(super) implicit_presence: bool, pub(super) repeated: bool, pub(super) packed: bool, pub(super) is_map_entry: bool,
}

#[derive(Clone, Debug)]
pub(super) enum DecodedVal<'a> {
    Bool(bool), I32(i32), I64(i64), U32(u32), U64(u64), F32(f32), F64(f64),
    Str(&'a str), Bytes(&'a [u8]), Repeated(Vec<DecodedVal<'a>>),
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
        if shift == 63 && b > 1 {
            return Err(());
        }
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
        1 => {
            *pos = pos.checked_add(8).filter(|&e| e <= buf.len()).ok_or(())?;
            Ok(())
        }
        2 => {
            let len = usize::try_from(read_varint(buf, pos)?).map_err(|_| ())?;
            *pos = pos.checked_add(len).filter(|&e| e <= buf.len()).ok_or(())?;
            Ok(())
        }
        5 => {
            *pos = pos.checked_add(4).filter(|&e| e <= buf.len()).ok_or(())?;
            Ok(())
        }
        _ => Err(()),
    }
}

pub(super) fn packable_scalar_wire_type(pb_type: PbType) -> Option<u8> {
    match pb_type {
        PbType::Bool | PbType::Int32 | PbType::Int64 | PbType::Uint32 | PbType::Uint64
        | PbType::Sint32 | PbType::Sint64 | PbType::Enum => Some(0),
        PbType::Fixed64 | PbType::Sfixed64 | PbType::Double => Some(1),
        PbType::Fixed32 | PbType::Sfixed32 | PbType::Float => Some(5),
        PbType::String | PbType::Bytes | PbType::Message | PbType::Group => None,
    }
}

pub(super) fn decode_packed_wire_values<'a>(
    buf: &'a [u8],
    pos: &mut usize,
    pb_type: PbType,
    out: &mut Vec<DecodedVal<'a>>,
    remaining_items: &mut usize,
) -> Result<(), ()> {
    let elem_wt = packable_scalar_wire_type(pb_type).ok_or(())?;
    let len = usize::try_from(read_varint(buf, pos)?).map_err(|_| ())?;
    let end = pos.checked_add(len).filter(|&e| e <= buf.len()).ok_or(())?;
    let slice = &buf[..end];
    let mut cur = *pos;
    while cur < end {
        super::protobuf::repeat::spend_proto_items(remaining_items, 1)?;
        out.push(decode_wire_value(slice, &mut cur, elem_wt, pb_type)?);
    }
    *pos = end;
    Ok(())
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
    match (val, col) {
        (DecodedVal::Bool(v), c) => c.append_bool(*v),
        (DecodedVal::I32(v), ColumnBuilder::I32(b)) => { b.append_value(*v); true }
        (DecodedVal::I32(v), ColumnBuilder::I64(b)) => { b.append_value(i64::from(*v)); true }
        (DecodedVal::I32(v), ColumnBuilder::I16(b)) => i16::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I32(v), ColumnBuilder::I8(b)) => i8::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I32(v), ColumnBuilder::U32(b)) => u32::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I32(v), ColumnBuilder::U64(b)) => u64::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I32(v), ColumnBuilder::F32(b)) => { b.append_value(*v as f32); true }
        (DecodedVal::I32(v), ColumnBuilder::F64(b)) => { b.append_value(f64::from(*v)); true }
        (DecodedVal::I32(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::I64(v), ColumnBuilder::I64(b)) => { b.append_value(*v); true }
        (DecodedVal::I64(v), ColumnBuilder::I32(b)) => i32::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I64(v), ColumnBuilder::U64(b)) => u64::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::I64(v), ColumnBuilder::F64(b)) => { b.append_value(*v as f64); true }
        (DecodedVal::I64(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::U32(v), ColumnBuilder::U32(b)) => { b.append_value(*v); true }
        (DecodedVal::U32(v), ColumnBuilder::U16(b)) => u16::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::U32(v), ColumnBuilder::U8(b)) => u8::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::U32(v), ColumnBuilder::U64(b)) => { b.append_value(u64::from(*v)); true }
        (DecodedVal::U32(v), ColumnBuilder::I64(b)) => { b.append_value(i64::from(*v)); true }
        (DecodedVal::U32(v), ColumnBuilder::I32(b)) => i32::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::U32(v), ColumnBuilder::F32(b)) => { b.append_value(*v as f32); true }
        (DecodedVal::U32(v), ColumnBuilder::F64(b)) => { b.append_value(f64::from(*v)); true }
        (DecodedVal::U32(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::U64(v), ColumnBuilder::U64(b)) => { b.append_value(*v); true }
        (DecodedVal::U64(v), ColumnBuilder::U32(b)) => u32::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::U64(v), ColumnBuilder::I64(b)) => i64::try_from(*v).ok().is_some_and(|x| { b.append_value(x); true }),
        (DecodedVal::U64(v), ColumnBuilder::F64(b)) => { b.append_value(*v as f64); true }
        (DecodedVal::U64(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::F32(v), ColumnBuilder::F32(b)) => { b.append_value(*v); true }
        (DecodedVal::F32(v), ColumnBuilder::F64(b)) => { b.append_value(f64::from(*v)); true }
        (DecodedVal::F32(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::F64(v), ColumnBuilder::F64(b)) => { b.append_value(*v); true }
        (DecodedVal::F64(v), ColumnBuilder::F32(b)) => { b.append_value(*v as f32); true }
        (DecodedVal::F64(v), ColumnBuilder::Utf8View(b)) => { b.append_value(v.to_string()); true }
        (DecodedVal::Str(s), c) => c.append_str(s),
        (DecodedVal::Bytes(b), c) => c.append_bytes(b),
        (DecodedVal::Repeated(items), ColumnBuilder::Utf8View(b)) => {
            super::protobuf::repeat::format_repeated_json_bounded(items)
                .ok()
                .is_some_and(|s| { b.append_value(s); true })
        }
        (DecodedVal::Repeated(items), ColumnBuilder::BinaryView(b)) => {
            super::protobuf::repeat::append_map_entry_framed(items, b)
        }
        (DecodedVal::Repeated(_), _) => false,
        _ => false,
    }
}

pub(super) fn append_empty_repeated(col: &mut ColumnBuilder) -> bool {
    match col {
        ColumnBuilder::Utf8View(b) => { b.append_value("[]"); true }
        ColumnBuilder::BinaryView(b) => { b.append_value([]); true }
        _ => false,
    }
}

pub(super) fn append_zero_default(col: &mut ColumnBuilder, pb_type: PbType) -> bool {
    match pb_type {
        PbType::Bool => col.append_bool(false),
        PbType::String => col.append_str(""),
        PbType::Bytes => col.append_bytes(&[]),
        PbType::Float | PbType::Double => match col {
            ColumnBuilder::F32(b) => { b.append_value(0.0); true }
            ColumnBuilder::F64(b) => { b.append_value(0.0); true }
            ColumnBuilder::Utf8View(b) => { b.append_value("0"); true }
            _ => false,
        },
        PbType::Int32 | PbType::Int64 | PbType::Uint32 | PbType::Uint64
        | PbType::Sint32 | PbType::Sint64 | PbType::Fixed32 | PbType::Fixed64
        | PbType::Sfixed32 | PbType::Sfixed64 | PbType::Enum => match col {
            ColumnBuilder::I8(b) => { b.append_value(0); true }
            ColumnBuilder::I16(b) => { b.append_value(0); true }
            ColumnBuilder::I32(b) => { b.append_value(0); true }
            ColumnBuilder::I64(b) => { b.append_value(0); true }
            ColumnBuilder::U8(b) => { b.append_value(0); true }
            ColumnBuilder::U16(b) => { b.append_value(0); true }
            ColumnBuilder::U32(b) => { b.append_value(0); true }
            ColumnBuilder::U64(b) => { b.append_value(0); true }
            ColumnBuilder::F32(b) => { b.append_value(0.0); true }
            ColumnBuilder::F64(b) => { b.append_value(0.0); true }
            ColumnBuilder::Utf8View(b) => { b.append_value("0"); true }
            _ => false,
        },
        PbType::Message | PbType::Group => false,
    }
}

pub(super) fn encode_arrow_field(
    out: &mut Vec<u8>, arr: &dyn Array, row: usize, def: &ProtoFieldDef,
) -> Result<(), ConnectorError> {
    let tag_base = u64::from(def.number) << 3;
    if def.repeated && !def.is_map_entry {
        return super::protobuf::repeat::encode_repeated_field(out, arr, row, tag_base, def);
    }
    match def.pb_type {
        PbType::Bool => {
            let v = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base);
            write_varint(out, u64::from(v));
        }
        PbType::Int32 | PbType::Enum => {
            let v = read_i32_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, i64::from(v) as u64);
        }
        PbType::Sint32 => {
            let v = read_i32_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, u64::from(((v << 1) ^ (v >> 31)) as u32));
        }
        PbType::Sfixed32 => {
            let v = read_i32_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Int64 => {
            let v = read_i64_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, v as u64);
        }
        PbType::Sint64 => {
            let v = read_i64_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, ((v << 1) ^ (v >> 63)) as u64);
        }
        PbType::Sfixed64 => {
            let v = read_i64_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Uint32 => {
            let v = read_u32_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, u64::from(v));
        }
        PbType::Fixed32 => {
            let v = read_u32_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Uint64 => {
            let v = read_u64_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base);
            write_varint(out, v);
        }
        PbType::Fixed64 => {
            let v = read_u64_cell(arr, row).ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Float => {
            let v = arr.as_any().downcast_ref::<Float32Array>().ok_or_else(|| mismatch(def))?.value(row);
            write_varint(out, tag_base | 5);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::Double => {
            let v = arr.as_any().downcast_ref::<Float64Array>().map(|a| a.value(row))
                .or_else(|| arr.as_any().downcast_ref::<Float32Array>().map(|a| f64::from(a.value(row))))
                .ok_or_else(|| mismatch(def))?;
            write_varint(out, tag_base | 1);
            out.extend_from_slice(&v.to_le_bytes());
        }
        PbType::String => {
            if let Some(s) = read_str_cell(arr, row) {
                write_varint(out, tag_base | 2);
                write_varint(out, s.len() as u64);
                out.extend_from_slice(s.as_bytes());
            } else {
                let mut tmp = String::new();
                write_arrow_cell_text(&mut tmp, arr, row)?;
                write_varint(out, tag_base | 2);
                write_varint(out, tmp.len() as u64);
                out.extend_from_slice(tmp.as_bytes());
            }
        }
        PbType::Message if def.is_map_entry => {
            super::protobuf::repeat::encode_map_entry_field(out, arr, row, tag_base, def)?;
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

fn read_i32_cell(arr: &dyn Array, row: usize) -> Option<i32> {
    arr.as_any().downcast_ref::<Int32Array>().map(|a| a.value(row))
        .or_else(|| arr.as_any().downcast_ref::<Int16Array>().map(|a| i32::from(a.value(row))))
        .or_else(|| arr.as_any().downcast_ref::<Int8Array>().map(|a| i32::from(a.value(row))))
}
fn read_i64_cell(arr: &dyn Array, row: usize) -> Option<i64> {
    arr.as_any().downcast_ref::<Int64Array>().map(|a| a.value(row)).or_else(|| read_i32_cell(arr, row).map(i64::from))
}
fn read_u32_cell(arr: &dyn Array, row: usize) -> Option<u32> {
    arr.as_any().downcast_ref::<UInt32Array>().map(|a| a.value(row))
        .or_else(|| arr.as_any().downcast_ref::<UInt16Array>().map(|a| u32::from(a.value(row))))
        .or_else(|| arr.as_any().downcast_ref::<UInt8Array>().map(|a| u32::from(a.value(row))))
}
fn read_u64_cell(arr: &dyn Array, row: usize) -> Option<u64> {
    arr.as_any().downcast_ref::<UInt64Array>().map(|a| a.value(row)).or_else(|| read_u32_cell(arr, row).map(u64::from))
}
pub(super) fn read_str_cell(arr: &dyn Array, row: usize) -> Option<&str> {
    arr.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(row))
        .or_else(|| arr.as_any().downcast_ref::<StringArray>().map(|a| a.value(row)))
        .or_else(|| arr.as_any().downcast_ref::<LargeStringArray>().map(|a| a.value(row)))
}
pub(super) fn read_bytes_cell(arr: &dyn Array, row: usize) -> Option<&[u8]> {
    arr.as_any().downcast_ref::<BinaryViewArray>().map(|a| a.value(row))
        .or_else(|| arr.as_any().downcast_ref::<BinaryArray>().map(|a| a.value(row)))
        .or_else(|| arr.as_any().downcast_ref::<LargeBinaryArray>().map(|a| a.value(row)))
}
pub(super) fn mismatch(def: &ProtoFieldDef) -> ConnectorError {
    ConnectorError::InvalidInput(format!("Arrow column type mismatch for protobuf field '{}'", def.name))
}
