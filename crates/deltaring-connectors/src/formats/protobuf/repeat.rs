//! Repeated & Map-Entry Protobuf Wire Framing with DoS Caps (`formats::protobuf::repeat`).

use arrow_array::{builder::BinaryViewBuilder, Array};
use deltaring_connector::ConnectorError;
use prost_types::{field_descriptor_proto::Type as PbType, DescriptorProto, FieldDescriptorProto};
use serde_json::Value;

use crate::formats::protobuf_wire::{
    mismatch, packable_scalar_wire_type, read_bytes_cell, read_str_cell, read_varint,
    write_varint, DecodedVal, ProtoFieldDef,
};
use crate::common_util::write_json_escaped_str;
use crate::formats::scalar_parse::{format_binary_hex, parse_binary_text};

pub(super) const MAX_PROTO_ITEMS: usize = 1_000_000;
pub(super) const MAX_PROTO_JSON_BYTES: usize = 1_048_576;
pub(super) const MAX_PROTO_MAP_ENTRY_BYTES: usize = 1_048_576;
pub(super) const MAX_PROTO_FIELD_BYTES: usize = 1_048_576;

#[inline]
pub(in crate::formats) fn spend_proto_items(remaining: &mut usize, count: usize) -> Result<(), ()> {
    *remaining = remaining.checked_sub(count).ok_or(())?;
    Ok(())
}

pub(super) fn is_map_entry_field(
    msg_fqn: &str,
    desc: &DescriptorProto,
    f: &FieldDescriptorProto,
    repeated: bool,
    pb_type: PbType,
) -> bool {
    repeated
        && pb_type == PbType::Message
        && f.type_name.as_deref().is_some_and(|tn| {
            let norm = tn.trim_start_matches('.');
            desc.nested_type.iter().any(|nt| {
                nt.options.as_ref().and_then(|o| o.map_entry) == Some(true)
                    && nt.name.as_deref().is_some_and(|name| {
                        let expected = if msg_fqn.is_empty() {
                            name.to_string()
                        } else {
                            format!("{msg_fqn}.{name}")
                        };
                        norm == expected
                    })
            })
        })
}

fn varint_len_u64(mut v: u64) -> usize {
    let mut n = 1usize;
    while v >= 0x80 { v >>= 7; n += 1; }
    n
}

pub(in crate::formats) fn append_map_entry_framed(
    items: &[DecodedVal<'_>],
    b: &mut BinaryViewBuilder,
) -> bool {
    let mut total = 0usize;
    for it in items {
        let DecodedVal::Bytes(raw) = it else {
            return false;
        };
        let Some(next) = total
            .checked_add(varint_len_u64(raw.len() as u64))
            .and_then(|n| n.checked_add(raw.len()))
            .filter(|&n| n <= MAX_PROTO_MAP_ENTRY_BYTES)
        else {
            return false;
        };
        total = next;
    }
    let mut framed = Vec::with_capacity(total);
    for it in items {
        if let DecodedVal::Bytes(raw) = it {
            write_varint(&mut framed, raw.len() as u64);
            framed.extend_from_slice(raw);
        }
    }
    b.append_value(&framed);
    true
}

pub(in crate::formats) fn encode_map_entry_field(
    out: &mut Vec<u8>,
    arr: &dyn Array,
    row: usize,
    tag_base: u64,
    def: &ProtoFieldDef,
) -> Result<(), ConnectorError> {
    let invalid = || {
        ConnectorError::InvalidInput(format!(
            "invalid protobuf map_entry framing for field '{}'",
            def.name
        ))
    };
    let mut total = 0usize;
    let mut charge = |len: usize| -> Result<(), ConnectorError> {
        total = total
            .checked_add(varint_len_u64(len as u64))
            .and_then(|n| n.checked_add(len))
            .filter(|&n| n <= MAX_PROTO_MAP_ENTRY_BYTES)
            .ok_or_else(invalid)?;
        Ok(())
    };
    if let Some(b) = read_bytes_cell(arr, row) {
        if b.len() > MAX_PROTO_MAP_ENTRY_BYTES {
            return Err(invalid());
        }
        let mut pos = 0usize;
        while pos < b.len() {
            let len = usize::try_from(read_varint(b, &mut pos).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let end = pos.checked_add(len).filter(|&e| e <= b.len()).ok_or_else(invalid)?;
            charge(len)?;
            write_varint(out, tag_base | 2);
            write_varint(out, len as u64);
            out.extend_from_slice(&b[pos..end]);
            pos = end;
        }
        Ok(())
    } else if let Some(s) = read_str_cell(arr, row) {
        if s.len() > MAX_PROTO_JSON_BYTES {
            return Err(invalid());
        }
        let items: Vec<String> = serde_json::from_str(s).map_err(|_| invalid())?;
        if items.len() > MAX_PROTO_ITEMS {
            return Err(invalid());
        }
        for item in &items {
            let entry = parse_binary_text(item).ok_or_else(invalid)?;
            charge(entry.len())?;
            write_varint(out, tag_base | 2);
            write_varint(out, entry.len() as u64);
            out.extend_from_slice(&entry);
        }
        Ok(())
    } else {
        Err(mismatch(def))
    }
}

pub(in crate::formats) fn format_repeated_json_bounded(
    items: &[DecodedVal<'_>],
) -> Result<String, ()> {
    let mut out = String::from("[");
    let mut tmp = Vec::new();
    let mut rem_items = MAX_PROTO_ITEMS;
    format_repeated_into(items, &mut out, &mut tmp, &mut rem_items)?;
    Ok(out)
}

fn format_repeated_into(
    items: &[DecodedVal<'_>],
    out: &mut String,
    tmp: &mut Vec<u8>,
    rem_items: &mut usize,
) -> Result<(), ()> {
    use std::fmt::Write as _;
    for (i, it) in items.iter().enumerate() {
        spend_proto_items(rem_items, 1)?;
        if i > 0 {
            if out.len() >= MAX_PROTO_JSON_BYTES {
                return Err(());
            }
            out.push(',');
        }
        match it {
            DecodedVal::Bool(v) => out.push_str(if *v { "true" } else { "false" }),
            DecodedVal::I32(v) => {
                let _ = write!(out, "{v}");
            }
            DecodedVal::I64(v) => {
                let _ = write!(out, "{v}");
            }
            DecodedVal::U32(v) => {
                let _ = write!(out, "{v}");
            }
            DecodedVal::U64(v) => {
                let _ = write!(out, "{v}");
            }
            DecodedVal::F32(v) => write_float_json(out, f64::from(*v)),
            DecodedVal::F64(v) => write_float_json(out, *v),
            DecodedVal::Str(s) => {
                if s.len().saturating_add(2) > MAX_PROTO_JSON_BYTES.saturating_sub(out.len()) {
                    return Err(());
                }
                tmp.clear();
                write_json_escaped_str(tmp, s);
                if tmp.len() > MAX_PROTO_JSON_BYTES.saturating_sub(out.len()) {
                    return Err(());
                }
                let esc = std::str::from_utf8(tmp).map_err(|_| ())?;
                out.push_str(esc);
            }
            DecodedVal::Bytes(b) => {
                let need = b.len().saturating_mul(2).saturating_add(4);
                if need > MAX_PROTO_JSON_BYTES.saturating_sub(out.len()) {
                    return Err(());
                }
                out.push('"');
                out.push_str(&format_binary_hex(b));
                out.push('"');
            }
            DecodedVal::Repeated(sub) => {
                if out.len() >= MAX_PROTO_JSON_BYTES {
                    return Err(());
                }
                out.push('[');
                format_repeated_into(sub, out, tmp, rem_items)?;
            }
        }
        if out.len() > MAX_PROTO_JSON_BYTES {
            return Err(());
        }
    }
    if out.len() >= MAX_PROTO_JSON_BYTES {
        return Err(());
    }
    out.push(']');
    Ok(())
}

/// Encodes a non-map `repeated` Protobuf field stored as a `Utf8View` JSON array.
///
/// Empty `[]` emits zero wire bytes. Packable scalar types emit a single packed field
/// `(tag_base | 2, len, packed_bytes)`. JSON `null` is accepted only for `Float`/`Double`
/// (mapped to `NaN`, matching lossy JSON emission of non-finite IEEE-754 floats).
pub(in crate::formats) fn encode_repeated_field(
    out: &mut Vec<u8>,
    arr: &dyn Array,
    row: usize,
    tag_base: u64,
    def: &ProtoFieldDef,
) -> Result<(), ConnectorError> {
    let invalid = |why: &str| {
        ConnectorError::InvalidInput(format!(
            "invalid repeated protobuf value for field '{}': {why}",
            def.name
        ))
    };
    let s = read_str_cell(arr, row).ok_or_else(|| mismatch(def))?;
    if s.len() > MAX_PROTO_JSON_BYTES {
        return Err(invalid("JSON exceeds MAX_PROTO_JSON_BYTES"));
    }
    let parsed: Value = serde_json::from_str(s).map_err(|e| invalid(&format!("bad JSON: {e}")))?;
    let items = parsed.as_array().ok_or_else(|| invalid("expected JSON array"))?;
    if items.len() > MAX_PROTO_ITEMS {
        return Err(invalid("item count exceeds MAX_PROTO_ITEMS"));
    }
    if items.is_empty() {
        return Ok(());
    }
    let mut field_bytes = 0usize;
    let mut charge = |n: usize| -> Result<(), ConnectorError> {
        field_bytes = field_bytes
            .checked_add(n)
            .filter(|&b| b <= MAX_PROTO_FIELD_BYTES)
            .ok_or_else(|| invalid("encoded field exceeds MAX_PROTO_FIELD_BYTES"))?;
        Ok(())
    };
    if let Some(elem_wt) = packable_scalar_wire_type(def.pb_type) {
        if def.packed {
            let mut packed = Vec::new();
            for v in items {
                let before = packed.len();
                encode_packed_scalar(&mut packed, v, def.pb_type, &invalid)?;
                charge(packed.len().saturating_sub(before))?;
            }
            write_varint(out, tag_base | 2);
            write_varint(out, packed.len() as u64);
            out.extend_from_slice(&packed);
        } else {
            let (tag_val, mut elem) = (tag_base | u64::from(elem_wt), Vec::with_capacity(10));
            let tag_len = varint_len_u64(tag_val);
            for v in items {
                elem.clear();
                encode_packed_scalar(&mut elem, v, def.pb_type, &invalid)?;
                charge(tag_len.saturating_add(elem.len()))?;
                write_varint(out, tag_val);
                out.extend_from_slice(&elem);
            }
        }
        return Ok(());
    }
    match def.pb_type {
        PbType::String => {
            for v in items {
                let st = v.as_str().ok_or_else(|| invalid("expected string element"))?;
                charge(varint_len_u64(st.len() as u64).saturating_add(st.len()))?;
                write_varint(out, tag_base | 2);
                write_varint(out, st.len() as u64);
                out.extend_from_slice(st.as_bytes());
            }
            Ok(())
        }
        PbType::Bytes | PbType::Message => {
            for v in items {
                let st = v.as_str().ok_or_else(|| invalid("expected hex/base64 string element"))?;
                let bytes = parse_binary_text(st)
                    .ok_or_else(|| invalid("invalid hex/base64 bytes element"))?;
                charge(varint_len_u64(bytes.len() as u64).saturating_add(bytes.len()))?;
                write_varint(out, tag_base | 2);
                write_varint(out, bytes.len() as u64);
                out.extend_from_slice(&bytes);
            }
            Ok(())
        }
        _ => Err(mismatch(def)),
    }
}

fn encode_packed_scalar(
    packed: &mut Vec<u8>,
    v: &Value,
    pb_type: PbType,
    invalid: &impl Fn(&str) -> ConnectorError,
) -> Result<(), ConnectorError> {
    let as_i32 = || v.as_i64().and_then(|x| i32::try_from(x).ok()).ok_or_else(|| invalid("expected i32"));
    let as_i64 = || v.as_i64().ok_or_else(|| invalid("expected i64"));
    let as_u32 = || v.as_u64().and_then(|x| u32::try_from(x).ok()).ok_or_else(|| invalid("expected u32"));
    let as_u64 = || v.as_u64().ok_or_else(|| invalid("expected u64"));
    match pb_type {
        PbType::Bool => write_varint(packed, u64::from(v.as_bool().ok_or_else(|| invalid("expected bool"))?)),
        PbType::Int32 | PbType::Enum => write_varint(packed, i64::from(as_i32()?) as u64),
        PbType::Sint32 => {
            let x = as_i32()?;
            write_varint(packed, u64::from(((x << 1) ^ (x >> 31)) as u32));
        }
        PbType::Sfixed32 => packed.extend_from_slice(&as_i32()?.to_le_bytes()),
        PbType::Int64 => write_varint(packed, as_i64()? as u64),
        PbType::Sint64 => {
            let x = as_i64()?;
            write_varint(packed, ((x << 1) ^ (x >> 63)) as u64);
        }
        PbType::Sfixed64 => packed.extend_from_slice(&as_i64()?.to_le_bytes()),
        PbType::Uint32 => write_varint(packed, u64::from(as_u32()?)),
        PbType::Fixed32 => packed.extend_from_slice(&as_u32()?.to_le_bytes()),
        PbType::Uint64 => write_varint(packed, as_u64()?),
        PbType::Fixed64 => packed.extend_from_slice(&as_u64()?.to_le_bytes()),
        PbType::Float => {
            let f = if v.is_null() {
                f32::NAN
            } else if let Some(tok) = v.as_str() {
                parse_non_finite_f64(tok)
                    .map(|x| x as f32)
                    .ok_or_else(|| invalid("expected float or NaN/Infinity/-Infinity"))?
            } else {
                let d = v.as_f64().ok_or_else(|| invalid("expected float or null"))?;
                let f = d as f32;
                if !f.is_finite() {
                    return Err(invalid("float overflow (non-finite f64 -> f32)"));
                }
                f
            };
            packed.extend_from_slice(&f.to_le_bytes());
        }
        PbType::Double => {
            let f = if v.is_null() {
                f64::NAN
            } else if let Some(tok) = v.as_str() {
                parse_non_finite_f64(tok)
                    .ok_or_else(|| invalid("expected double or NaN/Infinity/-Infinity"))?
            } else {
                v.as_f64().ok_or_else(|| invalid("expected double or null"))?
            };
            packed.extend_from_slice(&f.to_le_bytes());
        }
        _ => return Err(invalid("unsupported packed scalar type")),
    }
    Ok(())
}

fn write_float_json(out: &mut String, v: f64) {
    use std::fmt::Write as _;
    if v.is_finite() {
        let _ = write!(out, "{v}");
    } else if v.is_nan() {
        out.push_str("\"NaN\"");
    } else if v.is_sign_positive() {
        out.push_str("\"Infinity\"");
    } else {
        out.push_str("\"-Infinity\"");
    }
}

#[inline]
fn parse_non_finite_f64(tok: &str) -> Option<f64> {
    match tok {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => None,
    }
}
