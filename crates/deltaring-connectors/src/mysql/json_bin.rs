//! Pure Safe Rust MySQL 8.0 `json_binary` (`MYSQL_TYPE_JSON`) Decoder & IEEE CRC32 (`mysql::json_bin`).

use serde_json::{Map, Number, Value};

use super::wire::MysqlError;

const MAX_JSON_DEPTH: usize = 64;

/// Computes standard IEEE 802.3 CRC32 (`0xEDB8_8320`) used by MySQL Binlog v4 event checksums.
pub(crate) fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in bytes {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if (crc & 1) != 0 { (crc >> 1) ^ 0xEDB8_8320 } else { crc >> 1 };
        }
    }
    !crc
}

fn read_u16_le(buf: &[u8], off: usize) -> Result<u16, MysqlError> {
    if off + 2 > buf.len() {
        return Err(MysqlError::Protocol("truncated json_binary u16".into()));
    }
    Ok(u16::from_le_bytes([buf[off], buf[off + 1]]))
}

fn read_u32_le(buf: &[u8], off: usize) -> Result<u32, MysqlError> {
    if off + 4 > buf.len() {
        return Err(MysqlError::Protocol("truncated json_binary u32".into()));
    }
    Ok(u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]))
}

fn read_json_varlen(buf: &[u8], off: &mut usize) -> Result<usize, MysqlError> {
    let mut len = 0usize;
    for shift in (0..35).step_by(7) {
        let b = *buf.get(*off).ok_or_else(|| MysqlError::Protocol("truncated json_binary varlen".into()))?;
        *off += 1;
        len |= usize::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            return Ok(len);
        }
    }
    Err(MysqlError::Protocol("json_binary varlen overflow".into()))
}

fn decode_literal(code: u8) -> Result<Value, MysqlError> {
    match code {
        0 => Ok(Value::Null),
        1 => Ok(Value::Bool(true)),
        2 => Ok(Value::Bool(false)),
        other => Err(MysqlError::Protocol(format!("invalid json_binary literal {other}"))),
    }
}

fn decode_value_entry(
    container: &[u8],
    entry_off: usize,
    is_large: bool,
    depth: usize,
) -> Result<Value, MysqlError> {
    let width = if is_large { 4 } else { 2 };
    if entry_off + 1 + width > container.len() {
        return Err(MysqlError::Protocol("truncated json_binary value_entry".into()));
    }
    let vtype = container[entry_off];
    let raw_slot = if is_large {
        read_u32_le(container, entry_off + 1)?
    } else {
        u32::from(read_u16_le(container, entry_off + 1)?)
    };
    match vtype {
        0x04 => decode_literal((raw_slot & 0xFF) as u8),
        0x05 => Ok(Value::Number(((raw_slot as u16) as i16).into())),
        0x06 => Ok(Value::Number((raw_slot as u16).into())),
        0x07 if is_large => Ok(Value::Number((raw_slot as i32).into())),
        0x08 if is_large => Ok(Value::Number(raw_slot.into())),
        _ => {
            let target = raw_slot as usize;
            if target > container.len() {
                return Err(MysqlError::Protocol("json_binary value offset out of bounds".into()));
            }
            decode_standalone(vtype, &container[target..], depth + 1)
        }
    }
}

fn decode_container(data: &[u8], is_object: bool, is_large: bool, depth: usize) -> Result<Value, MysqlError> {
    if depth > MAX_JSON_DEPTH {
        return Err(MysqlError::Protocol("json_binary nesting exceeds 64".into()));
    }
    let w = if is_large { 4 } else { 2 };
    if data.len() < w * 2 {
        return Err(MysqlError::Protocol("truncated json_binary container header".into()));
    }
    let count = if is_large { read_u32_le(data, 0)? as usize } else { usize::from(read_u16_le(data, 0)?) };
    let byte_size = if is_large { read_u32_le(data, 4)? as usize } else { usize::from(read_u16_le(data, 2)?) };
    if byte_size > data.len() {
        return Err(MysqlError::Protocol("truncated json_binary container body".into()));
    }
    let slice = &data[..byte_size];
    let hdr_end = w * 2;
    if is_object {
        let key_entry_len = w + 2;
        let val_entry_len = 1 + w;
        let val_entries_start = hdr_end
            .checked_add(count.checked_mul(key_entry_len).ok_or_else(|| MysqlError::Protocol("json key overflow".into()))?)
            .ok_or_else(|| MysqlError::Protocol("json key overflow".into()))?;
        let entries_end = val_entries_start
            .checked_add(count.checked_mul(val_entry_len).ok_or_else(|| MysqlError::Protocol("json val overflow".into()))?)
            .ok_or_else(|| MysqlError::Protocol("json val overflow".into()))?;
        if entries_end > slice.len() {
            return Err(MysqlError::Protocol("truncated json_binary object entries".into()));
        }
        let mut map = Map::with_capacity(count);
        for i in 0..count {
            let ko = hdr_end + i * key_entry_len;
            let k_off = if is_large { read_u32_le(slice, ko)? as usize } else { usize::from(read_u16_le(slice, ko)?) };
            let k_len = usize::from(read_u16_le(slice, ko + w)?);
            if k_off + k_len > slice.len() {
                return Err(MysqlError::Protocol("truncated json_binary key".into()));
            }
            let key = std::str::from_utf8(&slice[k_off..k_off + k_len])
                .map_err(|_| MysqlError::Protocol("invalid UTF-8 in json_binary key".into()))?
                .to_string();
            let vo = val_entries_start + i * val_entry_len;
            map.insert(key, decode_value_entry(slice, vo, is_large, depth)?);
        }
        Ok(Value::Object(map))
    } else {
        let val_entry_len = 1 + w;
        let entries_end = hdr_end
            .checked_add(count.checked_mul(val_entry_len).ok_or_else(|| MysqlError::Protocol("json array overflow".into()))?)
            .ok_or_else(|| MysqlError::Protocol("json array overflow".into()))?;
        if entries_end > slice.len() {
            return Err(MysqlError::Protocol("truncated json_binary array entries".into()));
        }
        let mut arr = Vec::with_capacity(count);
        for i in 0..count {
            arr.push(decode_value_entry(slice, hdr_end + i * val_entry_len, is_large, depth)?);
        }
        Ok(Value::Array(arr))
    }
}

fn decode_standalone(vtype: u8, data: &[u8], depth: usize) -> Result<Value, MysqlError> {
    match vtype {
        0x00 => decode_container(data, true, false, depth),
        0x01 => decode_container(data, true, true, depth),
        0x02 => decode_container(data, false, false, depth),
        0x03 => decode_container(data, false, true, depth),
        0x04 => decode_literal(*data.first().ok_or_else(|| MysqlError::Protocol("truncated json literal".into()))?),
        0x05 => Ok(Value::Number((read_u16_le(data, 0)? as i16).into())),
        0x06 => Ok(Value::Number(read_u16_le(data, 0)?.into())),
        0x07 => Ok(Value::Number((read_u32_le(data, 0)? as i32).into())),
        0x08 => Ok(Value::Number(read_u32_le(data, 0)?.into())),
        0x09 => {
            if data.len() < 8 { return Err(MysqlError::Protocol("truncated json i64".into())); }
            let mut b = [0u8; 8];
            b.copy_from_slice(&data[..8]);
            Ok(Value::Number(i64::from_le_bytes(b).into()))
        }
        0x0A => {
            if data.len() < 8 { return Err(MysqlError::Protocol("truncated json u64".into())); }
            let mut b = [0u8; 8];
            b.copy_from_slice(&data[..8]);
            Ok(Value::Number(u64::from_le_bytes(b).into()))
        }
        0x0B => {
            if data.len() < 8 { return Err(MysqlError::Protocol("truncated json f64".into())); }
            let mut b = [0u8; 8];
            b.copy_from_slice(&data[..8]);
            let f = f64::from_le_bytes(b);
            Number::from_f64(f)
                .map(Value::Number)
                .ok_or_else(|| MysqlError::Protocol("non-finite float in json_binary".into()))
        }
        0x0C => {
            let mut off = 0usize;
            let len = read_json_varlen(data, &mut off)?;
            if off + len > data.len() {
                return Err(MysqlError::Protocol("truncated json_binary string".into()));
            }
            let s = std::str::from_utf8(&data[off..off + len])
                .map_err(|_| MysqlError::Protocol("invalid UTF-8 in json_binary string".into()))?;
            Ok(Value::String(s.to_string()))
        }
        0x0F => {
            if data.is_empty() {
                return Err(MysqlError::Protocol("truncated json_binary opaque".into()));
            }
            let field_type = data[0];
            let mut off = 1usize;
            let len = read_json_varlen(data, &mut off)?;
            if off + len > data.len() {
                return Err(MysqlError::Protocol("truncated json_binary opaque payload".into()));
            }
            let payload = &data[off..off + len];
            decode_json_opaque(field_type, payload)
        }
        other => Err(MysqlError::Protocol(format!("unsupported json_binary value type 0x{other:02x}"))),
    }
}

fn decode_json_opaque(field_type: u8, payload: &[u8]) -> Result<Value, MysqlError> {
    match field_type {
        246 if payload.len() >= 2 => {
            let precision = usize::from(payload[0]);
            let scale = usize::from(payload[1]);
            let mut dec_off = 2usize;
            let dec_s = decode_newdecimal_str(payload, &mut dec_off, precision, scale)?;
            Ok(serde_json::from_str::<Value>(&dec_s).unwrap_or(Value::String(dec_s)))
        }
        7 | 10 | 11 | 12 | 14 | 17 | 18 | 19 if payload.len() == 8 => {
            let mut b = [0u8; 8];
            b.copy_from_slice(payload);
            let raw = i64::from_le_bytes(b);
            let neg = raw < 0;
            let abs = raw.unsigned_abs();
            let us = abs & 0xFF_FFFF;
            let ymdhms = abs >> 24;
            let sign = if neg { "-" } else { "" };
            let frac = if us == 0 { String::new() } else { format!(".{us:06}") };
            let s = if field_type == 11 || field_type == 19 {
                let (h, m, sec) = (ymdhms >> 12, (ymdhms >> 6) & 0x3F, ymdhms & 0x3F);
                format!("{sign}{h:02}:{m:02}:{sec:02}{frac}")
            } else {
                let ym = ymdhms >> 22;
                let (yr, mo) = (ym / 13, ym % 13);
                let day = (ymdhms >> 17) & 31;
                if field_type == 10 || field_type == 14 {
                    format!("{yr:04}-{mo:02}-{day:02}")
                } else {
                    let (h, m, sec) = ((ymdhms >> 12) & 31, (ymdhms >> 6) & 0x3F, ymdhms & 0x3F);
                    format!("{yr:04}-{mo:02}-{day:02} {h:02}:{m:02}:{sec:02}{frac}")
                }
            };
            Ok(Value::String(s))
        }
        _ => {
            let mut hex = String::with_capacity(payload.len() * 2);
            for &b in payload {
                use std::fmt::Write;
                let _ = write!(&mut hex, "{b:02x}");
            }
            Ok(Value::String(hex))
        }
    }
}

/// Decodes a MySQL 8.0 `MYSQL_TYPE_JSON` binary value into canonical UTF-8 JSON bytes.
pub(crate) fn decode_mysql_json_binary(raw: &[u8]) -> Result<Vec<u8>, MysqlError> {
    if raw.is_empty() {
        return Ok(b"null".to_vec());
    }
    let val = decode_standalone(raw[0], &raw[1..], 0)?;
    serde_json::to_vec(&val).map_err(|e| MysqlError::Protocol(e.to_string()))
}

const DIG2BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

pub(crate) fn decode_newdecimal_str(
    buf: &[u8],
    off: &mut usize,
    precision: usize,
    scale: usize,
) -> Result<String, MysqlError> {
    let intg = precision.saturating_sub(scale);
    let (intg0, intg0x) = (intg / 9, intg % 9);
    let (frac0, frac0x) = (scale / 9, scale % 9);
    let bin_size = intg0 * 4 + DIG2BYTES[intg0x] + frac0 * 4 + DIG2BYTES[frac0x];
    if *off + bin_size > buf.len() || bin_size == 0 {
        return Err(MysqlError::Protocol("truncated MySQL NEWDECIMAL".into()));
    }
    let mut raw = buf[*off..*off + bin_size].to_vec();
    *off += bin_size;
    let is_pos = (raw[0] & 0x80) != 0;
    raw[0] ^= 0x80;
    if !is_pos {
        for b in &mut raw {
            *b ^= 0xFF;
        }
    }
    let mut pos = 0usize;
    let read_be = |s: &[u8]| -> u32 {
        let mut v = 0u32;
        for &b in s {
            v = (v << 8) | u32::from(b);
        }
        v
    };
    let mut int_str = String::new();
    if intg0x > 0 {
        let nb = DIG2BYTES[intg0x];
        int_str.push_str(&read_be(&raw[pos..pos + nb]).to_string());
        pos += nb;
    }
    for _ in 0..intg0 {
        let grp = read_be(&raw[pos..pos + 4]);
        pos += 4;
        if int_str.is_empty() {
            int_str.push_str(&grp.to_string());
        } else {
            int_str.push_str(&format!("{grp:09}"));
        }
    }
    let trimmed_int = int_str.trim_start_matches('0');
    let final_int = if trimmed_int.is_empty() { "0" } else { trimmed_int };

    let mut frac_str = String::new();
    for _ in 0..frac0 {
        let grp = read_be(&raw[pos..pos + 4]);
        pos += 4;
        frac_str.push_str(&format!("{grp:09}"));
    }
    if frac0x > 0 {
        let nb = DIG2BYTES[frac0x];
        let grp = read_be(&raw[pos..pos + nb]);
        frac_str.push_str(&format!("{grp:0width$}", width = frac0x));
    }
    let sign = if !is_pos && (final_int != "0" || frac_str.bytes().any(|b| b != b'0')) { "-" } else { "" };
    Ok(if scale == 0 { format!("{sign}{final_int}") } else { format!("{sign}{final_int}.{frac_str}") })
}
