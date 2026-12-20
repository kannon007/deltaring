//! Pure Safe Rust MySQL 8.0 `json_binary` (`MYSQL_TYPE_JSON`) Decoder & IEEE CRC32 (`mysql::json_bin`).

use serde_json::{Map, Number, Value};

use super::decimal_bin::decode_newdecimal_str;
use super::wire::MysqlError;

const MAX_JSON_DEPTH: usize = 64;

struct JsonDecodeBudget {
    rem_nodes: usize,
    rem_bytes: usize,
}

impl JsonDecodeBudget {
    fn new(raw_len: usize) -> Self {
        Self {
            rem_nodes: raw_len.saturating_add(64),
            rem_bytes: raw_len.saturating_mul(2).saturating_add(4096),
        }
    }
    fn charge_node(&mut self) -> Result<(), MysqlError> {
        if self.rem_nodes == 0 {
            return Err(MysqlError::Protocol("json_binary node budget exceeded (DAG bomb rejected)".into()));
        }
        self.rem_nodes -= 1;
        Ok(())
    }
    fn charge_bytes(&mut self, n: usize) -> Result<(), MysqlError> {
        if n > self.rem_bytes {
            return Err(MysqlError::Protocol("json_binary byte budget exceeded (DAG bomb rejected)".into()));
        }
        self.rem_bytes -= n;
        Ok(())
    }
}

pub(crate) use crate::auth_crypto::crc32_ieee;

fn read_u16_le(buf: &[u8], off: usize) -> Result<u16, MysqlError> {
    if off.checked_add(2).is_none_or(|end| end > buf.len()) {
        return Err(MysqlError::Protocol("truncated json_binary u16".into()));
    }
    Ok(u16::from_le_bytes([buf[off], buf[off + 1]]))
}

fn read_u32_le(buf: &[u8], off: usize) -> Result<u32, MysqlError> {
    if off.checked_add(4).is_none_or(|end| end > buf.len()) {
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
    entries_end: usize,
    is_large: bool,
    depth: usize,
    budget: &mut JsonDecodeBudget,
) -> Result<Value, MysqlError> {
    budget.charge_node()?;
    let width = if is_large { 4 } else { 2 };
    if entry_off.checked_add(1 + width).is_none_or(|end| end > container.len()) {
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
            if target < entries_end || target >= container.len() {
                return Err(MysqlError::Protocol("json_binary value offset out of bounds".into()));
            }
            decode_standalone(vtype, &container[target..], depth + 1, budget)
        }
    }
}

fn decode_container(
    data: &[u8],
    is_object: bool,
    is_large: bool,
    depth: usize,
    budget: &mut JsonDecodeBudget,
) -> Result<Value, MysqlError> {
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
        let mut map = Map::with_capacity(count.min(budget.rem_nodes));
        for i in 0..count {
            let ko = hdr_end + i * key_entry_len;
            let k_off = if is_large { read_u32_le(slice, ko)? as usize } else { usize::from(read_u16_le(slice, ko)?) };
            let k_len = usize::from(read_u16_le(slice, ko + w)?);
            let k_end = k_off.checked_add(k_len).filter(|&e| k_off >= entries_end && e <= slice.len())
                .ok_or_else(|| MysqlError::Protocol("truncated json_binary key".into()))?;
            budget.charge_bytes(k_len)?;
            let key = std::str::from_utf8(&slice[k_off..k_end])
                .map_err(|_| MysqlError::Protocol("invalid UTF-8 in json_binary key".into()))?
                .to_string();
            let vo = val_entries_start + i * val_entry_len;
            map.insert(key, decode_value_entry(slice, vo, entries_end, is_large, depth, budget)?);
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
        let mut arr = Vec::with_capacity(count.min(budget.rem_nodes));
        for i in 0..count {
            arr.push(decode_value_entry(slice, hdr_end + i * val_entry_len, entries_end, is_large, depth, budget)?);
        }
        Ok(Value::Array(arr))
    }
}

fn decode_standalone(vtype: u8, data: &[u8], depth: usize, budget: &mut JsonDecodeBudget) -> Result<Value, MysqlError> {
    budget.charge_node()?;
    match vtype {
        0x00 => decode_container(data, true, false, depth, budget),
        0x01 => decode_container(data, true, true, depth, budget),
        0x02 => decode_container(data, false, false, depth, budget),
        0x03 => decode_container(data, false, true, depth, budget),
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
            let end = off.checked_add(len).filter(|&e| e <= data.len())
                .ok_or_else(|| MysqlError::Protocol("truncated json_binary string".into()))?;
            budget.charge_bytes(len)?;
            let s = std::str::from_utf8(&data[off..end])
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
            let end = off.checked_add(len).filter(|&e| e <= data.len())
                .ok_or_else(|| MysqlError::Protocol("truncated json_binary opaque payload".into()))?;
            budget.charge_bytes(len)?;
            let payload = &data[off..end];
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
    let mut budget = JsonDecodeBudget::new(raw.len());
    let val = decode_standalone(raw[0], &raw[1..], 0, &mut budget)?;
    serde_json::to_vec(&val).map_err(|e| MysqlError::Protocol(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::super::decimal_bin::decode_newdecimal_i128;
    use super::*;

    #[test]
    fn json_binary_rejects_backward_self_pointer_and_dag_bomb() {
        // Backward self-pointer: small JSON array with 2 entries both pointing to offset 0
        let self_ptr = [
            0x02u8, // small array type
            2, 0,   // count = 2
            10, 0,  // byte_size = 10
            0x02, 0, 0, // entry 0 -> offset 0 (< entries_end = 10)
            0x02, 0, 0, // entry 1 -> offset 0
        ];
        assert!(decode_mysql_json_binary(&self_ptr).is_err());

        // Forward DAG bomb: 20 nested small arrays where each array has 4 pointers to the next array (4^20 nodes)
        let levels = 20usize;
        let per_level = 4 + 4 * 3; // 4B hdr + 4 * 3B entries = 16B
        let leaf = [0x01u8, b'x']; // varlen=1, "x" (vtype 0x0C is in the value_entry)
        let total = levels * per_level + leaf.len();
        let mut dag = Vec::with_capacity(1 + total);
        dag.push(0x02); // small array
        for lvl in 0..levels {
            let rem = total - lvl * per_level;
            dag.extend_from_slice(&4u16.to_le_bytes());
            dag.extend_from_slice(&(rem as u16).to_le_bytes());
            let child_type = if lvl + 1 == levels { 0x0C } else { 0x02 };
            let child_off = per_level as u16; // >= entries_end (16)
            for _ in 0..4 {
                dag.push(child_type);
                dag.extend_from_slice(&child_off.to_le_bytes());
            }
        }
        dag.extend_from_slice(&leaf);
        let err = decode_mysql_json_binary(&dag).unwrap_err();
        assert!(err.to_string().contains("budget") || err.to_string().contains("DAG"));
    }

    #[test]
    fn newdecimal_direct_i128_matches_string_decoder() {
        let mut buf = [0u8; 5];
        let mut hi = 12345u32.to_be_bytes();
        hi[0] ^= 0x80;
        buf[..4].copy_from_slice(&hi);
        buf[4] = 67;
        let (mut o1, mut o2) = (0usize, 0usize);
        assert_eq!(decode_newdecimal_i128(&buf, &mut o1, 10, 2).unwrap(), Some(1_234_567));
        assert_eq!(decode_newdecimal_str(&buf, &mut o2, 10, 2).unwrap(), "12345.67");
        assert_eq!(o1, o2);
    }
}
