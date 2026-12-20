//! Pure Safe-Rust Schema-Driven Avro Binary Wire Codec (`formats::avro_wire`).
//!
//! Zero `apache-avro` and zero JSON DOM on the primitive/logical hot path: decodes Avro
//! zigzag/varint/fixed/union records directly into Arrow `ColumnBuilder`s with 1-bit `dlq_mask`
//! isolation, and encodes Arrow `ChangelogBatch`es straight to Avro binary.

use std::{borrow::Cow, collections::HashMap, fmt::Write as _, sync::Arc};
use arrow_array::{self as aa, Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use serde_json::Value;
use super::columnar::{ColumnBuilder, RowBatchBuilder};
use super::{extract_pk_key_bytes, scalar_parse as sp, EncodedMessage, StreamFormatCodec};
const MAX_AVRO_DEPTH: usize = 32;
const MAX_AVRO_ITEMS: usize = 1_000_000;

#[derive(Clone, Debug)]
enum AvroType {
    Null, Boolean, Int, Long, Float, Double, Bytes, String, Fixed(usize), Enum(Vec<String>),
    Date, Time(bool), Timestamp(TimeUnit), Uuid, Decimal { p: u8, s: i8, fixed: Option<usize> },
    Array(Box<AvroType>), Map(Box<AvroType>), Record(Vec<(String, AvroType)>),
    Nullable { null_idx: i32, val_idx: i32, inner: Box<AvroType> }, Union(Vec<AvroType>),
}
enum AvroAtom<'a> {
    Null, Bool(bool), I32(i32), I64(i64), F32(f32), F64(f64), Str(&'a str), Bytes(Cow<'a, [u8]>),
    Date(i32), TimeUs(i64), Ts(i64, TimeUnit), Dec(i128, u8, i8),
}
/// Pure Safe-Rust schema-driven Avro binary wire decoder & encoder.
#[derive(Clone, Debug)]
pub struct AvroWireCodec { schema_json: String, record_name: String, fields: Vec<(String, AvroType)>, arrow_schema: SchemaRef }
impl AvroWireCodec {
    pub fn from_schema_json(schema_json: &str) -> Result<Self, ConnectorError> {
        if schema_json.trim().is_empty() { return Err(inv("avro schema JSON must be non-empty")); }
        let val: Value = serde_json::from_str(schema_json).map_err(|e| inv(format!("invalid avro JSON: {e}")))?;
        let obj = val.as_object().ok_or_else(|| inv("avro top-level schema must be a JSON object"))?;
        if obj.get("type").and_then(Value::as_str) != Some("record") { return Err(inv("avro top-level schema must be type=record")); }
        let ns = obj.get("namespace").and_then(Value::as_str).unwrap_or("");
        let name = obj.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()).ok_or_else(|| inv("avro record missing 'name'"))?;
        let record_name = if ns.is_empty() || name.contains('.') { name.to_string() } else { format!("{ns}.{name}") };
        let fields = parse_record_fields(obj, ns, &mut HashMap::new())?;
        let af: Vec<Field> = fields.iter().map(|(n, t)| { let (dt, nu) = avro_to_arrow(t); Field::new(n.clone(), dt, nu) }).collect();
        Ok(Self { schema_json: schema_json.to_string(), record_name, fields, arrow_schema: Arc::new(Schema::new(af)) })
    }
    pub fn schema_json(&self) -> &str { &self.schema_json }
    pub fn record_name(&self) -> &str { &self.record_name }
    pub fn arrow_schema(&self) -> SchemaRef { Arc::clone(&self.arrow_schema) }
    pub fn default_arrow_schema(&self) -> Result<SchemaRef, ConnectorError> { Ok(self.arrow_schema()) }
    pub(crate) fn map_avro_to_target(&self, target: &SchemaRef) -> Vec<Option<usize>> { self.fields.iter().map(|(n, _)| target.index_of(n).ok()).collect() }

    pub(crate) fn decode_one_into(&self, raw: &[u8], map: &[Option<usize>], b: &mut RowBatchBuilder, sc: &mut Vec<u8>) {
        let (mut pos, mut dirty, mut bg) = (0usize, false, MAX_AVRO_ITEMS);
        for (fi, (_, ty)) in self.fields.iter().enumerate() {
            let ok = match map[fi] {
                Some(ci) => decode_to_col(raw, &mut pos, ty, &mut b.cols[ci], sc, &mut bg),
                None => { sc.clear(); decode_to_json(raw, &mut pos, ty, sc, 0, &mut bg) }
            };
            if !ok { dirty = true; break; }
        }
        b.pad_current_row(dirty || pos != raw.len());
    }
    pub fn decode_records(&self, records: &[(&[u8], i64)], target: &SchemaRef, pid: u32, tid: u32, eid: u64) -> Result<ChangelogBatch, ConnectorError> {
        let eff = if target.fields().is_empty() { &self.arrow_schema } else { target };
        let (map, mut b, mut kinds, mut sc, mut max_ts) = (self.map_avro_to_target(eff), RowBatchBuilder::new(eff, records.len())?, Vec::with_capacity(records.len()), Vec::with_capacity(128), 0i64);
        for &(raw, ts) in records { max_ts = max_ts.max(ts); self.decode_one_into(raw, &map, &mut b, &mut sc); kinds.push(RowKind::Insert as u8); }
        b.finish(pid, tid, eid, max_ts, None, Some(kinds))
    }
    pub fn encode_batch(&self, batch: &ChangelogBatch, pk: &[String]) -> Result<Vec<EncodedMessage>, ConnectorError> { self.encode_batch_with_prefix(batch, pk, &[]) }
    pub(crate) fn encode_batch_with_prefix(&self, batch: &ChangelogBatch, pk: &[String], prefix: &[u8]) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let (rb, schema) = (&batch.batch.payload, batch.batch.payload.schema());
        let pk_idx: Vec<usize> = pk.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        let col_map: Vec<Option<usize>> = self.fields.iter().map(|(n, _)| schema.index_of(n).ok()).collect();
        let mut out = Vec::with_capacity(rb.num_rows());
        for row in 0..rb.num_rows() {
            if !batch.batch.is_row_valid(row) { continue; }
            let key = extract_pk_key_bytes(rb, &pk_idx, row)?;
            let mut buf = Vec::with_capacity(prefix.len() + self.fields.len() * 12);
            buf.extend_from_slice(prefix);
            for (fi, (fname, ty)) in self.fields.iter().enumerate() {
                match col_map[fi] {
                    Some(ci) => encode_arrow(&mut buf, rb.column(ci).as_ref(), row, ty, fname)?,
                    None => match ty {
                        AvroType::Nullable { null_idx, .. } => write_zz(&mut buf, i64::from(*null_idx)),
                        AvroType::Null => {}
                        _ => return Err(inv(format!("missing Arrow column '{fname}' for Avro encode"))),
                    },
                }
            }
            out.push(EncodedMessage { key, value: Some(buf), timestamp_ms: Some(batch.batch.envelope.watermark_ts) });
        }
        Ok(out)
    }
}
impl StreamFormatCodec for AvroWireCodec {
    fn name(&self) -> &'static str { "avro" }
    fn decode_batch(&self, r: &[(&[u8], i64)], t: &SchemaRef, pid: u32, tid: u32, eid: u64) -> Result<ChangelogBatch, ConnectorError> { self.decode_records(r, t, pid, tid, eid) }
    fn encode_batch(&self, b: &ChangelogBatch, pk: &[String]) -> Result<Vec<EncodedMessage>, ConnectorError> { AvroWireCodec::encode_batch(self, b, pk) }
}
fn inv(m: impl Into<String>) -> ConnectorError { ConnectorError::InvalidInput(m.into()) }
fn mm(n: &str) -> ConnectorError { inv(format!("Arrow type/value mismatch for Avro field '{n}'")) }

fn parse_record_fields(obj: &serde_json::Map<String, Value>, ns: &str, named: &mut HashMap<String, AvroType>) -> Result<Vec<(String, AvroType)>, ConnectorError> {
    obj.get("fields").and_then(Value::as_array).ok_or_else(|| inv("avro record missing 'fields'"))?.iter().map(|it| {
        let fo = it.as_object().ok_or_else(|| inv("avro field must be object"))?;
        let n = fo.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()).ok_or_else(|| inv("avro field missing 'name'"))?;
        Ok((n.to_string(), parse_avro_type(fo.get("type").ok_or_else(|| inv(format!("avro field '{n}' missing 'type'")))?, ns, named)?))
    }).collect()
}

fn parse_avro_type(v: &Value, ns: &str, named: &mut HashMap<String, AvroType>) -> Result<AvroType, ConnectorError> {
    match v {
        Value::String(s) => match s.as_str() {
            "null" => Ok(AvroType::Null), "boolean" => Ok(AvroType::Boolean), "int" => Ok(AvroType::Int), "long" => Ok(AvroType::Long),
            "float" => Ok(AvroType::Float), "double" => Ok(AvroType::Double), "bytes" => Ok(AvroType::Bytes), "string" => Ok(AvroType::String),
            o => named.get(o).or_else(|| (!ns.is_empty()).then(|| named.get(&format!("{ns}.{o}"))).flatten()).cloned().ok_or_else(|| inv(format!("unknown avro type '{o}'"))),
        },
        Value::Array(items) => {
            if items.is_empty() { return Err(inv("empty avro union")); }
            let mut br: Vec<AvroType> = items.iter().map(|it| parse_avro_type(it, ns, named)).collect::<Result<_, _>>()?;
            if br.len() == 2 && matches!(br[0], AvroType::Null) != matches!(br[1], AvroType::Null) {
                let (ni, vi, inner) = if matches!(br[0], AvroType::Null) { (0, 1, br.remove(1)) } else { (1, 0, br.remove(0)) };
                return Ok(AvroType::Nullable { null_idx: ni, val_idx: vi, inner: Box::new(inner) });
            }
            Ok(AvroType::Union(br))
        }
        Value::Object(obj) => {
            let tval = obj.get("type").ok_or_else(|| inv("avro type object missing 'type'"))?;
            let Some(tn) = tval.as_str() else { return parse_avro_type(tval, ns, named); };
            let (log, cns) = (obj.get("logicalType").and_then(Value::as_str), obj.get("namespace").and_then(Value::as_str).unwrap_or(ns));
            let fsz = || obj.get("size").and_then(Value::as_u64).filter(|&s| s > 0).map(|s| s as usize).ok_or_else(|| inv("avro fixed missing positive 'size'"));
            let dec = |fixed: Option<usize>| -> Result<AvroType, ConnectorError> {
                let (p, s) = (obj.get("precision").and_then(Value::as_u64).ok_or_else(|| inv("avro decimal missing 'precision'"))?, obj.get("scale").and_then(Value::as_u64).unwrap_or(0));
                if p == 0 || p > 38 || s > p { return Err(inv(format!("invalid avro decimal({p},{s})"))); }
                Ok(AvroType::Decimal { p: p as u8, s: s as i8, fixed })
            };
            let ty = match (tn, log) {
                ("int", Some("date")) => AvroType::Date, ("int", Some("time-millis")) => AvroType::Time(true), ("long", Some("time-micros")) => AvroType::Time(false),
                ("string", Some("uuid")) => AvroType::Uuid, ("long", Some("timestamp-millis")) => AvroType::Timestamp(TimeUnit::Millisecond),
                ("long", Some("timestamp-micros")) => AvroType::Timestamp(TimeUnit::Microsecond),
                ("bytes", Some("decimal")) => dec(None)?, ("fixed", Some("decimal")) => dec(Some(fsz()?))?, ("fixed", _) => AvroType::Fixed(fsz()?),
                ("enum", _) => {
                    let syms: Vec<String> = obj.get("symbols").and_then(Value::as_array).ok_or_else(|| inv("avro enum missing 'symbols'"))?
                        .iter().map(|s| s.as_str().map(str::to_string).ok_or_else(|| inv("avro enum symbol must be string"))).collect::<Result<_, _>>()?;
                    if syms.is_empty() { return Err(inv("avro enum has empty symbols")); }
                    AvroType::Enum(syms)
                }
                ("array", _) => AvroType::Array(Box::new(parse_avro_type(obj.get("items").ok_or_else(|| inv("avro array missing 'items'"))?, cns, named)?)),
                ("map", _) => AvroType::Map(Box::new(parse_avro_type(obj.get("values").ok_or_else(|| inv("avro map missing 'values'"))?, cns, named)?)),
                ("record", _) => AvroType::Record(parse_record_fields(obj, cns, named)?),
                (prim, _) => parse_avro_type(&Value::String(prim.to_string()), cns, named)?,
            };
            if let Some(n) = obj.get("name").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                named.insert(n.to_string(), ty.clone());
                if !cns.is_empty() && !n.contains('.') { named.insert(format!("{cns}.{n}"), ty.clone()); }
            }
            Ok(ty)
        }
        _ => Err(inv("invalid avro type definition")),
    }
}

fn avro_to_arrow(ty: &AvroType) -> (DataType, bool) {
    match ty {
        AvroType::Nullable { inner, .. } => (avro_to_arrow(inner).0, true), AvroType::Null => (DataType::Utf8View, true),
        AvroType::Boolean => (DataType::Boolean, false), AvroType::Int => (DataType::Int32, false), AvroType::Long => (DataType::Int64, false),
        AvroType::Float => (DataType::Float32, false), AvroType::Double => (DataType::Float64, false), AvroType::Bytes | AvroType::Fixed(_) => (DataType::BinaryView, false),
        AvroType::Date => (DataType::Date32, false), AvroType::Time(_) => (DataType::Time64(TimeUnit::Microsecond), false),
        AvroType::Timestamp(u) => (DataType::Timestamp(*u, Some(Arc::from("UTC"))), false), AvroType::Decimal { p, s, .. } => (DataType::Decimal128(*p, *s), false),
        _ => (DataType::Utf8View, matches!(ty, AvroType::Union(_))),
    }
}
#[inline] fn read_zz_i64(buf: &[u8], pos: &mut usize) -> Option<i64> {
    let (mut u, mut sh) = (0u64, 0u32);
    for i in 0..10 {
        let b = *buf.get(*pos)?; *pos += 1; if i == 9 && b > 1 { return None; }
        u |= u64::from(b & 0x7F) << sh; if (b & 0x80) == 0 { return Some(((u >> 1) as i64) ^ -((u & 1) as i64)); } sh += 7;
    }
    None
}
#[inline] fn read_zz_i32(b: &[u8], p: &mut usize) -> Option<i32> { i32::try_from(read_zz_i64(b, p)?).ok() }
#[inline] fn write_zz(out: &mut Vec<u8>, v: i64) { let mut u = ((v << 1) ^ (v >> 63)) as u64; while u >= 0x80 { out.push(((u as u8) & 0x7F) | 0x80); u >>= 7; } out.push(u as u8); }
#[inline] fn write_len(out: &mut Vec<u8>, s: &[u8]) { write_zz(out, s.len() as i64); out.extend_from_slice(s); }
#[inline] fn take<'a>(b: &'a [u8], p: &mut usize, n: usize) -> Option<&'a [u8]> { let e = p.checked_add(n)?; let s = b.get(*p..e)?; *p = e; Some(s) }
#[inline] fn take_bytes<'a>(b: &'a [u8], p: &mut usize) -> Option<&'a [u8]> { let n = usize::try_from(read_zz_i64(b, p)?).ok()?; take(b, p, n) }
fn decode_be_dec(bytes: &[u8], precision: u8) -> Option<i128> {
    let sign = if (*bytes.first()? & 0x80) != 0 { 0xFFu8 } else { 0x00u8 };
    if bytes.len() > 16 { let c = bytes.len() - 16; if bytes[..c].iter().any(|&b| b != sign) || ((bytes[c] & 0x80 != 0) != (sign == 0xFF)) { return None; } }
    let (mut arr, n) = ([sign; 16], bytes.len().min(16)); arr[16 - n..].copy_from_slice(&bytes[bytes.len() - n..]);
    let val = i128::from_be_bytes(arr); (val.unsigned_abs() < 10u128.pow(u32::from(precision))).then_some(val)
}
fn encode_be_dec(val: i128, fixed: Option<usize>, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    let (raw, sign) = (val.to_be_bytes(), if val < 0 { 0xFFu8 } else { 0x00u8 });
    if let Some(n) = fixed {
        if n >= 16 { out.resize(out.len() + n - 16, sign); out.extend_from_slice(&raw); } else {
            let c = 16 - n;
            if raw[..c].iter().any(|&b| b != sign) || ((raw[c] & 0x80 != 0) != (sign == 0xFF)) { return Err(inv(format!("decimal {val} overflows fixed({n})"))); }
            out.extend_from_slice(&raw[c..]);
        }
    } else {
        let mut st = 0; while st + 1 < 16 && raw[st] == sign && ((raw[st + 1] & 0x80 != 0) == (sign == 0xFF)) { st += 1; }
        write_len(out, &raw[st..]);
    }
    Ok(())
}

fn decode_atom<'a>(b: &'a [u8], p: &mut usize, ty: &'a AvroType) -> Option<AvroAtom<'a>> {
    Some(match ty {
        AvroType::Null => AvroAtom::Null,
        AvroType::Boolean => { let &v = b.get(*p)?; if v > 1 { return None; } *p += 1; AvroAtom::Bool(v == 1) }
        AvroType::Int => AvroAtom::I32(read_zz_i32(b, p)?), AvroType::Long => AvroAtom::I64(read_zz_i64(b, p)?),
        AvroType::Float => AvroAtom::F32(f32::from_le_bytes(take(b, p, 4)?.try_into().ok()?)),
        AvroType::Double => AvroAtom::F64(f64::from_le_bytes(take(b, p, 8)?.try_into().ok()?)),
        AvroType::Bytes => AvroAtom::Bytes(Cow::Borrowed(take_bytes(b, p)?)), AvroType::Fixed(n) => AvroAtom::Bytes(Cow::Borrowed(take(b, p, *n)?)),
        AvroType::String => AvroAtom::Str(std::str::from_utf8(take_bytes(b, p)?).ok()?),
        AvroType::Uuid => {
            let s = std::str::from_utf8(take_bytes(b, p)?).ok()?; let u = s.as_bytes();
            let ok = u.len() == 36 && u[8] == b'-' && u[13] == b'-' && u[18] == b'-' && u[23] == b'-' && u.iter().enumerate().all(|(i, &c)| matches!(i, 8 | 13 | 18 | 23) || c.is_ascii_hexdigit());
            ok.then_some(AvroAtom::Str(s))?
        }
        AvroType::Enum(syms) => AvroAtom::Str(syms.get(usize::try_from(read_zz_i32(b, p)?).ok()?)?.as_str()),
        AvroType::Date => AvroAtom::Date(read_zz_i32(b, p)?),
        AvroType::Time(true) => { let m = read_zz_i32(b, p)?; (0..86_400_000).contains(&m).then_some(AvroAtom::TimeUs(i64::from(m) * 1_000))? }
        AvroType::Time(false) => { let u = read_zz_i64(b, p)?; (0..86_400_000_000).contains(&u).then_some(AvroAtom::TimeUs(u))? }
        AvroType::Timestamp(u) => AvroAtom::Ts(read_zz_i64(b, p)?, *u),
        AvroType::Decimal { p: prec, s, fixed } => AvroAtom::Dec(decode_be_dec(match fixed { Some(n) => take(b, p, *n)?, None => take_bytes(b, p)? }, *prec)?, *prec, *s),
        _ => return None,
    })
}
fn append_atom(col: &mut ColumnBuilder, atom: AvroAtom<'_>) -> bool {
    match (atom, col) {
        (AvroAtom::Null, c) => { c.append_null(); true } (AvroAtom::Bool(v), c) => c.append_bool(v),
        (AvroAtom::I32(v), ColumnBuilder::I32(b)) => { b.append_value(v); true } (AvroAtom::I32(v), ColumnBuilder::I64(b)) => { b.append_value(i64::from(v)); true }
        (AvroAtom::I64(v), ColumnBuilder::I64(b)) => { b.append_value(v); true } (AvroAtom::I64(v), ColumnBuilder::I32(b)) => i32::try_from(v).ok().is_some_and(|x| { b.append_value(x); true }),
        (AvroAtom::F32(v), ColumnBuilder::F32(b)) => { b.append_value(v); true }
        (AvroAtom::F32(v), ColumnBuilder::F64(b)) => { b.append_value(f64::from(v)); true } (AvroAtom::F64(v), ColumnBuilder::F64(b)) => { b.append_value(v); true }
        (AvroAtom::Str(s), c) => c.append_str(s), (AvroAtom::Bytes(s), c) => c.append_bytes(&s),
        (AvroAtom::Date(d), ColumnBuilder::Date32(b)) => { b.append_value(d); true } (AvroAtom::TimeUs(u), ColumnBuilder::Time64Us(b)) => { b.append_value(u); true }
        (AvroAtom::Ts(v, su), ColumnBuilder::Timestamp { unit, values, .. }) => match (su, *unit) {
            (a, b) if a == b => Some(v), (TimeUnit::Millisecond, TimeUnit::Microsecond) | (TimeUnit::Microsecond, TimeUnit::Nanosecond) => v.checked_mul(1_000),
            (TimeUnit::Millisecond, TimeUnit::Nanosecond) => v.checked_mul(1_000_000), (TimeUnit::Millisecond, TimeUnit::Second) | (TimeUnit::Microsecond, TimeUnit::Millisecond) => Some(v.div_euclid(1_000)),
            (TimeUnit::Microsecond, TimeUnit::Second) => Some(v.div_euclid(1_000_000)), _ => None,
        }.is_some_and(|t| { values.push(Some(t)); true }),
        (AvroAtom::Dec(v, p, s), ColumnBuilder::Decimal { builder, precision, scale }) if *scale == s && *precision >= p => { builder.append_value(v); true }
        (AvroAtom::Dec(v, _, s), ColumnBuilder::Utf8View(b)) => { b.append_value(sp::format_decimal128(v, s)); true } _ => false,
    }
}
fn write_atom_json(out: &mut Vec<u8>, atom: AvroAtom<'_>) {
    let mut t = String::new();
    match atom {
        AvroAtom::Null => out.extend_from_slice(b"null"), AvroAtom::Bool(v) => out.extend_from_slice(if v { b"true" } else { b"false" }),
        AvroAtom::I32(v) => { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); }
        AvroAtom::I64(v) => { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); }
        AvroAtom::F32(v) => if v.is_finite() { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); } else { out.extend_from_slice(b"null"); },
        AvroAtom::F64(v) => if v.is_finite() { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); } else { out.extend_from_slice(b"null"); },
        AvroAtom::Str(s) => sp::write_json_escaped_str(out, s), AvroAtom::Bytes(b) => sp::write_json_escaped_str(out, &sp::format_binary_hex(&b)),
        AvroAtom::Date(d) => sp::write_json_escaped_str(out, &sp::format_date32(d)), AvroAtom::TimeUs(u) => sp::write_json_escaped_str(out, &sp::format_time64_us(u)),
        AvroAtom::Ts(v, u) => sp::write_json_escaped_str(out, &sp::format_timestamp(v, u, true)), AvroAtom::Dec(v, _, s) => sp::write_json_escaped_str(out, &sp::format_decimal128(v, s)),
    }
}
fn decode_to_col(b: &[u8], p: &mut usize, ty: &AvroType, col: &mut ColumnBuilder, sc: &mut Vec<u8>, bg: &mut usize) -> bool {
    match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => match read_zz_i32(b, p) {
            Some(x) if x == *null_idx => { col.append_null(); true } Some(x) if x == *val_idx => decode_to_col(b, p, inner, col, sc, bg), _ => false,
        },
        AvroType::Array(_) | AvroType::Map(_) | AvroType::Record(_) | AvroType::Union(_) => { sc.clear(); decode_to_json(b, p, ty, sc, 0, bg) && std::str::from_utf8(sc).ok().is_some_and(|s| col.append_str(s)) }
        other => decode_atom(b, p, other).is_some_and(|a| append_atom(col, a)),
    }
}
fn decode_to_json(b: &[u8], p: &mut usize, ty: &AvroType, out: &mut Vec<u8>, d: usize, bg: &mut usize) -> bool {
    if d > MAX_AVRO_DEPTH { return false; }
    match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => match read_zz_i32(b, p) {
            Some(x) if x == *null_idx => { out.extend_from_slice(b"null"); true } Some(x) if x == *val_idx => decode_to_json(b, p, inner, out, d + 1, bg), _ => false,
        },
        AvroType::Union(br) => read_zz_i32(b, p).and_then(|i| usize::try_from(i).ok()).and_then(|u| br.get(u)).is_some_and(|t| decode_to_json(b, p, t, out, d + 1, bg)),
        AvroType::Array(el) => decode_blocks(b, p, bg, out, b'[', b']', |b, p, o, bg| decode_to_json(b, p, el, o, d + 1, bg)),
        AvroType::Map(vt) => decode_blocks(b, p, bg, out, b'{', b'}', |b, p, o, bg| {
            let Some(k) = take_bytes(b, p).and_then(|s| std::str::from_utf8(s).ok()) else { return false; };
            sp::write_json_escaped_str(o, k); o.push(b':'); decode_to_json(b, p, vt, o, d + 1, bg)
        }),
        AvroType::Record(fs) => {
            out.push(b'{');
            for (i, (n, t)) in fs.iter().enumerate() { if i > 0 { out.push(b','); } sp::write_json_escaped_str(out, n); out.push(b':'); if !decode_to_json(b, p, t, out, d + 1, bg) { return false; } }
            out.push(b'}'); true
        }
        other => decode_atom(b, p, other).is_some_and(|a| { write_atom_json(out, a); true }),
    }
}
fn decode_blocks(b: &[u8], p: &mut usize, bg: &mut usize, out: &mut Vec<u8>, open: u8, close: u8, mut f: impl FnMut(&[u8], &mut usize, &mut Vec<u8>, &mut usize) -> bool) -> bool {
    out.push(open); let mut first = true;
    loop {
        let Some(c) = read_zz_i64(b, p) else { return false; }; if c == 0 { break; }
        let n = if c < 0 { if read_zz_i64(b, p).is_none_or(|s| s < 0) { return false; } let Some(u) = c.checked_neg().and_then(|v| usize::try_from(v).ok()) else { return false; }; u }
            else { let Some(u) = usize::try_from(c).ok() else { return false; }; u };
        if n > *bg { return false; } *bg -= n;
        for _ in 0..n { if !first { out.push(b','); } first = false; if !f(b, p, out, bg) { return false; } }
    }
    out.push(close); true
}
fn write_atom(out: &mut Vec<u8>, atom: AvroAtom<'_>, ty: &AvroType, n: &str) -> Result<(), ConnectorError> {
    match (atom, ty) {
        (AvroAtom::Null, _) => {} (AvroAtom::Bool(v), _) => out.push(u8::from(v)),
        (AvroAtom::I32(v), _) => write_zz(out, i64::from(v)), (AvroAtom::I64(v), _) => write_zz(out, v),
        (AvroAtom::F32(v), _) => out.extend_from_slice(&v.to_le_bytes()), (AvroAtom::F64(v), _) => out.extend_from_slice(&v.to_le_bytes()),
        (AvroAtom::Bytes(b), AvroType::Fixed(sz)) => { if b.len() != *sz { return Err(mm(n)); } out.extend_from_slice(&b); }
        (AvroAtom::Bytes(b), _) => write_len(out, &b),
        (AvroAtom::Str(s), AvroType::Enum(syms)) => write_zz(out, syms.iter().position(|x| x == s).ok_or_else(|| mm(n))? as i64),
        (AvroAtom::Str(s), _) => write_len(out, s.as_bytes()), (AvroAtom::Date(d), _) => write_zz(out, i64::from(d)),
        (AvroAtom::TimeUs(u), AvroType::Time(ms)) => write_zz(out, if *ms { u / 1_000 } else { u }),
        (AvroAtom::Ts(v, _), _) => write_zz(out, v), (AvroAtom::Dec(v, _, _), AvroType::Decimal { fixed, .. }) => encode_be_dec(v, *fixed, out)?,
        _ => return Err(mm(n)),
    }
    Ok(())
}

fn encode_arrow(out: &mut Vec<u8>, a: &dyn Array, r: usize, ty: &AvroType, n: &str) -> Result<(), ConnectorError> {
    if let AvroType::Nullable { null_idx, val_idx, inner } = ty {
        if a.is_null(r) { write_zz(out, i64::from(*null_idx)); return Ok(()); }
        write_zz(out, i64::from(*val_idx)); return encode_arrow(out, a, r, inner, n);
    }
    if matches!(ty, AvroType::Null) { return Ok(()); }
    if a.is_null(r) { return Err(inv(format!("null value for non-nullable Avro field '{n}'"))); }
    let e = || mm(n);
    let r_i32 = || a.as_any().downcast_ref::<aa::Int32Array>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::Int16Array>().map(|x| i32::from(x.value(r)))).or_else(|| a.as_any().downcast_ref::<aa::Int8Array>().map(|x| i32::from(x.value(r))));
    let r_str = || a.as_any().downcast_ref::<aa::StringViewArray>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::StringArray>().map(|x| x.value(r))).or_else(|| a.as_any().downcast_ref::<aa::LargeStringArray>().map(|x| x.value(r)));
    let r_bin = || a.as_any().downcast_ref::<aa::BinaryViewArray>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::BinaryArray>().map(|x| x.value(r))).or_else(|| a.as_any().downcast_ref::<aa::LargeBinaryArray>().map(|x| x.value(r)));
    let atom = match ty {
        AvroType::Boolean => AvroAtom::Bool(a.as_any().downcast_ref::<aa::BooleanArray>().ok_or_else(e)?.value(r)),
        AvroType::Int => AvroAtom::I32(r_i32().ok_or_else(e)?), AvroType::Long => AvroAtom::I64(a.as_any().downcast_ref::<aa::Int64Array>().map(|x| x.value(r)).or_else(|| r_i32().map(i64::from)).ok_or_else(e)?),
        AvroType::Float => AvroAtom::F32(a.as_any().downcast_ref::<aa::Float32Array>().ok_or_else(e)?.value(r)),
        AvroType::Double => AvroAtom::F64(a.as_any().downcast_ref::<aa::Float64Array>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::Float32Array>().map(|x| f64::from(x.value(r)))).ok_or_else(e)?),
        AvroType::Bytes | AvroType::Fixed(_) => AvroAtom::Bytes(Cow::Borrowed(r_bin().ok_or_else(e)?)),
        AvroType::String | AvroType::Uuid | AvroType::Enum(_) => AvroAtom::Str(r_str().ok_or_else(e)?),
        AvroType::Date => AvroAtom::Date(a.as_any().downcast_ref::<aa::Date32Array>().ok_or_else(e)?.value(r)),
        AvroType::Time(_) => AvroAtom::TimeUs(a.as_any().downcast_ref::<aa::Time64MicrosecondArray>().ok_or_else(e)?.value(r)),
        AvroType::Timestamp(u) => AvroAtom::Ts(match u {
            TimeUnit::Millisecond => a.as_any().downcast_ref::<aa::TimestampMillisecondArray>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::TimestampMicrosecondArray>().map(|x| x.value(r).div_euclid(1_000))),
            _ => a.as_any().downcast_ref::<aa::TimestampMicrosecondArray>().map(|x| x.value(r)).or_else(|| a.as_any().downcast_ref::<aa::TimestampMillisecondArray>().map(|x| x.value(r) * 1_000)),
        }.ok_or_else(e)?, *u),
        AvroType::Decimal { p, s, .. } => AvroAtom::Dec(a.as_any().downcast_ref::<aa::Decimal128Array>().ok_or_else(e)?.value(r), *p, *s),
        _ => return encode_json(out, &serde_json::from_str::<Value>(r_str().ok_or_else(e)?).map_err(|er| inv(format!("invalid JSON for Avro '{n}': {er}")))?, ty, n),
    };
    write_atom(out, atom, ty, n)
}

fn encode_json(out: &mut Vec<u8>, v: &Value, ty: &AvroType, n: &str) -> Result<(), ConnectorError> {
    let e = || mm(n);
    let atom = match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => return if v.is_null() { write_zz(out, i64::from(*null_idx)); Ok(()) } else { write_zz(out, i64::from(*val_idx)); encode_json(out, v, inner, n) },
        AvroType::Null => AvroAtom::Null, AvroType::Boolean => AvroAtom::Bool(v.as_bool().ok_or_else(e)?),
        AvroType::Int => AvroAtom::I32(i32::try_from(v.as_i64().ok_or_else(e)?).map_err(|_| e())?), AvroType::Long => AvroAtom::I64(v.as_i64().ok_or_else(e)?),
        AvroType::Float => AvroAtom::F32(v.as_f64().ok_or_else(e)? as f32), AvroType::Double => AvroAtom::F64(v.as_f64().ok_or_else(e)?),
        AvroType::String | AvroType::Uuid | AvroType::Enum(_) => AvroAtom::Str(v.as_str().ok_or_else(e)?),
        AvroType::Bytes | AvroType::Fixed(_) => AvroAtom::Bytes(Cow::Owned(sp::parse_binary_text(v.as_str().ok_or_else(e)?).ok_or_else(e)?)),
        AvroType::Date => AvroAtom::Date(v.as_i64().and_then(|x| i32::try_from(x).ok()).or_else(|| v.as_str().and_then(sp::parse_date32)).ok_or_else(e)?),
        AvroType::Time(ms) => AvroAtom::TimeUs(v.as_i64().map(|x| if *ms { x * 1_000 } else { x }).or_else(|| v.as_str().and_then(sp::parse_time64_us)).ok_or_else(e)?),
        AvroType::Timestamp(u) => AvroAtom::Ts(v.as_i64().or_else(|| v.as_str().and_then(|s| sp::parse_timestamp(s, *u))).ok_or_else(e)?, *u),
        AvroType::Decimal { p, s, .. } => { let t = v.as_str().map(str::to_string).or_else(|| v.as_f64().map(|f| f.to_string())).ok_or_else(e)?; AvroAtom::Dec(sp::parse_decimal128(&t, *p, *s).ok_or_else(e)?, *p, *s) }
        AvroType::Array(el) => { let it = v.as_array().ok_or_else(e)?; if !it.is_empty() { write_zz(out, it.len() as i64); for x in it { encode_json(out, x, el, n)?; } } write_zz(out, 0); return Ok(()); }
        AvroType::Map(vt) => { let o = v.as_object().ok_or_else(e)?; if !o.is_empty() { write_zz(out, o.len() as i64); for (k, val) in o { write_len(out, k.as_bytes()); encode_json(out, val, vt, k)?; } } write_zz(out, 0); return Ok(()); }
        AvroType::Record(fs) => { let o = v.as_object().ok_or_else(e)?; for (fnm, ft) in fs { encode_json(out, o.get(fnm).unwrap_or(&Value::Null), ft, fnm)?; } return Ok(()); }
        AvroType::Union(br) => {
            for (idx, t) in br.iter().enumerate() {
                let mut pr = Vec::new();
                if (v.is_null() && matches!(t, AvroType::Null)) || (!v.is_null() && !matches!(t, AvroType::Null) && encode_json(&mut pr, v, t, n).is_ok()) {
                    write_zz(out, idx as i64); out.extend_from_slice(&pr); return Ok(());
                }
            }
            return Err(e());
        }
    };
    write_atom(out, atom, ty, n)
}
