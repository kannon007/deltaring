//! Pure Safe-Rust Schema-Driven Avro Binary Wire Codec (`formats::avro_wire`).
//!
//! Zero `apache-avro` and zero JSON DOM on the primitive/logical hot path: decodes Avro
//! zigzag/varint/fixed/union records directly into Arrow `ColumnBuilder`s with 1-bit `dlq_mask`
//! isolation, and encodes Arrow `ChangelogBatch`es straight to Avro binary.

use std::{borrow::Cow, collections::HashMap, fmt::Write as _, sync::Arc};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use serde_json::Value;
use super::avro_encode::encode_arrow;
use super::columnar::{ColumnBuilder, RowBatchBuilder};
use super::{extract_pk_key_bytes, scalar_parse as sp, EncodedMessage, StreamFormatCodec};
const MAX_AVRO_DEPTH: usize = 32;
const MAX_AVRO_ITEMS: usize = 1_000_000;
const MAX_AVRO_JSON_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug)]
pub(super) enum AvroType {
    Null, Boolean, Int, Long, Float, Double, Bytes, String, Fixed(usize), Enum(Vec<String>),
    Date, Time(bool), Timestamp(TimeUnit), Uuid, Decimal { p: u8, s: i8, fixed: Option<usize> },
    Array(Box<AvroType>), Map(Box<AvroType>), Record(Vec<(String, AvroType)>),
    Nullable { null_idx: i32, val_idx: i32, inner: Box<AvroType> }, Union(Vec<AvroType>),
}
pub(super) enum AvroAtom<'a> {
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
                None => skip_avro_value(raw, &mut pos, ty, 0, &mut bg),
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
pub(super) fn inv(m: impl Into<String>) -> ConnectorError { ConnectorError::InvalidInput(m.into()) }
pub(super) fn mm(n: &str) -> ConnectorError { inv(format!("Arrow type/value mismatch for Avro field '{n}'")) }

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
#[inline] pub(super) fn write_zz(out: &mut Vec<u8>, v: i64) { let mut u = ((v << 1) ^ (v >> 63)) as u64; while u >= 0x80 { out.push(((u as u8) & 0x7F) | 0x80); u >>= 7; } out.push(u as u8); }
#[inline] pub(super) fn write_len(out: &mut Vec<u8>, s: &[u8]) { write_zz(out, s.len() as i64); out.extend_from_slice(s); }
#[inline] fn take<'a>(b: &'a [u8], p: &mut usize, n: usize) -> Option<&'a [u8]> { let e = p.checked_add(n)?; let s = b.get(*p..e)?; *p = e; Some(s) }
#[inline] fn take_bytes<'a>(b: &'a [u8], p: &mut usize) -> Option<&'a [u8]> { let n = usize::try_from(read_zz_i64(b, p)?).ok()?; take(b, p, n) }
fn decode_be_dec(bytes: &[u8], precision: u8) -> Option<i128> {
    let sign = if (*bytes.first()? & 0x80) != 0 { 0xFFu8 } else { 0x00u8 };
    if bytes.len() > 16 { let c = bytes.len() - 16; if bytes[..c].iter().any(|&b| b != sign) || ((bytes[c] & 0x80 != 0) != (sign == 0xFF)) { return None; } }
    let (mut arr, n) = ([sign; 16], bytes.len().min(16)); arr[16 - n..].copy_from_slice(&bytes[bytes.len() - n..]);
    let val = i128::from_be_bytes(arr); (val.unsigned_abs() < 10u128.pow(u32::from(precision))).then_some(val)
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
fn write_atom_json(out: &mut Vec<u8>, atom: AvroAtom<'_>) -> bool {
    let mut t = String::new();
    match atom {
        AvroAtom::Null => out.extend_from_slice(b"null"),
        AvroAtom::Bool(v) => out.extend_from_slice(if v { b"true" } else { b"false" }),
        AvroAtom::I32(v) => { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); }
        AvroAtom::I64(v) => { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); }
        AvroAtom::F32(v) => if v.is_finite() { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); } else { out.extend_from_slice(b"null"); },
        AvroAtom::F64(v) => if v.is_finite() { let _ = write!(&mut t, "{v}"); out.extend_from_slice(t.as_bytes()); } else { out.extend_from_slice(b"null"); },
        AvroAtom::Str(s) => {
            if out.len().saturating_add(s.len()).saturating_add(2) > MAX_AVRO_JSON_BYTES { return false; }
            sp::write_json_escaped_str(out, s);
        }
        AvroAtom::Bytes(b) => {
            if out.len().saturating_add(b.len().saturating_mul(2)).saturating_add(2) > MAX_AVRO_JSON_BYTES { return false; }
            sp::write_json_escaped_str(out, &sp::format_binary_hex(&b));
        }
        AvroAtom::Date(d) => sp::write_json_escaped_str(out, &sp::format_date32(d)),
        AvroAtom::TimeUs(u) => sp::write_json_escaped_str(out, &sp::format_time64_us(u)),
        AvroAtom::Ts(v, u) => sp::write_json_escaped_str(out, &sp::format_timestamp(v, u, true)),
        AvroAtom::Dec(v, _, s) => sp::write_json_escaped_str(out, &sp::format_decimal128(v, s)),
    }
    out.len() <= MAX_AVRO_JSON_BYTES
}
fn decode_to_col(b: &[u8], p: &mut usize, ty: &AvroType, col: &mut ColumnBuilder, sc: &mut Vec<u8>, bg: &mut usize) -> bool {
    match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => match read_zz_i32(b, p) {
            Some(x) if x == *null_idx => { col.append_null(); true }
            Some(x) if x == *val_idx => decode_to_col(b, p, inner, col, sc, bg),
            _ => false,
        },
        AvroType::Union(br) => {
            let Some(branch) = read_zz_i32(b, p).and_then(|i| usize::try_from(i).ok()).and_then(|u| br.get(u)) else { return false; };
            if matches!(branch, AvroType::Null) { col.append_null(); return true; }
            sc.clear();
            decode_to_json(b, p, branch, sc, 1, bg) && std::str::from_utf8(sc).ok().is_some_and(|s| col.append_str(s))
        }
        AvroType::Array(_) | AvroType::Map(_) | AvroType::Record(_) => {
            sc.clear();
            decode_to_json(b, p, ty, sc, 0, bg) && std::str::from_utf8(sc).ok().is_some_and(|s| col.append_str(s))
        }
        other => decode_atom(b, p, other).is_some_and(|a| append_atom(col, a)),
    }
}
fn decode_to_json(b: &[u8], p: &mut usize, ty: &AvroType, out: &mut Vec<u8>, d: usize, bg: &mut usize) -> bool {
    if d > MAX_AVRO_DEPTH || out.len() > MAX_AVRO_JSON_BYTES { return false; }
    match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => match read_zz_i32(b, p) {
            Some(x) if x == *null_idx => { out.extend_from_slice(b"null"); out.len() <= MAX_AVRO_JSON_BYTES }
            Some(x) if x == *val_idx => decode_to_json(b, p, inner, out, d + 1, bg),
            _ => false,
        },
        AvroType::Union(br) => read_zz_i32(b, p).and_then(|i| usize::try_from(i).ok()).and_then(|u| br.get(u)).is_some_and(|t| decode_to_json(b, p, t, out, d + 1, bg)),
        AvroType::Array(el) => decode_blocks(b, p, bg, out, b'[', b']', |b, p, o, bg| decode_to_json(b, p, el, o, d + 1, bg)),
        AvroType::Map(vt) => decode_blocks(b, p, bg, out, b'{', b'}', |b, p, o, bg| {
            let Some(k) = take_bytes(b, p).and_then(|s| std::str::from_utf8(s).ok()) else { return false; };
            if o.len().saturating_add(k.len()).saturating_add(3) > MAX_AVRO_JSON_BYTES { return false; }
            sp::write_json_escaped_str(o, k); o.push(b':');
            decode_to_json(b, p, vt, o, d + 1, bg)
        }),
        AvroType::Record(fs) => {
            out.push(b'{');
            for (i, (n, t)) in fs.iter().enumerate() {
                if i > 0 { out.push(b','); }
                sp::write_json_escaped_str(out, n); out.push(b':');
                if out.len() > MAX_AVRO_JSON_BYTES || !decode_to_json(b, p, t, out, d + 1, bg) { return false; }
            }
            out.push(b'}');
            out.len() <= MAX_AVRO_JSON_BYTES
        }
        other => decode_atom(b, p, other).is_some_and(|a| write_atom_json(out, a)),
    }
}
fn decode_blocks(b: &[u8], p: &mut usize, bg: &mut usize, out: &mut Vec<u8>, open: u8, close: u8, mut f: impl FnMut(&[u8], &mut usize, &mut Vec<u8>, &mut usize) -> bool) -> bool {
    out.push(open);
    if out.len() > MAX_AVRO_JSON_BYTES { return false; }
    let mut first = true;
    loop {
        let Some(c) = read_zz_i64(b, p) else { return false; };
        if c == 0 { break; }
        let (n, expected_bytes) = if c < 0 {
            let Some(sz) = read_zz_i64(b, p).and_then(|s| usize::try_from(s).ok()) else { return false; };
            let Some(u) = c.checked_neg().and_then(|v| usize::try_from(v).ok()) else { return false; };
            if p.checked_add(sz).is_none_or(|end| end > b.len()) { return false; }
            (u, Some(sz))
        } else {
            let Some(u) = usize::try_from(c).ok() else { return false; };
            (u, None)
        };
        if n > *bg { return false; }
        *bg -= n;
        let block_start = *p;
        for _ in 0..n {
            if !first { out.push(b','); }
            first = false;
            if !f(b, p, out, bg) || out.len() > MAX_AVRO_JSON_BYTES { return false; }
        }
        if let Some(sz) = expected_bytes {
            if p.saturating_sub(block_start) != sz { return false; }
        }
    }
    out.push(close);
    out.len() <= MAX_AVRO_JSON_BYTES
}
fn skip_avro_value(b: &[u8], p: &mut usize, ty: &AvroType, d: usize, bg: &mut usize) -> bool {
    if d > MAX_AVRO_DEPTH { return false; }
    match ty {
        AvroType::Nullable { null_idx, val_idx, inner } => match read_zz_i32(b, p) {
            Some(x) if x == *null_idx => true,
            Some(x) if x == *val_idx => skip_avro_value(b, p, inner, d + 1, bg),
            _ => false,
        },
        AvroType::Union(br) => read_zz_i32(b, p).and_then(|i| usize::try_from(i).ok()).and_then(|u| br.get(u)).is_some_and(|t| skip_avro_value(b, p, t, d + 1, bg)),
        AvroType::Array(el) => skip_blocks(b, p, bg, |b, p, bg| skip_avro_value(b, p, el, d + 1, bg)),
        AvroType::Map(vt) => skip_blocks(b, p, bg, |b, p, bg| take_bytes(b, p).and_then(|s| std::str::from_utf8(s).ok()).is_some() && skip_avro_value(b, p, vt, d + 1, bg)),
        AvroType::Record(fs) => fs.iter().all(|(_, t)| skip_avro_value(b, p, t, d + 1, bg)),
        other => decode_atom(b, p, other).is_some(),
    }
}
fn skip_blocks(b: &[u8], p: &mut usize, bg: &mut usize, mut f: impl FnMut(&[u8], &mut usize, &mut usize) -> bool) -> bool {
    loop {
        let Some(c) = read_zz_i64(b, p) else { return false; };
        if c == 0 { break; }
        let (n, expected_bytes) = if c < 0 {
            let Some(sz) = read_zz_i64(b, p).and_then(|s| usize::try_from(s).ok()) else { return false; };
            let Some(u) = c.checked_neg().and_then(|v| usize::try_from(v).ok()) else { return false; };
            if p.checked_add(sz).is_none_or(|end| end > b.len()) { return false; }
            (u, Some(sz))
        } else {
            let Some(u) = usize::try_from(c).ok() else { return false; };
            (u, None)
        };
        if n > *bg { return false; }
        *bg -= n;
        let block_start = *p;
        for _ in 0..n { if !f(b, p, bg) { return false; } }
        if let Some(sz) = expected_bytes {
            if p.saturating_sub(block_start) != sz { return false; }
        }
    }
    true
}
