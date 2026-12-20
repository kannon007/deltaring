//! Streaming PostgreSQL `COPY ... TO STDOUT (FORMAT binary/text)` wire decoders.
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`), handling arbitrary chunk boundaries
//! and direct columnar Arrow builder materialization with 1-bit DLQ isolation.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BinaryViewBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
    Float32Builder, Float64Builder, Int16Builder, Int32Builder, Int64Builder, StringBuilder,
    StringViewBuilder, Time64MicrosecondBuilder, TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, BinaryArray, BinaryViewArray, RecordBatch, RecordBatchOptions, StringArray, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_core::{frame_flags, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::pg_wal::catalog::DiscoveredPgTable;
use crate::pg_wal::pg_types::{PG_DATE_UNIX_OFFSET_DAYS, PG_OID_META_KEY, US_PER_DAY};
use crate::pg_wal::tuple_text_builder::decode_text_rows_columnar;
use crate::pg_wal::wire::{PgWalError, PG_EPOCH_UNIX_OFFSET_US};

const PGCOPY_MAGIC: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

#[inline]
fn proto(msg: impl Into<String>) -> PgWalError { PgWalError::Protocol(msg.into()) }

#[inline]
pub(crate) fn is_standard_binary_oid(oid: u32) -> bool {
    matches!(oid, 16 | 17 | 19 | 20 | 21 | 23 | 25 | 26 | 114 | 700 | 701 | 1042 | 1043 | 1082 | 1083 | 1114 | 1184 | 1700 | 2950 | 3802)
}

/// Returns `true` iff every column in `table` uses a standard OID supported by [`PgCopyBinaryDecoder`].
pub fn supports_binary_copy_schema(table: &DiscoveredPgTable) -> bool {
    table.columns.iter().all(|c| is_standard_binary_oid(c.type_oid))
}

/// Returns `true` iff every field in `schema` uses a standard PostgreSQL OID/type supported by binary WAL/COPY decoding.
pub(crate) fn schema_supports_binary_wal(schema: &SchemaRef) -> bool {
    !schema.fields().is_empty() && schema.fields().iter().all(|f| match f.metadata().get(PG_OID_META_KEY) {
        Some(s) => s.parse::<u32>().ok().is_some_and(is_standard_binary_oid),
        None => matches!(f.data_type(), DataType::Boolean | DataType::Int16 | DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) | DataType::Date32 | DataType::Time64(TimeUnit::Microsecond) | DataType::Timestamp(TimeUnit::Microsecond, _) | DataType::Utf8View | DataType::Utf8 | DataType::BinaryView | DataType::Binary),
    })
}

/// Zero-allocation pure-integer parser for PostgreSQL `numeric_send` payloads into `Decimal128` `i128`.
pub fn parse_pg_binary_numeric(bytes: &[u8], target_scale: i8, precision: u8) -> Option<i128> {
    if !(1..=38).contains(&precision) || target_scale < 0 || (target_scale as u8) > precision || bytes.len() < 8 { return None; }
    let ndigits = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    if bytes.len() != 8 + ndigits * 2 { return None; }
    let weight = i16::from_be_bytes([bytes[2], bytes[3]]);
    let neg = match u16::from_be_bytes([bytes[4], bytes[5]]) { 0x0000 => false, 0x4000 => true, _ => return None };
    if ndigits == 0 { return Some(0); }
    let (max_mag, mut acc) = (10u128.pow(u32::from(precision)) - 1, 0u128);
    for i in 0..ndigits {
        let d = u16::from_be_bytes([bytes[8 + i * 2], bytes[9 + i * 2]]);
        if d >= 10_000 { return None; }
        if d == 0 { continue; }
        let exp10 = 4 * (i32::from(weight) - i as i32) + i32::from(target_scale);
        if exp10 >= 0 {
            if exp10 > 38 { return None; }
            acc = acc.checked_add(u128::from(d).checked_mul(10u128.pow(exp10 as u32))?)?;
        } else if exp10 > -4 {
            let div = 10u16.pow((-exp10) as u32);
            if !d.is_multiple_of(div) { return None; }
            acc = acc.checked_add(u128::from(d / div))?;
        } else { return None; }
        if acc > max_mag { return None; }
    }
    if acc == 0 { return Some(0); }
    let signed = i128::try_from(acc).ok()?;
    if neg { signed.checked_neg() } else { Some(signed) }
}

/// Converts a 16-byte PostgreSQL binary UUID into a 36-byte lowercase dashed hex string via stack LUT.
pub fn parse_pg_binary_uuid(bytes: &[u8]) -> Option<String> {
    if bytes.len() != 16 { return None; }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let (mut out, mut p) = ([0u8; 36], 0usize);
    for (i, &b) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) { out[p] = b'-'; p += 1; }
        out[p] = HEX[(b >> 4) as usize]; out[p + 1] = HEX[(b & 0x0f) as usize]; p += 2;
    }
    std::str::from_utf8(&out).ok().map(str::to_owned)
}

/// Validates the PostgreSQL `jsonb_send` version byte (`0x01`) and returns the UTF-8 JSON slice.
pub fn parse_pg_binary_jsonb(bytes: &[u8]) -> Option<&[u8]> {
    let (&ver, rest) = bytes.split_first()?;
    (ver == 1).then(|| std::str::from_utf8(rest).ok().map(str::as_bytes))?
}

/// Formats an arbitrary PostgreSQL `numeric_send` payload (unbounded `NUMERIC` without typmod) into canonical text.
pub(crate) fn format_pg_binary_numeric_text(bytes: &[u8]) -> Option<String> {
    if bytes.len() < 8 { return None; }
    let nd = usize::from(u16::from_be_bytes([bytes[0], bytes[1]]));
    if bytes.len() != 8 + nd * 2 { return None; }
    let (w, sign, ds) = (i16::from_be_bytes([bytes[2], bytes[3]]), u16::from_be_bytes([bytes[4], bytes[5]]), usize::from(u16::from_be_bytes([bytes[6], bytes[7]])));
    match sign { 0xC000 => return Some("NaN".into()), 0xD000 => return Some("Infinity".into()), 0xF000 => return Some("-Infinity".into()), 0x0000 | 0x4000 => {} _ => return None }
    let dig = (0..nd).map(|i| { let d = u16::from_be_bytes([bytes[8 + i * 2], bytes[9 + i * 2]]); (d < 10_000).then_some(d) }).collect::<Option<Vec<_>>>()?;
    let mut s = if sign == 0x4000 { String::from("-") } else { String::new() };
    if nd == 0 || w < 0 { s.push('0'); } else {
        for i in 0..=(w as usize) { let v = dig.get(i).copied().unwrap_or(0); let _ = if i == 0 { write!(s, "{v}") } else { write!(s, "{v:04}") }; }
    }
    if ds > 0 {
        s.push('.');
        let (mut rem, mut fw) = (ds, -1i32);
        while rem > 0 {
            let idx = i32::from(w) - fw;
            let d = if idx >= 0 { dig.get(idx as usize).copied().unwrap_or(0) } else { 0 };
            let ch = [b'0' + (d / 1000 % 10) as u8, b'0' + (d / 100 % 10) as u8, b'0' + (d / 10 % 10) as u8, b'0' + (d % 10) as u8];
            let take = rem.min(4);
            s.push_str(std::str::from_utf8(&ch[..take]).ok()?);
            rem -= take; fw -= 1;
        }
    }
    Some(s)
}

fn normalize_schema(schema: &SchemaRef, use_string_view: bool) -> SchemaRef {
    let fields: Vec<Arc<Field>> = schema.fields().iter().map(|f| {
        let dt = match (f.data_type(), use_string_view) {
            (DataType::Utf8View, false) => DataType::Utf8, (DataType::BinaryView, false) => DataType::Binary,
            (DataType::Utf8, true) => DataType::Utf8View, (DataType::Binary, true) => DataType::BinaryView,
            (other, _) => other.clone(),
        };
        Arc::new(Field::new(f.name(), dt, true).with_metadata(f.metadata().clone()))
    }).collect();
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

#[derive(Copy, Clone)]
enum StrWireKind { Utf8, Uuid, Jsonb, NumericText }

enum ColBuilder {
    Bool(BooleanBuilder), I16(Int16Builder), I32(Int32Builder), I64 { b: Int64Builder, is_oid: bool },
    F32(Float32Builder), F64(Float64Builder), Dec128 { b: Decimal128Builder, p: u8, s: i8 },
    Date32(Date32Builder), TimeUs(Time64MicrosecondBuilder), TsUs { b: TimestampMicrosecondBuilder, tz: Option<Arc<str>> },
    Utf8View { b: StringViewBuilder, kind: StrWireKind }, Utf8 { b: StringBuilder, kind: StrWireKind },
    BinView(BinaryViewBuilder), Bin(BinaryBuilder),
}

impl ColBuilder {
    fn from_field(field: &Field, cap: usize) -> Result<Self, PgWalError> {
        let oid = field.metadata().get(PG_OID_META_KEY).map(String::as_str);
        let str_kind = || match oid {
            Some("2950") => Ok(StrWireKind::Uuid), Some("3802") => Ok(StrWireKind::Jsonb),
            Some("1700") => Ok(StrWireKind::NumericText), None | Some("19" | "25" | "114" | "1042" | "1043") => Ok(StrWireKind::Utf8),
            Some(other) => Err(proto(format!("unsupported PG OID '{other}' in COPY BINARY"))),
        };
        Ok(match field.data_type() {
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(cap)),
            DataType::Int16 => Self::I16(Int16Builder::with_capacity(cap)),
            DataType::Int32 => Self::I32(Int32Builder::with_capacity(cap)),
            DataType::Int64 => Self::I64 { b: Int64Builder::with_capacity(cap), is_oid: oid == Some("26") },
            DataType::Float32 => Self::F32(Float32Builder::with_capacity(cap)),
            DataType::Float64 => Self::F64(Float64Builder::with_capacity(cap)),
            DataType::Decimal128(p, s) => Self::Dec128 { b: Decimal128Builder::with_capacity(cap), p: *p, s: *s },
            DataType::Date32 => Self::Date32(Date32Builder::with_capacity(cap)),
            DataType::Time64(TimeUnit::Microsecond) => Self::TimeUs(Time64MicrosecondBuilder::with_capacity(cap)),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => Self::TsUs { b: TimestampMicrosecondBuilder::with_capacity(cap), tz: tz.clone() },
            DataType::Utf8View => Self::Utf8View { b: StringViewBuilder::with_capacity(cap), kind: str_kind()? },
            DataType::Utf8 => Self::Utf8 { b: StringBuilder::with_capacity(cap, cap * 16), kind: str_kind()? },
            DataType::BinaryView => Self::BinView(BinaryViewBuilder::with_capacity(cap)),
            DataType::Binary => Self::Bin(BinaryBuilder::with_capacity(cap, cap * 16)),
            other => return Err(proto(format!("unsupported Arrow type {other:?} in COPY BINARY"))),
        })
    }

    fn append_null(&mut self) {
        match self {
            Self::Bool(b) => b.append_null(), Self::I16(b) => b.append_null(), Self::I32(b) => b.append_null(),
            Self::I64 { b, .. } => b.append_null(), Self::F32(b) => b.append_null(), Self::F64(b) => b.append_null(),
            Self::Dec128 { b, .. } => b.append_null(), Self::Date32(b) => b.append_null(), Self::TimeUs(b) => b.append_null(),
            Self::TsUs { b, .. } => b.append_null(), Self::Utf8View { b, .. } => b.append_null(),
            Self::Utf8 { b, .. } => b.append_null(), Self::BinView(b) => b.append_null(), Self::Bin(b) => b.append_null(),
        }
    }

    fn append_bin(&mut self, raw: &[u8]) -> bool {
        macro_rules! push { ($b:expr, $v:expr) => { match $v { Some(x) => { $b.append_value(x); false } None => { $b.append_null(); true } } }; }
        match self {
            Self::Bool(b) => push!(b, (raw.len() == 1).then(|| raw[0] != 0)),
            Self::I16(b) => push!(b, raw.try_into().ok().map(i16::from_be_bytes)),
            Self::I32(b) => push!(b, raw.try_into().ok().map(i32::from_be_bytes)),
            Self::I64 { b, is_oid } => push!(b, if *is_oid { raw.try_into().ok().map(|a| i64::from(u32::from_be_bytes(a))) } else { raw.try_into().ok().map(i64::from_be_bytes) }),
            Self::F32(b) => push!(b, raw.try_into().ok().map(f32::from_be_bytes).filter(|v| v.is_finite())),
            Self::F64(b) => push!(b, raw.try_into().ok().map(f64::from_be_bytes).filter(|v| v.is_finite())),
            Self::Dec128 { b, p, s } => push!(b, parse_pg_binary_numeric(raw, *s, *p)),
            Self::Date32(b) => push!(b, raw.try_into().ok().map(i32::from_be_bytes).filter(|&d| d != i32::MIN && d != i32::MAX).and_then(|d| d.checked_add(PG_DATE_UNIX_OFFSET_DAYS))),
            Self::TimeUs(b) => push!(b, raw.try_into().ok().map(i64::from_be_bytes).filter(|us| (0..US_PER_DAY).contains(us))),
            Self::TsUs { b, .. } => push!(b, raw.try_into().ok().map(i64::from_be_bytes).filter(|&u| u != i64::MIN && u != i64::MAX).and_then(|u| u.checked_add(PG_EPOCH_UNIX_OFFSET_US))),
            Self::Utf8View { b, kind } => decode_str_cell(*kind, raw, |o| b.append_option(o)),
            Self::Utf8 { b, kind } => decode_str_cell(*kind, raw, |o| b.append_option(o)),
            Self::BinView(b) => { b.append_value(raw); false }
            Self::Bin(b) => { b.append_value(raw); false }
        }
    }

    fn finish(self) -> Result<ArrayRef, PgWalError> {
        Ok(match self {
            Self::Bool(mut b) => Arc::new(b.finish()), Self::I16(mut b) => Arc::new(b.finish()),
            Self::I32(mut b) => Arc::new(b.finish()), Self::I64 { mut b, .. } => Arc::new(b.finish()),
            Self::F32(mut b) => Arc::new(b.finish()), Self::F64(mut b) => Arc::new(b.finish()),
            Self::Dec128 { mut b, p, s } => Arc::new(b.finish().with_precision_and_scale(p, s)?),
            Self::Date32(mut b) => Arc::new(b.finish()), Self::TimeUs(mut b) => Arc::new(b.finish()),
            Self::TsUs { mut b, tz } => Arc::new(b.finish().with_timezone_opt(tz)),
            Self::Utf8View { mut b, .. } => Arc::new(b.finish()), Self::Utf8 { mut b, .. } => Arc::new(b.finish()),
            Self::BinView(mut b) => Arc::new(b.finish()), Self::Bin(mut b) => Arc::new(b.finish()),
        })
    }
}

fn decode_str_cell(kind: StrWireKind, raw: &[u8], mut push: impl FnMut(Option<&str>)) -> bool {
    match kind {
        StrWireKind::Utf8 => match std::str::from_utf8(raw) { Ok(s) => { push(Some(s)); false } Err(_) => { push(None); true } },
        StrWireKind::Jsonb => match parse_pg_binary_jsonb(raw).and_then(|b| std::str::from_utf8(b).ok()) { Some(s) => { push(Some(s)); false } None => { push(None); true } },
        StrWireKind::Uuid => match parse_pg_binary_uuid(raw) { Some(s) => { push(Some(&s)); false } None => { push(None); true } },
        StrWireKind::NumericText => match format_pg_binary_numeric_text(raw) { Some(s) => { push(Some(&s)); false } None => { push(None); true } },
    }
}

#[derive(Copy, Clone, PartialEq, Eq)]
enum BinState { Header, HeaderExt(usize), RowStart, FieldLen(usize), FieldData { col: usize, len: usize }, Done }

/// Streaming PostgreSQL `COPY ... TO STDOUT (FORMAT binary)` decoder with arbitrary chunk framing.
pub struct PgCopyBinaryDecoder {
    schema: SchemaRef, batch_rows: usize, state: BinState, buf: Vec<u8>, pos: usize,
    builders: Vec<ColBuilder>, buffered_rows: usize, row_dirty: bool, dirty_rows: Vec<usize>,
}

impl PgCopyBinaryDecoder {
    /// Creates a binary COPY decoder. When `use_string_view` is `false`, `Utf8View`/`BinaryView`
    /// fields are materialized directly as `Utf8`/`Binary` columns.
    pub fn new(schema: SchemaRef, batch_rows: usize, use_string_view: bool) -> Self {
        Self { schema: normalize_schema(&schema, use_string_view), batch_rows: batch_rows.max(1), state: BinState::Header, buf: Vec::new(), pos: 0, builders: Vec::new(), buffered_rows: 0, row_dirty: false, dirty_rows: Vec::new() }
    }

    /// Feeds an arbitrary `CopyData` (`'d'`) byte slice and emits full `batch_rows` batches into `out`.
    pub fn feed_chunk(&mut self, chunk: &[u8], out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if chunk.is_empty() { return Ok(()); }
        if self.state == BinState::Done { return Err(proto("trailing bytes after PGCOPY EOF marker")); }
        if self.builders.is_empty() && !self.schema.fields().is_empty() { self.reset_builders()?; }
        self.buf.extend_from_slice(chunk);
        let ncols = self.schema.fields().len();
        loop {
            let avail = self.buf.len() - self.pos;
            match self.state {
                BinState::Header => {
                    if avail < 19 { break; }
                    let s = &self.buf[self.pos..self.pos + 19];
                    if &s[..11] != PGCOPY_MAGIC { return Err(proto("invalid PGCOPY binary signature")); }
                    let flags = u32::from_be_bytes([s[11], s[12], s[13], s[14]]);
                    if (flags & 0xFFFF_0000) != 0 { return Err(proto(format!("unsupported PGCOPY flags 0x{flags:08x}"))); }
                    let ext = u32::from_be_bytes([s[15], s[16], s[17], s[18]]) as usize;
                    self.pos += 19;
                    self.state = if ext == 0 { BinState::RowStart } else { BinState::HeaderExt(ext) };
                }
                BinState::HeaderExt(ext) => { if avail < ext { break; } self.pos += ext; self.state = BinState::RowStart; }
                BinState::RowStart => {
                    if avail < 2 { break; }
                    let n = i16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
                    self.pos += 2;
                    if n == -1 { self.state = BinState::Done; if self.pos < self.buf.len() { return Err(proto("trailing bytes after PGCOPY EOF marker")); } break; }
                    if n < 0 || (n as usize) != ncols { return Err(proto(format!("PGCOPY tuple column count {n} != schema {ncols}"))); }
                    self.row_dirty = false;
                    if ncols == 0 { self.complete_row(out)?; } else { self.state = BinState::FieldLen(0); }
                }
                BinState::FieldLen(col) => {
                    if avail < 4 { break; }
                    let len = i32::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1], self.buf[self.pos + 2], self.buf[self.pos + 3]]);
                    self.pos += 4;
                    if len == -1 { self.builders[col].append_null(); self.advance_col(col, ncols, out)?; }
                    else if len < -1 { return Err(proto(format!("invalid PGCOPY field length {len}"))); }
                    else { self.state = BinState::FieldData { col, len: len as usize }; }
                }
                BinState::FieldData { col, len } => {
                    if avail < len { break; }
                    let end = self.pos + len;
                    self.row_dirty |= self.builders[col].append_bin(&self.buf[self.pos..end]);
                    self.pos = end;
                    self.advance_col(col, ncols, out)?;
                }
                BinState::Done => break,
            }
        }
        if self.pos == self.buf.len() { self.buf.clear(); self.pos = 0; }
        else if self.pos >= 4096 || self.pos * 2 >= self.buf.len() { self.buf.drain(..self.pos); self.pos = 0; }
        Ok(())
    }

    pub fn finish(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if self.state != BinState::Done { return Err(proto("unexpected EOF before PGCOPY binary trailer (-1)")); }
        if self.pos < self.buf.len() { return Err(proto("trailing bytes after PGCOPY EOF marker")); }
        if self.buffered_rows > 0 { self.flush_batch(out)?; }
        Ok(())
    }
    fn advance_col(&mut self, col: usize, ncols: usize, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if col + 1 == ncols { self.complete_row(out)?; self.state = BinState::RowStart; } else { self.state = BinState::FieldLen(col + 1); }
        Ok(())
    }
    fn complete_row(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if self.row_dirty { self.dirty_rows.push(self.buffered_rows); }
        self.buffered_rows += 1;
        if self.buffered_rows >= self.batch_rows { self.flush_batch(out)?; }
        Ok(())
    }
    fn reset_builders(&mut self) -> Result<(), PgWalError> {
        self.builders = self.schema.fields().iter().map(|f| ColBuilder::from_field(f, self.batch_rows)).collect::<Result<Vec<_>, _>>()?;
        Ok(())
    }
    fn flush_batch(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        let n = self.buffered_rows;
        let arrays = std::mem::take(&mut self.builders).into_iter().map(ColBuilder::finish).collect::<Result<Vec<_>, _>>()?;
        let payload = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &RecordBatchOptions::new().with_row_count(Some(n)))?;
        let mut dlq = LazyDlqBuilder::new(n);
        for idx in self.dirty_rows.drain(..) { dlq.mark_dirty(idx, DlqErrorCode::ParseError); }
        let (dlq_mask, dlq_entries) = dlq.finish();
        let dlq_mask = dlq_mask.filter(|m| m.count_set_bits() > 0);
        let mut envelope = FrameEnvelope::new_data(0, 0, 0, 0, 0, 0, n as u32);
        if dlq_mask.is_some() { envelope.flags |= frame_flags::HAS_DLQ_MASK; }
        out.push(DeltaBatch { envelope, payload, dlq_mask, dlq_entries, z_weights: None });
        self.buffered_rows = 0;
        if self.state != BinState::Done && !self.schema.fields().is_empty() { self.reset_builders()?; }
        Ok(())
    }
}

/// Streaming PostgreSQL `COPY ... TO STDOUT (FORMAT text)` fallback decoder.
pub struct PgCopyTextDecoder {
    view_schema: SchemaRef, out_schema: SchemaRef, use_string_view: bool, batch_rows: usize,
    line_buf: Vec<u8>, rows: Vec<Vec<Option<Vec<u8>>>>, done: bool,
}

impl PgCopyTextDecoder {
    /// Creates a streaming text COPY decoder for `schema`.
    pub fn new(schema: SchemaRef, batch_rows: usize, use_string_view: bool) -> Self {
        Self { view_schema: normalize_schema(&schema, true), out_schema: normalize_schema(&schema, use_string_view), use_string_view, batch_rows: batch_rows.max(1), line_buf: Vec::new(), rows: Vec::new(), done: false }
    }
    /// Feeds an arbitrary byte slice from text `CopyData` (`'d'`) and emits full batches into `out`.
    pub fn feed_chunk(&mut self, chunk: &[u8], out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if chunk.is_empty() || self.done { return Ok(()); }
        self.line_buf.extend_from_slice(chunk);
        let mut start = 0usize;
        while let Some(rel) = self.line_buf[start..].iter().position(|&b| b == b'\n') {
            let line = &self.line_buf[start..start + rel]; start += rel + 1;
            if line == b"\\." { self.done = true; break; }
            self.rows.push(line.split(|&b| b == b'\t').map(unescape_copy_field).collect());
            if self.rows.len() >= self.batch_rows { self.flush_batch(out)?; }
        }
        if start > 0 { self.line_buf.drain(..start); }
        Ok(())
    }
    /// Flushes any trailing unterminated line and buffered rows into `out`.
    pub fn finish(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        if !self.done && !self.line_buf.is_empty() {
            let line = std::mem::take(&mut self.line_buf);
            if line != b"\\." { self.rows.push(line.split(|&b| b == b'\t').map(unescape_copy_field).collect()); }
        }
        if !self.rows.is_empty() { self.flush_batch(out)?; }
        Ok(())
    }
    fn flush_batch(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        let rows = std::mem::take(&mut self.rows);
        let mut batch = decode_text_rows_columnar(&self.view_schema, &rows, 0, 0, 0, 0, 0, 0)?;
        if !self.use_string_view {
            let cols: Vec<ArrayRef> = batch.payload.columns().iter().map(|col| match col.data_type() {
                DataType::Utf8View => Arc::new(col.as_any().downcast_ref::<StringViewArray>().unwrap().iter().collect::<StringArray>()) as ArrayRef,
                DataType::BinaryView => Arc::new(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().iter().collect::<BinaryArray>()) as ArrayRef,
                _ => Arc::clone(col),
            }).collect();
            batch.payload = RecordBatch::try_new_with_options(Arc::clone(&self.out_schema), cols, &RecordBatchOptions::new().with_row_count(Some(batch.payload.num_rows())))?;
        }
        out.push(batch);
        Ok(())
    }
}

fn unescape_copy_field(raw: &[u8]) -> Option<Vec<u8>> {
    if raw == b"\\N" { return None; }
    if !raw.contains(&b'\\') { return Some(raw.to_vec()); }
    let (mut out, mut i) = (Vec::with_capacity(raw.len()), 0usize);
    while i < raw.len() {
        if raw[i] != b'\\' { out.push(raw[i]); i += 1; continue; }
        i += 1;
        if i >= raw.len() { out.push(b'\\'); break; }
        match raw[i] {
            b'b' => { out.push(0x08); i += 1; } b'f' => { out.push(0x0C); i += 1; } b'n' => { out.push(b'\n'); i += 1; }
            b'r' => { out.push(b'\r'); i += 1; } b't' => { out.push(b'\t'); i += 1; } b'v' => { out.push(0x0B); i += 1; }
            b'\\' => { out.push(b'\\'); i += 1; }
            b'x' => { i += 1; let (mut v, mut n) = (0u8, 0u8); while n < 2 && i < raw.len() { let Some(d) = (raw[i] as char).to_digit(16) else { break; }; v = (v << 4) | (d as u8); i += 1; n += 1; } out.push(if n > 0 { v } else { b'x' }); }
            b'0'..=b'7' => { let (mut v, mut n) = (0u8, 0u8); while n < 3 && i < raw.len() && (b'0'..=b'7').contains(&raw[i]) { v = v.wrapping_shl(3) | (raw[i] - b'0'); i += 1; n += 1; } out.push(v); }
            other => { out.push(other); i += 1; }
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
        Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, StringArray,
        StringViewArray, Time64MicrosecondArray, TimestampMicrosecondArray,
    };

    use super::*;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;
    use crate::pg_wal::pgoutput::PgColumn;

    fn make_table(oids: &[u32]) -> DiscoveredPgTable {
        DiscoveredPgTable {
            rel_oid: 1,
            namespace: "public".into(),
            name: "t".into(),
            relkind: b'r',
            replica_identity: b'd',
            columns: oids.iter().enumerate().map(|(i, &oid)| PgColumn {
                flags: 0,
                name: format!("c{i}"),
                type_oid: oid,
                atttypmod: -1,
            }).collect(),
            pk_columns: vec![],
        }
    }

    fn encode_pg_numeric(ndigits: u16, weight: i16, sign: u16, dscale: u16, digits: &[u16]) -> Vec<u8> {
        let mut b = Vec::with_capacity(8 + digits.len() * 2);
        b.extend_from_slice(&ndigits.to_be_bytes());
        b.extend_from_slice(&weight.to_be_bytes());
        b.extend_from_slice(&sign.to_be_bytes());
        b.extend_from_slice(&dscale.to_be_bytes());
        for &d in digits { b.extend_from_slice(&d.to_be_bytes()); }
        b
    }

    fn push_pg_field(buf: &mut Vec<u8>, payload: Option<&[u8]>) {
        match payload {
            None => buf.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(v) => {
                buf.extend_from_slice(&(v.len() as i32).to_be_bytes());
                buf.extend_from_slice(v);
            }
        }
    }

    #[test]
    fn supports_binary_copy_schema_classifies_standard_vs_custom_oids() {
        let std_oids = [
            16, 17, 19, 20, 21, 23, 25, 26, 114, 700, 701, 1042, 1043, 1082, 1083, 1114, 1184,
            1700, 2950, 3802,
        ];
        assert!(supports_binary_copy_schema(&make_table(&std_oids)));
        assert!(!supports_binary_copy_schema(&make_table(&[23, 1007])));
        assert!(!supports_binary_copy_schema(&make_table(&[25, 16399])));
        assert!(!supports_binary_copy_schema(&make_table(&[600])));
    }

    #[test]
    fn binary_primitive_parsers_cover_numeric_uuid_jsonb_edges() {
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(2, 0, 0x0000, 2, &[19, 9500]), 2, 10), Some(1995));
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(1, -1, 0x4000, 4, &[5]), 4, 10), Some(-5));
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(0, 0, 0x0000, 2, &[]), 2, 10), Some(0));
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(0, 0, 0xC000, 0, &[]), 2, 10), None);
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(0, 0, 0xD000, 0, &[]), 2, 10), None);
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(0, 0, 0xF000, 0, &[]), 2, 10), None);
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(1, 0, 0x0000, 2, &[100]), 2, 4), None);
        assert_eq!(parse_pg_binary_numeric(&encode_pg_numeric(1, -1, 0x0000, 3, &[1230]), 2, 10), None);

        let uuid_bytes = [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x10];
        assert_eq!(parse_pg_binary_uuid(&uuid_bytes).as_deref(), Some("01234567-89ab-cdef-fedc-ba9876543210"));
        assert_eq!(parse_pg_binary_uuid(&uuid_bytes[..15]), None);

        assert_eq!(parse_pg_binary_jsonb(b"\x01{\"a\":1}"), Some(b"{\"a\":1}".as_slice()));
        assert_eq!(parse_pg_binary_jsonb(b"\x02{\"a\":1}"), None);
        assert_eq!(parse_pg_binary_jsonb(b""), None);
    }

    #[test]
    fn binary_decoder_handles_1byte_and_7byte_fragmented_chunks_all_types_and_dlq() {
        let typmod_6_2 = ((6i32 << 16) | 2) + 4;
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("i2", 21, -1, true),
            pg_col_to_arrow_field("i4", 23, -1, true),
            pg_col_to_arrow_field("i8", 20, -1, true),
            pg_col_to_arrow_field("f4", 700, -1, true),
            pg_col_to_arrow_field("f8", 701, -1, true),
            pg_col_to_arrow_field("b", 16, -1, true),
            pg_col_to_arrow_field("d", 1082, -1, true),
            pg_col_to_arrow_field("tm", 1083, -1, true),
            pg_col_to_arrow_field("ts", 1114, -1, true),
            pg_col_to_arrow_field("tstz", 1184, -1, true),
            pg_col_to_arrow_field("num", 1700, typmod_6_2, true),
            pg_col_to_arrow_field("u", 2950, -1, true),
            pg_col_to_arrow_field("jb", 3802, -1, true),
            pg_col_to_arrow_field("txt", 25, -1, true),
            pg_col_to_arrow_field("bin", 17, -1, true),
        ]));

        let mut wire = Vec::new();
        wire.extend_from_slice(PGCOPY_MAGIC);
        wire.extend_from_slice(&0u32.to_be_bytes());
        wire.extend_from_slice(&0u32.to_be_bytes());

        wire.extend_from_slice(&15i16.to_be_bytes());
        push_pg_field(&mut wire, Some(&(-7i16).to_be_bytes()));
        push_pg_field(&mut wire, Some(&42i32.to_be_bytes()));
        push_pg_field(&mut wire, Some(&9_000_000_000i64.to_be_bytes()));
        push_pg_field(&mut wire, Some(&1.5f32.to_bits().to_be_bytes()));
        push_pg_field(&mut wire, Some(&(-2.25f64).to_bits().to_be_bytes()));
        push_pg_field(&mut wire, Some(&[1u8]));
        push_pg_field(&mut wire, Some(&0i32.to_be_bytes()));
        push_pg_field(&mut wire, Some(&3_600_000_000i64.to_be_bytes()));
        push_pg_field(&mut wire, Some(&1_000_000i64.to_be_bytes()));
        push_pg_field(&mut wire, Some(&(-1_000_000i64).to_be_bytes()));
        push_pg_field(&mut wire, Some(&encode_pg_numeric(2, 0, 0x4000, 2, &[123, 4500])));
        push_pg_field(&mut wire, Some(&[0xaa; 16]));
        push_pg_field(&mut wire, Some(b"\x01{\"k\":\"v\"}"));
        push_pg_field(&mut wire, Some(b"hello"));
        push_pg_field(&mut wire, Some(&[0xde, 0xad, 0xbe, 0xef]));

        wire.extend_from_slice(&15i16.to_be_bytes());
        for _ in 0..15 { push_pg_field(&mut wire, None); }

        wire.extend_from_slice(&15i16.to_be_bytes());
        for col in 0..15 {
            if col == 10 {
                push_pg_field(&mut wire, Some(&encode_pg_numeric(1, 1, 0x0000, 2, &[1])));
            } else {
                push_pg_field(&mut wire, None);
            }
        }
        wire.extend_from_slice(&(-1i16).to_be_bytes());

        for chunk_size in [1usize, 7usize] {
            let mut dec = PgCopyBinaryDecoder::new(Arc::clone(&schema), 2, true);
            let mut out = Vec::new();
            for chunk in wire.chunks(chunk_size) {
                dec.feed_chunk(chunk, &mut out).unwrap();
            }
            dec.finish(&mut out).unwrap();
            assert_eq!(out.len(), 2);
            assert_eq!(out[0].payload.num_rows(), 2);
            assert!(out[0].dlq_mask.is_none());
            assert_eq!(out[1].payload.num_rows(), 1);
            assert_eq!(out[1].dlq_entries.len(), 1);
            assert_eq!(out[1].dlq_entries[0].code, DlqErrorCode::ParseError);

            let p = &out[0].payload;
            assert_eq!(p.column(0).as_any().downcast_ref::<Int16Array>().unwrap().value(0), -7);
            assert_eq!(p.column(1).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 42);
            assert_eq!(p.column(2).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 9_000_000_000);
            assert_eq!(p.column(3).as_any().downcast_ref::<Float32Array>().unwrap().value(0), 1.5);
            assert_eq!(p.column(4).as_any().downcast_ref::<Float64Array>().unwrap().value(0), -2.25);
            assert!(p.column(5).as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
            assert_eq!(p.column(6).as_any().downcast_ref::<Date32Array>().unwrap().value(0), PG_DATE_UNIX_OFFSET_DAYS);
            assert_eq!(p.column(7).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(0), 3_600_000_000);
            assert_eq!(p.column(8).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), PG_EPOCH_UNIX_OFFSET_US + 1_000_000);
            assert_eq!(p.column(9).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(0), PG_EPOCH_UNIX_OFFSET_US - 1_000_000);
            assert_eq!(p.column(10).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), -12345);
            assert_eq!(p.column(11).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa");
            assert_eq!(p.column(12).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "{\"k\":\"v\"}");
            assert_eq!(p.column(13).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "hello");
            assert_eq!(p.column(14).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
            assert!(p.column(0).is_null(1));
            assert!(p.column(13).is_null(1));
        }

        let mut dec_noview = PgCopyBinaryDecoder::new(Arc::clone(&schema), 16, false);
        let mut out_noview = Vec::new();
        dec_noview.feed_chunk(&wire, &mut out_noview).unwrap();
        dec_noview.finish(&mut out_noview).unwrap();
        let p = &out_noview[0].payload;
        assert_eq!(p.schema().field(13).data_type(), &DataType::Utf8);
        assert_eq!(p.schema().field(14).data_type(), &DataType::Binary);
        assert_eq!(p.column(13).as_any().downcast_ref::<StringArray>().unwrap().value(0), "hello");
        assert_eq!(p.column(14).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
    }

    #[test]
    fn text_decoder_handles_fragmented_chunks_nulls_and_escapes() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 23, -1, true),
            pg_col_to_arrow_field("msg", 25, -1, true),
            pg_col_to_arrow_field("raw", 17, -1, true),
        ]));
        let wire = b"1\ta\\tb\\nc\\rd\\\\e\\bf\\f\\101\\x42\t\\\\xdeadbeef\n2\t\\N\t\\N\n\\.\n";

        for use_view in [true, false] {
            let mut dec = PgCopyTextDecoder::new(Arc::clone(&schema), 1, use_view);
            let mut out = Vec::new();
            for chunk in wire.chunks(3) {
                dec.feed_chunk(chunk, &mut out).unwrap();
            }
            dec.finish(&mut out).unwrap();
            assert_eq!(out.len(), 2);
            let p0 = &out[0].payload;
            assert_eq!(p0.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 1);
            let expected_msg = "a\tb\nc\rd\\e\x08f\x0cAB";
            if use_view {
                assert_eq!(p0.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), expected_msg);
                assert_eq!(p0.column(2).as_any().downcast_ref::<BinaryViewArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
            } else {
                assert_eq!(p0.schema().field(1).data_type(), &DataType::Utf8);
                assert_eq!(p0.schema().field(2).data_type(), &DataType::Binary);
                assert_eq!(p0.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(0), expected_msg);
                assert_eq!(p0.column(2).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), &[0xde, 0xad, 0xbe, 0xef]);
            }
            let p1 = &out[1].payload;
            assert_eq!(p1.column(0).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 2);
            assert!(p1.column(1).is_null(0));
            assert!(p1.column(2).is_null(0));
        }
    }

    #[test]
    fn binary_decoder_rejects_trailing_bytes_in_same_chunk_after_eof_marker() {
        let schema = Arc::new(Schema::new(vec![pg_col_to_arrow_field("id", 23, -1, true)]));
        let mut wire = Vec::new();
        wire.extend_from_slice(PGCOPY_MAGIC);
        wire.extend_from_slice(&0u32.to_be_bytes());
        wire.extend_from_slice(&0u32.to_be_bytes());
        wire.extend_from_slice(&1i16.to_be_bytes());
        push_pg_field(&mut wire, Some(&7i32.to_be_bytes()));
        wire.extend_from_slice(&(-1i16).to_be_bytes());
        wire.extend_from_slice(&[0xDE, 0xAD]);

        let mut dec = PgCopyBinaryDecoder::new(schema, 8, true);
        let mut out = Vec::new();
        let err = dec.feed_chunk(&wire, &mut out).unwrap_err();
        assert!(err.to_string().contains("trailing bytes after PGCOPY EOF marker"));
        let finish_err = dec.finish(&mut out).unwrap_err();
        assert!(finish_err.to_string().contains("trailing bytes after PGCOPY EOF marker"));
    }
}
