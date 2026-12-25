//! Zero-IPC Direct Arrow Schema + Column Buffer Deterministic Hasher (`R4`).
//!
//! Replaces `arrow_ipc::writer::StreamWriter` serialization in `hash_record_batches` with direct
//! zero-copy buffer hashing using a fast deterministic word-at-a-time 64-bit wyhash-style mixer,
//! preserving 100% bit-level sensitivity to schema, null-bitmap, offset, and value changes.

#![forbid(unsafe_code)]

use std::io;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeListArray, LargeBinaryArray,
    LargeListArray, LargeStringArray, ListArray, MapArray, OffsetSizeTrait, RecordBatch,
    StringArray, StringViewArray, StructArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, IntervalUnit, Schema, TimeUnit};

use crate::model::ConnectorError;

const K0: u64 = 0xa076_1d64_78bd_642f;
const K1: u64 = 0xe703_7ed1_a0b4_28db;
const K2: u64 = 0x8ebc_6af0_9c88_c6e3;

#[inline]
fn wymix(a: u64, b: u64) -> u64 {
    let r = u128::from(a).wrapping_mul(u128::from(b));
    (r as u64) ^ ((r >> 64) as u64)
}

#[derive(Clone, Debug)]
struct FastBatchHasher {
    state: u64,
}

impl FastBatchHasher {
    #[inline]
    const fn new() -> Self { Self { state: K0 } }
    #[inline]
    fn write_u8(&mut self, v: u8) { self.state = wymix(self.state ^ u64::from(v), K1); }
    #[inline]
    fn write_u64(&mut self, v: u64) { self.state = wymix(self.state ^ v, K1); }

    #[inline]
    fn write_bytes_raw(&mut self, bytes: &[u8]) {
        let mut h = self.state;
        let (chunks, rem) = bytes.as_chunks::<8>();
        for c in chunks {
            h = wymix(h ^ u64::from_le_bytes(*c), K1);
        }
        if !rem.is_empty() {
            let mut tail = [0u8; 8];
            tail[..rem.len()].copy_from_slice(rem);
            h = wymix(h ^ u64::from_le_bytes(tail) ^ ((rem.len() as u64) << 56), K2);
        }
        self.state = h;
    }

    #[inline]
    fn write_len_prefixed(&mut self, bytes: &[u8]) {
        self.write_u64(bytes.len() as u64);
        self.write_bytes_raw(bytes);
    }

    #[inline]
    fn finish(self) -> u64 { wymix(self.state ^ K2, K0 ^ K1) }
}

impl io::Write for FastBatchHasher {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write_bytes_raw(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> { Ok(()) }
}

#[inline]
fn hash_time_unit(h: &mut FastBatchHasher, u: &TimeUnit) {
    h.write_u8(match u {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 2,
        TimeUnit::Microsecond => 3,
        TimeUnit::Nanosecond => 4,
    });
}

fn hash_metadata<'a>(h: &mut FastBatchHasher, iter: impl Iterator<Item = (&'a String, &'a String)>) {
    let mut pairs: Vec<(&str, &str)> = iter.map(|(k, v)| (k.as_str(), v.as_str())).collect();
    if pairs.is_empty() {
        h.write_u8(0);
        return;
    }
    pairs.sort_unstable();
    h.write_u64(pairs.len() as u64);
    for (k, v) in pairs {
        h.write_len_prefixed(k.as_bytes());
        h.write_len_prefixed(v.as_bytes());
    }
}

fn hash_data_type(h: &mut FastBatchHasher, dt: &DataType) {
    match dt {
        DataType::Null => h.write_u8(1),
        DataType::Boolean => h.write_u8(2),
        DataType::Int8 => h.write_u8(3),
        DataType::Int16 => h.write_u8(4),
        DataType::Int32 => h.write_u8(5),
        DataType::Int64 => h.write_u8(6),
        DataType::UInt8 => h.write_u8(7),
        DataType::UInt16 => h.write_u8(8),
        DataType::UInt32 => h.write_u8(9),
        DataType::UInt64 => h.write_u8(10),
        DataType::Float16 => h.write_u8(11),
        DataType::Float32 => h.write_u8(12),
        DataType::Float64 => h.write_u8(13),
        DataType::Utf8 => h.write_u8(14),
        DataType::LargeUtf8 => h.write_u8(15),
        DataType::Utf8View => h.write_u8(16),
        DataType::Binary => h.write_u8(17),
        DataType::LargeBinary => h.write_u8(18),
        DataType::BinaryView => h.write_u8(19),
        DataType::Date32 => h.write_u8(20),
        DataType::Date64 => h.write_u8(21),
        DataType::FixedSizeBinary(w) => { h.write_u8(22); h.write_u64(*w as u64); }
        DataType::Time32(u) => { h.write_u8(23); hash_time_unit(h, u); }
        DataType::Time64(u) => { h.write_u8(24); hash_time_unit(h, u); }
        DataType::Duration(u) => { h.write_u8(25); hash_time_unit(h, u); }
        DataType::Timestamp(u, tz) => {
            h.write_u8(26);
            hash_time_unit(h, u);
            match tz {
                Some(z) => { h.write_u8(1); h.write_len_prefixed(z.as_bytes()); }
                None => h.write_u8(0),
            }
        }
        DataType::Interval(u) => {
            h.write_u8(27);
            h.write_u8(match u { IntervalUnit::YearMonth => 1, IntervalUnit::DayTime => 2, IntervalUnit::MonthDayNano => 3 });
        }
        DataType::Decimal128(p, s) => { h.write_u8(28); h.write_u8(*p); h.write_u8(*s as u8); }
        DataType::Decimal256(p, s) => { h.write_u8(29); h.write_u8(*p); h.write_u8(*s as u8); }
        DataType::List(f) => { h.write_u8(30); hash_field(h, f); }
        DataType::LargeList(f) => { h.write_u8(31); hash_field(h, f); }
        DataType::FixedSizeList(f, n) => { h.write_u8(32); h.write_u64(*n as u64); hash_field(h, f); }
        DataType::Struct(fs) => {
            h.write_u8(33);
            h.write_u64(fs.len() as u64);
            for f in fs { hash_field(h, f); }
        }
        DataType::Map(f, sorted) => { h.write_u8(34); h.write_u8(u8::from(*sorted)); hash_field(h, f); }
        other => { h.write_u8(255); h.write_len_prefixed(format!("{other:?}").as_bytes()); }
    }
}

fn hash_field(h: &mut FastBatchHasher, f: &Field) {
    h.write_len_prefixed(f.name().as_bytes());
    h.write_u8(u8::from(f.is_nullable()));
    hash_data_type(h, f.data_type());
    hash_metadata(h, f.metadata().iter());
}

fn hash_schema(h: &mut FastBatchHasher, schema: &Schema) {
    h.write_u64(schema.fields().len() as u64);
    for f in schema.fields() { hash_field(h, f); }
    hash_metadata(h, schema.metadata().iter());
}

#[inline]
fn hash_bit_buffer(h: &mut FastBatchHasher, buf: &BooleanBuffer) {
    let chunks = buf.bit_chunks();
    for word in chunks.iter() { h.write_u64(word); }
    let rem_len = chunks.remainder_len();
    if rem_len > 0 {
        h.write_u64(chunks.remainder_bits() & ((1u64 << rem_len) - 1));
    }
}

#[inline]
fn hash_nulls(h: &mut FastBatchHasher, nulls: Option<&NullBuffer>, len: usize) -> bool {
    h.write_u64(len as u64);
    if let Some(nb) = nulls.filter(|n| n.null_count() > 0) {
        h.write_u8(1);
        hash_bit_buffer(h, nb.inner());
        true
    } else {
        h.write_u8(0);
        false
    }
}

#[inline]
fn fixed_elem_width(dt: &DataType) -> Option<usize> {
    Some(match dt {
        DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 | DataType::Float16 => 2,
        DataType::Int32 | DataType::UInt32 | DataType::Float32
        | DataType::Date32 | DataType::Time32(_) | DataType::Interval(IntervalUnit::YearMonth) => 4,
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Date64
        | DataType::Time64(_) | DataType::Timestamp(_, _) | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::DayTime) => 8,
        DataType::Decimal128(_, _) | DataType::Interval(IntervalUnit::MonthDayNano) => 16,
        DataType::Decimal256(_, _) => 32,
        DataType::FixedSizeBinary(w) => usize::try_from(*w).ok()?,
        _ => return None,
    })
}

fn hash_bytes_with_offsets<O: OffsetSizeTrait>(
    h: &mut FastBatchHasher,
    offsets: &[O],
    data: &[u8],
    nulls: Option<&NullBuffer>,
    has_nulls: bool,
) {
    let len = offsets.len().saturating_sub(1);
    if len == 0 { return; }
    if !has_nulls {
        let base = offsets[0].as_usize();
        let end = offsets[len].as_usize();
        for o in &offsets[1..] { h.write_u64((o.as_usize() - base) as u64); }
        h.write_len_prefixed(&data[base..end]);
    } else {
        let nb = nulls.unwrap();
        for i in 0..len {
            if nb.is_valid(i) {
                h.write_len_prefixed(&data[offsets[i].as_usize()..offsets[i + 1].as_usize()]);
            }
        }
    }
}

#[inline]
fn hash_one_view(h: &mut FastBatchHasher, v: u128, data_bufs: &[Buffer]) {
    let len = (v as u32) as usize;
    h.write_u64(len as u64);
    if len <= 12 {
        let raw = v.to_le_bytes();
        h.write_bytes_raw(&raw[4..4 + len]);
    } else {
        let bidx = ((v >> 64) as u32) as usize;
        let boff = ((v >> 96) as u32) as usize;
        h.write_bytes_raw(&data_bufs[bidx].as_slice()[boff..boff + len]);
    }
}

fn hash_views(
    h: &mut FastBatchHasher,
    views: &[u128],
    data_bufs: &[Buffer],
    nulls: Option<&NullBuffer>,
    has_nulls: bool,
) {
    if !has_nulls {
        for &v in views { hash_one_view(h, v, data_bufs); }
    } else {
        let nb = nulls.unwrap();
        for (i, &v) in views.iter().enumerate() {
            if nb.is_valid(i) { hash_one_view(h, v, data_bufs); }
        }
    }
}

fn hash_list_offsets<O: OffsetSizeTrait>(h: &mut FastBatchHasher, offsets: &[O], len: usize) -> (usize, usize) {
    let base = offsets[0].as_usize();
    let end = offsets[len].as_usize();
    for o in &offsets[1..] { h.write_u64((o.as_usize() - base) as u64); }
    (base, end)
}

fn hash_array_fallback_ipc(h: &mut FastBatchHasher, arr: &dyn Array) -> Result<(), ConnectorError> {
    let field = Field::new("c", arr.data_type().clone(), true);
    let schema = Arc::new(Schema::new(vec![field]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![arrow_array::make_array(arr.to_data())])?;
    let mut w = StreamWriter::try_new(&mut *h, schema.as_ref())?;
    if rb.num_rows() > 0 { w.write(&rb)?; }
    w.finish()?;
    Ok(())
}

fn hash_array(h: &mut FastBatchHasher, arr: &dyn Array) -> Result<(), ConnectorError> {
    let len = arr.len();
    let has_nulls = hash_nulls(h, arr.nulls(), len);
    if len == 0 || matches!(arr.data_type(), DataType::Null) {
        return Ok(());
    }
    if let Some(w) = fixed_elem_width(arr.data_type()) {
        let data = arr.to_data();
        let off = data.offset();
        let raw = &data.buffers()[0].as_slice()[off * w..(off + len) * w];
        if !has_nulls {
            h.write_bytes_raw(raw);
        } else {
            let nb = arr.nulls().unwrap();
            for i in 0..len {
                if nb.is_valid(i) { h.write_bytes_raw(&raw[i * w..(i + 1) * w]); }
            }
        }
        return Ok(());
    }
    match arr.data_type() {
        DataType::Boolean => {
            let ba = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            if !has_nulls {
                hash_bit_buffer(h, ba.values());
            } else {
                let vc = ba.values().bit_chunks();
                let nc = arr.nulls().unwrap().inner().bit_chunks();
                for (vw, nw) in vc.iter().zip(nc.iter()) { h.write_u64(vw & nw); }
                let rem_len = vc.remainder_len();
                if rem_len > 0 {
                    h.write_u64(vc.remainder_bits() & nc.remainder_bits() & ((1u64 << rem_len) - 1));
                }
            }
            Ok(())
        }
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
            hash_bytes_with_offsets(h, a.value_offsets(), a.value_data(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::Binary => {
            let a = arr.as_any().downcast_ref::<BinaryArray>().unwrap();
            hash_bytes_with_offsets(h, a.value_offsets(), a.value_data(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::LargeUtf8 => {
            let a = arr.as_any().downcast_ref::<LargeStringArray>().unwrap();
            hash_bytes_with_offsets(h, a.value_offsets(), a.value_data(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::LargeBinary => {
            let a = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            hash_bytes_with_offsets(h, a.value_offsets(), a.value_data(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::Utf8View => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            hash_views(h, a.views(), a.data_buffers(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::BinaryView => {
            let a = arr.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            hash_views(h, a.views(), a.data_buffers(), a.nulls(), has_nulls);
            Ok(())
        }
        DataType::Struct(_) if !has_nulls => {
            for col in arr.as_any().downcast_ref::<StructArray>().unwrap().columns() {
                hash_array(h, col.as_ref())?;
            }
            Ok(())
        }
        DataType::List(_) if !has_nulls => {
            let l = arr.as_any().downcast_ref::<ListArray>().unwrap();
            let (base, end) = hash_list_offsets(h, l.value_offsets(), len);
            hash_array(h, l.values().slice(base, end - base).as_ref())
        }
        DataType::LargeList(_) if !has_nulls => {
            let l = arr.as_any().downcast_ref::<LargeListArray>().unwrap();
            let (base, end) = hash_list_offsets(h, l.value_offsets(), len);
            hash_array(h, l.values().slice(base, end - base).as_ref())
        }
        DataType::FixedSizeList(_, n) if !has_nulls => {
            let l = arr.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
            let sz = (*n).max(0) as usize;
            h.write_u64(sz as u64);
            hash_array(h, l.values().slice(l.offset() * sz, len * sz).as_ref())
        }
        DataType::Map(_, _) if !has_nulls => {
            let m = arr.as_any().downcast_ref::<MapArray>().unwrap();
            let (base, end) = hash_list_offsets(h, m.value_offsets(), len);
            let entries = m.entries().slice(base, end - base);
            hash_array(h, &entries)
        }
        _ => hash_array_fallback_ipc(h, arr),
    }
}

/// Zero-IPC deterministic 64-bit hash over a sequence of [`RecordBatch`]es.
pub(crate) fn hash_record_batches_direct(batches: &[&RecordBatch]) -> Result<u64, ConnectorError> {
    let mut h = FastBatchHasher::new();
    h.write_u64(batches.len() as u64);
    for b in batches {
        hash_schema(&mut h, b.schema().as_ref());
        h.write_u64(b.num_rows() as u64);
        for col in b.columns() { hash_array(&mut h, col.as_ref())?; }
    }
    Ok(h.finish())
}
