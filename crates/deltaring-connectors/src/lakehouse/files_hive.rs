//! Standalone Hive `col=val` Partition Formatting, Grouping & Path Injection (`lakehouse::files_hive`).
//!
//! Zero dependency on the optional `formats` feature: formats Arrow scalars directly using
//! `deltaring_core::{civil_from_days, days_from_civil, format_decimal128}`, builds zero-copy
//! row-index partition buckets with optional `exclude_partition_cols` projection, and parses /
//! injects Hive `col=val` path segments into Arrow `RecordBatch` / `DeltaBatch` values on readback.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{
    new_null_array, Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, Date32Array,
    Date64Array, Decimal128Array, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
    Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, RecordBatchOptions, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_cast::{cast_with_options, CastOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_select::take::take_record_batch;
use deltaring_core::{civil_from_days, days_from_civil, format_decimal128, DeltaBatch};

use crate::auth_crypto::hex_lower;
use crate::error::LakehouseError;
use crate::http_sync::uri_encode_component;

/// Canonical Hive sentinel string for `NULL` partition values.
pub const HIVE_DEFAULT_PARTITION: &str = "__HIVE_DEFAULT_PARTITION__";

/// Decodes RFC 3986 percent-encoded bytes (`%2F`, `%3D`, `%25`, etc.) back to UTF-8 text.
pub fn uri_decode_component(raw: &str) -> String {
    let (bytes, mut out, mut i) = (raw.as_bytes(), Vec::with_capacity(raw.len()), 0usize);
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((hi << 4) | lo); i += 3; continue;
            }
        }
        out.push(bytes[i]); i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b { b'0'..=b'9' => Some(b - b'0'), b'a'..=b'f' => Some(b - b'a' + 10), b'A'..=b'F' => Some(b - b'A' + 10), _ => None }
}

/// Formats Arrow `Date32` days since Unix epoch into ISO-8601 `YYYY-MM-DD`.
pub fn format_date32_iso(days: i32) -> String {
    let (y, m, d) = civil_from_days(i64::from(days));
    if y < 0 { format!("-{:04}-{m:02}-{d:02}", y.unsigned_abs()) } else { format!("{y:04}-{m:02}-{d:02}") }
}

/// Formats Arrow `Time32`/`Time64` values into ISO-8601 `HH:MM:SS[.frac]`.
pub fn format_time_iso(val: i64, unit: TimeUnit) -> String {
    let (secs, frac, width) = split_subsec(val, unit);
    let (hh, mm, ss) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    if width == 0 || frac == 0 { format!("{hh:02}:{mm:02}:{ss:02}") }
    else { format!("{hh:02}:{mm:02}:{ss:02}.{frac:0width$}") }
}

/// Formats Arrow `Timestamp(unit, tz)` into ISO-8601 `YYYY-MM-DDTHH:MM:SS[.frac][Z]`.
pub fn format_timestamp_iso(val: i64, unit: TimeUnit, has_tz: bool) -> String {
    let (secs, frac, width) = split_subsec(val, unit);
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400) as u32);
    let (y, m, d) = civil_from_days(days);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let z = if has_tz { "Z" } else { "" };
    let y_s = if y < 0 { format!("-{:04}", y.unsigned_abs()) } else { format!("{y:04}") };
    if width == 0 { format!("{y_s}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}{z}") }
    else { format!("{y_s}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}.{frac:0width$}{z}") }
}

#[inline]
fn split_subsec(val: i64, unit: TimeUnit) -> (i64, u32, usize) {
    match unit {
        TimeUnit::Second => (val, 0, 0),
        TimeUnit::Millisecond => (val.div_euclid(1_000), val.rem_euclid(1_000) as u32, 3),
        TimeUnit::Microsecond => (val.div_euclid(1_000_000), val.rem_euclid(1_000_000) as u32, 6),
        TimeUnit::Nanosecond => (val.div_euclid(1_000_000_000), val.rem_euclid(1_000_000_000) as u32, 9),
    }
}

#[inline]
fn read_timestamp_raw(col: &dyn Array, row: usize, unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => col.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row),
        TimeUnit::Millisecond => col.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row),
        TimeUnit::Microsecond => col.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row),
        TimeUnit::Nanosecond => col.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row),
    }
}

/// Formats a single Arrow cell as plain UTF-8 text (zero `formats` feature dependency).
/// Returns `Ok(false)` when the cell is `NULL`.
pub fn write_arrow_scalar_plain(out: &mut String, col: &dyn Array, row: usize) -> Result<bool, LakehouseError> {
    if col.is_null(row) { return Ok(false); }
    macro_rules! fmt_p { ($ty:ty) => {{ let _ = write!(out, "{}", col.as_any().downcast_ref::<$ty>().unwrap().value(row)); }}; }
    match col.data_type() {
        DataType::Null => return Ok(false),
        DataType::Boolean => out.push_str(if col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { "true" } else { "false" }),
        DataType::Int8 => fmt_p!(Int8Array), DataType::Int16 => fmt_p!(Int16Array),
        DataType::Int32 => fmt_p!(Int32Array), DataType::Int64 => fmt_p!(Int64Array),
        DataType::UInt8 => fmt_p!(UInt8Array), DataType::UInt16 => fmt_p!(UInt16Array),
        DataType::UInt32 => fmt_p!(UInt32Array), DataType::UInt64 => fmt_p!(UInt64Array),
        DataType::Float32 => fmt_p!(Float32Array), DataType::Float64 => fmt_p!(Float64Array),
        DataType::Utf8View => out.push_str(col.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Utf8 => out.push_str(col.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => out.push_str(col.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::BinaryView => { out.push_str("0x"); out.push_str(&hex_lower(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))); }
        DataType::Binary => { out.push_str("0x"); out.push_str(&hex_lower(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))); }
        DataType::LargeBinary => { out.push_str("0x"); out.push_str(&hex_lower(col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))); }
        DataType::Date32 => out.push_str(&format_date32_iso(col.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Date64 => out.push_str(&format_date32_iso(col.as_any().downcast_ref::<Date64Array>().unwrap().value(row).div_euclid(86_400_000) as i32)),
        DataType::Time32(TimeUnit::Second) => out.push_str(&format_time_iso(i64::from(col.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)), TimeUnit::Second)),
        DataType::Time32(TimeUnit::Millisecond) => out.push_str(&format_time_iso(i64::from(col.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)), TimeUnit::Millisecond)),
        DataType::Time64(TimeUnit::Microsecond) => out.push_str(&format_time_iso(col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row), TimeUnit::Microsecond)),
        DataType::Time64(TimeUnit::Nanosecond) => out.push_str(&format_time_iso(col.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row), TimeUnit::Nanosecond)),
        DataType::Timestamp(u, tz) => out.push_str(&format_timestamp_iso(read_timestamp_raw(col, row, *u), *u, tz.is_some())),
        DataType::Decimal128(_, s) => out.push_str(&format_decimal128(col.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *s)),
        other => return Err(LakehouseError::InvalidInput(format!("unsupported Arrow scalar type: {other:?}"))),
    }
    Ok(true)
}

/// Formats an Arrow scalar as a URL-safe Hive partition directory value.
/// `NULL` maps to `__HIVE_DEFAULT_PARTITION__`; `/`, `=`, `%`, `:`, and reserved bytes are percent-encoded.
pub fn format_hive_partition_value(col: &dyn Array, row: usize) -> Result<String, LakehouseError> {
    let mut buf = String::new();
    Ok(if write_arrow_scalar_plain(&mut buf, col, row)? { uri_encode_component(&buf) } else { HIVE_DEFAULT_PARTITION.to_string() })
}

/// Builds deterministic sorted row-index buckets (`col1=v1/col2=v2 -> Vec<row_idx>`) without copying payload data.
pub fn build_hive_partition_indices(batch: &RecordBatch, partition_by: &[String]) -> Result<BTreeMap<String, Vec<u32>>, LakehouseError> {
    let schema = batch.schema();
    let mut col_specs = Vec::with_capacity(partition_by.len());
    for col_name in partition_by {
        let idx = schema.index_of(col_name).map_err(|_| LakehouseError::InvalidInput(format!("files sink partition column '{col_name}' missing")))?;
        col_specs.push((uri_encode_component(col_name), batch.column(idx).as_ref()));
    }
    let mut groups: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    let (mut key_buf, mut val_buf) = (String::with_capacity(partition_by.len() * 24), String::with_capacity(32));
    for row in 0..batch.num_rows() {
        key_buf.clear();
        for (i, (enc_name, col)) in col_specs.iter().enumerate() {
            if i > 0 { key_buf.push('/'); }
            key_buf.push_str(enc_name); key_buf.push('='); val_buf.clear();
            if write_arrow_scalar_plain(&mut val_buf, *col, row)? { key_buf.push_str(&uri_encode_component(&val_buf)); }
            else { key_buf.push_str(HIVE_DEFAULT_PARTITION); }
        }
        if let Some(bucket) = groups.get_mut(&key_buf) { bucket.push(row as u32); }
        else { groups.insert(key_buf.clone(), vec![row as u32]); }
    }
    Ok(groups)
}

/// Projects `batch` by omitting columns named in `exclude` (O(1) `Arc` column clone).
pub fn project_excluding_columns(batch: &RecordBatch, exclude: &[String]) -> Result<RecordBatch, LakehouseError> {
    if exclude.is_empty() { return Ok(batch.clone()); }
    let skip: HashSet<&str> = exclude.iter().map(String::as_str).collect();
    let schema = batch.schema();
    let (mut fields, mut cols) = (Vec::with_capacity(schema.fields().len()), Vec::with_capacity(batch.num_columns()));
    for (i, f) in schema.fields().iter().enumerate() {
        if !skip.contains(f.name().as_str()) {
            fields.push(Arc::clone(f));
            cols.push(Arc::clone(batch.column(i)));
        }
    }
    if fields.is_empty() {
        return Err(LakehouseError::InvalidInput("exclude_partition_cols would leave zero data columns in output file".into()));
    }
    let out_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    Ok(RecordBatch::try_new_with_options(out_schema, cols, &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())))?)
}

/// Splits a single `RecordBatch` into Hive-partitioned `(pdir, sub_batch)` slices,
/// skipping `take_record_batch` completely when all rows fall in one partition.
pub fn group_batch_by_hive_partitions(
    batch: &RecordBatch,
    partition_by: &[String],
    exclude_partition_cols: bool,
) -> Result<Vec<(String, RecordBatch)>, LakehouseError> {
    if batch.num_rows() == 0 { return Ok(Vec::new()); }
    if partition_by.is_empty() { return Ok(vec![(String::new(), batch.clone())]); }
    let groups = build_hive_partition_indices(batch, partition_by)?;
    let base = if exclude_partition_cols { project_excluding_columns(batch, partition_by)? } else { batch.clone() };
    if groups.len() == 1 {
        let (dir, _) = groups.into_iter().next().expect("single group");
        return Ok(vec![(dir, base)]);
    }
    let mut out = Vec::with_capacity(groups.len());
    for (dir, idxs) in groups {
        out.push((dir, take_record_batch(&base, &UInt32Array::from(idxs))?));
    }
    Ok(out)
}

/// Extracts percent-decoded `(column, value)` Hive partition segments from a relative object key.
pub fn parse_hive_path_segments(rel_key: &str) -> Vec<(String, String)> {
    let clean = rel_key.replace('\\', "/");
    let Some((dir_only, _)) = clean.rsplit_once('/') else { return Vec::new(); };
    dir_only
        .split('/')
        .filter_map(|seg| seg.split_once('='))
        .filter(|(k, _)| !k.is_empty())
        .map(|(k, v)| (uri_decode_component(k), uri_decode_component(v)))
        .collect()
}

/// Appends nullable `Utf8View` fields for any Hive path partition columns absent from `base_schema`.
pub fn merge_hive_schema(base_schema: &SchemaRef, rel_key: &str) -> SchemaRef {
    let segs = parse_hive_path_segments(rel_key);
    if segs.is_empty() { return Arc::clone(base_schema); }
    let mut fields: Vec<Arc<Field>> = base_schema.fields().iter().cloned().collect();
    let mut seen: HashSet<String> = fields.iter().map(|f| f.name().clone()).collect();
    for (col, _) in segs {
        if seen.insert(col.clone()) {
            fields.push(Arc::new(Field::new(col, DataType::Utf8View, true)));
        }
    }
    Arc::new(Schema::new_with_metadata(fields, base_schema.metadata().clone()))
}

/// Builds a constant Arrow array of length `len` from a decoded Hive partition value string.
pub fn build_constant_hive_column(raw_val: &str, dt: &DataType, len: usize) -> Result<ArrayRef, LakehouseError> {
    if raw_val == HIVE_DEFAULT_PARTITION {
        return Ok(new_null_array(dt, len));
    }
    let bad = || LakehouseError::InvalidInput(format!("cannot parse Hive partition value '{raw_val}' as {dt:?}"));
    Ok(match dt {
        DataType::Utf8View => Arc::new(StringViewArray::from(vec![raw_val; len])),
        DataType::Utf8 => Arc::new(StringArray::from(vec![raw_val; len])),
        DataType::LargeUtf8 => Arc::new(LargeStringArray::from(vec![raw_val; len])),
        DataType::Boolean => {
            let b = match raw_val.trim() {
                "true" | "TRUE" | "True" | "1" => true,
                "false" | "FALSE" | "False" | "0" => false,
                _ => return Err(bad()),
            };
            Arc::new(BooleanArray::from(vec![b; len]))
        }
        DataType::Date32 => Arc::new(Date32Array::from(vec![parse_date32_iso(raw_val).ok_or_else(bad)?; len])),
        DataType::Timestamp(u, tz) => {
            let v = parse_timestamp_iso(raw_val, *u).ok_or_else(bad)?;
            match u {
                TimeUnit::Second => Arc::new(TimestampSecondArray::from(vec![v; len]).with_timezone_opt(tz.clone())),
                TimeUnit::Millisecond => Arc::new(TimestampMillisecondArray::from(vec![v; len]).with_timezone_opt(tz.clone())),
                TimeUnit::Microsecond => Arc::new(TimestampMicrosecondArray::from(vec![v; len]).with_timezone_opt(tz.clone())),
                TimeUnit::Nanosecond => Arc::new(TimestampNanosecondArray::from(vec![v; len]).with_timezone_opt(tz.clone())),
            }
        }
        DataType::Decimal128(p, s) => {
            let v = parse_decimal128_exact(raw_val, *p, *s).ok_or_else(bad)?;
            Arc::new(Decimal128Array::from(vec![v; len]).with_precision_and_scale(*p, *s)?)
        }
        other => {
            let sa: ArrayRef = Arc::new(StringArray::from(vec![raw_val.trim(); len]));
            cast_with_options(&sa, other, &CastOptions { safe: false, ..CastOptions::default() })
                .map_err(|_| bad())?
        }
    })
}

/// Aligns `batch` to `target_schema`, optionally injecting missing Hive partition columns from `rel_key`.
pub fn inject_hive_partition_columns(
    batch: &RecordBatch,
    rel_key: &str,
    target_schema: &SchemaRef,
) -> Result<RecordBatch, LakehouseError> {
    let hive_map: HashMap<String, String> = parse_hive_path_segments(rel_key).into_iter().collect();
    let opts = CastOptions { safe: false, ..CastOptions::default() };
    let rows = batch.num_rows();
    let (mut out_fields, mut cols) = (Vec::with_capacity(target_schema.fields().len()), Vec::with_capacity(target_schema.fields().len()));
    for tf in target_schema.fields() {
        let col = if let Ok(idx) = batch.schema().index_of(tf.name()) {
            let c = batch.column(idx);
            if c.data_type() == tf.data_type() { Arc::clone(c) } else { cast_with_options(c, tf.data_type(), &opts)? }
        } else if let Some(hval) = hive_map.get(tf.name()) {
            build_constant_hive_column(hval, tf.data_type(), rows)?
        } else {
            return Err(LakehouseError::InvalidInput(format!("file column '{}' missing from schema", tf.name())));
        };
        let nullable = tf.is_nullable() || col.null_count() > 0;
        out_fields.push(Arc::new(Field::new(tf.name(), col.data_type().clone(), nullable).with_metadata(tf.metadata().clone())));
        cols.push(col);
    }
    let out_schema = Arc::new(Schema::new_with_metadata(out_fields, target_schema.metadata().clone()));
    Ok(RecordBatch::try_new_with_options(out_schema, cols, &RecordBatchOptions::new().with_row_count(Some(rows)))?)
}

/// Injects missing Hive partition columns into a [`DeltaBatch`], preserving `dlq_mask`, `dlq_entries`, and `z_weights`.
pub fn inject_hive_into_delta_batch(
    db: DeltaBatch,
    rel_key: &str,
    target_schema: &SchemaRef,
) -> Result<DeltaBatch, LakehouseError> {
    let injected = inject_hive_partition_columns(&db.payload, rel_key, target_schema)?;
    let dlq_entries = db.dlq_entries;
    let mut out = DeltaBatch::try_new(db.envelope, injected, db.dlq_mask, db.z_weights)?;
    out.dlq_entries = dlq_entries;
    Ok(out)
}

fn parse_date32_iso(raw: &str) -> Option<i32> {
    let s = raw.trim();
    if let Ok(days) = s.parse::<i32>() { return Some(days); }
    let (neg, rest) = s.strip_prefix('-').map_or((false, s), |r| (true, r));
    let mut p = rest.split('-');
    let (y, m, d) = (p.next()?.parse::<i64>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
    if p.next().is_some() { return None; }
    days_from_civil(if neg { -y } else { y }, m, d)
}

fn split_iso_tz_offset(raw: &str) -> Option<(&str, i64)> {
    if let Some(body) = raw.strip_suffix(['Z', 'z']) {
        return Some((body, 0));
    }
    if !raw.is_ascii() { return None; }
    let bytes = raw.as_bytes();
    let Some(pos) = bytes.iter().rposition(|&b| b == b'+' || b == b'-') else {
        return Some((raw, 0));
    };
    let (body, sign_and_off) = (&raw[..pos], &raw[pos..]);
    let sign = if sign_and_off.starts_with('+') { 1i64 } else { -1i64 };
    let off = &sign_and_off[1..];
    let (h_str, m_str) = if off.len() == 5 && off.as_bytes()[2] == b':' {
        (&off[0..2], &off[3..5])
    } else if off.len() == 4 {
        (&off[0..2], &off[2..4])
    } else {
        return None;
    };
    let (tz_h, tz_m): (i64, i64) = (h_str.parse().ok()?, m_str.parse().ok()?);
    if tz_h > 23 || tz_m > 59 { return None; }
    Some((body, sign * (tz_h * 3600 + tz_m * 60)))
}

fn parse_timestamp_iso(raw: &str, unit: TimeUnit) -> Option<i64> {
    let s = raw.trim();
    if let Ok(v) = s.parse::<i64>() { return Some(v); }
    let sep = s.find(['T', 't', ' '])?;
    let days = i64::from(parse_date32_iso(&s[..sep])?);
    let (time_no_tz, tz_offset_secs) = split_iso_tz_offset(&s[sep + 1..])?;
    let (hms, frac) = time_no_tz.split_once('.').map_or((time_no_tz, None), |(l, r)| (l, Some(r)));
    let mut p = hms.split(':');
    let (h, m, sec) = (p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?, p.next()?.parse::<u32>().ok()?);
    if p.next().is_some() || h > 23 || m > 59 || sec > 59 { return None; }
    let mut ns = 0i64;
    if let Some(f) = frac {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) { return None; }
        let mut sc = 100_000_000i64;
        for b in f.bytes().take(9) { ns += i64::from(b - b'0') * sc; sc /= 10; }
    }
    let total = days.checked_mul(86_400)?.checked_add(i64::from(h * 3600 + m * 60 + sec))?.checked_sub(tz_offset_secs)?;
    match unit {
        TimeUnit::Second => Some(total), TimeUnit::Millisecond => total.checked_mul(1_000)?.checked_add(ns / 1_000_000),
        TimeUnit::Microsecond => total.checked_mul(1_000_000)?.checked_add(ns / 1_000),
        TimeUnit::Nanosecond => total.checked_mul(1_000_000_000)?.checked_add(ns),
    }
}

fn parse_decimal128_exact(raw: &str, precision: u8, scale: i8) -> Option<i128> {
    let s = raw.trim();
    if s.is_empty() || precision == 0 || precision > 38 { return None; }
    let (neg, body) = match s.as_bytes()[0] { b'-' => (true, &s[1..]), b'+' => (false, &s[1..]), _ => (false, s) };
    let (ip, fp) = body.split_once('.').unwrap_or((body, ""));
    if (ip.is_empty() && fp.is_empty()) || !ip.bytes().all(|b| b.is_ascii_digit()) || !fp.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut acc = 0i128;
    for b in ip.bytes() { acc = acc.checked_mul(10)?.checked_add(i128::from(b - b'0'))?; }
    if scale >= 0 {
        let sc = scale as usize;
        if fp.len() > sc && fp[sc..].bytes().any(|b| b != b'0') { return None; }
        for i in 0..sc { acc = acc.checked_mul(10)?.checked_add(fp.as_bytes().get(i).map_or(0, |&b| i128::from(b - b'0')))?; }
    } else {
        if fp.bytes().any(|b| b != b'0') { return None; }
        let div = 10i128.checked_pow(i16::from(scale).unsigned_abs() as u32)?;
        if acc % div != 0 { return None; }
        acc /= div;
    }
    if acc >= 10i128.checked_pow(u32::from(precision))? { return None; }
    Some(if neg { -acc } else { acc })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_hive_uri_decode_and_path_segments_edge_cases() {
        assert_eq!(uri_decode_component("a%2Fb%3Dc%25d%20e"), "a/b=c%d e");
        assert_eq!(uri_decode_component("100%"), "100%");
        assert_eq!(uri_decode_component("bad%ZZhex"), "bad%ZZhex");
        assert_eq!(
            parse_hive_path_segments(r"exports\dt=2026-12-20\region=us%2Feast\part_0.parquet"),
            vec![("dt".into(), "2026-12-20".into()), ("region".into(), "us/east".into())]
        );
        assert!(parse_hive_path_segments("flat_file_col=ignored.parquet").is_empty());
    }

    #[test]
    fn files_hive_exclude_all_columns_fails_safely() {
        let schema = Arc::new(Schema::new(vec![Field::new("dt", DataType::Date32, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Date32Array::from(vec![0]))]).unwrap();
        let err = project_excluding_columns(&rb, &["dt".into()]).unwrap_err();
        assert!(err.to_string().contains("zero data columns"));
    }

    #[test]
    fn files_hive_time_and_negative_date_format_roundtrip() {
        assert_eq!(format_date32_iso(days_from_civil(-45, 3, 15).unwrap()), "-0045-03-15");
        assert_eq!(parse_date32_iso("-0045-03-15"), days_from_civil(-45, 3, 15));
        assert_eq!(format_time_iso(3_661_000_000, TimeUnit::Microsecond), "01:01:01");
        assert_eq!(format_time_iso(3_661_000_500, TimeUnit::Microsecond), "01:01:01.000500");
        assert_eq!(parse_decimal128_exact("500", 10, -2), Some(5));
        assert_eq!(parse_decimal128_exact("-123.45", 10, 2), Some(-12345));
    }
}

