//! Snowflake REST Timestamp/Watermark Parsing & Typed `DeltaBatch` Row Decoding (`snowflake::decode`).

#![forbid(unsafe_code)]

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::ConnectorError;
use deltaring_core::{civil_from_days, DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use crate::formats::columnar::ColumnBuilder;
use crate::snowflake::sql::escape_sql_string;

fn is_valid_decimal_literal(s: &str) -> bool {
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    let mut seen_dot = false;
    let mut digits = 0usize;
    for b in body.bytes() {
        if b.is_ascii_digit() {
            digits += 1;
        } else if b == b'.' && !seen_dot {
            seen_dot = true;
        } else {
            return false;
        }
    }
    digits > 0
}

fn validate_numeric_watermark(s: &str, dt: &DataType) -> Result<(), ConnectorError> {
    let ok = match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => {
            s.parse::<i128>().is_ok()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
            s.parse::<u128>().is_ok()
        }
        DataType::Float32 | DataType::Float64 => {
            !s.is_empty()
                && s.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
                && s.parse::<f64>().is_ok_and(f64::is_finite)
        }
        DataType::Decimal128(_, _) => is_valid_decimal_literal(s),
        _ => true,
    };
    if !ok {
        return Err(ConnectorError::Protocol(format!(
            "invalid numeric Snowflake watermark cursor for {dt:?}"
        )));
    }
    Ok(())
}

/// Validates and formats a Snowflake watermark cursor literal for `WHERE "wm" > ...`,
/// rejecting non-numeric injections for numeric types and preserving nanosecond precision for `TIMESTAMP(9)`.
pub fn try_format_watermark_sql_literal(raw: &str, dt: &DataType) -> Result<String, ConnectorError> {
    let s = raw.trim();
    match dt {
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
        | DataType::Float32 | DataType::Float64 | DataType::Decimal128(_, _) => {
            validate_numeric_watermark(s, dt)?;
            Ok(s.to_string())
        }
        DataType::Date32 | DataType::Date64 => match s.parse::<i64>() {
            Ok(days) => {
                if !(-719_162..=2_932_896).contains(&days) {
                    return Err(ConnectorError::Protocol(format!(
                        "Snowflake DATE watermark days out of valid range (0001-01-01..=9999-12-31): {days}"
                    )));
                }
                let (y, m, d) = civil_from_days(days);
                Ok(format!("DATE '{y:04}-{m:02}-{d:02}'"))
            }
            Err(_) => Ok(format!("DATE '{}'", escape_sql_string(s))),
        },
        DataType::Timestamp(_, tz) => {
            let iso = parse_snowflake_epoch_secs_nanos(s)
                .map(|(secs, rem_ns)| format_timestamp_ns_iso(secs, rem_ns, tz.is_some()))
                .unwrap_or_else(|| s.to_string());
            Ok(format!(
                "{}('{}')",
                if tz.is_some() { "TO_TIMESTAMP_TZ" } else { "TO_TIMESTAMP_NTZ" },
                escape_sql_string(&iso)
            ))
        }
        _ => Ok(format!("'{}'", escape_sql_string(s))),
    }
}

/// Formats a Snowflake watermark cursor value for `WHERE "wm" > ...` according to its Arrow type
/// (safe against SQL injection even when called directly with untrusted strings).
pub fn format_watermark_sql_literal(raw: &str, dt: &DataType) -> String {
    try_format_watermark_sql_literal(raw, dt)
        .unwrap_or_else(|_| format!("'{}'", escape_sql_string(raw.trim())))
}

pub(crate) fn parse_sec_frac_nanos(raw: &str) -> Option<(bool, i128, i128)> {
    let (neg, body) = match raw.as_bytes().first()? {
        b'-' => (true, &raw[1..]),
        b'+' => (false, &raw[1..]),
        _ => (false, raw),
    };
    let (sec_str, frac_str) = match body.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (body, None),
    };
    if sec_str.is_empty() || !sec_str.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let secs = sec_str.parse::<i128>().ok()?;
    let mut nanos = 0i128;
    if let Some(f) = frac_str {
        if f.is_empty() || !f.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        let mut scale = 100_000_000i128;
        for b in f.bytes().take(9) {
            nanos += i128::from(b - b'0') * scale;
            scale /= 10;
        }
    }
    Some((neg, secs, nanos))
}

/// Parses Snowflake SQL REST v2 epoch-seconds (`"1704067200.123456789"` or `"1704067200.123456789 1440"`)
/// into exact `(utc_epoch_secs, rem_nanos_0_to_999_999_999)` without truncating sub-microsecond nanoseconds.
pub(crate) fn parse_snowflake_epoch_secs_nanos(raw: &str) -> Option<(i64, u32)> {
    let s = raw.trim();
    if s.is_empty() || s.contains(['T', 't']) || s.get(4..5) == Some("-") {
        return None;
    }
    let (epoch_part, tz_part) = match s.split_once(' ') {
        Some((a, b)) => (a, Some(b.trim())),
        None => (s, None),
    };
    if let Some(tz) = tz_part {
        tz.parse::<i32>().ok()?;
    }
    let (neg, secs, nanos) = parse_sec_frac_nanos(epoch_part)?;
    let total_ns = {
        let m = secs.checked_mul(1_000_000_000)?.checked_add(nanos)?;
        if neg { -m } else { m }
    };
    let utc_secs = i64::try_from(total_ns.div_euclid(1_000_000_000)).ok()?;
    let rem_ns = total_ns.rem_euclid(1_000_000_000) as u32;
    Some((utc_secs, rem_ns))
}

/// Parses Snowflake SQL REST v2 epoch-seconds timestamps (`"1704067200.123456000"` or
/// `"1704067200.123456000 1440"`) using exact integer arithmetic.
pub fn parse_snowflake_timestamp(raw: &str, unit: TimeUnit) -> Option<i64> {
    let (utc_secs, rem_ns) = parse_snowflake_epoch_secs_nanos(raw)?;
    let signed_ns = i128::from(utc_secs)
        .checked_mul(1_000_000_000)?
        .checked_add(i128::from(rem_ns))?;
    let scaled = match unit {
        TimeUnit::Second => i128::from(utc_secs),
        TimeUnit::Millisecond => signed_ns.div_euclid(1_000_000),
        TimeUnit::Microsecond => signed_ns.div_euclid(1_000),
        TimeUnit::Nanosecond => signed_ns,
    };
    i64::try_from(scaled).ok()
}

fn format_timestamp_ns_iso(secs: i64, rem_ns: u32, has_tz: bool) -> String {
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let rem = secs.rem_euclid(86_400) as u32;
    let mut out = String::with_capacity(36);
    let _ = write!(&mut out, "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}", rem / 3600, (rem % 3600) / 60, rem % 60);
    if rem_ns > 0 {
        if rem_ns.is_multiple_of(1_000) {
            let _ = write!(&mut out, ".{:06}", rem_ns / 1_000);
        } else {
            let _ = write!(&mut out, ".{rem_ns:09}");
        }
    }
    if has_tz {
        out.push('Z');
    }
    out
}

/// Decodes Snowflake SQL REST API v2 `data: [[Option<String>]]` directly into a typed [`DeltaBatch`]
/// with strict per-row `1-bit dlq_mask` error isolation (never batch-killing on malformed cells).
pub fn decode_sf_rows_to_delta_batch(
    rows: &[Vec<Option<String>>],
    schema: &SchemaRef,
    pipeline_id: u32,
    epoch_id: u64,
    seq: u32,
) -> Result<DeltaBatch, ConnectorError> {
    let ncols = schema.fields().len();
    let mut builders: Vec<ColumnBuilder> = schema
        .fields()
        .iter()
        .map(|f| ColumnBuilder::new(f.data_type(), rows.len()))
        .collect::<Result<_, _>>()?;
    let mut dlq = LazyDlqBuilder::new(rows.len());
    for (r_idx, row) in rows.iter().enumerate() {
        let mut dirty = row.len() != ncols;
        for (c_idx, b) in builders.iter_mut().enumerate() {
            match row.get(c_idx).and_then(|c| c.as_deref()) {
                None => b.append_null(),
                Some(raw) => {
                    if !append_sf_cell(b, raw) {
                        dirty = true;
                    }
                }
            }
        }
        if dirty {
            dlq.mark_dirty(r_idx, DlqErrorCode::ParseError);
        }
    }
    let (mut arrays, mut out_fields) = (Vec::with_capacity(ncols), Vec::with_capacity(ncols));
    for (f, b) in schema.fields().iter().zip(builders) {
        let arr = b.finish();
        let nullable = f.is_nullable() || arr.null_count() > 0;
        out_fields.push(Arc::new(
            Field::new(f.name(), arr.data_type().clone(), nullable).with_metadata(f.metadata().clone()),
        ));
        arrays.push(arr);
    }
    let out_schema = Arc::new(Schema::new_with_metadata(out_fields, schema.metadata().clone()));
    let payload = RecordBatch::try_new_with_options(
        out_schema,
        arrays,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
    )?;
    let (dlq_mask, dlq_entries) = dlq.finish();
    let env = FrameEnvelope::new_data(pipeline_id, 1, 0, epoch_id, 0, seq, rows.len() as u32);
    let mut db = DeltaBatch::try_new(env, payload, dlq_mask, None)?;
    db.dlq_entries = dlq_entries;
    Ok(db)
}

fn append_sf_cell(builder: &mut ColumnBuilder, raw: &str) -> bool {
    match builder {
        ColumnBuilder::Timestamp { unit, values, .. } => match parse_snowflake_timestamp(raw, *unit) {
            Some(v) => { values.push(Some(v)); true }
            None => builder.append_str(raw),
        },
        ColumnBuilder::Time64Us(b) => {
            if !raw.contains(':') {
                if let Some((false, secs, nanos)) = parse_sec_frac_nanos(raw.trim()) {
                    if (0..86_400).contains(&secs) {
                        b.append_value((secs * 1_000_000 + nanos / 1_000) as i64);
                        return true;
                    }
                }
            }
            builder.append_str(raw)
        }
        ColumnBuilder::BinaryView(b) => {
            let t = raw.trim();
            let s = t
                .strip_prefix("0x")
                .or_else(|| t.strip_prefix("0X"))
                .or_else(|| t.strip_prefix("\\x"))
                .unwrap_or(t);
            match hex::decode(s) {
                Ok(bytes) => { b.append_value(&bytes); true }
                Err(_) => { b.append_null(); false }
            }
        }
        ColumnBuilder::Ext(ext_b) => {
            use crate::formats::columnar::ext::ExtColumnBuilder;
            match ext_b {
                ExtColumnBuilder::Time32Sec(b) if !raw.contains(':') => {
                    match parse_sec_frac_nanos(raw.trim()).filter(|(neg, s, _)| !*neg && (0..86_400).contains(s)) {
                        Some((_, secs, _)) => { b.append_value(secs as i32); true }
                        None => builder.append_str(raw),
                    }
                }
                ExtColumnBuilder::Time32Ms(b) if !raw.contains(':') => {
                    match parse_sec_frac_nanos(raw.trim()).filter(|(neg, s, _)| !*neg && (0..86_400).contains(s)) {
                        Some((_, secs, nanos)) => { b.append_value((secs * 1_000 + nanos / 1_000_000) as i32); true }
                        None => builder.append_str(raw),
                    }
                }
                ExtColumnBuilder::Time64Ns(b) if !raw.contains(':') => {
                    match parse_sec_frac_nanos(raw.trim()).filter(|(neg, s, _)| !*neg && (0..86_400).contains(s)) {
                        Some((_, secs, nanos)) => { b.append_value((secs * 1_000_000_000 + nanos) as i64); true }
                        None => builder.append_str(raw),
                    }
                }
                ExtColumnBuilder::FixedSizeBin { builder: b, byte_width } => {
                    let t = raw.trim();
                    let s = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")).or_else(|| t.strip_prefix("\\x")).unwrap_or(t);
                    match hex::decode(s) {
                        Ok(bytes) if bytes.len() == *byte_width => b.append_value(&bytes).is_ok(),
                        _ => { b.append_null(); false }
                    }
                }
                _ => builder.append_str(raw),
            }
        }
        _ => builder.append_str(raw),
    }
}
