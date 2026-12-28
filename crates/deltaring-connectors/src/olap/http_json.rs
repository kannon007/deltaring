//! Zero-DOM Arrow `RecordBatch` -> StarRocks / Apache Doris JSON Lines (`read_json_by_line: true`) Serializer.

use std::io::Write as _;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, Time32MillisecondArray,
    Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Schema, TimeUnit};
use deltaring_connector::ORDERED_OP_COLUMN;
use deltaring_core::civil_from_days;

use crate::error::LakehouseError;
use crate::olap::olap_ddl::OlapDialect;
#[cfg(feature = "mysql")]
use crate::olap::olap_reflect::OlapKeyModel;

fn format_jsonpath_field(name: &str) -> String {
    let b = name.as_bytes();
    let simple = !b.is_empty()
        && (b[0].is_ascii_alphabetic() || b[0] == b'_')
        && b[1..].iter().all(|c| c.is_ascii_alphanumeric() || *c == b'_');
    if simple {
        format!("$.{name}")
    } else {
        format!("$['{}']", name.replace('\\', "\\\\").replace('\'', "\\'"))
    }
}

/// Builds Stream Load `columns` and optional `jsonpaths` headers for StarRocks / Apache Doris.
pub(crate) fn build_stream_load_column_headers(schema: &Schema, dialect: OlapDialect) -> (String, Option<String>) {
    let is_bin = |dt: &DataType| matches!(dt, DataType::Binary | DataType::LargeBinary | DataType::BinaryView);
    if dialect != OlapDialect::StarRocks || !schema.fields().iter().any(|f| is_bin(f.data_type())) {
        let cols = schema.fields().iter().map(|f| {
            let n = f.name().as_str();
            if n == ORDERED_OP_COLUMN { n.to_string() } else { format!("`{}`", n.replace('`', "``")) }
        }).collect::<Vec<_>>().join(",");
        return (cols, None);
    }
    let (mut paths, mut cols) = (Vec::with_capacity(schema.fields().len()), Vec::with_capacity(schema.fields().len() * 2));
    for (i, f) in schema.fields().iter().enumerate() {
        let name = f.name().as_str();
        paths.push(format_jsonpath_field(name));
        if name == ORDERED_OP_COLUMN {
            cols.push(name.to_string());
        } else {
            let esc = name.replace('`', "``");
            if is_bin(f.data_type()) {
                let mut tmp = format!("__dr_hex_{i}");
                while schema.index_of(&tmp).is_ok() { tmp.push('_'); }
                cols.push(format!("`{tmp}`"));
                cols.push(format!("`{esc}`=unhex(`{tmp}`)"));
            } else {
                cols.push(format!("`{esc}`"));
            }
        }
    }
    (cols.join(","), Some(serde_json::to_string(&paths).expect("jsonpaths serialization")))
}

#[cfg(feature = "mysql")]
fn parse_olap_index_keys_type(raw: &str) -> Option<OlapKeyModel> {
    let up = raw.trim().to_ascii_uppercase();
    if up.contains("PRIMARY") { Some(OlapKeyModel::Primary) }
    else if up.contains("UNIQUE") { Some(OlapKeyModel::Unique) }
    else if up.contains("DUP") { Some(OlapKeyModel::Duplicate) }
    else if up.contains("AGG") { Some(OlapKeyModel::Aggregate) }
    else { None }
}

#[cfg(feature = "mysql")]
fn parse_olap_key_model_from_ddl(ddl: &str) -> Option<OlapKeyModel> {
    let c: String = ddl.to_ascii_lowercase().split_whitespace().collect::<Vec<_>>().join(" ");
    if c.contains("primary key(") || c.contains("primary key (") { Some(OlapKeyModel::Primary) }
    else if c.contains("unique key(") || c.contains("unique key (") { Some(OlapKeyModel::Unique) }
    else if c.contains("duplicate key(") || c.contains("duplicate key (") { Some(OlapKeyModel::Duplicate) }
    else if c.contains("aggregate key(") || c.contains("aggregate key (") { Some(OlapKeyModel::Aggregate) }
    else { None }
}

/// Serializes an Arrow [`RecordBatch`] into UTF-8 newline-delimited JSON objects (JSON Lines)
/// suitable for StarRocks/Doris HTTP Stream Load (`format: json`, `read_json_by_line: true`).
pub fn record_batch_to_json_lines(batch: &RecordBatch) -> Result<Vec<u8>, LakehouseError> {
    let mut out = Vec::with_capacity(batch.num_rows().saturating_mul(64));
    write_record_batch_to_json_lines_into(batch, &mut out)?;
    Ok(out)
}

/// Zero-DOM streaming NDJSON encoder appending directly into a reusable `Vec<u8>` buffer.
pub(crate) fn write_record_batch_to_json_lines_into(
    batch: &RecordBatch,
    out: &mut Vec<u8>,
) -> Result<(), LakehouseError> {
    let schema = batch.schema();
    let ncols = schema.fields().len();
    let mut key_prefixes: Vec<Vec<u8>> = Vec::with_capacity(ncols);
    for (i, field) in schema.fields().iter().enumerate() {
        let mut p = Vec::with_capacity(field.name().len() + 4);
        if i > 0 { p.push(b','); }
        push_json_escaped_str(&mut p, field.name());
        p.push(b':');
        key_prefixes.push(p);
    }
    let cols = batch.columns();
    for row in 0..batch.num_rows() {
        out.push(b'{');
        for (col_idx, col) in cols.iter().enumerate() {
            out.extend_from_slice(&key_prefixes[col_idx]);
            write_arrow_cell_json(out, col.as_ref(), row)?;
        }
        out.extend_from_slice(b"}\n");
    }
    Ok(())
}

fn push_json_escaped_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    let bytes = s.as_bytes();
    let mut last = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        let esc: Option<&[u8]> = match b {
            b'"' => Some(b"\\\""),
            b'\\' => Some(b"\\\\"),
            b'\x08' => Some(b"\\b"),
            b'\x0c' => Some(b"\\f"),
            b'\n' => Some(b"\\n"),
            b'\r' => Some(b"\\r"),
            b'\t' => Some(b"\\t"),
            0..=0x1f => None,
            _ => continue,
        };
        if i > last { out.extend_from_slice(&bytes[last..i]); }
        if let Some(seq) = esc {
            out.extend_from_slice(seq);
        } else {
            let _ = write!(out, "\\u{b:04x}");
        }
        last = i + 1;
    }
    if last < bytes.len() { out.extend_from_slice(&bytes[last..]); }
    out.push(b'"');
}

fn push_hex_json_str(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len() * 2 + 2);
    out.push(b'"');
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize]);
        out.push(HEX[(b & 0x0f) as usize]);
    }
    out.push(b'"');
}

fn push_decimal128_json_str(out: &mut Vec<u8>, raw: i128, scale: i8) {
    out.push(b'"');
    if raw < 0 { out.push(b'-'); }
    let mag = raw.unsigned_abs();
    if scale == 0 {
        let _ = write!(out, "{mag}");
    } else if scale > 0 {
        let sc = scale as u32;
        if sc <= 38 {
            let div = 10u128.pow(sc);
            let _ = write!(out, "{}.{:0width$}", mag / div, mag % div, width = sc as usize);
        } else {
            let _ = write!(out, "{mag}");
        }
    } else {
        let _ = write!(out, "{mag}");
        for _ in 0..scale.unsigned_abs() { out.push(b'0'); }
    }
    out.push(b'"');
}

fn write_unix_date(out: &mut Vec<u8>, days: i64) {
    let (y, m, d) = civil_from_days(days);
    let _ = write!(out, "\"{y:04}-{m:02}-{d:02}\"");
}

fn write_unix_timestamp(out: &mut Vec<u8>, secs: i64, frac: u32, frac_width: usize) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let (y, m, d) = civil_from_days(days);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    match frac_width {
        0 => { let _ = write!(out, "\"{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}\""); }
        3 => { let _ = write!(out, "\"{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{frac:03}\""); }
        _ => { let _ = write!(out, "\"{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{frac:06}\""); }
    }
}

fn write_time_units(out: &mut Vec<u8>, total: i64, div: u64, width: usize) {
    let sign = if total < 0 { "-" } else { "" };
    let abs = total.unsigned_abs();
    let (secs, frac) = (abs / div, abs % div);
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    if width == 0 {
        let _ = write!(out, "\"{sign}{h:02}:{m:02}:{s:02}\"");
    } else {
        let _ = write!(out, "\"{sign}{h:02}:{m:02}:{s:02}.{frac:0width$}\"");
    }
}

fn write_arrow_cell_json(out: &mut Vec<u8>, arr: &dyn Array, row: usize) -> Result<(), LakehouseError> {
    if arr.is_null(row) {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    match arr.data_type() {
        DataType::Boolean => out.extend_from_slice(if arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { b"true" } else { b"false" }),
        DataType::Int8 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row)); }
        DataType::Int16 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row)); }
        DataType::Int32 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row)); }
        DataType::Int64 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row)); }
        DataType::UInt8 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)); }
        DataType::UInt16 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)); }
        DataType::UInt32 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)); }
        DataType::UInt64 => { let _ = write!(out, "{}", arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)); }
        DataType::Float32 => {
            let v = arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if v.is_finite() { let _ = write!(out, "{v}"); } else { out.extend_from_slice(b"null"); }
        }
        DataType::Float64 => {
            let v = arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if v.is_finite() { let _ = write!(out, "{v}"); } else { out.extend_from_slice(b"null"); }
        }
        DataType::Decimal128(_, scale) => push_decimal128_json_str(out, arr.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row), *scale),
        DataType::Date32 => write_unix_date(out, i64::from(arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row))),
        DataType::Date64 => write_unix_date(out, arr.as_any().downcast_ref::<Date64Array>().unwrap().value(row).div_euclid(86_400_000)),
        DataType::Time32(TimeUnit::Second) => write_time_units(out, i64::from(arr.as_any().downcast_ref::<Time32SecondArray>().unwrap().value(row)), 1, 0),
        DataType::Time32(TimeUnit::Millisecond) => write_time_units(out, i64::from(arr.as_any().downcast_ref::<Time32MillisecondArray>().unwrap().value(row)), 1_000, 3),
        DataType::Time64(TimeUnit::Microsecond) => write_time_units(out, arr.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row), 1_000_000, 6),
        DataType::Time64(TimeUnit::Nanosecond) => write_time_units(out, arr.as_any().downcast_ref::<Time64NanosecondArray>().unwrap().value(row), 1_000_000_000, 9),
        DataType::Timestamp(TimeUnit::Second, _) => write_unix_timestamp(out, arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row), 0, 0),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let ms = arr.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row);
            write_unix_timestamp(out, ms.div_euclid(1_000), ms.rem_euclid(1_000) as u32, 3);
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let us = arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row);
            write_unix_timestamp(out, us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32, 6);
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let us = arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row).div_euclid(1_000);
            write_unix_timestamp(out, us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32, 6);
        }
        DataType::Utf8 => push_json_escaped_str(out, arr.as_any().downcast_ref::<StringArray>().unwrap().value(row)),
        DataType::LargeUtf8 => push_json_escaped_str(out, arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row)),
        DataType::Utf8View => push_json_escaped_str(out, arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row)),
        DataType::Binary => push_hex_json_str(out, arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row)),
        DataType::LargeBinary => push_hex_json_str(out, arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row)),
        DataType::BinaryView => push_hex_json_str(out, arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row)),
        other => return Err(LakehouseError::InvalidInput(format!("unsupported Arrow type for StarRocks JSON Lines: {other:?}"))),
    }
    Ok(())
}

/// Optional StarRocks / Doris FE MySQL-wire DDL & `DESCRIBE` executor (FE port 9030).
#[cfg(feature = "mysql")]
pub struct MysqlOlapDdlExecutor {
    client: crate::mysql::MysqlWireClient,
}

#[cfg(feature = "mysql")]
impl MysqlOlapDdlExecutor {
    pub fn new(client: crate::mysql::MysqlWireClient) -> Self { Self { client } }

    fn key_model_from_show_create(&mut self, database: &str, table: &str) -> OlapKeyModel {
        let sql = format!("SHOW CREATE TABLE `{}`.`{}`", database.replace('`', "``"), table.replace('`', "``"));
        let Ok(qr) = self.client.query(&sql) else { return OlapKeyModel::LegacyInfer; };
        let ddl = qr.rows.first().and_then(|r| r.get(1).or_else(|| r.first()))
            .and_then(Option::as_deref).map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
        parse_olap_key_model_from_ddl(&ddl).unwrap_or(OlapKeyModel::LegacyInfer)
    }
}

#[cfg(feature = "mysql")]
fn is_table_missing_err(err: &crate::mysql::MysqlError) -> bool {
    matches!(err, crate::mysql::MysqlError::Server { code: 1146 | 5064, .. })
        || { let l = err.to_string().to_ascii_lowercase(); l.contains("does not exist") || l.contains("unknown table") }
}

#[cfg(feature = "mysql")]
impl crate::olap::OlapDdlExecutor for MysqlOlapDdlExecutor {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        self.client.execute(sql).map(|_| ()).map_err(|e| LakehouseError::Transport(format!("OLAP FE DDL failed: {e}")))
    }

    fn describe_table(&mut self, database: &str, table: &str) -> Result<Option<Vec<crate::olap::OlapDescribeRow>>, LakehouseError> {
        let sql = format!("DESCRIBE `{}`.`{}`", database.replace('`', "``"), table.replace('`', "``"));
        let qr = match self.client.query(&sql) {
            Ok(res) => res,
            Err(ref e) if is_table_missing_err(e) => return Ok(None),
            Err(e) => return Err(LakehouseError::Transport(format!("OLAP DESCRIBE failed: {e}"))),
        };
        let cell = |r: &[Option<Vec<u8>>], i: usize| r.get(i).and_then(Option::as_deref).map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
        Ok(Some(qr.rows.iter().map(|r| crate::olap::OlapDescribeRow::new(cell(r, 0), cell(r, 1), cell(r, 2), cell(r, 3))).collect()))
    }

    fn describe_table_with_key_model(
        &mut self, database: &str, table: &str,
    ) -> Result<Option<(Vec<crate::olap::OlapDescribeRow>, OlapKeyModel)>, LakehouseError> {
        let sql = format!("DESCRIBE `{}`.`{}` ALL", database.replace('`', "``"), table.replace('`', "``"));
        let qr = match self.client.query(&sql) {
            Ok(res) => res,
            Err(ref e) if is_table_missing_err(e) => return Ok(None),
            Err(_) => {
                let Some(rows) = self.describe_table(database, table)? else { return Ok(None); };
                return Ok(Some((rows, self.key_model_from_show_create(database, table))));
            }
        };
        let col_pos = |name: &str| qr.columns.iter().position(|c| c.name.eq_ignore_ascii_case(name));
        let (idx_name_col, keys_type_col) = (col_pos("IndexName"), col_pos("IndexKeysType"));
        let field_col = col_pos("Field").unwrap_or(if keys_type_col.is_some() { 2 } else { 0 });
        let (type_col, null_col, key_col) = (
            col_pos("Type").unwrap_or(field_col + 1),
            col_pos("Null").unwrap_or(field_col + 2),
            col_pos("Key").unwrap_or(field_col + 3),
        );
        let cell = |r: &[Option<Vec<u8>>], i: usize| r.get(i).and_then(Option::as_deref).map(|b| String::from_utf8_lossy(b).into_owned()).unwrap_or_default();
        let (mut rows, mut base_idx, mut key_model) = (Vec::new(), None::<String>, None);
        for r in &qr.rows {
            let field = cell(r, field_col);
            if field.trim().is_empty() {
                if !rows.is_empty() { break; }
                continue;
            }
            if let Some(ic) = idx_name_col {
                let trimmed = cell(r, ic).trim().to_string();
                if !trimmed.is_empty() {
                    if base_idx.as_deref().is_some_and(|b| !b.eq_ignore_ascii_case(&trimmed)) || (base_idx.is_none() && !rows.is_empty()) { break; }
                    if base_idx.is_none() { base_idx = Some(trimmed); }
                }
            }
            if key_model.is_none() {
                key_model = keys_type_col.and_then(|kc| parse_olap_index_keys_type(&cell(r, kc)));
            }
            rows.push(crate::olap::OlapDescribeRow::new(field, cell(r, type_col), cell(r, null_col), cell(r, key_col)));
        }
        if rows.is_empty() { return Ok(None); }
        let km = key_model.unwrap_or_else(|| self.key_model_from_show_create(database, table));
        Ok(Some((rows, km)))
    }
}

/// Fallback DDL executor when `fe_mysql_port` is omitted (assumes target table already exists).
pub struct NoopOlapDdlExecutor;

impl crate::olap::OlapDdlExecutor for NoopOlapDdlExecutor {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        Err(LakehouseError::InvalidInput(format!(
            "OLAP DDL required ('{sql}') but fe_mysql_port is not configured"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{Field, Schema};
    use std::sync::Arc;

    #[test]
    fn zero_dom_ndjson_encodes_time_decimal_escapes_and_binary() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("t_s", DataType::Time32(TimeUnit::Second), true),
            Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
            Field::new("txt", DataType::Utf8View, true),
            Field::new("bin", DataType::BinaryView, true),
            Field::new("f", DataType::Float64, true),
        ]));
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Time32SecondArray::from(vec![Some(3661), None])),
                Arc::new(Time64MicrosecondArray::from(vec![Some(45_296_123_456), None])),
                Arc::new(Decimal128Array::from(vec![Some(-50), Some(12345)]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("a\"b\\c\n\x01"), None])),
                Arc::new(BinaryViewArray::from(vec![Some(&[0xdeu8, 0xad][..]), None])),
                Arc::new(Float64Array::from(vec![Some(1.5), Some(f64::NAN)])),
            ],
        ).unwrap();
        let bytes = record_batch_to_json_lines(&rb).unwrap();
        let lines: Vec<serde_json::Value> = std::str::from_utf8(&bytes)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["id"], 1);
        assert_eq!(lines[0]["t_s"], "01:01:01");
        assert_eq!(lines[0]["t_us"], "12:34:56.123456");
        assert_eq!(lines[0]["amt"], "-0.50");
        assert_eq!(lines[0]["txt"], "a\"b\\c\n\x01");
        assert_eq!(lines[0]["bin"], "dead");
        assert_eq!(lines[0]["f"], 1.5);
        assert!(lines[1]["t_s"].is_null() && lines[1]["f"].is_null());
        assert_eq!(lines[1]["amt"], "123.45");
    }
}
