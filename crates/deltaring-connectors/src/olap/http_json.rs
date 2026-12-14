//! Arrow `RecordBatch` -> StarRocks / Apache Doris JSON Lines (`read_json_by_line: true`) Serializer.

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, TimeUnit};
use serde_json::{Map, Number, Value};

use crate::error::LakehouseError;

/// Serializes an Arrow [`RecordBatch`] into UTF-8 newline-delimited JSON objects (JSON Lines)
/// suitable for StarRocks/Doris HTTP Stream Load (`format: json`, `read_json_by_line: true`).
pub fn record_batch_to_json_lines(batch: &RecordBatch) -> Result<Vec<u8>, LakehouseError> {
    let schema = batch.schema();
    let mut out = Vec::with_capacity(batch.num_rows().saturating_mul(64));
    for row in 0..batch.num_rows() {
        let mut obj = Map::with_capacity(schema.fields().len());
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let val = arrow_cell_to_json(batch.column(col_idx).as_ref(), row)?;
            obj.insert(field.name().clone(), val);
        }
        serde_json::to_writer(&mut out, &Value::Object(obj))
            .map_err(|e| LakehouseError::InvalidInput(format!("JSON serialize error: {e}")))?;
        out.push(b'\n');
    }
    Ok(out)
}

fn arrow_cell_to_json(arr: &dyn Array, row: usize) -> Result<Value, LakehouseError> {
    if arr.is_null(row) {
        return Ok(Value::Null);
    }
    Ok(match arr.data_type() {
        DataType::Boolean => Value::Bool(arr.as_any().downcast_ref::<BooleanArray>().unwrap().value(row)),
        DataType::Int8 => Value::Number(Number::from(arr.as_any().downcast_ref::<Int8Array>().unwrap().value(row))),
        DataType::Int16 => Value::Number(Number::from(arr.as_any().downcast_ref::<Int16Array>().unwrap().value(row))),
        DataType::Int32 => Value::Number(Number::from(arr.as_any().downcast_ref::<Int32Array>().unwrap().value(row))),
        DataType::Int64 => Value::Number(Number::from(arr.as_any().downcast_ref::<Int64Array>().unwrap().value(row))),
        DataType::UInt8 => Value::Number(Number::from(arr.as_any().downcast_ref::<UInt8Array>().unwrap().value(row))),
        DataType::UInt16 => Value::Number(Number::from(arr.as_any().downcast_ref::<UInt16Array>().unwrap().value(row))),
        DataType::UInt32 => Value::Number(Number::from(arr.as_any().downcast_ref::<UInt32Array>().unwrap().value(row))),
        DataType::UInt64 => Value::Number(Number::from(arr.as_any().downcast_ref::<UInt64Array>().unwrap().value(row))),
        DataType::Float32 => {
            let v = f64::from(arr.as_any().downcast_ref::<Float32Array>().unwrap().value(row));
            Number::from_f64(v).map_or(Value::Null, Value::Number)
        }
        DataType::Float64 => {
            let v = arr.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            Number::from_f64(v).map_or(Value::Null, Value::Number)
        }
        DataType::Decimal128(_, scale) => {
            let raw = arr.as_any().downcast_ref::<Decimal128Array>().unwrap().value(row);
            Value::String(format_decimal128(raw, *scale))
        }
        DataType::Date32 => {
            let days = arr.as_any().downcast_ref::<Date32Array>().unwrap().value(row);
            Value::String(format_unix_date(i64::from(days)))
        }
        DataType::Date64 => {
            let ms = arr.as_any().downcast_ref::<Date64Array>().unwrap().value(row);
            Value::String(format_unix_date(ms.div_euclid(86_400_000)))
        }
        DataType::Timestamp(TimeUnit::Second, _) => {
            let s = arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap().value(row);
            Value::String(format_unix_timestamp(s, 0, 0))
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            let ms = arr.as_any().downcast_ref::<TimestampMillisecondArray>().unwrap().value(row);
            Value::String(format_unix_timestamp(ms.div_euclid(1_000), ms.rem_euclid(1_000) as u32, 3))
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            let us = arr.as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap().value(row);
            Value::String(format_unix_timestamp(us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32, 6))
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let ns = arr.as_any().downcast_ref::<TimestampNanosecondArray>().unwrap().value(row);
            let us = ns.div_euclid(1_000);
            Value::String(format_unix_timestamp(us.div_euclid(1_000_000), us.rem_euclid(1_000_000) as u32, 6))
        }
        DataType::Utf8 => Value::String(arr.as_any().downcast_ref::<StringArray>().unwrap().value(row).to_string()),
        DataType::LargeUtf8 => Value::String(arr.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row).to_string()),
        DataType::Utf8View => Value::String(arr.as_any().downcast_ref::<StringViewArray>().unwrap().value(row).to_string()),
        DataType::Binary => Value::String(encode_hex(arr.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        DataType::LargeBinary => Value::String(encode_hex(arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        DataType::BinaryView => Value::String(encode_hex(arr.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        other => {
            return Err(LakehouseError::InvalidInput(format!(
                "unsupported Arrow type for StarRocks JSON Lines: {other:?}"
            )));
        }
    })
}

fn format_decimal128(val: i128, scale: i8) -> String {
    let neg = val < 0;
    let abs = val.unsigned_abs();
    let sign = if neg { "-" } else { "" };
    if scale <= 0 {
        let zeros = "0".repeat((-scale) as usize);
        return format!("{sign}{abs}{zeros}");
    }
    let sc = scale as usize;
    let s = abs.to_string();
    if s.len() <= sc {
        format!("{sign}0.{}{s}", "0".repeat(sc - s.len()))
    } else {
        let split = s.len() - sc;
        format!("{sign}{}.{}", &s[..split], &s[split..])
    }
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32;
    (y + i64::from(m <= 2), m, d)
}

fn format_unix_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

fn format_unix_timestamp(secs: i64, frac: u32, frac_width: usize) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400) as u32;
    let (y, m, d) = civil_from_days(days);
    let (hh, mm, ss) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    match frac_width {
        0 => format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}"),
        3 => format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{frac:03}"),
        _ => format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}.{frac:06}"),
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// Optional StarRocks / Doris FE MySQL-wire DDL & `DESCRIBE` executor (FE port 9030).
#[cfg(feature = "mysql")]
pub struct MysqlOlapDdlExecutor {
    client: crate::mysql::MysqlWireClient,
}

#[cfg(feature = "mysql")]
impl MysqlOlapDdlExecutor {
    pub fn new(client: crate::mysql::MysqlWireClient) -> Self {
        Self { client }
    }
}

#[cfg(feature = "mysql")]
impl crate::olap::OlapDdlExecutor for MysqlOlapDdlExecutor {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        self.client
            .execute(sql)
            .map(|_| ())
            .map_err(|e| LakehouseError::Transport(format!("OLAP FE DDL failed: {e}")))
    }

    fn describe_table(
        &mut self,
        database: &str,
        table: &str,
    ) -> Result<Option<Vec<crate::olap::OlapDescribeRow>>, LakehouseError> {
        let sql = format!(
            "DESCRIBE `{}`.`{}`",
            database.replace('`', "``"),
            table.replace('`', "``")
        );
        let qr = match self.client.query(&sql) {
            Ok(res) => res,
            Err(crate::mysql::MysqlError::Server { code: 1146 | 1064 | 5064, .. }) => return Ok(None),
            Err(e) if e.to_string().to_ascii_lowercase().contains("does not exist") => return Ok(None),
            Err(e) => return Err(LakehouseError::Transport(format!("OLAP DESCRIBE failed: {e}"))),
        };
        let cell = |row: &[Option<Vec<u8>>], i: usize| -> String {
            row.get(i)
                .and_then(Option::as_deref)
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default()
        };
        let rows = qr
            .rows
            .iter()
            .map(|r| crate::olap::OlapDescribeRow::new(cell(r, 0), cell(r, 1), cell(r, 2), cell(r, 3)))
            .collect();
        Ok(Some(rows))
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
