//! Deterministic Arrow Row -> JSON Map Serializer for Synchronous HTTP Micro-Batch Callouts.

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::DataType;
use serde_json::{Map, Number, Value};

pub fn encode_arrow_row_to_json(
    batch: &RecordBatch,
    col_indices: &[usize],
    col_names: &[String],
    row: usize,
) -> Map<String, Value> {
    let mut map = Map::with_capacity(col_indices.len());
    for (&idx, name) in col_indices.iter().zip(col_names.iter()) {
        map.insert(name.clone(), arrow_cell_to_json_value(batch.column(idx).as_ref(), row));
    }
    map
}

fn arrow_cell_to_json_value(col: &dyn Array, row: usize) -> Value {
    if col.is_null(row) {
        return Value::Null;
    }
    match col.data_type() {
        DataType::Boolean => Value::Bool(col.as_any().downcast_ref::<BooleanArray>().expect("bool").value(row)),
        DataType::Int8 => Value::from(col.as_any().downcast_ref::<Int8Array>().expect("i8").value(row)),
        DataType::Int16 => Value::from(col.as_any().downcast_ref::<Int16Array>().expect("i16").value(row)),
        DataType::Int32 => Value::from(col.as_any().downcast_ref::<Int32Array>().expect("i32").value(row)),
        DataType::Int64 => Value::from(col.as_any().downcast_ref::<Int64Array>().expect("i64").value(row)),
        DataType::UInt8 => Value::from(col.as_any().downcast_ref::<UInt8Array>().expect("u8").value(row)),
        DataType::UInt16 => Value::from(col.as_any().downcast_ref::<UInt16Array>().expect("u16").value(row)),
        DataType::UInt32 => Value::from(col.as_any().downcast_ref::<UInt32Array>().expect("u32").value(row)),
        DataType::UInt64 => Value::from(col.as_any().downcast_ref::<UInt64Array>().expect("u64").value(row)),
        DataType::Float32 => {
            let v = f64::from(col.as_any().downcast_ref::<Float32Array>().expect("f32").value(row));
            Number::from_f64(v).map_or(Value::Null, Value::Number)
        }
        DataType::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().expect("f64").value(row);
            Number::from_f64(v).map_or(Value::Null, Value::Number)
        }
        DataType::Utf8 => Value::String(col.as_any().downcast_ref::<StringArray>().expect("utf8").value(row).to_string()),
        DataType::LargeUtf8 => Value::String(col.as_any().downcast_ref::<LargeStringArray>().expect("lutf8").value(row).to_string()),
        DataType::Utf8View => Value::String(col.as_any().downcast_ref::<StringViewArray>().expect("utf8v").value(row).to_string()),
        DataType::Binary => Value::String(hex_bytes(col.as_any().downcast_ref::<BinaryArray>().expect("bin").value(row))),
        DataType::LargeBinary => Value::String(hex_bytes(col.as_any().downcast_ref::<LargeBinaryArray>().expect("lbin").value(row))),
        DataType::BinaryView => Value::String(hex_bytes(col.as_any().downcast_ref::<BinaryViewArray>().expect("binv").value(row))),
        DataType::Decimal128(_, s) => {
            let v = col.as_any().downcast_ref::<Decimal128Array>().expect("dec").value(row);
            Value::String(format_decimal128(v, *s))
        }
        DataType::Date32 => Value::from(col.as_any().downcast_ref::<Date32Array>().expect("d32").value(row)),
        DataType::Date64 => Value::from(col.as_any().downcast_ref::<Date64Array>().expect("d64").value(row)),
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => {
            Value::from(col.as_any().downcast_ref::<TimestampSecondArray>().expect("ts").value(row))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => {
            Value::from(col.as_any().downcast_ref::<TimestampMillisecondArray>().expect("tms").value(row))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            Value::from(col.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("tus").value(row))
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _) => {
            Value::from(col.as_any().downcast_ref::<TimestampNanosecondArray>().expect("tns").value(row))
        }
        _ => Value::Null,
    }
}

fn hex_bytes(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

fn format_decimal128(val: i128, scale: i8) -> String {
    if scale <= 0 {
        return val.to_string();
    }
    let neg = val < 0;
    let digits = val.unsigned_abs().to_string();
    let sc = scale as usize;
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    if digits.len() <= sc {
        out.push_str("0.");
        for _ in 0..(sc - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let split = digits.len() - sc;
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    }
    out
}
