//! PostgreSQL SQL Literal Cell Formatting Helpers (`postgres::sink_cell`).

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeListArray, ListArray, RecordBatch, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Field};
use deltaring_connector::{extract_logical_type, LogicalType};

use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::sink_ddl::{field_to_pg_sql, pg_text_literal_cast_suffix, target_cast_type};
use crate::pg_wal::wire::PgWalError;

fn field_pg_oid(field: &Field) -> Option<u32> {
    field.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok())
}

fn extract_binary_slice(col: &ArrayRef, row: usize) -> Option<&[u8]> {
    if let Some(a) = col.as_any().downcast_ref::<BinaryViewArray>() {
        Some(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
        Some(a.value(row))
    } else if let Some(a) = col.as_any().downcast_ref::<LargeBinaryArray>() {
        Some(a.value(row))
    } else {
        col.as_any().downcast_ref::<FixedSizeBinaryArray>().map(|a| a.value(row))
    }
}

fn needs_array_formatter(dt: &DataType) -> bool {
    use DataType as D;
    !matches!(
        dt,
        D::Boolean | D::Int8 | D::Int16 | D::Int32 | D::Int64
            | D::UInt8 | D::UInt16 | D::UInt32 | D::UInt64
            | D::Float32 | D::Float64
            | D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_)
            | D::List(_) | D::LargeList(_)
    )
}

pub(crate) fn format_cell_literal(
    col: &ArrayRef,
    fmt_opt: Option<&ArrayFormatter<'_>>,
    row: usize,
    field: &Field,
    target_field: Option<&Field>,
) -> Result<String, PgWalError> {
    if col.is_null(row) {
        return Ok("NULL".into());
    }
    let eff_lt = target_field.map_or_else(|| extract_logical_type(field), extract_logical_type);
    let eff_oid = target_field.map_or_else(|| field_pg_oid(field), field_pg_oid);
    use DataType as D;
    match field.data_type() {
        D::Boolean => {
            let v = col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row);
            return Ok(if v { "TRUE".into() } else { "FALSE".into() });
        }
        D::Int8 => return Ok(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row).to_string()),
        D::Int16 => return Ok(col.as_any().downcast_ref::<Int16Array>().unwrap().value(row).to_string()),
        D::Int32 => return Ok(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row).to_string()),
        D::Int64 => {
            let v = col.as_any().downcast_ref::<Int64Array>().unwrap().value(row);
            return Ok(if eff_oid == Some(26) { format!("{v}::pg_catalog.oid") } else { v.to_string() });
        }
        D::UInt8 => return Ok(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row).to_string()),
        D::UInt16 => return Ok(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row).to_string()),
        D::UInt32 => {
            let v = col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row);
            return Ok(if eff_oid == Some(26) { format!("{v}::pg_catalog.oid") } else { v.to_string() });
        }
        D::UInt64 => return Ok(col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row).to_string()),
        D::Float32 => {
            let v = col.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            return Ok(if v.is_nan() { "'NaN'::pg_catalog.float4".into() } else { format!("'{v}'::pg_catalog.float4") });
        }
        D::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            return Ok(if v.is_nan() { "'NaN'::pg_catalog.float8".into() } else { format!("'{v}'::pg_catalog.float8") });
        }
        D::FixedSizeBinary(16) if matches!(eff_lt, Some(LogicalType::Uuid)) || eff_oid == Some(2950) => {
            let b = col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row);
            return Ok(format!("'{}'::pg_catalog.uuid", hex::encode(b)));
        }
        D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_) => {
            let b = extract_binary_slice(col, row).unwrap();
            if matches!(eff_lt, Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant))
                || matches!(eff_oid, Some(114 | 3802))
            {
                let s = std::str::from_utf8(b).map_err(PgWalError::InvalidUtf8)?;
                if s.as_bytes().contains(&0) {
                    return Err(PgWalError::Protocol(format!("PostgreSQL JSON on '{}' cannot contain NUL", field.name())));
                }
                let cast = if eff_oid == Some(114) { "::pg_catalog.json" } else { "::pg_catalog.jsonb" };
                return Ok(format!("'{}'{cast}", s.replace('\'', "''")));
            }
            return Ok(format!("pg_catalog.decode('{}', 'hex')", hex::encode(b)));
        }
        D::List(item) | D::LargeList(item) => {
            let base_ty = field_to_pg_sql(&Field::new(field.name(), field.data_type().clone(), field.is_nullable()))?;
            let arr_ty = match target_field {
                Some(tf) => match target_cast_type(field, Some(tf))? {
                    cand if cand.ends_with("[]") => cand,
                    _ => base_ty,
                },
                None => match field_to_pg_sql(field)? {
                    cand if cand.ends_with("[]") => cand,
                    _ => base_ty,
                },
            };
            let values: ArrayRef = match field.data_type() {
                D::List(_) => col.as_any().downcast_ref::<ListArray>().unwrap().value(row),
                D::LargeList(_) => col.as_any().downcast_ref::<LargeListArray>().unwrap().value(row),
                _ => unreachable!(),
            };
            let elem_fmt = (!values.is_empty() && needs_array_formatter(item.data_type()))
                .then(|| ArrayFormatter::try_new(values.as_ref(), &FormatOptions::default()))
                .transpose()
                .map_err(|e| PgWalError::Protocol(format!("format '{}': {e}", field.name())))?;
            let mut elems = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                elems.push(format_cell_literal(&values, elem_fmt.as_ref(), i, item.as_ref(), None)?);
            }
            return Ok(format!("ARRAY[{}]::{arr_ty}", elems.join(", ")));
        }
        _ => {}
    }

    let formatter = fmt_opt.ok_or_else(|| PgWalError::Protocol("missing Arrow formatter".into()))?;
    let raw = formatter.value(row).try_to_string().map_err(|e| PgWalError::Protocol(e.to_string()))?;
    if raw.as_bytes().contains(&0) {
        return Err(PgWalError::Protocol(format!("PostgreSQL text literal on '{}' cannot contain NUL byte", field.name())));
    }
    let esc = raw.replace('\'', "''");
    let cast_suffix = pg_text_literal_cast_suffix(field, target_field);
    Ok(format!("'{esc}'{cast_suffix}"))
}

pub(crate) fn build_formatters(batch: &RecordBatch) -> Result<Vec<Option<ArrayFormatter<'_>>>, PgWalError> {
    let opts = FormatOptions::default();
    let mut out = Vec::with_capacity(batch.num_columns());
    for (col, field) in batch.columns().iter().zip(batch.schema().fields().iter()) {
        out.push(if needs_array_formatter(field.data_type()) {
            Some(
                ArrayFormatter::try_new(col.as_ref(), &opts)
                    .map_err(|e| PgWalError::Protocol(format!("format '{}': {e}", field.name())))?,
            )
        } else {
            None
        });
    }
    Ok(out)
}
