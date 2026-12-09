//! PostgreSQL Batched DML (`ON CONFLICT`, Partial-Column `UPDATE + INSERT WHERE NOT EXISTS`, & `DELETE`) Renderer.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    RecordBatch, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take_record_batch;
use deltaring_connector::{extract_logical_type, LogicalType};

use crate::pg_wal::pg_types::PG_OID_META_KEY;
pub use crate::pg_wal::sink_ddl::{
    field_to_pg_sql, render_pg_alter_table_sql, render_pg_create_table_sql,
};
pub(crate) use crate::pg_wal::sink_ddl::{
    normalize_created_pg_schema, quote_pg_ident, target_cast_type, validate_txn_label,
};
use crate::pg_wal::wire::PgWalError;

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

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

fn format_cell_literal(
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
            return Ok(format!("'{}'::pg_catalog.uuid", hex_encode(b)));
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
            return Ok(format!("pg_catalog.decode('{}', 'hex')", hex_encode(b)));
        }
        _ => {}
    }

    let formatter = fmt_opt.ok_or_else(|| PgWalError::Protocol("missing Arrow formatter".into()))?;
    let raw = formatter.value(row).try_to_string().map_err(|e| PgWalError::Protocol(e.to_string()))?;
    if raw.as_bytes().contains(&0) {
        return Err(PgWalError::Protocol(format!("PostgreSQL text literal on '{}' cannot contain NUL byte", field.name())));
    }
    let esc = raw.replace('\'', "''");
    let cast_suffix = match (eff_lt, eff_oid) {
        (Some(LogicalType::Uuid), _) | (_, Some(2950)) => "::pg_catalog.uuid",
        (_, Some(114)) => "::pg_catalog.json",
        (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => "::pg_catalog.jsonb",
        (Some(LogicalType::TimeTz), _) | (_, Some(1266)) => "::pg_catalog.timetz",
        (Some(LogicalType::TimestampLtz), _) | (_, Some(1184)) => "::pg_catalog.timestamptz",
        (_, Some(650)) => "::pg_catalog.cidr",
        (Some(LogicalType::Inet), _) | (_, Some(869)) => "::pg_catalog.inet",
        (Some(LogicalType::Xml), _) | (_, Some(142)) => "::pg_catalog.xml",
        (Some(LogicalType::DecimalVar | LogicalType::UInt64), _) | (_, Some(1700)) => "::pg_catalog.numeric",
        _ => match field.data_type() {
            D::Decimal128(_, _) => "::pg_catalog.numeric",
            D::Date32 | D::Date64 => "::pg_catalog.date",
            D::Time32(_) | D::Time64(_) => "::pg_catalog.time",
            D::Timestamp(_, Some(tz)) if !tz.is_empty() => "::pg_catalog.timestamptz",
            D::Timestamp(_, _) => "::pg_catalog.timestamp",
            _ => "",
        },
    };
    Ok(format!("'{esc}'{cast_suffix}"))
}

fn build_formatters(batch: &RecordBatch) -> Result<Vec<Option<ArrayFormatter<'_>>>, PgWalError> {
    let opts = FormatOptions::default();
    let mut out = Vec::with_capacity(batch.num_columns());
    for (col, field) in batch.columns().iter().zip(batch.schema().fields().iter()) {
        use DataType as D;
        let needs_fmt = !matches!(
            field.data_type(),
            D::Boolean | D::Int8 | D::Int16 | D::Int32 | D::Int64
                | D::UInt8 | D::UInt16 | D::UInt32 | D::UInt64
                | D::Float32 | D::Float64
                | D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_)
        );
        out.push(if needs_fmt {
            Some(ArrayFormatter::try_new(col.as_ref(), &opts).map_err(|e| PgWalError::Protocol(format!("format '{}': {e}", field.name())))?)
        } else {
            None
        });
    }
    Ok(out)
}

/// Validates `changed_cols_mask` (requiring exact column length match) and projects `batch`
/// to only PK + `mask == true` columns whenever any non-PK column is masked out.
pub(crate) fn project_partial_upsert_batch(
    batch: &RecordBatch,
    pk_columns: &[String],
    changed_cols_mask: Option<&[bool]>,
) -> Result<(RecordBatch, bool), PgWalError> {
    let Some(mask) = changed_cols_mask else {
        return Ok((batch.clone(), false));
    };
    if mask.len() != batch.num_columns() {
        return Err(PgWalError::Protocol(format!(
            "changed_cols_mask length {} != batch column count {}",
            mask.len(),
            batch.num_columns()
        )));
    }
    let schema = batch.schema();
    let mut keep = Vec::with_capacity(batch.num_columns());
    for (idx, f) in schema.fields().iter().enumerate() {
        if pk_columns.contains(f.name()) || mask[idx] {
            keep.push(idx);
        }
    }
    if keep.len() == batch.num_columns() {
        return Ok((batch.clone(), false));
    }
    let projected = batch.project(&keep).map_err(|e| PgWalError::Protocol(e.to_string()))?;
    Ok((projected, true))
}

/// Deduplicates duplicate primary keys within `batch` keeping the last occurrence per unique PK.
pub(crate) fn dedup_upsert_batch_last_wins(
    batch: &RecordBatch,
    pk_columns: &[String],
) -> Result<RecordBatch, PgWalError> {
    if batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let mut sort_fields = Vec::with_capacity(pk_columns.len());
    let mut pk_cols = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = schema.index_of(pk).map_err(|_| PgWalError::Protocol(format!("PK column '{pk}' missing from upsert batch")))?;
        sort_fields.push(SortField::new(schema.field(idx).data_type().clone()));
        pk_cols.push(Arc::clone(batch.column(idx)));
    }
    let rows = RowConverter::new(sort_fields)
        .map_err(|e| PgWalError::Protocol(e.to_string()))?
        .convert_columns(&pk_cols)
        .map_err(|e| PgWalError::Protocol(e.to_string()))?;
    let mut last_idx_by_key: HashMap<&[u8], u32> = HashMap::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() {
        last_idx_by_key.insert(rows.row(r).data(), r as u32);
    }
    if last_idx_by_key.len() == batch.num_rows() {
        return Ok(batch.clone());
    }
    let mut indices: Vec<u32> = last_idx_by_key.into_values().collect();
    indices.sort_unstable();
    take_record_batch(batch, &UInt32Array::from(indices)).map_err(|e| PgWalError::Protocol(e.to_string()))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn render_pg_insert_or_upsert_chunks(
    namespace: &str,
    table: &str,
    raw_batch: &RecordBatch,
    target_schema: Option<&Schema>,
    pk_columns: &[String],
    is_upsert: bool,
    changed_cols_mask: Option<&[bool]>,
    chunk_rows: usize,
) -> Result<Vec<String>, PgWalError> {
    if raw_batch.num_rows() == 0 {
        return Ok(Vec::new());
    }
    let (batch, is_partial) = if is_upsert {
        if pk_columns.is_empty() {
            return Err(PgWalError::Protocol("PostgreSQL Upsert requires non-empty pk_columns".into()));
        }
        let (proj, partial) = project_partial_upsert_batch(raw_batch, pk_columns, changed_cols_mask)?;
        (dedup_upsert_batch_last_wins(&proj, pk_columns)?, partial)
    } else {
        (raw_batch.clone(), false)
    };

    let schema = batch.schema();
    let (qns, qtbl) = (quote_pg_ident(namespace)?, quote_pg_ident(table)?);
    let qcols: Vec<String> = schema.fields().iter().map(|f| quote_pg_ident(f.name())).collect::<Result<_, _>>()?;
    let col_list = qcols.join(", ");
    let tfields: Vec<Option<&Field>> = schema
        .fields()
        .iter()
        .map(|f| target_schema.and_then(|ts| ts.column_with_name(f.name()).map(|(_, tf)| tf)))
        .collect();
    let cte_types: Vec<String> = if is_partial {
        schema.fields().iter().enumerate().map(|(i, f)| target_cast_type(f, tfields[i])).collect::<Result<_, _>>()?
    } else {
        Vec::new()
    };

    let conflict_tail = if is_upsert && !is_partial {
        render_on_conflict_clause(&schema, &qcols, pk_columns, None)?
    } else {
        String::new()
    };

    let formatters = build_formatters(&batch)?;
    let step = chunk_rows.max(1);
    let mut stmts = Vec::with_capacity(batch.num_rows().div_ceil(step));
    let mut start = 0usize;
    while start < batch.num_rows() {
        let end = (start + step).min(batch.num_rows());
        let mut tuples = Vec::with_capacity(end - start);
        for r in start..end {
            let mut cells = Vec::with_capacity(batch.num_columns());
            for (c_idx, f) in schema.fields().iter().enumerate() {
                let lit = format_cell_literal(batch.column(c_idx), formatters[c_idx].as_ref(), r, f.as_ref(), tfields[c_idx])?;
                if is_partial && r == start {
                    cells.push(format!("({lit})::{}", cte_types[c_idx]));
                } else {
                    cells.push(lit);
                }
            }
            tuples.push(format!("({})", cells.join(", ")));
        }
        if is_partial {
            let pk_preds: Vec<String> = pk_columns
                .iter()
                .map(|k| quote_pg_ident(k).map(|qk| format!("t.{qk} = s.{qk}")))
                .collect::<Result<_, _>>()?;
            let where_pk = pk_preds.join(" AND ");
            let set_cols: Vec<String> = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| !pk_columns.contains(f.name()))
                .map(|(i, _)| format!("{} = s.{}", qcols[i], qcols[i]))
                .collect();
            let s_cols = qcols.iter().map(|c| format!("s.{c}")).collect::<Vec<_>>().join(", ");
            if set_cols.is_empty() {
                stmts.push(format!(
                    "WITH _qv ({col_list}) AS (VALUES {}) \
                     INSERT INTO {qns}.{qtbl} ({col_list}) SELECT {s_cols} FROM _qv AS s \
                     WHERE NOT EXISTS (SELECT 1 FROM {qns}.{qtbl} AS t WHERE {where_pk})",
                    tuples.join(", ")
                ));
            } else {
                stmts.push(format!(
                    "WITH _qv ({col_list}) AS (VALUES {}), \
                     _qu AS (UPDATE {qns}.{qtbl} AS t SET {} FROM _qv AS s WHERE {where_pk} RETURNING 1) \
                     INSERT INTO {qns}.{qtbl} ({col_list}) SELECT {s_cols} FROM _qv AS s \
                     WHERE NOT EXISTS (SELECT 1 FROM {qns}.{qtbl} AS t WHERE {where_pk})",
                    tuples.join(", "),
                    set_cols.join(", ")
                ));
            }
        } else {
            stmts.push(format!("INSERT INTO {qns}.{qtbl} ({col_list}) VALUES {}{conflict_tail}", tuples.join(", ")));
        }
        start = end;
    }
    Ok(stmts)
}

pub(crate) fn render_pg_delete_by_key_chunks(
    namespace: &str,
    table: &str,
    keys: &RecordBatch,
    target_schema: Option<&Schema>,
    pk_columns: &[String],
    chunk_rows: usize,
) -> Result<Vec<String>, PgWalError> {
    if keys.num_rows() == 0 {
        return Ok(Vec::new());
    }
    if pk_columns.is_empty() {
        return Err(PgWalError::Protocol("PostgreSQL DeleteByKey requires pk_columns".into()));
    }
    let (qns, qtbl) = (quote_pg_ident(namespace)?, quote_pg_ident(table)?);
    let schema = keys.schema();
    let mut pk_indices = Vec::with_capacity(pk_columns.len());
    let mut qpks = Vec::with_capacity(pk_columns.len());
    let mut tfields = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = schema.index_of(pk).map_err(|_| PgWalError::Protocol(format!("delete key '{pk}' missing from batch")))?;
        pk_indices.push(idx);
        qpks.push(quote_pg_ident(pk)?);
        tfields.push(target_schema.and_then(|ts| ts.column_with_name(pk).map(|(_, tf)| tf)));
    }
    let lhs = if qpks.len() == 1 { qpks[0].clone() } else { format!("({})", qpks.join(", ")) };
    let formatters = build_formatters(keys)?;
    let step = chunk_rows.max(1);
    let mut stmts = Vec::with_capacity(keys.num_rows().div_ceil(step));
    let mut start = 0usize;
    while start < keys.num_rows() {
        let end = (start + step).min(keys.num_rows());
        let mut items = Vec::with_capacity(end - start);
        for r in start..end {
            let mut cells = Vec::with_capacity(pk_indices.len());
            for (pos, &c_idx) in pk_indices.iter().enumerate() {
                cells.push(format_cell_literal(
                    keys.column(c_idx),
                    formatters[c_idx].as_ref(),
                    r,
                    schema.field(c_idx),
                    tfields[pos],
                )?);
            }
            items.push(if cells.len() == 1 { cells.remove(0) } else { format!("({})", cells.join(", ")) });
        }
        stmts.push(format!("DELETE FROM {qns}.{qtbl} WHERE {lhs} IN ({})", items.join(", ")));
        start = end;
    }
    Ok(stmts)
}

pub(crate) fn render_on_conflict_clause(
    schema: &Schema,
    qcols: &[String],
    pk_columns: &[String],
    changed_cols_mask: Option<&[bool]>,
) -> Result<String, PgWalError> {
    let qpks: Vec<String> = pk_columns.iter().map(|k| quote_pg_ident(k)).collect::<Result<_, _>>()?;
    let mut updates = Vec::new();
    for (idx, f) in schema.fields().iter().enumerate() {
        if pk_columns.contains(f.name()) || changed_cols_mask.is_some_and(|m| !m.get(idx).copied().unwrap_or(true)) {
            continue;
        }
        let qc = &qcols[idx];
        updates.push(format!("{qc} = EXCLUDED.{qc}"));
    }
    if updates.is_empty() {
        Ok(format!(" ON CONFLICT ({}) DO NOTHING", qpks.join(", ")))
    } else {
        Ok(format!(" ON CONFLICT ({}) DO UPDATE SET {}", qpks.join(", "), updates.join(", ")))
    }
}
