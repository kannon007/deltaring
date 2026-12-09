//! MySQL 8.0 DDL & Batched DML (`AS _qn ON DUPLICATE KEY UPDATE`, Partial-Mask `UPDATE + INSERT`, & `DELETE`) Renderer.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, Time64MicrosecondArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, TimeUnit};
use arrow_select::take::take_record_batch;

pub use super::sink_ddl::{
    field_to_mysql_sql, render_mysql_alter_table_sql, render_mysql_create_table_sql,
};
use super::source::{escape_mysql_str, quote_mysql_ident};
use super::wire::MysqlError;

pub(crate) fn validate_mysql_txn_label(label: &str) -> Result<&str, MysqlError> {
    if label.is_empty()
        || label.len() > 64
        || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
    {
        return Err(MysqlError::Protocol(format!("unsafe MySQL XA/ledger label '{label}'")));
    }
    Ok(label)
}

fn hex_literal(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(2 + bytes.len() * 2 + 1);
    out.push_str("X'");
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out.push('\'');
    out
}

fn format_mysql_cell(col: &ArrayRef, fmt_opt: Option<&ArrayFormatter<'_>>, row: usize, field: &Field) -> Result<String, MysqlError> {
    if col.is_null(row) {
        return Ok("NULL".into());
    }
    use DataType as D;
    match field.data_type() {
        D::Boolean => return Ok(if col.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { "1".into() } else { "0".into() }),
        D::Int8 => return Ok(col.as_any().downcast_ref::<Int8Array>().unwrap().value(row).to_string()),
        D::Int16 => return Ok(col.as_any().downcast_ref::<Int16Array>().unwrap().value(row).to_string()),
        D::Int32 => return Ok(col.as_any().downcast_ref::<Int32Array>().unwrap().value(row).to_string()),
        D::Int64 => return Ok(col.as_any().downcast_ref::<Int64Array>().unwrap().value(row).to_string()),
        D::UInt8 => return Ok(col.as_any().downcast_ref::<UInt8Array>().unwrap().value(row).to_string()),
        D::UInt16 => return Ok(col.as_any().downcast_ref::<UInt16Array>().unwrap().value(row).to_string()),
        D::UInt32 => return Ok(col.as_any().downcast_ref::<UInt32Array>().unwrap().value(row).to_string()),
        D::UInt64 => return Ok(col.as_any().downcast_ref::<UInt64Array>().unwrap().value(row).to_string()),
        D::Float32 => {
            let v = col.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL FLOAT rejects NaN/Inf".into())); }
            return Ok(v.to_string());
        }
        D::Float64 => {
            let v = col.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL DOUBLE rejects NaN/Inf".into())); }
            return Ok(v.to_string());
        }
        D::Time64(TimeUnit::Microsecond) => {
            let us = col.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row);
            let sign = if us < 0 { "-" } else { "" };
            let abs = us.unsigned_abs();
            let (secs, fus) = (abs / 1_000_000, abs % 1_000_000);
            let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
            return escape_mysql_str(&format!("{sign}{h:02}:{m:02}:{s:02}.{fus:06}"));
        }
        D::Binary => return Ok(hex_literal(col.as_any().downcast_ref::<BinaryArray>().unwrap().value(row))),
        D::LargeBinary => return Ok(hex_literal(col.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row))),
        D::BinaryView => return Ok(hex_literal(col.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row))),
        D::FixedSizeBinary(_) => return Ok(hex_literal(col.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row))),
        _ => {}
    }
    let formatter = fmt_opt.ok_or_else(|| MysqlError::Protocol("missing Arrow formatter".into()))?;
    let mut raw = formatter.value(row).try_to_string().map_err(|e| MysqlError::Protocol(e.to_string()))?;
    if matches!(field.data_type(), D::Timestamp(_, _) | D::Date64) {
        raw = raw.replace('T', " ").trim_end_matches('Z').to_string();
    }
    escape_mysql_str(&raw)
}

fn build_formatters(batch: &RecordBatch) -> Result<Vec<Option<ArrayFormatter<'_>>>, MysqlError> {
    let opts = FormatOptions::default();
    let mut out = Vec::with_capacity(batch.num_columns());
    for (col, f) in batch.columns().iter().zip(batch.schema().fields().iter()) {
        use DataType as D;
        let needs = !matches!(
            f.data_type(),
            D::Boolean | D::Int8 | D::Int16 | D::Int32 | D::Int64
                | D::UInt8 | D::UInt16 | D::UInt32 | D::UInt64
                | D::Float32 | D::Float64 | D::Time64(TimeUnit::Microsecond)
                | D::Binary | D::LargeBinary | D::BinaryView | D::FixedSizeBinary(_)
        );
        out.push(if needs {
            Some(ArrayFormatter::try_new(col.as_ref(), &opts).map_err(|e| MysqlError::Protocol(e.to_string()))?)
        } else {
            None
        });
    }
    Ok(out)
}

fn lower_string_col_for_mysql_dedup(col: &ArrayRef) -> ArrayRef {
    match col.data_type() {
        DataType::Utf8View => {
            let a = col.as_any().downcast_ref::<StringViewArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        DataType::Utf8 => {
            let a = col.as_any().downcast_ref::<StringArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        DataType::LargeUtf8 => {
            let a = col.as_any().downcast_ref::<LargeStringArray>().unwrap();
            Arc::new((0..a.len()).map(|i| (!a.is_null(i)).then(|| a.value(i).to_lowercase())).collect::<StringViewArray>())
        }
        _ => Arc::clone(col),
    }
}

pub(crate) fn dedup_mysql_batch(batch: &RecordBatch, pk_columns: &[String]) -> Result<RecordBatch, MysqlError> {
    if batch.num_rows() <= 1 { return Ok(batch.clone()); }
    let schema = batch.schema();
    let mut sfs = Vec::with_capacity(pk_columns.len());
    let mut cols = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(pk))
            .ok_or_else(|| MysqlError::Protocol(format!("PK '{pk}' missing")))?;
        let norm_col = lower_string_col_for_mysql_dedup(batch.column(idx));
        sfs.push(SortField::new(norm_col.data_type().clone()));
        cols.push(norm_col);
    }
    let rows = RowConverter::new(sfs).map_err(|e| MysqlError::Protocol(e.to_string()))?.convert_columns(&cols).map_err(|e| MysqlError::Protocol(e.to_string()))?;
    let mut map: HashMap<&[u8], u32> = HashMap::with_capacity(batch.num_rows());
    for r in 0..batch.num_rows() { map.insert(rows.row(r).data(), r as u32); }
    if map.len() == batch.num_rows() { return Ok(batch.clone()); }
    let mut idx: Vec<u32> = map.into_values().collect();
    idx.sort_unstable();
    take_record_batch(batch, &UInt32Array::from(idx)).map_err(|e| MysqlError::Protocol(e.to_string()))
}

pub(crate) fn render_mysql_insert_or_upsert_chunks(
    db: &str,
    table: &str,
    raw_batch: &RecordBatch,
    pk_columns: &[String],
    is_upsert: bool,
    changed_cols_mask: Option<&[bool]>,
    chunk_rows: usize,
) -> Result<(Vec<String>, u64), MysqlError> {
    if raw_batch.num_rows() == 0 { return Ok((Vec::new(), 0)); }
    if let Some(m) = changed_cols_mask {
        if m.len() != raw_batch.num_columns() {
            return Err(MysqlError::Protocol("changed_cols_mask length mismatch".into()));
        }
    }
    let (batch, is_partial) = if is_upsert {
        if pk_columns.is_empty() { return Err(MysqlError::Protocol("MySQL Upsert requires pk_columns".into())); }
        let rs = raw_batch.schema();
        let keep: Vec<usize> = (0..raw_batch.num_columns())
            .filter(|&i| pk_columns.iter().any(|k| k.eq_ignore_ascii_case(rs.field(i).name())) || changed_cols_mask.is_none_or(|m| m[i]))
            .collect();
        let partial = keep.len() < raw_batch.num_columns();
        let proj = if partial { raw_batch.project(&keep).map_err(|e| MysqlError::Protocol(e.to_string()))? } else { raw_batch.clone() };
        (dedup_mysql_batch(&proj, pk_columns)?, partial)
    } else {
        (raw_batch.clone(), false)
    };

    let phys_rows = batch.num_rows() as u64;
    let schema = batch.schema();
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let qcols: Vec<String> = schema.fields().iter().map(|f| quote_mysql_ident(f.name())).collect::<Result<_, _>>()?;
    let col_list = qcols.join(", ");
    let fmts = build_formatters(&batch)?;
    let step = chunk_rows.max(1);
    let mut stmts = Vec::new();
    let mut start = 0usize;
    while start < batch.num_rows() {
        let end = (start + step).min(batch.num_rows());
        if is_partial {
            let mut union_rows = Vec::with_capacity(end - start);
            for r in start..end {
                let mut sels = Vec::with_capacity(batch.num_columns());
                for (c_idx, f) in schema.fields().iter().enumerate() {
                    let lit = format_mysql_cell(batch.column(c_idx), fmts[c_idx].as_ref(), r, f.as_ref())?;
                    sels.push(format!("{lit} AS {}", qcols[c_idx]));
                }
                union_rows.push(format!("SELECT {}", sels.join(", ")));
            }
            let src_sub = union_rows.join(" UNION ALL ");
            let qpks: Vec<String> = pk_columns.iter().map(|k| quote_mysql_ident(k)).collect::<Result<_, _>>()?;
            let on_pk = qpks.iter().map(|k| format!("t.{k} = s.{k}")).collect::<Vec<_>>().join(" AND ");
            let sets: Vec<String> = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| !pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name())))
                .map(|(i, _)| format!("t.{} = s.{}", qcols[i], qcols[i]))
                .collect();
            if !sets.is_empty() {
                stmts.push(format!("UPDATE {qdb}.{qtbl} AS t INNER JOIN ({src_sub}) AS s ON {on_pk} SET {}", sets.join(", ")));
            }
            let s_cols = qcols.iter().map(|c| format!("s.{c}")).collect::<Vec<_>>().join(", ");
            let dup_sets: Vec<String> = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, f)| !pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name())))
                .map(|(i, _)| format!("{} = VALUES({})", qcols[i], qcols[i]))
                .collect();
            let dup_tail = if dup_sets.is_empty() {
                let pk0 = &qcols[0];
                format!(" ON DUPLICATE KEY UPDATE {pk0} = {pk0}")
            } else {
                format!(" ON DUPLICATE KEY UPDATE {}", dup_sets.join(", "))
            };
            stmts.push(format!(
                "INSERT INTO {qdb}.{qtbl} ({col_list}) SELECT {s_cols} FROM ({src_sub}) AS s \
                 WHERE NOT EXISTS (SELECT 1 FROM {qdb}.{qtbl} AS t WHERE {on_pk}){dup_tail}"
            ));
        } else {
            let mut tuples = Vec::with_capacity(end - start);
            for r in start..end {
                let mut cells = Vec::with_capacity(batch.num_columns());
                for (c_idx, f) in schema.fields().iter().enumerate() {
                    cells.push(format_mysql_cell(batch.column(c_idx), fmts[c_idx].as_ref(), r, f.as_ref())?);
                }
                tuples.push(format!("({})", cells.join(", ")));
            }
            let tail = if is_upsert {
                let sets: Vec<String> = schema
                    .fields()
                    .iter()
                    .enumerate()
                    .filter(|(_, f)| !pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name())))
                    .map(|(i, _)| format!("{} = _qn.{}", qcols[i], qcols[i]))
                    .collect();
                if sets.is_empty() {
                    let pk0 = &qcols[0];
                    format!(" AS _qn ON DUPLICATE KEY UPDATE {pk0} = _qn.{pk0}")
                } else {
                    format!(" AS _qn ON DUPLICATE KEY UPDATE {}", sets.join(", "))
                }
            } else {
                String::new()
            };
            stmts.push(format!("INSERT INTO {qdb}.{qtbl} ({col_list}) VALUES {}{tail}", tuples.join(", ")));
        }
        start = end;
    }
    Ok((stmts, phys_rows))
}

pub(crate) fn render_mysql_delete_by_key_chunks(
    db: &str,
    table: &str,
    raw_keys: &RecordBatch,
    pk_columns: &[String],
    chunk_rows: usize,
) -> Result<(Vec<String>, u64), MysqlError> {
    if raw_keys.num_rows() == 0 { return Ok((Vec::new(), 0)); }
    if pk_columns.is_empty() { return Err(MysqlError::Protocol("MySQL DeleteByKey requires pk_columns".into())); }
    let keys = dedup_mysql_batch(raw_keys, pk_columns)?;
    let phys = keys.num_rows() as u64;
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let schema = keys.schema();
    let mut pk_idx = Vec::with_capacity(pk_columns.len());
    let mut qpks = Vec::with_capacity(pk_columns.len());
    for pk in pk_columns {
        let idx = schema
            .fields()
            .iter()
            .position(|f| f.name().eq_ignore_ascii_case(pk))
            .ok_or_else(|| MysqlError::Protocol(format!("delete key '{pk}' missing")))?;
        pk_idx.push(idx);
        qpks.push(quote_mysql_ident(pk)?);
    }
    let lhs = if qpks.len() == 1 { qpks[0].clone() } else { format!("({})", qpks.join(", ")) };
    let fmts = build_formatters(&keys)?;
    let step = chunk_rows.max(1);
    let mut stmts = Vec::new();
    let mut start = 0usize;
    while start < keys.num_rows() {
        let end = (start + step).min(keys.num_rows());
        let mut items = Vec::with_capacity(end - start);
        for r in start..end {
            let mut cells = Vec::with_capacity(pk_idx.len());
            for &c_idx in &pk_idx {
                cells.push(format_mysql_cell(keys.column(c_idx), fmts[c_idx].as_ref(), r, schema.field(c_idx))?);
            }
            items.push(if cells.len() == 1 { cells.remove(0) } else { format!("({})", cells.join(", ")) });
        }
        stmts.push(format!("DELETE FROM {qdb}.{qtbl} WHERE {lhs} IN ({})", items.join(", ")));
        start = end;
    }
    Ok((stmts, phys))
}
