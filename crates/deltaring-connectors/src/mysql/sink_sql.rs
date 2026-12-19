//! MySQL 8.0 DDL & Batched DML (`AS _qn ON DUPLICATE KEY UPDATE`, Partial-Mask `UPDATE + INSERT`, & `DELETE`) Renderer.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, Time64MicrosecondArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, TimeUnit};
use arrow_select::take::take_record_batch;

pub use super::sink_ddl::{
    field_to_mysql_sql, render_mysql_alter_table_sql, render_mysql_create_table_sql,
};
use super::source::quote_mysql_ident;
use super::wire::MysqlError;

pub(crate) const DEFAULT_MYSQL_MAX_CHUNK_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn validate_mysql_txn_label(label: &str) -> Result<&str, MysqlError> {
    if label.is_empty()
        || label.len() > 64
        || !label.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
    {
        return Err(MysqlError::Protocol(format!("unsafe MySQL XA/ledger label '{label}'")));
    }
    Ok(label)
}

fn append_hex_literal(out: &mut String, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.reserve(bytes.len() * 2 + 3);
    out.push_str("X'");
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out.push('\'');
}

fn append_escaped_mysql_str(out: &mut String, s: &str, replace_t: bool) {
    out.reserve(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            'T' if replace_t => out.push(' '),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            c => out.push(c),
        }
    }
    out.push('\'');
}

pub(crate) fn append_mysql_cell(
    out: &mut String,
    array: &dyn Array,
    fmt_opt: Option<&ArrayFormatter<'_>>,
    row: usize,
    scratch: &mut String,
) -> Result<(), MysqlError> {
    if array.is_null(row) {
        out.push_str("NULL");
        return Ok(());
    }
    use DataType as D;
    match array.data_type() {
        D::Boolean => out.push(if array.as_any().downcast_ref::<BooleanArray>().unwrap().value(row) { '1' } else { '0' }),
        D::Int8 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int8Array>().unwrap().value(row)); }
        D::Int16 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int16Array>().unwrap().value(row)); }
        D::Int32 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int32Array>().unwrap().value(row)); }
        D::Int64 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<Int64Array>().unwrap().value(row)); }
        D::UInt8 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt8Array>().unwrap().value(row)); }
        D::UInt16 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt16Array>().unwrap().value(row)); }
        D::UInt32 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt32Array>().unwrap().value(row)); }
        D::UInt64 => { let _ = write!(out, "{}", array.as_any().downcast_ref::<UInt64Array>().unwrap().value(row)); }
        D::Float32 => {
            let v = array.as_any().downcast_ref::<Float32Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL FLOAT rejects NaN/Inf".into())); }
            let _ = write!(out, "{v}");
        }
        D::Float64 => {
            let v = array.as_any().downcast_ref::<Float64Array>().unwrap().value(row);
            if !v.is_finite() { return Err(MysqlError::Protocol("MySQL DOUBLE rejects NaN/Inf".into())); }
            let _ = write!(out, "{v}");
        }
        D::Time64(TimeUnit::Microsecond) => {
            let us = array.as_any().downcast_ref::<Time64MicrosecondArray>().unwrap().value(row);
            let sign = if us < 0 { "-" } else { "" };
            let abs = us.unsigned_abs();
            let (secs, fus) = (abs / 1_000_000, abs % 1_000_000);
            let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
            let _ = write!(out, "'{sign}{h:02}:{m:02}:{s:02}.{fus:06}'");
        }
        D::Utf8 => append_escaped_mysql_str(out, array.as_any().downcast_ref::<StringArray>().unwrap().value(row), false),
        D::LargeUtf8 => append_escaped_mysql_str(out, array.as_any().downcast_ref::<LargeStringArray>().unwrap().value(row), false),
        D::Utf8View => append_escaped_mysql_str(out, array.as_any().downcast_ref::<StringViewArray>().unwrap().value(row), false),
        D::Binary => append_hex_literal(out, array.as_any().downcast_ref::<BinaryArray>().unwrap().value(row)),
        D::LargeBinary => append_hex_literal(out, array.as_any().downcast_ref::<LargeBinaryArray>().unwrap().value(row)),
        D::BinaryView => append_hex_literal(out, array.as_any().downcast_ref::<BinaryViewArray>().unwrap().value(row)),
        D::FixedSizeBinary(_) => append_hex_literal(out, array.as_any().downcast_ref::<FixedSizeBinaryArray>().unwrap().value(row)),
        dt => {
            let formatter = fmt_opt.ok_or_else(|| MysqlError::Protocol("missing Arrow formatter".into()))?;
            scratch.clear();
            formatter.value(row).write(scratch).map_err(|e| MysqlError::Protocol(e.to_string()))?;
            if matches!(dt, D::Timestamp(_, _) | D::Date64) {
                append_escaped_mysql_str(out, scratch.trim_end_matches('Z'), true);
            } else {
                append_escaped_mysql_str(out, scratch, false);
            }
        }
    }
    Ok(())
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
                | D::Utf8 | D::LargeUtf8 | D::Utf8View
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn render_mysql_insert_or_upsert_chunks(
    db: &str, table: &str, raw_batch: &RecordBatch, pk_columns: &[String],
    is_upsert: bool, changed_cols_mask: Option<&[bool]>, chunk_rows: usize, max_chunk_bytes: usize,
) -> Result<(Vec<String>, u64), MysqlError> {
    if raw_batch.num_rows() == 0 { return Ok((Vec::new(), 0)); }
    if changed_cols_mask.is_some_and(|m| m.len() != raw_batch.num_columns()) {
        return Err(MysqlError::Protocol("changed_cols_mask length mismatch".into()));
    }
    let (owned_batch, is_partial) = if is_upsert {
        if pk_columns.is_empty() { return Err(MysqlError::Protocol("MySQL Upsert requires pk_columns".into())); }
        let rs = raw_batch.schema();
        let keep: Vec<usize> = (0..raw_batch.num_columns())
            .filter(|&i| pk_columns.iter().any(|k| k.eq_ignore_ascii_case(rs.field(i).name())) || changed_cols_mask.is_none_or(|m| m[i]))
            .collect();
        let partial = keep.len() < raw_batch.num_columns();
        let deduped = if partial {
            dedup_mysql_batch(&raw_batch.project(&keep).map_err(|e| MysqlError::Protocol(e.to_string()))?, pk_columns)?
        } else {
            dedup_mysql_batch(raw_batch, pk_columns)?
        };
        (Some(deduped), partial)
    } else {
        (None, false)
    };
    let batch = owned_batch.as_ref().unwrap_or(raw_batch);
    let (phys_rows, total_rows, schema) = (batch.num_rows() as u64, batch.num_rows(), batch.schema());
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let qcols: Vec<String> = schema.fields().iter().map(|f| quote_mysql_ident(f.name())).collect::<Result<_, _>>()?;
    let col_list = qcols.join(", ");
    let fmts = build_formatters(batch)?;
    let (step, max_bytes) = (chunk_rows.max(1), max_chunk_bytes.max(256));
    let (mut stmts, mut scratch) = (Vec::new(), String::new());
    let non_pk: Vec<usize> = schema.fields().iter().enumerate()
        .filter(|(_, f)| !pk_columns.iter().any(|k| k.eq_ignore_ascii_case(f.name())))
        .map(|(i, _)| i).collect();

    if is_partial {
        let qpks: Vec<String> = pk_columns.iter().map(|k| quote_mysql_ident(k)).collect::<Result<_, _>>()?;
        let on_pk = qpks.iter().map(|k| format!("t.{k} = s.{k}")).collect::<Vec<_>>().join(" AND ");
        let upd_sets = non_pk.iter().map(|&i| format!("t.{} = s.{}", qcols[i], qcols[i])).collect::<Vec<_>>().join(", ");
        let s_cols = qcols.iter().map(|c| format!("s.{c}")).collect::<Vec<_>>().join(", ");
        let dup_tail = if non_pk.is_empty() {
            format!(" ON DUPLICATE KEY UPDATE {} = {}", qcols[0], qcols[0])
        } else {
            format!(" ON DUPLICATE KEY UPDATE {}", non_pk.iter().map(|&i| format!("{} = VALUES({})", qcols[i], qcols[i])).collect::<Vec<_>>().join(", "))
        };
        let (upd_pre, upd_suf) = (format!("UPDATE {qdb}.{qtbl} AS t INNER JOIN ("), format!(") AS s ON {on_pk} SET {upd_sets}"));
        let (ins_pre, ins_suf) = (
            format!("INSERT INTO {qdb}.{qtbl} ({col_list}) SELECT {s_cols} FROM ("),
            format!(") AS s WHERE NOT EXISTS (SELECT 1 FROM {qdb}.{qtbl} AS t WHERE {on_pk}){dup_tail}"),
        );
        let overhead = (upd_pre.len() + upd_suf.len()).max(ins_pre.len() + ins_suf.len());
        let mut src_sub = String::with_capacity((step.min(total_rows) * 64).min(max_bytes));
        let mut r = 0usize;
        while r < total_rows {
            src_sub.clear();
            let mut in_chunk = 0usize;
            while r < total_rows && in_chunk < step {
                let mark = src_sub.len();
                if in_chunk > 0 { src_sub.push_str(" UNION ALL "); }
                src_sub.push_str("SELECT ");
                for (c_idx, fmt) in fmts.iter().enumerate() {
                    if c_idx > 0 { src_sub.push_str(", "); }
                    append_mysql_cell(&mut src_sub, batch.column(c_idx).as_ref(), fmt.as_ref(), r, &mut scratch)?;
                    src_sub.push_str(" AS ");
                    src_sub.push_str(&qcols[c_idx]);
                }
                if in_chunk > 0 && src_sub.len() + overhead > max_bytes { src_sub.truncate(mark); break; }
                in_chunk += 1; r += 1;
                if src_sub.len() + overhead >= max_bytes { break; }
            }
            if !non_pk.is_empty() {
                let mut u = String::with_capacity(upd_pre.len() + src_sub.len() + upd_suf.len());
                u.push_str(&upd_pre); u.push_str(&src_sub); u.push_str(&upd_suf);
                stmts.push(u);
            }
            let mut ins = String::with_capacity(ins_pre.len() + src_sub.len() + ins_suf.len());
            ins.push_str(&ins_pre); ins.push_str(&src_sub); ins.push_str(&ins_suf);
            stmts.push(ins);
        }
    } else {
        let prefix = format!("INSERT INTO {qdb}.{qtbl} ({col_list}) VALUES ");
        let tail = if !is_upsert {
            String::new()
        } else if non_pk.is_empty() {
            format!(" AS _qn ON DUPLICATE KEY UPDATE {} = _qn.{}", qcols[0], qcols[0])
        } else {
            format!(" AS _qn ON DUPLICATE KEY UPDATE {}", non_pk.iter().map(|&i| format!("{} = _qn.{}", qcols[i], qcols[i])).collect::<Vec<_>>().join(", "))
        };
        let mut r = 0usize;
        while r < total_rows {
            let cap = (step.min(total_rows - r) * (batch.num_columns() * 12 + 4)).min(max_bytes) + prefix.len() + tail.len();
            let mut sql = String::with_capacity(cap);
            sql.push_str(&prefix);
            let mut in_chunk = 0usize;
            while r < total_rows && in_chunk < step {
                let mark = sql.len();
                if in_chunk > 0 { sql.push_str(", "); }
                sql.push('(');
                for (c_idx, fmt) in fmts.iter().enumerate() {
                    if c_idx > 0 { sql.push_str(", "); }
                    append_mysql_cell(&mut sql, batch.column(c_idx).as_ref(), fmt.as_ref(), r, &mut scratch)?;
                }
                sql.push(')');
                if in_chunk > 0 && sql.len() + tail.len() > max_bytes { sql.truncate(mark); break; }
                in_chunk += 1; r += 1;
                if sql.len() + tail.len() >= max_bytes { break; }
            }
            sql.push_str(&tail);
            stmts.push(sql);
        }
    }
    Ok((stmts, phys_rows))
}

pub(crate) fn render_mysql_delete_by_key_chunks(
    db: &str, table: &str, raw_keys: &RecordBatch, pk_columns: &[String], chunk_rows: usize, max_chunk_bytes: usize,
) -> Result<(Vec<String>, u64), MysqlError> {
    if raw_keys.num_rows() == 0 { return Ok((Vec::new(), 0)); }
    if pk_columns.is_empty() { return Err(MysqlError::Protocol("MySQL DeleteByKey requires pk_columns".into())); }
    let keys = dedup_mysql_batch(raw_keys, pk_columns)?;
    let (phys, total_rows, schema) = (keys.num_rows() as u64, keys.num_rows(), keys.schema());
    let (qdb, qtbl) = (quote_mysql_ident(db)?, quote_mysql_ident(table)?);
    let (mut pk_idx, mut qpks) = (Vec::with_capacity(pk_columns.len()), Vec::with_capacity(pk_columns.len()));
    for pk in pk_columns {
        let idx = schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(pk))
            .ok_or_else(|| MysqlError::Protocol(format!("delete key '{pk}' missing")))?;
        pk_idx.push(idx);
        qpks.push(quote_mysql_ident(pk)?);
    }
    let lhs = if qpks.len() == 1 { qpks[0].clone() } else { format!("({})", qpks.join(", ")) };
    let prefix = format!("DELETE FROM {qdb}.{qtbl} WHERE {lhs} IN (");
    let fmts = build_formatters(&keys)?;
    let (step, max_bytes) = (chunk_rows.max(1), max_chunk_bytes.max(256));
    let (mut stmts, mut scratch, mut r) = (Vec::new(), String::new(), 0usize);
    while r < total_rows {
        let cap = (step.min(total_rows - r) * (pk_idx.len() * 12 + 4)).min(max_bytes) + prefix.len() + 1;
        let mut sql = String::with_capacity(cap);
        sql.push_str(&prefix);
        let mut in_chunk = 0usize;
        while r < total_rows && in_chunk < step {
            let mark = sql.len();
            if in_chunk > 0 { sql.push_str(", "); }
            if pk_idx.len() > 1 { sql.push('('); }
            for (pos, &c_idx) in pk_idx.iter().enumerate() {
                if pos > 0 { sql.push_str(", "); }
                append_mysql_cell(&mut sql, keys.column(c_idx).as_ref(), fmts[c_idx].as_ref(), r, &mut scratch)?;
            }
            if pk_idx.len() > 1 { sql.push(')'); }
            if in_chunk > 0 && sql.len() + 1 > max_bytes { sql.truncate(mark); break; }
            in_chunk += 1; r += 1;
            if sql.len() + 1 >= max_bytes { break; }
        }
        sql.push(')');
        stmts.push(sql);
    }
    Ok((stmts, phys))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Date32Array, TimestampMicrosecondArray};
    use arrow_schema::{Field, Schema};

    #[test]
    fn append_mysql_cell_matches_expected_literals_and_escapes() {
        let mut out = String::new();
        let mut scratch = String::new();
        let b = BooleanArray::from(vec![Some(true), Some(false), None]);
        for (row, exp) in [(0, "1"), (1, "0"), (2, "NULL")] {
            out.clear();
            append_mysql_cell(&mut out, &b, None, row, &mut scratch).unwrap();
            assert_eq!(out, exp);
        }
        let i = Int64Array::from(vec![-42, 0, 9_007_199_254_740_993]);
        for (row, exp) in [(0, "-42"), (1, "0"), (2, "9007199254740993")] {
            out.clear();
            append_mysql_cell(&mut out, &i, None, row, &mut scratch).unwrap();
            assert_eq!(out, exp);
        }
        let s = StringArray::from(vec![Some("O'Brien\\path\0\n\r\x1a"), None]);
        out.clear();
        append_mysql_cell(&mut out, &s, None, 0, &mut scratch).unwrap();
        assert_eq!(out, "'O''Brien\\\\path\\0\\n\\r\\Z'");
        out.clear();
        append_mysql_cell(&mut out, &s, None, 1, &mut scratch).unwrap();
        assert_eq!(out, "NULL");

        let sv = StringViewArray::from(vec![Some("a'b\\c")]);
        out.clear();
        append_mysql_cell(&mut out, &sv, None, 0, &mut scratch).unwrap();
        assert_eq!(out, "'a''b\\\\c'");

        let bin = BinaryArray::from(vec![Some(b"\x00\xab\xff".as_slice())]);
        out.clear();
        append_mysql_cell(&mut out, &bin, None, 0, &mut scratch).unwrap();
        assert_eq!(out, "X'00abff'");

        let tm = Time64MicrosecondArray::from(vec![-(3_661_000_005_i64)]);
        out.clear();
        append_mysql_cell(&mut out, &tm, None, 0, &mut scratch).unwrap();
        assert_eq!(out, "'-01:01:01.000005'");

        let f64_bad = Float64Array::from(vec![f64::NAN, f64::INFINITY]);
        assert!(append_mysql_cell(&mut out, &f64_bad, None, 0, &mut scratch).is_err());
        assert!(append_mysql_cell(&mut out, &f64_bad, None, 1, &mut scratch).is_err());

        let ts = TimestampMicrosecondArray::from(vec![0i64]).with_timezone("+00:00");
        let opts = FormatOptions::default();
        let fmt = ArrayFormatter::try_new(&ts, &opts).unwrap();
        out.clear();
        append_mysql_cell(&mut out, &ts, Some(&fmt), 0, &mut scratch).unwrap();
        assert_eq!(out, "'1970-01-01 00:00:00'");

        let dt = Date32Array::from(vec![0i32]);
        let dfmt = ArrayFormatter::try_new(&dt, &opts).unwrap();
        out.clear();
        append_mysql_cell(&mut out, &dt, Some(&dfmt), 0, &mut scratch).unwrap();
        assert_eq!(out, "'1970-01-01'");
    }

    #[test]
    fn byte_budget_splits_wide_rows_and_preserves_all_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let big = "x".repeat(120);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
                Arc::new(StringArray::from(vec![big.as_str(); 5])),
            ],
        )
        .unwrap();
        // chunk_rows=2048 would keep all 5 rows in 1 statement, but 320-byte budget forces split!
        let (stmts, rows) = render_mysql_insert_or_upsert_chunks(
            "db", "t", &batch, &[], false, None, 2048, 320,
        )
        .unwrap();
        assert_eq!(rows, 5);
        assert!(stmts.len() >= 3, "expected byte-budget split, got {} stmts", stmts.len());
        for s in &stmts {
            assert!(s.len() <= 320, "stmt exceeded max_chunk_bytes: {}", s.len());
        }
        // Also verify 4 MiB default constant splits multi-megabyte wide batches.
        let huge = "a".repeat(1_500_000);
        let wide_batch = RecordBatch::try_new(
            batch.schema(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![huge.as_str(); 4])),
            ],
        )
        .unwrap();
        let (wide_stmts, wide_rows) = render_mysql_insert_or_upsert_chunks(
            "db", "t", &wide_batch, &["id".into()], true, None, 2048, DEFAULT_MYSQL_MAX_CHUNK_BYTES,
        )
        .unwrap();
        assert_eq!(wide_rows, 4);
        assert_eq!(wide_stmts.len(), 2);
        for s in &wide_stmts {
            assert!(s.len() <= DEFAULT_MYSQL_MAX_CHUNK_BYTES);
        }
    }

    #[test]
    fn append_skips_dedup_while_upsert_and_delete_dedup_by_pk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["A", "a", "B"])),
                Arc::new(Int64Array::from(vec![1, 2, 3])),
            ],
        )
        .unwrap();
        let (app_stmts, app_rows) = render_mysql_insert_or_upsert_chunks(
            "db", "t", &batch, &["k".into()], false, None, 2048, DEFAULT_MYSQL_MAX_CHUNK_BYTES,
        )
        .unwrap();
        assert_eq!(app_rows, 3);
        assert_eq!(app_stmts.len(), 1);
        assert!(app_stmts[0].contains("('A', 1), ('a', 2), ('B', 3)"));

        let (ups_stmts, ups_rows) = render_mysql_insert_or_upsert_chunks(
            "db", "t", &batch, &["k".into()], true, None, 2048, DEFAULT_MYSQL_MAX_CHUNK_BYTES,
        )
        .unwrap();
        assert_eq!(ups_rows, 2);
        assert_eq!(ups_stmts.len(), 1);
        assert!(ups_stmts[0].contains("('a', 2), ('B', 3)"));

        let (del_stmts, del_rows) = render_mysql_delete_by_key_chunks(
            "db", "t", &batch, &["k".into()], 2048, DEFAULT_MYSQL_MAX_CHUNK_BYTES,
        )
        .unwrap();
        assert_eq!(del_rows, 2);
        assert_eq!(del_stmts.len(), 1);
        assert_eq!(del_stmts[0], "DELETE FROM `db`.`t` WHERE `k` IN ('a', 'B')");
    }

    #[test]
    fn partial_mask_upsert_and_delete_respect_byte_budget() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("a", DataType::Utf8, false),
            Field::new("b", DataType::Utf8, false),
        ]));
        let s = "z".repeat(80);
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
                Arc::new(StringArray::from(vec![s.as_str(); 4])),
                Arc::new(StringArray::from(vec!["ignored"; 4])),
            ],
        )
        .unwrap();
        let (stmts, rows) = render_mysql_insert_or_upsert_chunks(
            "db", "t", &batch, &["id".into()], true, Some(&[true, true, false]), 2048, 380,
        )
        .unwrap();
        assert_eq!(rows, 4);
        assert!(stmts.len() >= 4, "expected partial UPDATE+INSERT chunks, got {}", stmts.len());
        assert!(stmts.iter().all(|q| !q.contains("ignored") && q.len() <= 380));

        let (del_stmts, del_rows) = render_mysql_delete_by_key_chunks(
            "db", "t", &batch, &["id".into(), "a".into()], 2048, 280,
        )
        .unwrap();
        assert_eq!(del_rows, 4);
        assert!(del_stmts.len() >= 2);
        assert!(del_stmts.iter().all(|q| q.len() <= 280));
    }
}
