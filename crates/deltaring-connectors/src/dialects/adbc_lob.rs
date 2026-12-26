//! ADBC LOB Cell 1-Bit DLQ Guard, Chunked LOB SQL Builder & `get_objects` Catalog Parser
//! (`dialects::adbc_lob`), paired with [`super::adbc_exec`].

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Int64Array, LargeBinaryArray, LargeStringArray,
    ListArray, RecordBatch, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{ConnectorError, TableId};
use deltaring_core::{DeltaBatch, DlqEntry, DlqErrorCode, LazyDlqBuilder};

use super::adbc_exec::AdbcSessionDialectKind;
use super::{validate_mssql_ident, validate_oracle_ident};

/// Safe Oracle SQL `DBMS_LOB.SUBSTR` CLOB chunk size in UCS-2/UTF-16 code units
/// (`<= 1,000` units guarantees `<= 3,000` UTF-8 bytes in `AL32UTF8`, strictly below Oracle
/// `MAX_STRING_SIZE = STANDARD` 4,000-byte `VARCHAR2` cap, preventing `ORA-06502`).
pub const ORACLE_SAFE_CLOB_CHUNK_UNITS: usize = 1_000;
/// Safe Oracle SQL `DBMS_LOB.SUBSTR` BLOB chunk size in raw bytes
/// (`<= 2,000` bytes strictly within Oracle SQL `RAW` return cap, preventing `ORA-06502`).
pub const ORACLE_SAFE_BLOB_CHUNK_BYTES: usize = 2_000;

/// Column storage kind controlling chunked ADBC LOB SQL and post-reassembly decoding.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AdbcLobKind {
    /// Dialect default (`DBMS_LOB.SUBSTR` for Oracle; `CAST([col] AS VARBINARY(MAX))` for MSSQL).
    Default,
    /// Raw binary LOB (`BLOB` / `VARBINARY(MAX)`): reassembled verbatim without text decoding.
    Binary,
    /// MSSQL text LOB (`NVARCHAR(MAX)` / `VARCHAR(MAX)` / `NTEXT` / `TEXT` / `XML`):
    /// converted to `NVARCHAR(MAX)` -> `VARBINARY(MAX)`, sliced by raw byte offset, and decoded
    /// from UTF-16LE to UTF-8 once after full reassembly (immune to surrogate splits & collations).
    MssqlTextUtf16Le,
}

/// Decodes a reassembled little-endian UTF-16 byte buffer (MSSQL `NVARCHAR(MAX)` `VARBINARY`)
/// into a UTF-8 [`String`], rejecting odd byte lengths or unpaired surrogates.
pub fn decode_utf16le_bytes(raw: &[u8]) -> Result<String, ConnectorError> {
    let (pairs, rem) = raw.as_chunks::<2>();
    if !rem.is_empty() {
        return Err(ConnectorError::Protocol(format!(
            "odd byte count ({}) in UTF-16LE LOB payload",
            raw.len()
        )));
    }
    let units: Vec<u16> = pairs.iter().map(|&c| u16::from_le_bytes(c)).collect();
    String::from_utf16(&units)
        .map_err(|e| ConnectorError::Protocol(format!("invalid UTF-16LE LOB payload: {e}")))
}

/// Result of checking LOB cell byte lengths on an Arrow [`RecordBatch`].
pub struct LobGuardedBatch {
    pub batch: RecordBatch,
    pub dlq_mask: Option<BooleanBuffer>,
    pub dlq_entries: Vec<DlqEntry>,
}

/// Builds a parameterized chunked CLOB/BLOB slice query (`:lob_len`/`:lob_off` or `@lob_off`/`@lob_len`)
/// so repeated LOB chunk reads reuse a single prepared statement in `stmt_cache`.
pub fn build_lob_chunk_sql_parameterized(
    dialect: AdbcSessionDialectKind,
    table: &TableId,
    lob_col: &str,
    pk_cols: &[String],
) -> Result<String, ConnectorError> {
    build_lob_chunk_sql_for_kind(dialect, table, lob_col, pk_cols, AdbcLobKind::Default)
}

/// Builds a parameterized chunked LOB slice query tailored to [`AdbcLobKind`].
pub fn build_lob_chunk_sql_for_kind(
    dialect: AdbcSessionDialectKind,
    table: &TableId,
    lob_col: &str,
    pk_cols: &[String],
    kind: AdbcLobKind,
) -> Result<String, ConnectorError> {
    if pk_cols.is_empty() {
        return Err(ConnectorError::InvalidInput("build_lob_chunk_sql_parameterized requires non-empty pk_cols".into()));
    }
    match dialect {
        AdbcSessionDialectKind::Oracle => {
            let ns = format!("\"{}\"", validate_oracle_ident(&table.namespace)?);
            let tbl = format!("\"{}\"", validate_oracle_ident(&table.name)?);
            let col = format!("\"{}\"", validate_oracle_ident(lob_col)?);
            let conds: Vec<String> = pk_cols.iter().enumerate()
                .map(|(i, pk)| validate_oracle_ident(pk).map(|q| format!("\"{q}\" = :pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!("SELECT DBMS_LOB.SUBSTR({col}, :lob_len, :lob_off) FROM {ns}.{tbl} WHERE {}", conds.join(" AND ")))
        }
        AdbcSessionDialectKind::Mssql => {
            let ns = format!("[{}]", validate_mssql_ident(&table.namespace)?);
            let tbl = format!("[{}]", validate_mssql_ident(&table.name)?);
            let col = format!("[{}]", validate_mssql_ident(lob_col)?);
            let conds: Vec<String> = pk_cols.iter().enumerate()
                .map(|(i, pk)| validate_mssql_ident(pk).map(|q| format!("[{q}] = @pk{i}")))
                .collect::<Result<_, _>>()?;
            let bin_expr = if kind == AdbcLobKind::MssqlTextUtf16Le {
                format!("CAST(CAST({col} AS NVARCHAR(MAX)) AS VARBINARY(MAX))")
            } else {
                format!("CAST({col} AS VARBINARY(MAX))")
            };
            Ok(format!("SELECT SUBSTRING({bin_expr}, @lob_off, @lob_len) FROM {ns}.{tbl} WHERE {}", conds.join(" AND ")))
        }
        AdbcSessionDialectKind::Generic => {
            let ns = format!("[{}]", validate_mssql_ident(&table.namespace)?);
            let tbl = format!("[{}]", validate_mssql_ident(&table.name)?);
            let col = format!("[{}]", validate_mssql_ident(lob_col)?);
            let conds: Vec<String> = pk_cols.iter().enumerate()
                .map(|(i, pk)| validate_mssql_ident(pk).map(|q| format!("[{q}] = @pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!("SELECT SUBSTRING({col}, @lob_off, @lob_len) FROM {ns}.{tbl} WHERE {}", conds.join(" AND ")))
        }
    }
}

/// Renames `pk_row` columns to `pk0..pkN` and appends `lob_off` / `lob_len` bind parameters.
pub(crate) fn build_lob_chunk_params(
    pk_cols: &[String],
    pk_row: &RecordBatch,
    offset_1based: usize,
    chunk_units: usize,
) -> Result<RecordBatch, ConnectorError> {
    if pk_row.num_rows() != 1 || pk_row.num_columns() != pk_cols.len() {
        return Err(ConnectorError::InvalidInput(format!(
            "stream_chunked_lob pk_row mismatch: expected 1 row x {} PK cols, got {}x{}",
            pk_cols.len(), pk_row.num_rows(), pk_row.num_columns()
        )));
    }
    let off_i64 = i64::try_from(offset_1based).map_err(|_| ConnectorError::InvalidInput("LOB offset overflow".into()))?;
    let len_i64 = i64::try_from(chunk_units).map_err(|_| ConnectorError::InvalidInput("LOB chunk size overflow".into()))?;
    let mut fields = Vec::with_capacity(pk_cols.len() + 2);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(pk_cols.len() + 2);
    for (i, f) in pk_row.schema().fields().iter().enumerate() {
        fields.push(Field::new(format!("pk{i}"), f.data_type().clone(), f.is_nullable()));
        cols.push(Arc::clone(pk_row.column(i)));
    }
    fields.push(Field::new("lob_off", DataType::Int64, false));
    cols.push(Arc::new(Int64Array::from(vec![off_i64])));
    fields.push(Field::new("lob_len", DataType::Int64, false));
    cols.push(Arc::new(Int64Array::from(vec![len_i64])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| ConnectorError::Protocol(e.to_string()))
}
/// Builds a chunked CLOB/BLOB slice query (`DBMS_LOB.SUBSTR` / `SUBSTRING`) for drivers that
/// truncate >32 KiB LOBs on standard row fetches.
pub fn build_lob_chunk_sql(
    dialect: AdbcSessionDialectKind,
    table: &TableId,
    lob_col: &str,
    pk_cols: &[String],
    offset_1based: usize,
    chunk_bytes: usize,
) -> Result<String, ConnectorError> {
    if pk_cols.is_empty() || offset_1based == 0 || chunk_bytes == 0 {
        return Err(ConnectorError::InvalidInput(
            "build_lob_chunk_sql requires non-empty pk_cols, offset_1based >= 1, and chunk_bytes >= 1".into(),
        ));
    }
    match dialect {
        AdbcSessionDialectKind::Oracle => {
            let safe_len = chunk_bytes.min(ORACLE_SAFE_CLOB_CHUNK_UNITS);
            let ns = format!("\"{}\"", validate_oracle_ident(&table.namespace)?);
            let tbl = format!("\"{}\"", validate_oracle_ident(&table.name)?);
            let col = format!("\"{}\"", validate_oracle_ident(lob_col)?);
            let conds: Vec<String> = pk_cols
                .iter()
                .enumerate()
                .map(|(i, pk)| validate_oracle_ident(pk).map(|q| format!("\"{q}\" = :pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!(
                "SELECT DBMS_LOB.SUBSTR({col}, {safe_len}, {offset_1based}) FROM {ns}.{tbl} WHERE {}",
                conds.join(" AND ")
            ))
        }
        AdbcSessionDialectKind::Mssql => {
            let ns = format!("[{}]", validate_mssql_ident(&table.namespace)?);
            let tbl = format!("[{}]", validate_mssql_ident(&table.name)?);
            let col = format!("[{}]", validate_mssql_ident(lob_col)?);
            let conds: Vec<String> = pk_cols
                .iter()
                .enumerate()
                .map(|(i, pk)| validate_mssql_ident(pk).map(|q| format!("[{q}] = @pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!(
                "SELECT SUBSTRING(CAST({col} AS VARBINARY(MAX)), {offset_1based}, {chunk_bytes}) FROM {ns}.{tbl} WHERE {}",
                conds.join(" AND ")
            ))
        }
        AdbcSessionDialectKind::Generic => {
            let ns = format!("[{}]", validate_mssql_ident(&table.namespace)?);
            let tbl = format!("[{}]", validate_mssql_ident(&table.name)?);
            let col = format!("[{}]", validate_mssql_ident(lob_col)?);
            let conds: Vec<String> = pk_cols
                .iter()
                .enumerate()
                .map(|(i, pk)| validate_mssql_ident(pk).map(|q| format!("[{q}] = @pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!(
                "SELECT SUBSTRING({col}, {offset_1based}, {chunk_bytes}) FROM {ns}.{tbl} WHERE {}",
                conds.join(" AND ")
            ))
        }
    }
}

fn cell_lob_byte_len(col: &dyn Array, row: usize) -> Option<usize> {
    if col.is_null(row) { return None; }
    match col.data_type() {
        DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().map(|a| a.value(row).len()),
        DataType::LargeUtf8 => col.as_any().downcast_ref::<LargeStringArray>().map(|a| a.value(row).len()),
        DataType::Utf8View => col.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(row).len()),
        DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().map(|a| a.value(row).len()),
        DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().map(|a| a.value(row).len()),
        DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().map(|a| a.value(row).len()),
        _ => None,
    }
}

/// Scans string/binary columns for oversized LOB cells (> `max_lob_bytes`) and isolates ONLY
/// offending rows onto a 1-bit `dlq_mask` (`DlqErrorCode::MalformedPayload`).
pub fn apply_lob_size_guard(batch: &RecordBatch, max_lob_bytes: usize) -> LobGuardedBatch {
    let rows = batch.num_rows();
    let mut dlq = LazyDlqBuilder::new(rows);
    for r in 0..rows {
        if batch.columns().iter().any(|c| cell_lob_byte_len(c.as_ref(), r).is_some_and(|l| l > max_lob_bytes)) {
            dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
        }
    }
    let (dlq_mask, dlq_entries) = dlq.finish();
    LobGuardedBatch { batch: batch.clone(), dlq_mask, dlq_entries }
}

/// Merges LOB byte-length DLQ isolation into an existing [`DeltaBatch`], preserving any prior
/// `dlq_mask` bits (such as NULL-PK violations).
pub fn guard_delta_batch_lobs(qb: DeltaBatch, max_lob_bytes: usize) -> Result<DeltaBatch, ConnectorError> {
    let rows = qb.num_rows();
    if rows == 0 { return Ok(qb); }
    let mut dirty = vec![false; rows];
    let mut any_new = false;
    for (r, flag) in dirty.iter_mut().enumerate() {
        if qb.dlq_mask.as_ref().is_some_and(|m| m.value(r)) { continue; }
        if qb.payload.columns().iter().any(|c| cell_lob_byte_len(c.as_ref(), r).is_some_and(|l| l > max_lob_bytes)) {
            *flag = true;
            any_new = true;
        }
    }
    if !any_new { return Ok(qb); }
    let mut prev_codes = vec![None; rows];
    for e in &qb.dlq_entries {
        if (e.row_offset as usize) < rows { prev_codes[e.row_offset as usize] = Some(e.code); }
    }
    let mut dlq = LazyDlqBuilder::new(rows);
    for (r, &is_lob_dirty) in dirty.iter().enumerate() {
        if qb.dlq_mask.as_ref().is_some_and(|m| m.value(r)) {
            dlq.mark_dirty(r, prev_codes[r].unwrap_or(DlqErrorCode::ConstraintViolation));
        } else if is_lob_dirty {
            dlq.mark_dirty(r, DlqErrorCode::MalformedPayload);
        }
    }
    let (mask, entries) = dlq.finish();
    let mut out = DeltaBatch::try_new(qb.envelope, qb.payload, mask, qb.z_weights)
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    out.dlq_entries = entries;
    Ok(out)
}

fn extract_string_lob_chunk(dialect: AdbcSessionDialectKind, s: &str) -> (Vec<u8>, usize, bool) {
    match dialect {
        // Oracle AL32UTF8/AL16UTF16 CLOB offsets count UCS-2/UTF-16 code units. If a boundary
        // splits a surrogate pair and the driver substitutes trailing U+FFFD, step back 1 unit
        // so the next chunk starts at the high surrogate and reads the full pair cleanly.
        AdbcSessionDialectKind::Oracle => {
            if s.ends_with('\u{FFFD}') && s.len() > '\u{FFFD}'.len_utf8() {
                let trimmed = &s[..s.len() - '\u{FFFD}'.len_utf8()];
                return (trimmed.as_bytes().to_vec(), trimmed.encode_utf16().count(), false);
            }
            (s.as_bytes().to_vec(), s.encode_utf16().count(), false)
        }
        AdbcSessionDialectKind::Mssql => (s.as_bytes().to_vec(), s.len(), false),
        AdbcSessionDialectKind::Generic => (s.as_bytes().to_vec(), s.chars().count(), false),
    }
}

/// Extracts the first LOB chunk bytes together with `(sql_unit_advance, is_binary)`:
/// UTF-16 code units (Oracle CLOB), raw byte length (BLOB / MSSQL `VARBINARY(MAX)`),
/// or Unicode scalar count (Generic CLOB).
pub(crate) fn extract_first_lob_chunk(
    dialect: AdbcSessionDialectKind,
    batches: &[RecordBatch],
) -> Result<Option<(Vec<u8>, usize, bool)>, ConnectorError> {
    let Some(b) = batches.iter().find(|b| b.num_rows() > 0 && b.num_columns() > 0) else { return Ok(None); };
    let col = b.column(0);
    if col.is_null(0) { return Ok(None); }
    let res: Option<(Vec<u8>, usize, bool)> = match col.data_type() {
        DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().map(|a| extract_string_lob_chunk(dialect, a.value(0))),
        DataType::LargeUtf8 => col.as_any().downcast_ref::<LargeStringArray>().map(|a| extract_string_lob_chunk(dialect, a.value(0))),
        DataType::Utf8View => col.as_any().downcast_ref::<StringViewArray>().map(|a| extract_string_lob_chunk(dialect, a.value(0))),
        DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().map(|a| { let d = a.value(0); (d.to_vec(), d.len(), true) }),
        DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().map(|a| { let d = a.value(0); (d.to_vec(), d.len(), true) }),
        DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().map(|a| { let d = a.value(0); (d.to_vec(), d.len(), true) }),
        other => return Err(ConnectorError::Protocol(format!("unexpected LOB chunk column type {other:?}"))),
    };
    Ok(Some(res.ok_or_else(|| ConnectorError::Protocol("failed to downcast LOB chunk column".into()))?))
}

fn str_cell(arr: &dyn Array, idx: usize) -> Option<String> {
    if arr.is_null(idx) { return None; }
    arr.as_any().downcast_ref::<StringArray>().map(|a| a.value(idx).to_string())
        .or_else(|| arr.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(idx).to_string()))
}

pub(crate) fn parse_adbc_objects(
    batches: &[RecordBatch],
    target_table: Option<&TableId>,
    case_sensitive: bool,
) -> (Vec<TableId>, Vec<String>) {
    let (mut tables, mut pks, mut seen) = (Vec::new(), Vec::new(), BTreeSet::new());
    for b in batches {
        let (Some(cat_col), Some(schemas_col)) = (
            b.column_by_name("catalog_name"),
            b.column_by_name("catalog_db_schemas").and_then(|c| c.as_any().downcast_ref::<ListArray>()),
        ) else { continue };
        for row in 0..b.num_rows() {
            if schemas_col.is_null(row) { continue; }
            let cat = str_cell(cat_col.as_ref(), row).filter(|s| !s.is_empty());
            let schema_list = schemas_col.value(row);
            let Some(ss) = schema_list.as_any().downcast_ref::<StructArray>() else { continue };
            let (Some(ns_col), Some(tbls_col)) = (
                ss.column_by_name("db_schema_name"),
                ss.column_by_name("db_schema_tables").and_then(|c| c.as_any().downcast_ref::<ListArray>()),
            ) else { continue };
            for si in 0..ss.len() {
                if tbls_col.is_null(si) { continue; }
                let ns = str_cell(ns_col.as_ref(), si).unwrap_or_default();
                let tbl_list = tbls_col.value(si);
                let Some(ts) = tbl_list.as_any().downcast_ref::<StructArray>() else { continue };
                let Some(tname_col) = ts.column_by_name("table_name") else { continue };
                let cstr_col = ts.column_by_name("table_constraints").and_then(|c| c.as_any().downcast_ref::<ListArray>());
                for ti in 0..ts.len() {
                    let Some(tname) = str_cell(tname_col.as_ref(), ti) else { continue };
                    let tid = match cat.as_deref() {
                        Some(c) => TableId::with_catalog(c, &ns, &tname),
                        None => TableId::new(&ns, &tname),
                    };
                    if seen.insert(tid.canonical_key()) { tables.push(tid.clone()); }
                    let matches = target_table.is_some_and(|tt| {
                        if case_sensitive {
                            tt.namespace == tid.namespace && tt.name == tid.name
                        } else {
                            tt.namespace.eq_ignore_ascii_case(&tid.namespace)
                                && tt.name.eq_ignore_ascii_case(&tid.name)
                        }
                    });
                    if matches {
                        if let Some(cl) = cstr_col.filter(|cl| !cl.is_null(ti)) {
                            extract_pk_from_constraints(cl.value(ti).as_ref(), &mut pks);
                        }
                    }
                }
            }
        }
    }
    (tables, pks)
}

fn extract_pk_from_constraints(arr: &dyn Array, pks: &mut Vec<String>) {
    let Some(st) = arr.as_any().downcast_ref::<StructArray>() else { return };
    let (Some(ct_col), Some(cn_col)) = (
        st.column_by_name("constraint_type"),
        st.column_by_name("constraint_column_names").and_then(|c| c.as_any().downcast_ref::<ListArray>()),
    ) else { return };
    for ci in 0..st.len() {
        if str_cell(ct_col.as_ref(), ci).is_some_and(|s| s.eq_ignore_ascii_case("PRIMARY KEY")) && !cn_col.is_null(ci) {
            let names = cn_col.value(ci);
            for ni in 0..names.len() {
                if let Some(col) = str_cell(names.as_ref(), ni) {
                    if !pks.contains(&col) { pks.push(col); }
                }
            }
        }
    }
}
