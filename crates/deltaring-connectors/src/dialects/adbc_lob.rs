//! ADBC LOB Cell 1-Bit DLQ Guard, Chunked LOB SQL Builder & `get_objects` Catalog Parser
//! (`dialects::adbc_lob`), paired with [`super::adbc_exec`].

use std::collections::BTreeSet;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, LargeBinaryArray, LargeStringArray, ListArray,
    RecordBatch, StringArray, StringViewArray, StructArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::DataType;
use deltaring_connector::{ConnectorError, TableId};
use deltaring_core::{DeltaBatch, DlqEntry, DlqErrorCode, LazyDlqBuilder};

use super::adbc_exec::AdbcSessionDialectKind;
use super::{validate_mssql_ident, validate_oracle_ident};

/// Result of checking LOB cell byte lengths on an Arrow [`RecordBatch`].
pub struct LobGuardedBatch {
    pub batch: RecordBatch,
    pub dlq_mask: Option<BooleanBuffer>,
    pub dlq_entries: Vec<DlqEntry>,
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
            let ns = format!("\"{}\"", validate_oracle_ident(&table.namespace)?);
            let tbl = format!("\"{}\"", validate_oracle_ident(&table.name)?);
            let col = format!("\"{}\"", validate_oracle_ident(lob_col)?);
            let conds: Vec<String> = pk_cols
                .iter()
                .enumerate()
                .map(|(i, pk)| validate_oracle_ident(pk).map(|q| format!("\"{q}\" = :pk{i}")))
                .collect::<Result<_, _>>()?;
            Ok(format!(
                "SELECT DBMS_LOB.SUBSTR({col}, {chunk_bytes}, {offset_1based}) FROM {ns}.{tbl} WHERE {}",
                conds.join(" AND ")
            ))
        }
        AdbcSessionDialectKind::Mssql | AdbcSessionDialectKind::Generic => {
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

pub(crate) fn extract_first_lob_bytes(batches: &[RecordBatch]) -> Result<Option<Vec<u8>>, ConnectorError> {
    let Some(b) = batches.iter().find(|b| b.num_rows() > 0 && b.num_columns() > 0) else { return Ok(None); };
    let col = b.column(0);
    if col.is_null(0) { return Ok(None); }
    let slice: &[u8] = match col.data_type() {
        DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().map(|a| a.value(0).as_bytes()),
        DataType::LargeUtf8 => col.as_any().downcast_ref::<LargeStringArray>().map(|a| a.value(0).as_bytes()),
        DataType::Utf8View => col.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(0).as_bytes()),
        DataType::Binary => col.as_any().downcast_ref::<BinaryArray>().map(|a| a.value(0)),
        DataType::LargeBinary => col.as_any().downcast_ref::<LargeBinaryArray>().map(|a| a.value(0)),
        DataType::BinaryView => col.as_any().downcast_ref::<BinaryViewArray>().map(|a| a.value(0)),
        other => return Err(ConnectorError::Protocol(format!("unexpected LOB chunk column type {other:?}"))),
    }
    .ok_or_else(|| ConnectorError::Protocol("failed to downcast LOB chunk column".into()))?;
    Ok(Some(slice.to_vec()))
}

fn str_cell(arr: &dyn Array, idx: usize) -> Option<String> {
    if arr.is_null(idx) { return None; }
    arr.as_any().downcast_ref::<StringArray>().map(|a| a.value(idx).to_string())
        .or_else(|| arr.as_any().downcast_ref::<StringViewArray>().map(|a| a.value(idx).to_string()))
}

pub(crate) fn parse_adbc_objects(batches: &[RecordBatch], target_table: Option<&TableId>) -> (Vec<TableId>, Vec<String>) {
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
                    if target_table.is_some_and(|tt| tt.namespace == tid.namespace && tt.name == tid.name) {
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
