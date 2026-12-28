//! PostgreSQL Batched DML (`ON CONFLICT`, Partial-Column `UPDATE + INSERT WHERE NOT EXISTS`, & `DELETE`) Renderer.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema};
use arrow_select::take::take_record_batch;

use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::sink_cell::{build_formatters, format_cell_literal};
pub use crate::pg_wal::sink_ddl::{
    field_to_pg_sql, render_pg_alter_table_sql, render_pg_create_table_sql,
};
pub(crate) use crate::pg_wal::sink_ddl::{
    long_tail_pg_type, normalize_created_pg_schema, normalize_pg_created_field, quote_pg_ident,
    target_cast_type, validate_txn_label,
};
use crate::pg_wal::wire::PgWalError;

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

fn has_unresolved_custom_oid(batch_field: &Field, target_field: Option<&Field>) -> bool {
    let eff = target_field.unwrap_or(batch_field);
    let Some(oid) = eff.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok()) else {
        return false;
    };
    oid >= 16_384
        && long_tail_pg_type(eff).is_none()
        && !(target_field.is_some() && long_tail_pg_type(batch_field).is_some())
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
    let use_on_conflict_partial = is_partial
        && schema
            .fields()
            .iter()
            .enumerate()
            .any(|(i, f)| has_unresolved_custom_oid(f, tfields[i]));
    if use_on_conflict_partial {
        let Some(ts) = target_schema else {
            return Err(PgWalError::Protocol(format!(
                "partial upsert on {qns}.{qtbl} has unresolved custom PG OID >= 16384 without target_schema; provide deltaring:pg_type metadata or target_schema"
            )));
        };
        let omitted_nn: Vec<&str> = ts
            .fields()
            .iter()
            .filter(|tf| !tf.is_nullable() && schema.index_of(tf.name()).is_err())
            .map(|tf| tf.name().as_str())
            .collect();
        if !omitted_nn.is_empty() {
            return Err(PgWalError::Protocol(format!(
                "partial upsert on {qns}.{qtbl} has unresolved custom PG OID >= 16384 and omitted NOT NULL column(s) [{}]; provide deltaring:pg_type metadata",
                omitted_nn.join(", ")
            )));
        }
    }
    let use_cte_partial = is_partial && !use_on_conflict_partial;
    let cte_types: Vec<String> = if use_cte_partial {
        schema.fields().iter().enumerate().map(|(i, f)| target_cast_type(f, tfields[i])).collect::<Result<_, _>>()?
    } else {
        Vec::new()
    };

    let conflict_tail = if is_upsert && !use_cte_partial {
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
                if use_cte_partial && r == start {
                    cells.push(format!("({lit})::{}", cte_types[c_idx]));
                } else {
                    cells.push(lit);
                }
            }
            tuples.push(format!("({})", cells.join(", ")));
        }
        if use_cte_partial {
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::DataType;

    #[test]
    fn r6_rl_3_render_partial_upsert_fails_closed_on_omitted_not_null_and_missing_target_schema() {
        let mut meta = HashMap::new();
        meta.insert(PG_OID_META_KEY.to_string(), "16400".to_string());
        let nn_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8View, false),
            Field::new("status", DataType::Utf8View, true).with_metadata(meta.clone()),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(nn_schema.clone()),
            vec![
                Arc::new(Int64Array::from(vec![10])),
                Arc::new(StringViewArray::from(vec!["ignored"])),
                Arc::new(StringViewArray::from(vec!["active"])),
            ],
        )
        .unwrap();

        let err_none = render_pg_insert_or_upsert_chunks(
            "public", "enum_tbl", &batch, None, &["id".into()], true, Some(&[true, false, true]), 10,
        )
        .unwrap_err();
        assert!(matches!(err_none, PgWalError::Protocol(ref m) if m.contains("target_schema")), "{err_none}");

        let err_nn = render_pg_insert_or_upsert_chunks(
            "public", "enum_tbl", &batch, Some(&nn_schema), &["id".into()], true, Some(&[true, false, true]), 10,
        )
        .unwrap_err();
        assert!(matches!(err_nn, PgWalError::Protocol(ref m) if m.contains("NOT NULL") && m.contains("note")), "{err_nn}");

        let null_schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("note", DataType::Utf8View, true),
            Field::new("status", DataType::Utf8View, true).with_metadata(meta),
        ]);
        let stmts = render_pg_insert_or_upsert_chunks(
            "public", "enum_tbl", &batch, Some(&null_schema), &["id".into()], true, Some(&[true, false, true]), 10,
        )
        .unwrap();
        assert!(stmts[0].contains("VALUES (10, 'active') ON CONFLICT"), "{}", stmts[0]);
        assert!(!stmts[0].to_ascii_uppercase().contains("::TEXT"), "{}", stmts[0]);
    }
}
