//! PostgreSQL `COPY ... FROM STDIN (FORMAT BINARY)` Staging & Set-Based Merge Planner (`sink_copy`).
//!
//! Plans either:
//! - Direct `COPY <ns>.<tbl> (<cols>) FROM STDIN (FORMAT BINARY)` for binary-aligned `Append`; or
//! - Zero-WAL staging (`TEMP TABLE ... ON COMMIT DROP` for `SingleTxnLedger`, or
//!   `UNLOGGED TABLE <ns>.<stage>` dropped before `PREPARE TRANSACTION` for `Prepared2Pc`)
//!   followed by set-based `INSERT ... SELECT ... ON CONFLICT`, partial-mask
//!   `UPDATE ... FROM + INSERT ... WHERE NOT EXISTS`, or `DELETE ... USING`.

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{extract_logical_type, ConnectorError, LogicalType, SinkWriteOp};
use deltaring_core::deterministic_hash64;

use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::sink_copy_codec::{encode_pg_copy_chunks, PgBinaryWireKind};
use crate::pg_wal::sink_ddl::{long_tail_pg_type, quote_pg_ident};
use crate::pg_wal::sink_exec::PgCommitMode;
use crate::pg_wal::sink_sql::{
    dedup_upsert_batch_last_wins, project_partial_upsert_batch, render_on_conflict_clause,
};
use crate::pg_wal::wire::PgWalError;

#[derive(Clone, Debug)]
struct PlannedCopyColumn {
    raw_name: String,
    qname: String,
    stage_pg_type: String,
    select_expr: String,
    wire_kind: PgBinaryWireKind,
    direct_binary_ok: bool,
}

pub(crate) enum PgCopyExecutionPlan {
    DirectCopy {
        copy_sql: String,
        chunks: Vec<Vec<u8>>,
        logical_rows: u64,
    },
    StagedMerge {
        create_sql: String,
        copy_sql: String,
        merge_sqls: Vec<String>,
        drop_sql: String,
        chunks: Vec<Vec<u8>>,
        logical_rows: u64,
    },
}

pub(crate) struct PgStageContext<'a> {
    pub namespace: &'a str,
    pub table: &'a str,
    pub pk_columns: &'a [String],
    pub target_schema: Option<&'a Schema>,
    pub commit_mode: PgCommitMode,
    pub threshold_rows: usize,
    pub sink_nonce: u64,
    pub pipeline_id: u32,
    pub table_ord: u32,
    pub txn_label: &'a str,
}

fn pg_err(e: PgWalError) -> ConnectorError {
    ConnectorError::Transport(e.to_string())
}

fn field_pg_oid(field: &Field) -> Option<u32> {
    field.metadata().get(PG_OID_META_KEY).and_then(|v| v.parse::<u32>().ok())
}

fn classify_target_wire_kind(tf: &Field) -> Option<PgBinaryWireKind> {
    use DataType as D;
    let lt = extract_logical_type(tf);
    let oid = field_pg_oid(tf);
    if oid == Some(26) || long_tail_pg_type(tf).is_some() {
        return None;
    }
    Some(match tf.data_type() {
        D::Boolean => PgBinaryWireKind::Bool,
        D::Int8 | D::Int16 | D::UInt8 => PgBinaryWireKind::Int2,
        D::Int32 | D::UInt16 => PgBinaryWireKind::Int4,
        D::Int64 | D::UInt32 => PgBinaryWireKind::Int8,
        D::UInt64 => PgBinaryWireKind::Numeric { scale: 0 },
        D::Float32 => PgBinaryWireKind::Float4,
        D::Float64 => PgBinaryWireKind::Float8,
        D::Decimal128(_, s) => PgBinaryWireKind::Numeric { scale: *s },
        D::Date32 | D::Date64 => PgBinaryWireKind::Date,
        D::Time32(_) | D::Time64(_) => PgBinaryWireKind::Time,
        D::Timestamp(_, tz) => {
            if tz.as_ref().is_some_and(|s| !s.is_empty()) || matches!(lt, Some(LogicalType::TimestampLtz)) {
                PgBinaryWireKind::Timestamptz
            } else {
                PgBinaryWireKind::Timestamp
            }
        }
        D::FixedSizeBinary(16) if matches!(lt, Some(LogicalType::Uuid)) || oid == Some(2950) => {
            PgBinaryWireKind::Uuid
        }
        D::Binary | D::LargeBinary | D::BinaryView => match (lt, oid) {
            (_, Some(114)) => PgBinaryWireKind::Json,
            (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => {
                PgBinaryWireKind::Jsonb
            }
            _ => PgBinaryWireKind::Bytea,
        },
        D::FixedSizeBinary(_) => PgBinaryWireKind::Bytea,
        D::Utf8 | D::LargeUtf8 | D::Utf8View => match (lt, oid) {
            (Some(LogicalType::Uuid), _) | (_, Some(2950)) => PgBinaryWireKind::Uuid,
            (_, Some(114)) => PgBinaryWireKind::Json,
            (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => {
                PgBinaryWireKind::Jsonb
            }
            (None | Some(LogicalType::Char(_)), Some(1042))
            | (None | Some(LogicalType::Varchar(_) | LogicalType::Char(_) | LogicalType::Geometry), None)
            | (None | Some(LogicalType::Varchar(_)), Some(25 | 1043)) => {
                PgBinaryWireKind::Text
            }
            _ => return None,
        },
        _ => return None,
    })
}

fn classify_column(batch_field: &Field, target_field: Option<&Field>) -> Result<Option<PlannedCopyColumn>, PgWalError> {
    use DataType as D;
    let qname = quote_pg_ident(batch_field.name())?;
    // Target schema (when known) is strictly authoritative over source batch metadata (`CONNECTOR_ARCHITECTURE.md` §3).
    let eff_lt = target_field.map_or_else(|| extract_logical_type(batch_field), extract_logical_type);
    let eff_oid = target_field.map_or_else(|| field_pg_oid(batch_field), field_pg_oid);

    if long_tail_pg_type(target_field.unwrap_or(batch_field)).is_some() {
        return Ok(None);
    }

    if let Some(oid) = eff_oid {
        if !matches!(
            oid,
            16 | 17 | 20 | 21 | 23 | 25 | 26 | 114 | 142 | 650 | 700 | 701 | 869
                | 1042 | 1043 | 1082 | 1083 | 1114 | 1184 | 1266 | 1700 | 2950 | 3802
        ) {
            return Ok(None);
        }
    }

    let (stage_ty, wire_kind, cast_suffix, natural_direct): (String, PgBinaryWireKind, &'static str, bool) =
        match batch_field.data_type() {
            D::Boolean => ("BOOLEAN".into(), PgBinaryWireKind::Bool, "", true),
            D::Int8 | D::Int16 | D::UInt8 => ("SMALLINT".into(), PgBinaryWireKind::Int2, "", true),
            D::Int32 | D::UInt16 => ("INTEGER".into(), PgBinaryWireKind::Int4, "", true),
            D::Int64 | D::UInt32 => {
                if eff_oid == Some(26) {
                    ("BIGINT".into(), PgBinaryWireKind::Int8, "::pg_catalog.oid", false)
                } else {
                    ("BIGINT".into(), PgBinaryWireKind::Int8, "", true)
                }
            }
            D::UInt64 => ("NUMERIC(20, 0)".into(), PgBinaryWireKind::Numeric { scale: 0 }, "", true),
            D::Float32 => ("REAL".into(), PgBinaryWireKind::Float4, "", true),
            D::Float64 => ("DOUBLE PRECISION".into(), PgBinaryWireKind::Float8, "", true),
            D::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && (*s as u8) <= *p => {
                (format!("NUMERIC({p}, {s})"), PgBinaryWireKind::Numeric { scale: *s }, "", true)
            }
            D::Date32 | D::Date64 => ("DATE".into(), PgBinaryWireKind::Date, "", true),
            D::Time32(_) | D::Time64(_) => ("TIME".into(), PgBinaryWireKind::Time, "", true),
            D::Timestamp(_, tz) => {
                let is_tz = tz.as_ref().is_some_and(|s| !s.is_empty())
                    || matches!(eff_lt, Some(LogicalType::TimestampLtz));
                if is_tz {
                    ("TIMESTAMPTZ".into(), PgBinaryWireKind::Timestamptz, "", true)
                } else {
                    ("TIMESTAMP".into(), PgBinaryWireKind::Timestamp, "", true)
                }
            }
            D::FixedSizeBinary(16) if matches!(eff_lt, Some(LogicalType::Uuid)) || eff_oid == Some(2950) => {
                ("UUID".into(), PgBinaryWireKind::Uuid, "", true)
            }
            D::Binary | D::LargeBinary | D::BinaryView => match (eff_lt, eff_oid) {
                (_, Some(114)) => ("JSON".into(), PgBinaryWireKind::Json, "", true),
                (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => {
                    ("JSONB".into(), PgBinaryWireKind::Jsonb, "", true)
                }
                _ => ("BYTEA".into(), PgBinaryWireKind::Bytea, "", true),
            },
            D::FixedSizeBinary(_) => ("BYTEA".into(), PgBinaryWireKind::Bytea, "", true),
            D::Utf8 | D::LargeUtf8 | D::Utf8View => match (eff_lt, eff_oid) {
                (Some(LogicalType::Uuid), _) | (_, Some(2950)) => ("UUID".into(), PgBinaryWireKind::Uuid, "", true),
                (_, Some(114)) => ("JSON".into(), PgBinaryWireKind::Json, "", true),
                (Some(LogicalType::Json | LogicalType::Bson | LogicalType::Variant), _) | (_, Some(3802)) => {
                    ("JSONB".into(), PgBinaryWireKind::Jsonb, "", true)
                }
                (Some(LogicalType::TimeTz), _) | (_, Some(1266)) => {
                    ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.timetz", false)
                }
                (_, Some(650)) => ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.cidr", false),
                (Some(LogicalType::Inet), _) | (_, Some(869)) => {
                    ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.inet", false)
                }
                (Some(LogicalType::Xml), _) | (_, Some(142)) => {
                    ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.xml", false)
                }
                (Some(LogicalType::DecimalVar | LogicalType::UInt64), _) | (_, Some(1700)) => {
                    ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.numeric", false)
                }
                (Some(LogicalType::TimestampLtz), _) | (_, Some(1184)) => {
                    ("TEXT".into(), PgBinaryWireKind::Text, "::pg_catalog.timestamptz", false)
                }
                (Some(LogicalType::Varchar(n)), _) => (format!("VARCHAR({})", n.max(1)), PgBinaryWireKind::Text, "", true),
                (Some(LogicalType::Char(n)), _) => (format!("CHAR({})", n.max(1)), PgBinaryWireKind::Text, "", true),
                _ => ("TEXT".into(), PgBinaryWireKind::Text, "", true),
            },
            _ => return Ok(None),
        };

    let direct_binary_ok = natural_direct
        && target_field.is_some_and(|tf| classify_target_wire_kind(tf).is_some_and(|tk| tk == wire_kind));
    let select_expr = format!("s.{qname}{cast_suffix}");
    Ok(Some(PlannedCopyColumn {
        raw_name: batch_field.name().clone(),
        qname,
        stage_pg_type: stage_ty,
        select_expr,
        wire_kind,
        direct_binary_ok,
    }))
}

type EncodedCopyPlan = (Vec<PlannedCopyColumn>, Vec<Vec<u8>>);

fn plan_batch_columns(
    batch: &RecordBatch,
    target_schema: Option<&Schema>,
) -> Result<Option<EncodedCopyPlan>, PgWalError> {
    let schema = batch.schema();
    if schema.fields().is_empty() || batch.num_rows() == 0 {
        return Ok(None);
    }
    let mut cols = Vec::with_capacity(schema.fields().len());
    let mut kinds = Vec::with_capacity(schema.fields().len());
    for f in schema.fields() {
        let tf = target_schema.and_then(|ts| ts.column_with_name(f.name()).map(|(_, fld)| fld));
        let Some(p) = classify_column(f, tf)? else {
            return Ok(None);
        };
        kinds.push(p.wire_kind);
        cols.push(p);
    }
    let chunks = encode_pg_copy_chunks(batch, &kinds)?;
    Ok(Some((cols, chunks)))
}

pub(crate) fn plan_pg_copy_op(
    ctx: &PgStageContext<'_>,
    stage_seq: &mut u64,
    op: &SinkWriteOp<'_>,
) -> Result<Option<PgCopyExecutionPlan>, ConnectorError> {
    let (qns, qtbl) = (quote_pg_ident(ctx.namespace).map_err(pg_err)?, quote_pg_ident(ctx.table).map_err(pg_err)?);
    let make_stage = |seq: &mut u64, cols: &[PlannedCopyColumn]| -> (String, String, String) {
        *seq = seq.wrapping_add(1);
        let seed = format!("{}:{}:{}:{}:{}", ctx.sink_nonce, ctx.pipeline_id, ctx.table_ord, ctx.txn_label, *seq);
        let qst = format!(
            "\"_qst_p{}_{:012x}_{}\"",
            ctx.pipeline_id,
            deterministic_hash64(seed.as_bytes()) & 0xFFFF_FFFF_FFFF,
            *seq
        );
        let defs = cols.iter().map(|c| format!("{} {}", c.qname, c.stage_pg_type)).collect::<Vec<_>>().join(", ");
        match ctx.commit_mode {
            PgCommitMode::SingleTxnLedger => (
                format!("CREATE TEMP TABLE {qst} ({defs}) ON COMMIT DROP"),
                qst.clone(),
                format!("DROP TABLE {qst}"),
            ),
            PgCommitMode::Prepared2Pc => {
                let fq = format!("{qns}.{qst}");
                (format!("CREATE UNLOGGED TABLE {fq} ({defs})"), fq.clone(), format!("DROP TABLE {fq}"))
            }
        }
    };

    match op {
        SinkWriteOp::Append(b) if b.num_rows() >= ctx.threshold_rows => {
            let Some((cols, chunks)) = plan_batch_columns(b, ctx.target_schema).map_err(pg_err)? else { return Ok(None); };
            let col_list = cols.iter().map(|c| c.qname.as_str()).collect::<Vec<_>>().join(", ");
            if ctx.target_schema.is_some() && cols.iter().all(|c| c.direct_binary_ok) {
                return Ok(Some(PgCopyExecutionPlan::DirectCopy {
                    copy_sql: format!("COPY {qns}.{qtbl} ({col_list}) FROM STDIN (FORMAT BINARY)"),
                    chunks,
                    logical_rows: b.num_rows() as u64,
                }));
            }
            let (create_sql, stage_ref, drop_sql) = make_stage(stage_seq, &cols);
            let sel = cols.iter().map(|c| c.select_expr.as_str()).collect::<Vec<_>>().join(", ");
            Ok(Some(PgCopyExecutionPlan::StagedMerge {
                create_sql,
                copy_sql: format!("COPY {stage_ref} ({col_list}) FROM STDIN (FORMAT BINARY)"),
                merge_sqls: vec![format!("INSERT INTO {qns}.{qtbl} ({col_list}) SELECT {sel} FROM {stage_ref} AS s")],
                drop_sql,
                chunks,
                logical_rows: b.num_rows() as u64,
            }))
        }
        SinkWriteOp::Upsert { batch, changed_cols_mask } if batch.num_rows() >= ctx.threshold_rows => {
            if ctx.pk_columns.is_empty() {
                return Err(ConnectorError::InvalidInput("PostgreSQL Upsert requires pk_columns".into()));
            }
            let (projected, is_partial) = project_partial_upsert_batch(batch, ctx.pk_columns, *changed_cols_mask).map_err(pg_err)?;
            let dedup = dedup_upsert_batch_last_wins(&projected, ctx.pk_columns).map_err(pg_err)?;
            let Some((cols, chunks)) = plan_batch_columns(&dedup, ctx.target_schema).map_err(pg_err)? else { return Ok(None); };
            let (create_sql, stage_ref, drop_sql) = make_stage(stage_seq, &cols);
            let qcols: Vec<String> = cols.iter().map(|c| c.qname.clone()).collect();
            let col_list = qcols.join(", ");
            let sel = cols.iter().map(|c| c.select_expr.as_str()).collect::<Vec<_>>().join(", ");
            let merge_sqls = if is_partial {
                // Partial-column upsert: UPDATE existing rows without building an INSERT candidate tuple
                // (preventing `SQLSTATE 23502` on omitted `NOT NULL` columns), then INSERT genuinely new PKs.
                let pk_preds: Vec<String> = cols
                    .iter()
                    .filter(|c| ctx.pk_columns.contains(&c.raw_name))
                    .map(|c| format!("t.{} = {}", c.qname, c.select_expr))
                    .collect();
                let set_list: Vec<String> = cols
                    .iter()
                    .filter(|c| !ctx.pk_columns.contains(&c.raw_name))
                    .map(|c| format!("{} = {}", c.qname, c.select_expr))
                    .collect();
                let where_pk = pk_preds.join(" AND ");
                let mut stmts = Vec::with_capacity(2);
                if !set_list.is_empty() {
                    stmts.push(format!(
                        "UPDATE {qns}.{qtbl} AS t SET {} FROM {stage_ref} AS s WHERE {where_pk}",
                        set_list.join(", ")
                    ));
                }
                stmts.push(format!(
                    "INSERT INTO {qns}.{qtbl} ({col_list}) SELECT {sel} FROM {stage_ref} AS s \
                     WHERE NOT EXISTS (SELECT 1 FROM {qns}.{qtbl} AS t WHERE {where_pk})"
                ));
                stmts
            } else {
                let conflict = render_on_conflict_clause(&dedup.schema(), &qcols, ctx.pk_columns, None).map_err(pg_err)?;
                vec![format!("INSERT INTO {qns}.{qtbl} ({col_list}) SELECT {sel} FROM {stage_ref} AS s{conflict}")]
            };
            Ok(Some(PgCopyExecutionPlan::StagedMerge {
                create_sql,
                copy_sql: format!("COPY {stage_ref} ({col_list}) FROM STDIN (FORMAT BINARY)"),
                merge_sqls,
                drop_sql,
                chunks,
                logical_rows: batch.num_rows() as u64,
            }))
        }
        SinkWriteOp::DeleteByKey(keys) if keys.num_rows() >= ctx.threshold_rows => {
            if ctx.pk_columns.is_empty() {
                return Err(ConnectorError::InvalidInput("PostgreSQL DeleteByKey requires pk_columns".into()));
            }
            let ks = keys.schema();
            let mut pk_idx = Vec::with_capacity(ctx.pk_columns.len());
            for pk in ctx.pk_columns {
                pk_idx.push(ks.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("delete key '{pk}' missing")))?);
            }
            let projected = keys.project(&pk_idx).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let dedup = dedup_upsert_batch_last_wins(&projected, ctx.pk_columns).map_err(pg_err)?;
            let Some((cols, chunks)) = plan_batch_columns(&dedup, ctx.target_schema).map_err(pg_err)? else { return Ok(None); };
            let (create_sql, stage_ref, drop_sql) = make_stage(stage_seq, &cols);
            let col_list = cols.iter().map(|c| c.qname.as_str()).collect::<Vec<_>>().join(", ");
            let preds = cols.iter().map(|c| format!("t.{} = {}", c.qname, c.select_expr)).collect::<Vec<_>>().join(" AND ");
            Ok(Some(PgCopyExecutionPlan::StagedMerge {
                create_sql,
                copy_sql: format!("COPY {stage_ref} ({col_list}) FROM STDIN (FORMAT BINARY)"),
                merge_sqls: vec![format!("DELETE FROM {qns}.{qtbl} AS t USING {stage_ref} AS s WHERE {preds}")],
                drop_sql,
                chunks,
                logical_rows: keys.num_rows() as u64,
            }))
        }
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Int64Array, StringViewArray};
    use arrow_schema::Schema;
    use super::*;
    use crate::pg_wal::pg_types::pg_col_to_arrow_field;

    #[test]
    fn char_n_with_oid_1042_stays_on_direct_copy() {
        let schema = Arc::new(Schema::new(vec![
            pg_col_to_arrow_field("id", 20, -1, false),
            pg_col_to_arrow_field("code", 1042, 4 + 4, true),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec!["ABCD", "EFGH"])),
            ],
        )
        .unwrap();
        let ctx = PgStageContext {
            namespace: "public",
            table: "codes",
            pk_columns: &["id".to_string()],
            target_schema: Some(&schema),
            commit_mode: PgCommitMode::SingleTxnLedger,
            threshold_rows: 1,
            sink_nonce: 1,
            pipeline_id: 1,
            table_ord: 1,
            txn_label: "lbl_1",
        };
        let mut seq = 0u64;
        let plan = plan_pg_copy_op(&ctx, &mut seq, &SinkWriteOp::Append(&batch)).unwrap().unwrap();
        assert!(
            matches!(plan, PgCopyExecutionPlan::DirectCopy { .. }),
            "CHAR(n) with OID 1042 must stay on DirectCopy, not demote to StagedMerge"
        );
    }
}
