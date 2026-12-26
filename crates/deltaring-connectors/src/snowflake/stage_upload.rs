//! Snowflake S3 Stage Zstd-Parquet Encoding, `_dr_op`/`_dr_seq` Staging & Parallel Rollback Upload
//! (`snowflake::stage_upload`).

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{new_null_array, ArrayRef, Int64Array, Int8Array, RecordBatch, UInt32Array, UInt8Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;
use deltaring_connector::{ChangelogBatch, ColumnEvolution, ConnectorError, RowKind, WriteMode, ORDERED_OP_COLUMN};
use parquet::arrow::{arrow_writer::ArrowWriterOptions, ArrowWriter};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{WriterProperties, WriterVersion};

use crate::lakehouse::{S3SyncBackend, SyncObjectBackend};
use crate::snowflake::sql::{
    qualify_table, render_create_table_sql, render_stage_merge_sql, sanitize_stage_token,
    try_render_copy_into_parquet_typed_sql, validate_stage_location, SF_STAGING_OP_COLUMN,
    SF_STAGING_SEQ_COLUMN,
};

const S3_UPLOAD_WORKERS: usize = 4;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum StagedOpKind { Append, Upsert, Delete, Ordered }

pub(crate) struct StagedOp {
    pub batch: RecordBatch,
    pub kind: StagedOpKind,
    pub signs: Option<Vec<i8>>,
}

pub(crate) fn staging_table_name(txn_label: &str) -> String {
    format!("_DELTARING_STG_{}", sanitize_stage_token(txn_label))
}

/// Builds transient staging table fields: preserves PK nullability, relaxes all non-PK columns to
/// `nullable = true` (required when `DeleteByKey` omits non-PK columns), and appends `_dr_op`/`_dr_seq`.
pub(crate) fn build_staging_fields(data_fields: &[Arc<Field>], pk_pos: &[usize]) -> Vec<Arc<Field>> {
    let mut stg_fields: Vec<Arc<Field>> = data_fields
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            if pk_pos.contains(&idx) || f.is_nullable() {
                Arc::clone(f)
            } else {
                Arc::new(Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone()))
            }
        })
        .collect();
    stg_fields.push(Arc::new(Field::new(SF_STAGING_OP_COLUMN, DataType::Int8, false)));
    stg_fields.push(Arc::new(Field::new(SF_STAGING_SEQ_COLUMN, DataType::Int64, false)));
    stg_fields
}

pub(crate) fn count_staged_rows(staged: &[StagedOp]) -> u64 {
    staged.iter().map(|s| s.signs.as_ref().map_or(s.batch.num_rows(), |v| v.iter().filter(|&&x| x != 0).count()) as u64).sum()
}

pub(crate) fn find_col_ci(schema: &Schema, name: &str) -> Option<usize> {
    schema
        .index_of(name)
        .ok()
        .or_else(|| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(name)))
}

pub(crate) fn resolve_pk_indices(schema: &Schema, pks: &[String]) -> Result<Vec<usize>, ConnectorError> {
    pks.iter()
        .map(|k| find_col_ci(schema, k).ok_or_else(|| ConnectorError::InvalidInput(format!("Snowflake PK '{k}' missing"))))
        .collect()
}

pub(crate) fn resolve_canonical_evolutions(target_schema: Option<&SchemaRef>, actions: &[ColumnEvolution]) -> Vec<ColumnEvolution> {
    let cname = |name: &str| {
        target_schema
            .and_then(|ts| find_col_ci(ts, name).map(|i| ts.field(i).name().clone()))
            .unwrap_or_else(|| name.to_string())
    };
    actions.iter().map(|act| match act {
        ColumnEvolution::DropColumn { name } => ColumnEvolution::DropColumn { name: cname(name) },
        ColumnEvolution::RenameColumn { from, to } => ColumnEvolution::RenameColumn { from: cname(from), to: to.clone() },
        ColumnEvolution::RelaxNullable { name } => ColumnEvolution::RelaxNullable { name: cname(name) },
        ColumnEvolution::WidenType { name, from, to } => ColumnEvolution::WidenType { name: cname(name), from: from.clone(), to: to.clone() },
        ColumnEvolution::WidenLength { name, from, to } => ColumnEvolution::WidenLength { name: cname(name), from: *from, to: *to },
        other => other.clone(),
    }).collect()
}

pub(crate) fn validate_full_column_mask(
    mask: Option<&[bool]>,
    expected_cols: usize,
    sink_name: &str,
) -> Result<(), ConnectorError> {
    if let Some(m) = mask {
        if m.len() != expected_cols {
            return Err(ConnectorError::InvalidInput("changed_cols_mask length mismatch".into()));
        }
        if m.iter().any(|&c| !c) {
            return Err(ConnectorError::InvalidInput(format!(
                "{sink_name} does not support partial-column masks (supports_partial_column_update = false)"
            )));
        }
    }
    Ok(())
}

pub(crate) fn extract_ordered_signs(cb: &ChangelogBatch) -> Result<Option<(RecordBatch, Vec<i8>, u64)>, ConnectorError> {
    let (src, nrows) = (&cb.batch.payload, cb.batch.payload.num_rows());
    if nrows == 0 { return Ok(None); }
    let op_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let signs: Vec<i8> = (0..nrows).map(|r| {
        if !cb.batch.is_row_valid(r) { 0 }
        else if let Some(ref zw) = cb.batch.z_weights { zw[r].signum() as i8 }
        else if let Some(ref rk) = cb.row_kinds {
            if rk[r] == RowKind::Insert as u8 || rk[r] == RowKind::UpdateAfter as u8 { 1 }
            else if rk[r] == RowKind::UpdateBefore as u8 || rk[r] == RowKind::Delete as u8 { -1 } else { 0 }
        } else if let Some(arr) = op_arr { if arr.value(r) == 1 { -1 } else { 1 } } else { 1 }
    }).collect();
    let cnt = signs.iter().filter(|&&s| s != 0).count() as u64;
    if cnt == 0 { return Ok(None); }
    let base = match op_idx {
        Some(di) => src.project(&(0..src.num_columns()).filter(|&i| i != di).collect::<Vec<_>>())?,
        None => src.clone(),
    };
    Ok(Some((base, signs, cnt)))
}

pub(crate) fn attach_dr_op_seq_column(
    op: StagedOp,
    target_schema: &SchemaRef,
    seq_counter: &mut i64,
) -> Result<RecordBatch, ConnectorError> {
    let n = op.batch.num_rows();
    let (batch, ops) = match op.kind {
        StagedOpKind::Delete => (op.batch, vec![1i8; n]),
        StagedOpKind::Ordered => {
            let signs = op.signs.unwrap_or_default();
            let keep: Vec<u32> = signs.iter().enumerate().filter(|&(_, &s)| s != 0).map(|(i, _)| i as u32).collect();
            let ops: Vec<i8> = keep.iter().map(|&i| if signs[i as usize] < 0 { 1 } else { 0 }).collect();
            (take_record_batch(&op.batch, &UInt32Array::from(keep))?, ops)
        }
        _ => (op.batch, vec![0i8; n]),
    };
    let (nrows, bsc) = (batch.num_rows(), batch.schema());
    let (mut fields, mut cols): (Vec<Arc<Field>>, Vec<ArrayRef>) = (
        Vec::with_capacity(target_schema.fields().len() + 2),
        Vec::with_capacity(target_schema.fields().len() + 2),
    );
    for tf in target_schema.fields() {
        let (dt, col) = match find_col_ci(&bsc, tf.name()) {
            Some(ci) => {
                let c = batch.column(ci);
                (c.data_type().clone(), Arc::clone(c))
            }
            None => (tf.data_type().clone(), new_null_array(tf.data_type(), nrows)),
        };
        fields.push(Arc::new(Field::new(tf.name(), dt, true).with_metadata(tf.metadata().clone())));
        cols.push(col);
    }
    let start = *seq_counter;
    let seqs: Vec<i64> = (0..nrows).map(|i| start + i as i64).collect();
    *seq_counter = start + nrows as i64;
    fields.push(Arc::new(Field::new(SF_STAGING_OP_COLUMN, DataType::Int8, false)));
    cols.push(Arc::new(Int8Array::from(ops)));
    fields.push(Arc::new(Field::new(SF_STAGING_SEQ_COLUMN, DataType::Int64, false)));
    cols.push(Arc::new(Int64Array::from(seqs)));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

pub(crate) fn encode_parquet_zstd(batch: &RecordBatch) -> Result<Vec<u8>, ConnectorError> {
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_created_by("DeltaRing-v0.4-SnowflakeStage".into())
        .build();
    let mut buf = Vec::new();
    let mut w = ArrowWriter::try_new_with_options(
        &mut buf,
        batch.schema(),
        ArrowWriterOptions::new().with_properties(props).with_skip_arrow_metadata(true),
    )
    .map_err(|e| ConnectorError::Protocol(format!("Snowflake Parquet init: {e}")))?;
    w.write(batch)
        .and_then(|()| w.close())
        .map_err(|e| ConnectorError::Protocol(format!("Snowflake Parquet write: {e}")))?;
    Ok(buf)
}

pub(crate) struct PreparedEpoch {
    pub(crate) txn_label: String,
    pub(crate) epoch_id: u64,
    pub(crate) stmts: Vec<String>,
    pub(crate) next_stmt_idx: usize,
    pub(crate) stage_table: Option<String>,
    pub(crate) stage_prefix: Option<String>,
    pub(crate) uploaded_keys: Vec<String>,
    pub(crate) total_rows: u64,
}

pub(crate) struct SfPrepareCtx<'a> {
    pub(crate) database: &'a str,
    pub(crate) schema: &'a str,
    pub(crate) sf_table: &'a str,
    pub(crate) pk_columns: &'a [String],
    pub(crate) external_stage: Option<&'a str>,
    pub(crate) s3: Option<&'a Arc<S3SyncBackend>>,
    pub(crate) target_schema: Option<&'a SchemaRef>,
}

pub(crate) fn resolve_merge_schema(target_schema: Option<&SchemaRef>, staged: &[StagedOp]) -> Option<SchemaRef> {
    target_schema.cloned().or_else(|| {
        staged.iter().find(|s| s.kind != StagedOpKind::Delete).or_else(|| staged.first()).map(|s| s.batch.schema())
    })
}

pub(crate) fn canonical_fields_for_batch(target_schema: Option<&SchemaRef>, batch_schema: &Schema) -> Vec<Arc<Field>> {
    batch_schema.fields().iter().map(|f| {
        let cname = target_schema
            .and_then(|ts| find_col_ci(ts, f.name()).map(|i| ts.field(i).name().clone()))
            .unwrap_or_else(|| f.name().clone());
        if cname == *f.name() { Arc::clone(f) }
        else { Arc::new(Field::new(cname, f.data_type().clone(), f.is_nullable()).with_metadata(f.metadata().clone())) }
    }).collect()
}

pub(crate) fn prepare_s3_stage(
    ctx: &SfPrepareCtx<'_>, txn_label: &str, epoch_id: u64, mode: &WriteMode, staged: Vec<StagedOp>,
) -> Result<PreparedEpoch, ConnectorError> {
    let s3 = ctx.s3.ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing S3 backend".into()))?;
    let (ext_stage, overwrite) = (ctx.external_stage.unwrap_or(""), *mode == WriteMode::OverwriteTable);
    let needs_merge = *mode == WriteMode::Upsert || staged.iter().any(|s| s.kind != StagedOpKind::Append);
    if needs_merge && ctx.pk_columns.is_empty() {
        return Err(ConnectorError::InvalidInput("Snowflake external_s3_stage upsert/delete requires pk_columns".into()));
    }
    let stage_prefix = format!("_deltaring_stage/{}", sanitize_stage_token(txn_label));
    let total_rows = count_staged_rows(&staged);
    // Validate external_stage, PKs, and pre-render ALL SQL strictly BEFORE encoding/uploading to S3!
    let _ = validate_stage_location(ext_stage, &stage_prefix)?;
    let (mut stmts, mut stage_table) = (Vec::new(), None);
    if overwrite { stmts.push(format!("TRUNCATE TABLE {}", qualify_table(ctx.database, ctx.schema, ctx.sf_table))); }
    let merge_schema = if needs_merge && total_rows > 0 {
        let msc = resolve_merge_schema(ctx.target_schema, &staged)
            .ok_or_else(|| ConnectorError::InvalidInput("Snowflake external_s3_stage missing schema".into()))?;
        let stg_table = staging_table_name(txn_label);
        let data_fields: Vec<Arc<Field>> = msc.fields().iter().cloned().collect();
        let pk_pos = resolve_pk_indices(&msc, ctx.pk_columns)?;
        let canonical_pks: Vec<String> = pk_pos.iter().map(|&i| data_fields[i].name().clone()).collect();
        let stg_fields = build_staging_fields(&data_fields, &pk_pos);
        stmts.push(render_create_table_sql(ctx.database, ctx.schema, &stg_table, &Schema::new(stg_fields.clone()), &[], true));
        stmts.push(try_render_copy_into_parquet_typed_sql(ctx.database, ctx.schema, &stg_table, ext_stage, &stage_prefix, &stg_fields)?);
        stmts.push(render_stage_merge_sql(ctx.database, ctx.schema, ctx.sf_table, &stg_table, &data_fields, &canonical_pks));
        stmts.push(format!("DROP TABLE IF EXISTS {}", qualify_table(ctx.database, ctx.schema, &stg_table)));
        stage_table = Some(stg_table);
        Some(msc)
    } else if total_rows > 0 {
        let append_fields = staged.first().map(|op| canonical_fields_for_batch(ctx.target_schema, &op.batch.schema())).unwrap_or_default();
        stmts.push(try_render_copy_into_parquet_typed_sql(ctx.database, ctx.schema, ctx.sf_table, ext_stage, &stage_prefix, &append_fields)?);
        None
    } else { None };
    let (mut payloads, mut seq_counter) = (Vec::with_capacity(staged.len()), 0i64);
    for (idx, op) in staged.into_iter().enumerate() {
        let batch = if let Some(ref msc) = merge_schema {
            attach_dr_op_seq_column(op, msc, &mut seq_counter)?
        } else {
            let cf = canonical_fields_for_batch(ctx.target_schema, &op.batch.schema());
            RecordBatch::try_new(Arc::new(Schema::new_with_metadata(cf, op.batch.schema().metadata().clone())), op.batch.columns().to_vec())?
        };
        if batch.num_rows() > 0 { payloads.push((format!("{stage_prefix}/part_{idx:04}.parquet"), encode_parquet_zstd(&batch)?)); }
    }
    let uploaded_keys = upload_parquet_parallel(s3, &stage_prefix, &payloads)?;
    Ok(PreparedEpoch {
        txn_label: txn_label.to_string(), epoch_id, stmts, next_stmt_idx: 0,
        stage_table, stage_prefix: Some(stage_prefix), uploaded_keys, total_rows,
    })
}

/// Uploads staged Parquet payloads in parallel with `AtomicBool` early cancel and full rollback
/// (deletes confirmed keys, attempted/timed-out keys, and `list_prefix(stage_prefix)`).
pub(crate) fn upload_parquet_parallel(
    s3: &Arc<S3SyncBackend>,
    stage_prefix: &str,
    payloads: &[(String, Vec<u8>)],
) -> Result<Vec<String>, ConnectorError> {
    if payloads.is_empty() {
        return Ok(Vec::new());
    }
    let uploaded = Mutex::new(Vec::with_capacity(payloads.len()));
    let attempted = Mutex::new(Vec::with_capacity(payloads.len()));
    let next = AtomicUsize::new(0);
    let cancel = AtomicBool::new(false);
    let workers = payloads.len().min(S3_UPLOAD_WORKERS);
    let res: Result<(), ConnectorError> = std::thread::scope(|scope| {
        let hs: Vec<_> = (0..workers)
            .map(|_| {
                scope.spawn(|| -> Result<(), ConnectorError> {
                    while !cancel.load(Ordering::Acquire) {
                        let Some((key, bytes)) = payloads.get(next.fetch_add(1, Ordering::Relaxed)) else {
                            break;
                        };
                        attempted.lock().unwrap_or_else(|e| e.into_inner()).push(key.clone());
                        if let Err(e) = s3.put(key, bytes) {
                            cancel.store(true, Ordering::Release);
                            return Err(e.into());
                        }
                        uploaded.lock().unwrap_or_else(|e| e.into_inner()).push(key.clone());
                    }
                    Ok(())
                })
            })
            .collect();
        let mut first_err: Option<ConnectorError> = None;
        for h in hs {
            match h.join() {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    cancel.store(true, Ordering::Release);
                    if first_err.is_none() { first_err = Some(e); }
                }
                Err(_) => {
                    cancel.store(true, Ordering::Release);
                    if first_err.is_none() {
                        first_err = Some(ConnectorError::Transport("Snowflake S3 upload panicked".into()));
                    }
                }
            }
        }
        first_err.map_or(Ok(()), Err)
    });
    let mut keys = uploaded.into_inner().unwrap_or_else(|e| e.into_inner());
    if let Err(e) = res {
        let mut cleanup: BTreeSet<String> = keys.into_iter().collect();
        cleanup.extend(attempted.into_inner().unwrap_or_else(|e| e.into_inner()));
        let scoped_pfx = format!("{}/", stage_prefix.trim_matches('/'));
        if scoped_pfx.len() > 1 {
            if let Ok(listed) = s3.list_prefix(stage_prefix) {
                cleanup.extend(listed.into_iter().map(|m| m.key).filter(|k| k.starts_with(&scoped_pfx)));
            }
        }
        for k in cleanup {
            let _ = s3.delete(&k);
        }
        return Err(e);
    }
    keys.sort();
    Ok(keys)
}
