//! ClickHouse ordered changelog lowering and engine-column attachment helpers (`clickhouse::sink_lower`).

use std::sync::Arc;

use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt32Array, UInt64Array, UInt8Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take_record_batch;
use deltaring_connector::{ChangelogBatch, RowKind, ORDERED_OP_COLUMN};

use crate::clickhouse::ClickHouseEngine;
use crate::error::LakehouseError;

pub(crate) const MAX_CH_EPOCH_ROW_SEQ: u64 = 0x00FF_FFFF;

/// Extracts the retry attempt from a ClickHouse `txn_label`:
/// - `dr_<p:x>_<t:x>_<e:x>_r<attempt:x>` uses radix 16 (matching `deterministic_txn_label_attempt`)
/// - `deltaring_p<p>_t<t>_e<e>_r<attempt>` (or other `*_r<digits>`) uses radix 10
/// - Labels without a valid `_r<attempt>` suffix default to `0`.
///
/// Fails closed if the parsed attempt exceeds `u8::MAX` (255).
pub(crate) fn parse_txn_label_attempt(txn_label: &str) -> Result<u8, LakehouseError> {
    let Some((_, suffix)) = txn_label.rsplit_once("_r") else {
        return Ok(0);
    };
    let radix = if txn_label.starts_with("dr_") { 16 } else { 10 };
    if suffix.is_empty() || !suffix.chars().all(|c| c.is_digit(radix)) {
        return Ok(0);
    }
    let parsed = u32::from_str_radix(suffix, radix).map_err(|_| {
        LakehouseError::InvalidInput(format!(
            "ClickHouse txn_label '{txn_label}' retry attempt exceeds u8::MAX ({})",
            u8::MAX
        ))
    })?;
    u8::try_from(parsed).map_err(|_| {
        LakehouseError::InvalidInput(format!(
            "ClickHouse txn_label '{txn_label}' retry attempt {parsed} exceeds u8::MAX ({})",
            u8::MAX
        ))
    })
}

/// Packs `(epoch_id: u32, attempt: u8, row_seq: u24)` into strictly monotonic `UInt64` versions:
/// `(epoch_id << 32) | (u64::from(attempt) << 24) | row_seq`.
/// Fails closed on `epoch_id > u32::MAX` or `row_seq > 0x00FF_FFFF` (`16,777,215`).
pub(crate) fn next_version_slice_from(
    row_seq: &mut u64,
    epoch_id: u64,
    attempt: u8,
    count: usize,
) -> Result<Vec<u64>, LakehouseError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if epoch_id > u64::from(u32::MAX) {
        return Err(LakehouseError::InvalidInput(format!(
            "ClickHouse epoch_id {epoch_id} exceeds u32::MAX ({})",
            u32::MAX
        )));
    }
    let last_seq = row_seq
        .checked_add((count - 1) as u64)
        .filter(|&end| end <= MAX_CH_EPOCH_ROW_SEQ)
        .ok_or_else(|| {
            LakehouseError::InvalidInput(format!(
                "ClickHouse epoch {epoch_id} row_seq exceeds 24-bit max {MAX_CH_EPOCH_ROW_SEQ} ({row_seq})"
            ))
        })?;
    let base = (epoch_id << 32) | (u64::from(attempt) << 24);
    let mut out = Vec::with_capacity(count);
    for seq in *row_seq..=last_seq {
        out.push(base | seq);
    }
    *row_seq = last_seq + 1;
    Ok(out)
}

fn row_z_sign(cb: &ChangelogBatch, op_arr: Option<&UInt8Array>, r: usize) -> i8 {
    if let Some(ref zw) = cb.batch.z_weights {
        if zw[r] > 0 { 1 } else if zw[r] < 0 { -1 } else { 0 }
    } else if let Some(ref kinds) = cb.row_kinds {
        match kinds[r] {
            k if k == RowKind::Insert as u8 || k == RowKind::UpdateAfter as u8 => 1,
            k if k == RowKind::UpdateBefore as u8 || k == RowKind::Delete as u8 => -1,
            _ => 0,
        }
    } else if let Some(arr) = op_arr {
        if arr.value(r) == 1 { -1 } else { 1 }
    } else {
        1
    }
}

fn build_dedup_key_rows(src: &RecordBatch, dedup_keys: &[String]) -> Option<arrow_row::Rows> {
    if dedup_keys.is_empty() {
        return None;
    }
    let schema = src.schema();
    let mut sort_fields = Vec::with_capacity(dedup_keys.len());
    let mut cols = Vec::with_capacity(dedup_keys.len());
    for k in dedup_keys {
        let idx = schema.index_of(k).ok()?;
        sort_fields.push(SortField::new(schema.field(idx).data_type().clone()));
        cols.push(Arc::clone(src.column(idx)));
    }
    let conv = RowConverter::new(sort_fields).ok()?;
    conv.convert_columns(&cols).ok()
}

pub(crate) fn lower_ordered_changelog_batch(
    engine: &ClickHouseEngine,
    dedup_keys: &[String],
    cb: &ChangelogBatch,
    epoch_id: u64,
    next_versions: &mut impl FnMut(u64, usize) -> Result<Vec<u64>, LakehouseError>,
) -> Result<Option<RecordBatch>, LakehouseError> {
    let src = &cb.batch.payload;
    let nrows = src.num_rows();
    if nrows == 0 {
        return Ok(None);
    }
    let op_col_idx = src.schema().index_of(ORDERED_OP_COLUMN).ok();
    let op_arr = op_col_idx.and_then(|i| src.column(i).as_any().downcast_ref::<UInt8Array>());
    let is_replacing = matches!(engine, ClickHouseEngine::ReplacingMergeTree { .. });
    let has_ub = is_replacing && cb.row_kinds.as_ref().is_some_and(|ks| ks.contains(&(RowKind::UpdateBefore as u8)));
    let key_rows = if has_ub { build_dedup_key_rows(src, dedup_keys) } else { None };
    let (mut keep_idx, mut signs, mut is_del_flags) = (
        Vec::with_capacity(nrows),
        Vec::with_capacity(nrows),
        Vec::with_capacity(nrows),
    );
    for r in 0..nrows {
        if !cb.batch.is_row_valid(r) {
            continue;
        }
        let z_sign = row_z_sign(cb, op_arr, r);
        if z_sign == 0 {
            continue;
        }
        if is_replacing {
            let rk = cb.row_kinds.as_ref().map(|k| k[r]);
            if rk == Some(RowKind::UpdateBefore as u8) {
                let same_key_next_ua = r + 1 < nrows
                    && cb.batch.is_row_valid(r + 1)
                    && cb.row_kinds.as_ref().is_some_and(|k| k[r + 1] == RowKind::UpdateAfter as u8)
                    && row_z_sign(cb, op_arr, r + 1) > 0
                    && key_rows.as_ref().is_some_and(|kr| kr.row(r) == kr.row(r + 1));
                if same_key_next_ua {
                    continue;
                }
            }
            keep_idx.push(r as u32);
            signs.push(z_sign);
            let is_del = z_sign < 0
                || rk == Some(RowKind::Delete as u8)
                || rk == Some(RowKind::UpdateBefore as u8);
            is_del_flags.push(u8::from(is_del));
        } else {
            keep_idx.push(r as u32);
            signs.push(z_sign);
        }
    }
    if keep_idx.is_empty() {
        return Ok(None);
    }
    let base_src = match op_col_idx {
        Some(drop_i) => {
            src.project(&(0..src.num_columns()).filter(|&i| i != drop_i).collect::<Vec<_>>())?
        }
        None => src.clone(),
    };
    let filtered = if keep_idx.len() == nrows {
        base_src
    } else {
        take_record_batch(&base_src, &UInt32Array::from(keep_idx))?
    };
    attach_engine_columns(engine, &filtered, epoch_id, signs, Some(is_del_flags), next_versions)
}

pub(crate) fn attach_engine_columns(
    engine: &ClickHouseEngine,
    batch: &RecordBatch,
    epoch_id: u64,
    signs: Vec<i8>,
    is_del_flags: Option<Vec<u8>>,
    next_versions: &mut impl FnMut(u64, usize) -> Result<Vec<u64>, LakehouseError>,
) -> Result<Option<RecordBatch>, LakehouseError> {
    match engine.clone() {
        ClickHouseEngine::MergeTree => Ok(Some(batch.clone())),
        ClickHouseEngine::CollapsingMergeTree { sign_column } => {
            append_columns(batch, vec![(sign_column, DataType::Int8, Arc::new(Int8Array::from(signs)))])
                .map(Some)
        }
        ClickHouseEngine::VersionedCollapsingMergeTree { sign_column, version_column } => {
            if batch.schema().index_of(&version_column).is_err() {
                return Err(LakehouseError::InvalidInput(format!(
                    "VersionedCollapsingMergeTree requires explicit input version column '{version_column}'"
                )));
            }
            append_columns(
                batch,
                vec![(sign_column, DataType::Int8, Arc::new(Int8Array::from(signs)))],
            )
            .map(Some)
        }
        ClickHouseEngine::ReplacingMergeTree { version_column, is_deleted_column } => {
            let vers = next_versions(epoch_id, batch.num_rows())?;
            let del = is_del_flags.unwrap_or_else(|| vec![0; batch.num_rows()]);
            append_columns(
                batch,
                vec![
                    (version_column, DataType::UInt64, Arc::new(UInt64Array::from(vers))),
                    (is_deleted_column, DataType::UInt8, Arc::new(UInt8Array::from(del))),
                ],
            )
            .map(Some)
        }
    }
}

fn append_columns(
    base: &RecordBatch,
    extras: Vec<(String, DataType, ArrayRef)>,
) -> Result<RecordBatch, LakehouseError> {
    let mut fields: Vec<Arc<Field>> = base.schema().fields().iter().cloned().collect();
    let mut cols: Vec<ArrayRef> = base.columns().to_vec();
    for (name, dt, arr) in extras {
        if let Ok(pos) = base.schema().index_of(&name) {
            cols[pos] = arr;
            fields[pos] = Arc::new(Field::new(&name, dt, false));
        } else {
            fields.push(Arc::new(Field::new(&name, dt, false)));
            cols.push(arr);
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}
