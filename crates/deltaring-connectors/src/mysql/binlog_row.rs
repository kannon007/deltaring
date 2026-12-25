//! MySQL 8.0 Binlog v4 `TABLE_MAP_EVENT` Metadata & Row v2 (`WRITE`/`UPDATE`/`DELETE`) Binary Decoder.

use std::sync::Arc;

use arrow_array::builder::{
    BinaryViewBuilder, BooleanBuilder, Decimal128Builder, StringViewBuilder,
};
use arrow_array::types::{
    Date32Type, Int16Type, Int32Type, Int64Type, Int8Type, Time64MicrosecondType,
    TimestampMicrosecondType, UInt16Type, UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{ChangelogBatch, RowKind};
use deltaring_core::{DeltaBatch, DlqEntry, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use super::binlog_cell::{
    build_float32_col, build_float64_col, build_int_col, decode_row_v2_cell_native,
    BinlogCellValue,
};
use super::decimal_bin::{build_mapped_col, decode_col_metadata, rescale_decimal128};
use super::source::DiscoveredMysqlTable;
use super::types::{
    parse_enum_or_set_variants, parse_mysql_date, parse_mysql_decimal128, parse_mysql_time_us,
    parse_mysql_timestamp_us,
};
use super::wire::{read_lenenc_int, MysqlError};

#[derive(Clone, Debug)]
pub struct MysqlTableMapEntry {
    pub table_id: u64,
    pub database: String,
    pub table: String,
    pub col_types: Vec<u8>,
    pub col_meta: Vec<u16>,
}

#[derive(Clone, Debug)]
pub struct RegisteredMysqlTable {
    pub schema: SchemaRef,
    /// Nullable decoding schema used during Row v2 decoding so key-only / `MINIMAL` partial images
    /// with omitted `NOT NULL` non-PK columns never mark valid CDC updates/deletes as DLQ.
    pub decode_schema: SchemaRef,
    pub pk_indices: Vec<usize>,
    pub col_charsets: Vec<Option<String>>,
    pub enum_set_variants: Vec<Option<(bool, Vec<String>)>>,
}

impl RegisteredMysqlTable {
    pub fn from_schema(schema: SchemaRef) -> Self {
        let nullable_fields: Vec<Field> = schema
            .fields()
            .iter()
            .map(|f| Field::new(f.name(), f.data_type().clone(), true).with_metadata(f.metadata().clone()))
            .collect();
        Self {
            schema,
            decode_schema: Arc::new(Schema::new(nullable_fields)),
            pk_indices: Vec::new(),
            col_charsets: Vec::new(),
            enum_set_variants: Vec::new(),
        }
    }

    pub fn from_discovered(disc: &DiscoveredMysqlTable) -> Self {
        let schema = disc.to_source_arrow_schema();
        let mut out = Self::from_schema(schema);
        out.pk_indices = disc
            .pk_columns
            .iter()
            .filter_map(|pk| disc.columns.iter().position(|c| c.name.eq_ignore_ascii_case(pk)))
            .collect();
        out.col_charsets = disc.columns.iter().map(|c| c.charset_name.clone()).collect();
        out.enum_set_variants = disc
            .columns
            .iter()
            .map(|c| parse_enum_or_set_variants(&c.column_type))
            .collect();
        out
    }
}

pub(crate) fn parse_table_map_body(body: &[u8]) -> Result<MysqlTableMapEntry, MysqlError> {
    if body.len() < 10 {
        return Err(MysqlError::Protocol("truncated TABLE_MAP_EVENT".into()));
    }
    let mut tid = [0u8; 8];
    tid[..6].copy_from_slice(&body[0..6]);
    let table_id = u64::from_le_bytes(tid);
    let mut off = 8usize;
    let db_len = *body.get(off).ok_or_else(|| MysqlError::Protocol("truncated db_len".into()))? as usize;
    off += 1;
    if off + db_len + 1 > body.len() { return Err(MysqlError::Protocol("truncated TABLE_MAP db".into())); }
    let database = String::from_utf8_lossy(&body[off..off + db_len]).into_owned();
    off += db_len + 1;
    let tbl_len = *body.get(off).ok_or_else(|| MysqlError::Protocol("truncated tbl_len".into()))? as usize;
    off += 1;
    if off + tbl_len + 1 > body.len() { return Err(MysqlError::Protocol("truncated TABLE_MAP table".into())); }
    let table = String::from_utf8_lossy(&body[off..off + tbl_len]).into_owned();
    off += tbl_len + 1;
    let ncols = usize::try_from(read_lenenc_int(body, &mut off)?.unwrap_or(0))
        .map_err(|_| MysqlError::Protocol("TABLE_MAP ncols overflow".into()))?;
    let col_end = off.checked_add(ncols).filter(|&e| e <= body.len())
        .ok_or_else(|| MysqlError::Protocol("truncated TABLE_MAP col_types".into()))?;
    let col_types = body[off..col_end].to_vec();
    off = col_end;
    let meta_len = usize::try_from(read_lenenc_int(body, &mut off)?.unwrap_or(0))
        .map_err(|_| MysqlError::Protocol("TABLE_MAP meta_len overflow".into()))?;
    let meta_end = off.checked_add(meta_len).filter(|&e| e <= body.len())
        .ok_or_else(|| MysqlError::Protocol("truncated TABLE_MAP meta".into()))?;
    let col_meta = decode_col_metadata(&col_types, &body[off..meta_end]);
    Ok(MysqlTableMapEntry { table_id, database, table, col_types, col_meta })
}

fn build_native_binlog_batch(
    schema: &SchemaRef, cells: &[BinlogCellValue<'_>], n: usize, ncols: usize, epoch_id: u64, is_update_pairs: bool,
) -> Result<DeltaBatch, MysqlError> {
    let mut dlq = LazyDlqBuilder::new(n);
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (c_idx, field) in schema.fields().iter().enumerate() {
        let nl = field.is_nullable();
        let cell_at = |r: usize| -> &BinlogCellValue<'_> {
            if c_idx < ncols { &cells[r * ncols + c_idx] } else { &BinlogCellValue::Null }
        };
        use DataType as D;
        let arr: ArrayRef = match field.data_type() {
            D::Boolean => {
                let mut b = BooleanBuilder::with_capacity(n);
                for r in 0..n {
                    match cell_at(r) {
                        BinlogCellValue::Null => {
                            if nl { b.append_null(); } else { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); b.append_value(false); }
                        }
                        BinlogCellValue::Int64(v) => b.append_value(*v != 0),
                        BinlogCellValue::UInt64(v) => b.append_value(*v != 0),
                        cell => match cell.as_bytes() {
                            Some(b"1" | b"true" | b"TRUE" | b"\x01") => b.append_value(true),
                            Some(b"0" | b"false" | b"FALSE" | b"\x00") => b.append_value(false),
                            Some(raw) => match std::str::from_utf8(raw).ok().and_then(|s| s.trim().parse::<i16>().ok()) {
                                Some(iv) => b.append_value(iv != 0),
                                None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); if nl { b.append_null(); } else { b.append_value(false); } }
                            },
                            None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); if nl { b.append_null(); } else { b.append_value(false); } }
                        },
                    }
                }
                Arc::new(b.finish())
            }
            D::Int8 => build_int_col::<Int8Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Int16 => build_int_col::<Int16Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Int32 => build_int_col::<Int32Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Int64 => build_int_col::<Int64Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::UInt8 => build_int_col::<UInt8Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::UInt16 => build_int_col::<UInt16Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::UInt32 => build_int_col::<UInt32Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::UInt64 => build_int_col::<UInt64Type>(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Float32 => build_float32_col(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Float64 => build_float64_col(cells, n, ncols, c_idx, nl, &mut dlq),
            D::Decimal128(p, s) => {
                let mut b = Decimal128Builder::with_capacity(n);
                for r in 0..n {
                    let cell = cell_at(r);
                    if matches!(cell, BinlogCellValue::Null) {
                        if nl { b.append_null(); } else { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); b.append_value(0); }
                        continue;
                    }
                    let parsed = match cell {
                        BinlogCellValue::Decimal128 { val, scale } => rescale_decimal128(*val, *scale, *p, *s),
                        BinlogCellValue::Int64(v) => rescale_decimal128(i128::from(*v), 0, *p, *s),
                        BinlogCellValue::UInt64(v) => rescale_decimal128(i128::from(*v), 0, *p, *s),
                        BinlogCellValue::InvalidTemporal => None,
                        c => c.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()).and_then(|st| parse_mysql_decimal128(st, *p, *s)),
                    };
                    match parsed {
                        Some(v) => b.append_value(v),
                        None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); if nl { b.append_null(); } else { b.append_value(0); } }
                    }
                }
                Arc::new(b.finish().with_precision_and_scale(*p, *s).map_err(|e| MysqlError::Protocol(e.to_string()))?)
            }
            D::Date32 => Arc::new(build_mapped_col::<Date32Type>(
                cells, n, ncols, c_idx, nl, &mut dlq,
                |c| match c { BinlogCellValue::Date32(d) => Some(Some(*d)), BinlogCellValue::InvalidTemporal => Some(None), _ => None },
                parse_mysql_date,
            ).finish()),
            D::Time64(TimeUnit::Microsecond) => Arc::new(build_mapped_col::<Time64MicrosecondType>(
                cells, n, ncols, c_idx, nl, &mut dlq,
                |c| match c { BinlogCellValue::Time64Us(u) => Some(Some(*u)), BinlogCellValue::InvalidTemporal => Some(None), _ => None },
                parse_mysql_time_us,
            ).finish()),
            D::Timestamp(TimeUnit::Microsecond, tz) => {
                let arr = build_mapped_col::<TimestampMicrosecondType>(
                    cells, n, ncols, c_idx, nl, &mut dlq,
                    |c| match c { BinlogCellValue::TimestampUs(u) => Some(Some(*u)), BinlogCellValue::InvalidTemporal => Some(None), _ => None },
                    parse_mysql_timestamp_us,
                ).finish();
                if let Some(t) = tz { Arc::new(arr.with_timezone(Arc::clone(t))) } else { Arc::new(arr) }
            }
            D::Binary | D::LargeBinary | D::BinaryView => {
                let mut b = BinaryViewBuilder::with_capacity(n);
                for r in 0..n {
                    match cell_at(r) {
                        BinlogCellValue::Null => { if nl { b.append_null(); } else { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); b.append_value([]); } }
                        BinlogCellValue::Bytes(raw) => b.append_value(raw),
                        BinlogCellValue::OwnedBytes(raw) => b.append_value(raw.as_slice()),
                        BinlogCellValue::Int64(v) => b.append_value(v.to_string().as_bytes()),
                        BinlogCellValue::UInt64(v) => b.append_value(v.to_string().as_bytes()),
                        BinlogCellValue::Float32(v) => b.append_value(v.to_string().as_bytes()),
                        BinlogCellValue::Float64(v) => b.append_value(v.to_string().as_bytes()),
                        _ => { dlq.mark_dirty(r, DlqErrorCode::ParseError); if nl { b.append_null(); } else { b.append_value([]); } }
                    }
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringViewBuilder::with_capacity(n);
                for r in 0..n {
                    match cell_at(r) {
                        BinlogCellValue::Null => { if nl { b.append_null(); } else { dlq.mark_dirty(r, DlqErrorCode::ConstraintViolation); b.append_value(""); } }
                        BinlogCellValue::Int64(v) => b.append_value(v.to_string()),
                        BinlogCellValue::UInt64(v) => b.append_value(v.to_string()),
                        BinlogCellValue::Float32(v) => b.append_value(v.to_string()),
                        BinlogCellValue::Float64(v) => b.append_value(v.to_string()),
                        c => match c.as_bytes().and_then(|raw| std::str::from_utf8(raw).ok()) {
                            Some(s) => b.append_value(s),
                            None => { dlq.mark_dirty(r, DlqErrorCode::ParseError); if nl { b.append_null(); } else { b.append_value(""); } }
                        },
                    }
                }
                Arc::new(b.finish())
            }
        };
        cols.push(arr);
    }
    let rb = RecordBatch::try_new(Arc::clone(schema), cols).map_err(|e| MysqlError::Protocol(e.to_string()))?;
    let (mut mask, mut entries) = dlq.finish();
    if is_update_pairs {
        if let Some(m) = mask.take() {
            let mut bb = BooleanBufferBuilder::new(n);
            let mut changed = false;
            for k in 0..(n / 2) {
                let (a, b) = (2 * k, 2 * k + 1);
                let (da, db) = (m.value(a), m.value(b));
                if da != db {
                    changed = true;
                    entries.push(DlqEntry { row_offset: if da { b } else { a } as u32, code: DlqErrorCode::ParseError });
                }
                bb.append(da || db);
                bb.append(da || db);
            }
            if n % 2 == 1 { bb.append(m.value(n - 1)); }
            if changed {
                entries.sort_unstable_by_key(|e| e.row_offset);
                mask = Some(bb.finish());
            } else {
                mask = Some(m);
            }
        }
    }
    let env = FrameEnvelope::new_data(1, 1, 0, epoch_id, 0, 1, n as u32);
    let mut qb = DeltaBatch::try_new(env, rb, mask, None).map_err(|e| MysqlError::Protocol(e.to_string()))?;
    qb.dlq_entries = entries;
    Ok(qb)
}

pub(crate) fn decode_rows_event_v2<'a>(
    event_type: u8, body: &'a [u8], tmap: &MysqlTableMapEntry, reg: &RegisteredMysqlTable, epoch_id: u64,
) -> Result<ChangelogBatch, MysqlError> {
    if tmap.col_types.len() != reg.schema.fields().len() {
        return Err(MysqlError::Protocol(format!(
            "TABLE_MAP column count ({}) mismatches registered schema ({}) for {}.{}",
            tmap.col_types.len(), reg.schema.fields().len(), tmap.database, tmap.table
        )));
    }
    let is_v2 = matches!(event_type, 30..=32);
    if body.len() < if is_v2 { 10 } else { 8 } {
        return Err(MysqlError::Protocol("truncated ROWS_EVENT".into()));
    }
    let mut off = if is_v2 {
        let extra_len = u16::from_le_bytes([body[8], body[9]]) as usize;
        if extra_len < 2 || 8 + extra_len > body.len() {
            return Err(MysqlError::Protocol("invalid ROWS_EVENT_V2 extra_data_len".into()));
        }
        8 + extra_len
    } else {
        8
    };
    let ncols = usize::try_from(read_lenenc_int(body, &mut off)?.unwrap_or(0))
        .map_err(|_| MysqlError::Protocol("ROWS_EVENT ncols overflow".into()))?;
    if ncols == 0 { return Err(MysqlError::Protocol("ROWS_EVENT ncols == 0".into())); }
    let bm_len = ncols.div_ceil(8);
    let bm1_end = off.checked_add(bm_len).filter(|&e| e <= body.len())
        .ok_or_else(|| MysqlError::Protocol("truncated present_bitmap1".into()))?;
    let bm1 = &body[off..bm1_end];
    off = bm1_end;
    let bm2 = if matches!(event_type, 24 | 31) {
        let bm2_end = off.checked_add(bm_len).filter(|&e| e <= body.len())
            .ok_or_else(|| MysqlError::Protocol("truncated present_bitmap2".into()))?;
        let s = &body[off..bm2_end];
        off = bm2_end;
        s
    } else { bm1 };

    let count_present = |bm: &[u8]| (0..ncols).filter(|&i| (bm[i / 8] & (1 << (i % 8))) != 0).count();
    let pcnt1 = count_present(bm1);
    let is_update = matches!(event_type, 24 | 31);
    let pcnt2 = if is_update { count_present(bm2) } else { pcnt1 };
    if pcnt1 == 0 || pcnt2 == 0 { return Err(MysqlError::Protocol("ROWS_EVENT_V2 present_bitmap has 0 bits set".into())); }
    let read_image = |buf: &'a [u8], off: &mut usize, present: &[u8], pcnt: usize, out: &mut Vec<BinlogCellValue<'a>>| -> Result<(), MysqlError> {
        let null_len = pcnt.div_ceil(8);
        let null_end = off.checked_add(null_len).filter(|&e| e <= buf.len())
            .ok_or_else(|| MysqlError::Protocol("truncated row null_bitmap".into()))?;
        let null_bm = &buf[*off..null_end];
        *off = null_end;
        let mut p_idx = 0usize;
        for col_i in 0..ncols {
            if (present[col_i / 8] & (1 << (col_i % 8))) == 0 { out.push(BinlogCellValue::Null); continue; }
            let is_null = (null_bm[p_idx / 8] & (1 << (p_idx % 8))) != 0;
            p_idx += 1;
            if is_null {
                out.push(BinlogCellValue::Null);
            } else {
                let ct = tmap.col_types.get(col_i).copied().unwrap_or(253);
                let cm = tmap.col_meta.get(col_i).copied().unwrap_or(0);
                let adt = reg.schema.fields().get(col_i).map(|f| f.data_type());
                let cs = reg.col_charsets.get(col_i).and_then(|o| o.as_deref());
                let es = reg.enum_set_variants.get(col_i).and_then(Option::as_ref);
                out.push(decode_row_v2_cell_native(buf, off, ct, cm, adt, cs, es)?);
            }
        }
        Ok(())
    };

    let rem_bytes = body.len().saturating_sub(off);
    let min_ev = pcnt1.div_ceil(8).max(1) + if is_update { pcnt2.div_ceil(8).max(1) } else { 0 };
    let est_rows = (rem_bytes / ncols.saturating_mul(4).max(min_ev).max(1)).clamp(1, 4096) * if is_update { 2 } else { 1 };
    let mut cells: Vec<BinlogCellValue<'_>> = Vec::with_capacity(est_rows.saturating_mul(ncols).min(65_536));
    let mut weights = Vec::with_capacity(est_rows);
    let mut kinds = Vec::with_capacity(est_rows);
    while off < body.len() {
        let start_off = off;
        match event_type {
            23 | 30 => { read_image(body, &mut off, bm1, pcnt1, &mut cells)?; weights.push(1i32); kinds.push(RowKind::Insert as u8); }
            24 | 31 => {
                let before_start = cells.len();
                read_image(body, &mut off, bm1, pcnt1, &mut cells)?;
                let after_start = cells.len();
                read_image(body, &mut off, bm2, pcnt2, &mut cells)?;
                for col_i in 0..ncols {
                    if (bm2[col_i / 8] & (1 << (col_i % 8))) == 0
                        && (bm1[col_i / 8] & (1 << (col_i % 8))) != 0
                        && reg.pk_indices.contains(&col_i)
                    {
                        cells[after_start + col_i] = cells[before_start + col_i].clone();
                    }
                }
                weights.push(-1i32); kinds.push(RowKind::UpdateBefore as u8);
                weights.push(1i32); kinds.push(RowKind::UpdateAfter as u8);
            }
            25 | 32 => { read_image(body, &mut off, bm1, pcnt1, &mut cells)?; weights.push(-1i32); kinds.push(RowKind::Delete as u8); }
            _ => return Err(MysqlError::Protocol(format!("unexpected rows event {event_type}"))),
        }
        if off <= start_off { return Err(MysqlError::Protocol("ROWS_EVENT_V2 made zero forward progress".into())); }
    }
    let schema_cols = reg.schema.fields().len();
    let has_omitted = (0..schema_cols.min(ncols)).any(|i| {
        (bm1[i / 8] & (1 << (i % 8))) == 0 || (bm2[i / 8] & (1 << (i % 8))) == 0
    });
    let target_decode_schema = if has_omitted { &reg.decode_schema } else { &reg.schema };
    let n_rows = weights.len();
    let is_update_pairs = matches!(event_type, 24 | 31);
    let mut qb = build_native_binlog_batch(target_decode_schema, &cells, n_rows, ncols, epoch_id, is_update_pairs)?;
    if !weights.is_empty() {
        qb.z_weights = Some(ScalarBuffer::from(weights));
        qb.envelope.flags |= deltaring_core::frame_flags::HAS_Z_WEIGHTS;
    }
    let mut cb = ChangelogBatch::from_deltaring(qb).with_row_kinds(ScalarBuffer::from(kinds));
    if matches!(event_type, 24 | 31) && (0..schema_cols.min(ncols)).any(|i| (bm2[i / 8] & (1 << (i % 8))) == 0) {
        let mask: Vec<bool> = (0..schema_cols)
            .map(|i| reg.pk_indices.contains(&i) || (i < ncols && (bm2[i / 8] & (1 << (i % 8))) != 0))
            .collect();
        cb = cb.with_changed_cols(mask);
    }
    Ok(cb)
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::types::decode_mysql_text_rows;

    fn decode_via_legacy_text_path(
        event_type: u8,
        body: &[u8],
        tmap: &MysqlTableMapEntry,
        reg: &RegisteredMysqlTable,
        epoch_id: u64,
    ) -> DeltaBatch {
        let extra_len = u16::from_le_bytes([body[8], body[9]]) as usize;
        let mut off = 8 + extra_len;
        let ncols = read_lenenc_int(body, &mut off).unwrap().unwrap_or(0) as usize;
        let bm_len = ncols.div_ceil(8);
        let bm1 = &body[off..off + bm_len];
        off += bm_len;
        let bm2 = if event_type == 31 {
            let s = &body[off..off + bm_len];
            off += bm_len;
            s
        } else { bm1 };
        let read_legacy = |off: &mut usize, present: &[u8]| -> Vec<Option<Vec<u8>>> {
            let present_cnt = (0..ncols).filter(|&i| (present[i / 8] & (1 << (i % 8))) != 0).count();
            let null_len = present_cnt.div_ceil(8);
            let null_bm = &body[*off..*off + null_len];
            *off += null_len;
            let mut row = Vec::with_capacity(ncols);
            let mut p_idx = 0usize;
            for col_i in 0..ncols {
                if (present[col_i / 8] & (1 << (col_i % 8))) == 0 {
                    row.push(None);
                    continue;
                }
                let is_null = (null_bm[p_idx / 8] & (1 << (p_idx % 8))) != 0;
                p_idx += 1;
                if is_null {
                    row.push(None);
                } else {
                    let ct = tmap.col_types[col_i];
                    let cm = tmap.col_meta[col_i];
                    let adt = Some(reg.schema.fields()[col_i].data_type());
                    let cs = reg.col_charsets.get(col_i).and_then(|o| o.as_deref());
                    let es = reg.enum_set_variants.get(col_i).and_then(Option::as_ref);
                    let cell = decode_row_v2_cell_native(body, off, ct, cm, adt, cs, es).unwrap();
                    row.push(cell.to_legacy_text_bytes());
                }
            }
            row
        };
        let mut rows = Vec::new();
        while off < body.len() {
            if event_type == 31 {
                let b = read_legacy(&mut off, bm1);
                let mut a = read_legacy(&mut off, bm2);
                for col_i in 0..ncols {
                    if (bm2[col_i / 8] & (1 << (col_i % 8))) == 0
                        && (bm1[col_i / 8] & (1 << (col_i % 8))) != 0
                        && reg.pk_indices.contains(&col_i)
                    {
                        a[col_i] = b[col_i].clone();
                    }
                }
                rows.push(b);
                rows.push(a);
            } else {
                rows.push(read_legacy(&mut off, bm1));
            }
        }
        let has_omitted = (0..ncols).any(|i| (bm1[i / 8] & (1 << (i % 8))) == 0 || (bm2[i / 8] & (1 << (i % 8))) == 0);
        let schema = if has_omitted { &reg.decode_schema } else { &reg.schema };
        decode_mysql_text_rows(schema, &rows, 1, 1, epoch_id).unwrap()
    }

    fn encode_mysql_date(y: u32, m: u32, d: u32) -> [u8; 3] {
        let v = (y << 9) | (m << 5) | d;
        [(v & 0xFF) as u8, ((v >> 8) & 0xFF) as u8, ((v >> 16) & 0xFF) as u8]
    }

    fn encode_mysql_datetime2(y: u64, m: u64, d: u64, h: u64, min: u64, s: u64) -> [u8; 5] {
        let ym = y * 13 + m;
        let v = ((ym << 22) | (d << 17) | (h << 12) | (min << 6) | s) ^ 0x80_0000_0000;
        [((v >> 32) & 0xFF) as u8, ((v >> 24) & 0xFF) as u8, ((v >> 16) & 0xFF) as u8, ((v >> 8) & 0xFF) as u8, (v & 0xFF) as u8]
    }

    #[test]
    fn native_binlog_row_v2_matches_legacy_text_path_bit_for_bit() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c_i8", DataType::Int8, true),
            Field::new("c_u8", DataType::UInt8, true),
            Field::new("c_i16", DataType::Int16, true),
            Field::new("c_u16", DataType::UInt16, true),
            Field::new("c_i24", DataType::Int32, true),
            Field::new("c_i32", DataType::Int32, true),
            Field::new("c_u32", DataType::UInt32, true),
            Field::new("c_i64", DataType::Int64, true),
            Field::new("c_u64", DataType::UInt64, true),
            Field::new("c_f32", DataType::Float32, true),
            Field::new("c_f64", DataType::Float64, true),
            Field::new("c_bool", DataType::Boolean, true),
            Field::new("c_str", DataType::Utf8View, true),
            Field::new("c_bin", DataType::BinaryView, true),
            Field::new("c_dec", DataType::Decimal128(10, 2), true),
            Field::new("c_date", DataType::Date32, true),
            Field::new("c_dt", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("c_ts", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
            Field::new("c_json", DataType::Utf8View, true),
        ]));
        let tmap = MysqlTableMapEntry {
            table_id: 1,
            database: "db".into(),
            table: "t".into(),
            col_types: vec![1, 1, 2, 2, 9, 3, 3, 8, 8, 4, 5, 1, 15, 252, 246, 10, 18, 17, 245],
            col_meta: vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 8, 0, 255, 2, (10u16 << 8) | 2, 0, 0, 0, 4],
        };
        let reg = RegisteredMysqlTable::from_schema(schema);

        let mut body = Vec::new();
        body.extend_from_slice(&[1, 0, 0, 0, 0, 0]); // table_id
        body.extend_from_slice(&0u16.to_le_bytes()); // flags
        body.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2
        body.push(19); // ncols = 19
        body.extend_from_slice(&[0xFF, 0xFF, 0x07]); // present bitmap (19 bits = all 1)

        // Row 0: all non-null values
        body.extend_from_slice(&[0x00, 0x00, 0x00]); // null_bm = all non-null
        body.push((-42i8) as u8);
        body.push(250u8);
        body.extend_from_slice(&(-12345i16).to_le_bytes());
        body.extend_from_slice(&60000u16.to_le_bytes());
        body.extend_from_slice(&(-500000i32).to_le_bytes()[..3]);
        body.extend_from_slice(&(-1_000_000i32).to_le_bytes());
        body.extend_from_slice(&3_500_000_000u32.to_le_bytes());
        body.extend_from_slice(&i64::MIN.to_le_bytes());
        body.extend_from_slice(&u64::MAX.to_le_bytes());
        body.extend_from_slice(&(-3.25f32).to_le_bytes());
        body.extend_from_slice(&std::f64::consts::PI.to_le_bytes());
        body.push(1u8); // bool true
        body.push(5); // varchar len=5
        body.extend_from_slice(b"hello");
        body.extend_from_slice(&3u16.to_le_bytes()); // blob len=3
        body.extend_from_slice(&[0xDE, 0xAD, 0xBE]);
        // NEWDECIMAL(10, 2) = +12345.67 -> int_digits=8 (4 bytes BE ^ 0x80000000), frac_digits=2 (1 byte)
        let mut dec_hi = 12345u32.to_be_bytes();
        dec_hi[0] ^= 0x80;
        body.extend_from_slice(&dec_hi);
        body.push(67u8);
        body.extend_from_slice(&encode_mysql_date(2026, 12, 19));
        body.extend_from_slice(&encode_mysql_datetime2(2026, 12, 19, 8, 9, 10));
        body.extend_from_slice(&1_700_000_000u32.to_be_bytes());
        // Binary JSON literal string `"ok"` -> type 0x0C, varint len=2, "ok"
        let json_bin = [0x0Cu8, 0x02, b'o', b'k'];
        body.extend_from_slice(&(json_bin.len() as u32).to_le_bytes());
        body.extend_from_slice(&json_bin);

        // Row 1: all NULLs
        body.extend_from_slice(&[0xFF, 0xFF, 0x07]);

        let native = decode_rows_event_v2(30, &body, &tmap, &reg, 7).unwrap();
        let legacy = decode_via_legacy_text_path(30, &body, &tmap, &reg, 7);

        assert_eq!(native.batch.payload.num_rows(), legacy.payload.num_rows());
        assert_eq!(native.batch.payload.num_columns(), legacy.payload.num_columns());
        assert_eq!(native.batch.dlq_mask, legacy.dlq_mask);
        assert_eq!(native.batch.dlq_entries, legacy.dlq_entries);
        for c in 0..native.batch.payload.num_columns() {
            assert_eq!(
                native.batch.payload.column(c).to_data(),
                legacy.payload.column(c).to_data(),
                "column {c} ({}) bit-exact mismatch between native and legacy path",
                reg.schema.field(c).name()
            );
        }
    }

    #[test]
    fn native_binlog_dlq_parity_non_finite_float_zero_date_and_update_minimal_pk() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Float64, true),
            Field::new("dt", DataType::Date32, true),
        ]));
        let tmap = MysqlTableMapEntry {
            table_id: 2, database: "db".into(), table: "t2".into(),
            col_types: vec![8, 5, 10], col_meta: vec![0, 8, 0],
        };
        let mut reg = RegisteredMysqlTable::from_schema(schema);
        reg.pk_indices = vec![0];

        // WRITE_ROWS with NaN float (row 0) and zero-date 0000-00-00 (row 1)
        let mut body = Vec::new();
        body.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 3, 0x07]);
        // Row 0: id=1, score=NaN, dt=2026-01-01
        body.push(0x00);
        body.extend_from_slice(&1i64.to_le_bytes());
        body.extend_from_slice(&f64::NAN.to_le_bytes());
        body.extend_from_slice(&encode_mysql_date(2026, 1, 1));
        // Row 1: id=2, score=1.5, dt=0000-00-00
        body.push(0x00);
        body.extend_from_slice(&2i64.to_le_bytes());
        body.extend_from_slice(&1.5f64.to_le_bytes());
        body.extend_from_slice(&encode_mysql_date(0, 0, 0));

        let native = decode_rows_event_v2(30, &body, &tmap, &reg, 9).unwrap();
        let legacy = decode_via_legacy_text_path(30, &body, &tmap, &reg, 9);
        assert_eq!(native.batch.dlq_mask, legacy.dlq_mask);
        assert_eq!(native.batch.dlq_entries, legacy.dlq_entries);
        assert_eq!(native.batch.dlq_entries.len(), 2);
        assert_eq!(native.batch.dlq_entries[0].code, DlqErrorCode::NonFiniteFloat);
        assert_eq!(native.batch.dlq_entries[1].code, DlqErrorCode::ParseError);

        // UPDATE_ROWS (31) with minimal after-image (only col 1 present in bm2 -> PK col 0 copied)
        let mut ubody = Vec::new();
        ubody.extend_from_slice(&[2, 0, 0, 0, 0, 0, 0, 0, 2, 0, 3, 0x01, 0x02]);
        // before: only col 0 (id=77)
        ubody.push(0x00);
        ubody.extend_from_slice(&77i64.to_le_bytes());
        // after: only col 1 (score=9.5)
        ubody.push(0x00);
        ubody.extend_from_slice(&9.5f64.to_le_bytes());
        let upd = decode_rows_event_v2(31, &ubody, &tmap, &reg, 10).unwrap();
        let leg_upd = decode_via_legacy_text_path(31, &ubody, &tmap, &reg, 10);
        assert_eq!(upd.batch.payload.num_rows(), 2);
        assert_eq!(upd.changed_cols_mask.as_deref(), Some(&[true, true, false][..]));
        for c in 0..3 {
            assert_eq!(upd.batch.payload.column(c).to_data(), leg_upd.payload.column(c).to_data());
        }
    }

    #[test]
    fn rows_event_rejects_zero_ncols_and_zero_bit_present_bitmap_without_oom() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let tmap = MysqlTableMapEntry {
            table_id: 1, database: "db".into(), table: "t".into(),
            col_types: vec![8], col_meta: vec![0],
        };
        let reg = RegisteredMysqlTable::from_schema(schema);
        // ncols = 0 with trailing byte -> must return Err, never infinite loop!
        let bad_zero_cols = [1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0xFF];
        assert!(decode_rows_event_v2(30, &bad_zero_cols, &tmap, &reg, 1).is_err());
        // ncols = 1, present_bitmap = 0x00, trailing byte -> must return Err, never infinite loop!
        let bad_zero_bm = [1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 0x00, 0xFF];
        assert!(decode_rows_event_v2(30, &bad_zero_bm, &tmap, &reg, 1).is_err());
    }

    #[test]
    fn mariadb_v1_rows_events_23_24_25_decode_with_8b_header_and_minimal_update_mask() {
        use arrow_array::{Int64Array, StringViewArray};
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
            Field::new("note", DataType::Utf8View, true),
        ]));
        let tmap = MysqlTableMapEntry {
            table_id: 7, database: "mdb".into(), table: "orders".into(),
            col_types: vec![8, 15, 15], col_meta: vec![0, 255, 255],
        };
        let mut reg = RegisteredMysqlTable::from_schema(schema);
        reg.pk_indices = vec![0];

        // WRITE_ROWS_EVENT_V1 (23): 8B header (NO extra_data_len), ncols=3, bm1=0x07
        let mut ins_body = vec![7, 0, 0, 0, 0, 0, 1, 0, 3, 0x07, 0x00];
        ins_body.extend_from_slice(&101i64.to_le_bytes());
        ins_body.push(5); ins_body.extend_from_slice(b"alice");
        ins_body.push(2); ins_body.extend_from_slice(b"ok");
        let ins = decode_rows_event_v2(23, &ins_body, &tmap, &reg, 1).unwrap();
        assert_eq!(ins.batch.num_rows(), 1);
        assert_eq!(ins.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::Insert as u8]);
        assert_eq!(ins.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 101);
        assert_eq!(ins.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "alice");

        // UPDATE_ROWS_EVENT_V1 (24): 8B header, minimal bm1=0x01 (id), bm2=0x02 (name only -> PK backfilled + changed_cols_mask!)
        let mut upd_body = vec![7, 0, 0, 0, 0, 0, 1, 0, 3, 0x01, 0x02];
        upd_body.push(0x00); upd_body.extend_from_slice(&101i64.to_le_bytes());
        upd_body.push(0x00); upd_body.push(3); upd_body.extend_from_slice(b"bob");
        let upd = decode_rows_event_v2(24, &upd_body, &tmap, &reg, 2).unwrap();
        assert_eq!(upd.batch.num_rows(), 2);
        assert_eq!(upd.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]);
        assert_eq!(upd.changed_cols_mask.as_deref(), Some(&[true, true, false][..]));
        let ids = upd.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!((ids.value(0), ids.value(1)), (101, 101));
        assert_eq!(upd.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(1), "bob");

        // DELETE_ROWS_EVENT_V1 (25): 8B header, key-only bm1=0x01
        let mut del_body = vec![7, 0, 0, 0, 0, 0, 1, 0, 3, 0x01, 0x00];
        del_body.extend_from_slice(&101i64.to_le_bytes());
        let del = decode_rows_event_v2(25, &del_body, &tmap, &reg, 3).unwrap();
        assert_eq!(del.batch.num_rows(), 1);
        assert_eq!(del.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::Delete as u8]);
        assert_eq!(del.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 101);
    }

    #[test]
    fn legacy_binlog_temporal_types_7_11_12_and_row_v1_zero_dates_dlq() {
        use arrow_array::{Array, Int64Array, Time64MicrosecondArray, TimestampMicrosecondArray};

        // 1) decode_col_metadata consumes 0 metadata bytes for legacy types 7, 11, 12
        let meta = decode_col_metadata(&[8, 7, 11, 12, 15], &[0xFF, 0x00]);
        assert_eq!(meta, vec![0, 0, 0, 0, 255]);

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ts_old", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), true),
            Field::new("tm_old", DataType::Time64(TimeUnit::Microsecond), true),
            Field::new("dt_old", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        ]));
        let tmap = MysqlTableMapEntry {
            table_id: 11,
            database: "legacy".into(),
            table: "events".into(),
            col_types: vec![8, 7, 11, 12],
            col_meta: vec![0, 0, 0, 0],
        };
        let reg = RegisteredMysqlTable::from_schema(schema);

        let encode_time24 = |signed: i32| -> [u8; 3] {
            let b = signed.to_le_bytes();
            [b[0], b[1], b[2]]
        };

        // WRITE_ROWS_EVENT_V1 (23): 8B header (NO extra_data_len), ncols=4, bm1=0x0F
        let mut body = vec![11, 0, 0, 0, 0, 0, 1, 0, 4, 0x0F];
        // Row 0: valid positive temporal values
        body.push(0x00);
        body.extend_from_slice(&1i64.to_le_bytes());
        body.extend_from_slice(&1_700_000_000u32.to_le_bytes()); // 2023-11-14 22:13:20 UTC
        body.extend_from_slice(&encode_time24(123_456)); // +12:34:56
        body.extend_from_slice(&20261219080910u64.to_le_bytes()); // 2026-12-19 08:09:10
        // Row 1: negative TIME (-01:02:03) & valid 00:00:00 boundary check via row 2
        body.push(0x00);
        body.extend_from_slice(&2i64.to_le_bytes());
        body.extend_from_slice(&1u32.to_le_bytes()); // 1970-01-01 00:00:01 UTC
        body.extend_from_slice(&encode_time24(-10_203)); // -01:02:03
        body.extend_from_slice(&19700101000000u64.to_le_bytes()); // 1970-01-01 00:00:00
        // Row 2: zero TIMESTAMP (0) -> DLQ!
        body.push(0x00);
        body.extend_from_slice(&3i64.to_le_bytes());
        body.extend_from_slice(&0u32.to_le_bytes()); // 0000-00-00 00:00:00 -> InvalidTemporal
        body.extend_from_slice(&encode_time24(0)); // 00:00:00 (valid)
        body.extend_from_slice(&20260101000000u64.to_le_bytes());
        // Row 3: zero DATETIME (0) -> DLQ!
        body.push(0x00);
        body.extend_from_slice(&4i64.to_le_bytes());
        body.extend_from_slice(&1_700_000_000u32.to_le_bytes());
        body.extend_from_slice(&encode_time24(-8_385_959)); // -838:59:59 (valid min)
        body.extend_from_slice(&0u64.to_le_bytes()); // 0000-00-00 00:00:00 -> InvalidTemporal
        // Row 4: invalid TIME (99:99:99) -> DLQ!
        body.push(0x00);
        body.extend_from_slice(&5i64.to_le_bytes());
        body.extend_from_slice(&1_700_000_000u32.to_le_bytes());
        body.extend_from_slice(&encode_time24(999_999)); // invalid minutes/seconds -> InvalidTemporal
        body.extend_from_slice(&20260101120000u64.to_le_bytes());

        let cb = decode_rows_event_v2(23, &body, &tmap, &reg, 55).unwrap();
        assert_eq!(cb.batch.num_rows(), 5);
        assert_eq!(cb.batch.dlq_count(), 3, "rows 2, 3, 4 must isolate into 1-bit DLQ");
        let dlq_mask = cb.batch.dlq_mask.as_ref().unwrap();
        assert!(!dlq_mask.value(0) && !dlq_mask.value(1));
        assert!(dlq_mask.value(2) && dlq_mask.value(3) && dlq_mask.value(4));

        let ids = cb.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.values().as_ref(), &[1, 2, 3, 4, 5]);
        let ts = cb.batch.payload.column(1).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        assert_eq!(ts.value(0), 1_700_000_000_000_000);
        assert_eq!(ts.value(1), 1_000_000);
        assert!(ts.is_null(2));
        let tm = cb.batch.payload.column(2).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
        assert_eq!(tm.value(0), (12 * 3600 + 34 * 60 + 56) * 1_000_000);
        assert_eq!(tm.value(1), -(3600 + 2 * 60 + 3) * 1_000_000);
        assert_eq!(tm.value(2), 0);
        assert_eq!(tm.value(3), -(838 * 3600 + 59 * 60 + 59) * 1_000_000);
        assert!(tm.is_null(4));
        let dt = cb.batch.payload.column(3).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        assert_eq!(dt.value(0), parse_mysql_timestamp_us("2026-12-19 08:09:10").unwrap());
        assert_eq!(dt.value(1), 0);
        assert!(dt.is_null(3));
    }
}
