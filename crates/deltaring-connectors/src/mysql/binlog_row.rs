//! MySQL 8.0 Binlog v4 `TABLE_MAP_EVENT` Metadata & Row v2 (`WRITE`/`UPDATE`/`DELETE`) Binary Decoder.

use std::sync::Arc;

use arrow_buffer::ScalarBuffer;
use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{ChangelogBatch, RowKind};

use super::binlog_cell::decode_row_v2_cell;
use super::source::DiscoveredMysqlTable;
use super::types::{decode_mysql_text_rows, parse_enum_or_set_variants};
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
    let ncols = read_lenenc_int(body, &mut off)?.unwrap_or(0) as usize;
    if off + ncols > body.len() { return Err(MysqlError::Protocol("truncated TABLE_MAP col_types".into())); }
    let col_types = body[off..off + ncols].to_vec();
    off += ncols;
    let meta_len = read_lenenc_int(body, &mut off)?.unwrap_or(0) as usize;
    if off + meta_len > body.len() { return Err(MysqlError::Protocol("truncated TABLE_MAP meta".into())); }
    let col_meta = decode_col_metadata(&col_types, &body[off..off + meta_len]);
    Ok(MysqlTableMapEntry { table_id, database, table, col_types, col_meta })
}

fn decode_col_metadata(col_types: &[u8], meta: &[u8]) -> Vec<u16> {
    let mut out = Vec::with_capacity(col_types.len());
    let mut m = 0usize;
    for &ct in col_types {
        let val = match ct {
            4 | 5 | 17 | 18 | 19 | 245 | 252 | 255 => {
                let v = meta.get(m).copied().unwrap_or(0);
                m += 1;
                u16::from(v)
            }
            15 | 16 | 253 => {
                let lo = meta.get(m).copied().unwrap_or(0);
                let hi = meta.get(m + 1).copied().unwrap_or(0);
                m += 2;
                u16::from_le_bytes([lo, hi])
            }
            246 | 254 => {
                let b0 = meta.get(m).copied().unwrap_or(0);
                let b1 = meta.get(m + 1).copied().unwrap_or(0);
                m += 2;
                u16::from_be_bytes([b0, b1])
            }
            _ => 0,
        };
        out.push(val);
    }
    out
}

pub(crate) fn decode_rows_event_v2(
    event_type: u8,
    body: &[u8],
    tmap: &MysqlTableMapEntry,
    reg: &RegisteredMysqlTable,
    epoch_id: u64,
) -> Result<ChangelogBatch, MysqlError> {
    if tmap.col_types.len() != reg.schema.fields().len() {
        return Err(MysqlError::Protocol(format!(
            "TABLE_MAP column count ({}) mismatches registered schema ({}) for {}.{}",
            tmap.col_types.len(),
            reg.schema.fields().len(),
            tmap.database,
            tmap.table
        )));
    }
    if body.len() < 10 {
        return Err(MysqlError::Protocol("truncated ROWS_EVENT_V2".into()));
    }
    let extra_len = u16::from_le_bytes([body[8], body[9]]) as usize;
    if extra_len < 2 || 8 + extra_len > body.len() {
        return Err(MysqlError::Protocol("invalid ROWS_EVENT_V2 extra_data_len".into()));
    }
    let mut off = 8 + extra_len;
    let ncols = read_lenenc_int(body, &mut off)?.unwrap_or(0) as usize;
    let bm_len = ncols.div_ceil(8);
    if off + bm_len > body.len() { return Err(MysqlError::Protocol("truncated present_bitmap1".into())); }
    let bm1 = &body[off..off + bm_len];
    off += bm_len;
    let bm2 = if event_type == 31 {
        if off + bm_len > body.len() { return Err(MysqlError::Protocol("truncated present_bitmap2".into())); }
        let s = &body[off..off + bm_len];
        off += bm_len;
        s
    } else {
        bm1
    };

    let read_image = |buf: &[u8], off: &mut usize, present: &[u8]| -> Result<Vec<Option<Vec<u8>>>, MysqlError> {
        let present_cnt = (0..ncols).filter(|&i| (present[i / 8] & (1 << (i % 8))) != 0).count();
        let null_len = present_cnt.div_ceil(8);
        if *off + null_len > buf.len() { return Err(MysqlError::Protocol("truncated row null_bitmap".into())); }
        let null_bm = &buf[*off..*off + null_len];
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
                let ct = tmap.col_types.get(col_i).copied().unwrap_or(253);
                let cm = tmap.col_meta.get(col_i).copied().unwrap_or(0);
                let adt = reg.schema.fields().get(col_i).map(|f| f.data_type());
                let cs = reg.col_charsets.get(col_i).and_then(|o| o.as_deref());
                let es = reg.enum_set_variants.get(col_i).and_then(Option::as_ref);
                row.push(Some(decode_row_v2_cell(buf, off, ct, cm, adt, cs, es)?));
            }
        }
        Ok(row)
    };

    let mut rows = Vec::new();
    let mut weights = Vec::new();
    let mut kinds = Vec::new();
    while off < body.len() {
        match event_type {
            30 => {
                rows.push(read_image(body, &mut off, bm1)?);
                weights.push(1i32);
                kinds.push(RowKind::Insert as u8);
            }
            31 => {
                let before_row = read_image(body, &mut off, bm1)?;
                let mut after_row = read_image(body, &mut off, bm2)?;
                for col_i in 0..ncols {
                    if (bm2[col_i / 8] & (1 << (col_i % 8))) == 0
                        && (bm1[col_i / 8] & (1 << (col_i % 8))) != 0
                        && reg.pk_indices.contains(&col_i)
                    {
                        after_row[col_i] = before_row[col_i].clone();
                    }
                }
                rows.push(before_row);
                weights.push(-1i32);
                kinds.push(RowKind::UpdateBefore as u8);
                rows.push(after_row);
                weights.push(1i32);
                kinds.push(RowKind::UpdateAfter as u8);
            }
            32 => {
                rows.push(read_image(body, &mut off, bm1)?);
                weights.push(-1i32);
                kinds.push(RowKind::Delete as u8);
            }
            _ => return Err(MysqlError::Protocol(format!("unexpected rows event {event_type}"))),
        }
    }
    let schema_cols = reg.schema.fields().len();
    let has_omitted = (0..schema_cols.min(ncols)).any(|i| {
        (bm1[i / 8] & (1 << (i % 8))) == 0 || (bm2[i / 8] & (1 << (i % 8))) == 0
    });
    let target_decode_schema = if has_omitted { &reg.decode_schema } else { &reg.schema };
    let mut qb = decode_mysql_text_rows(target_decode_schema, &rows, 1, 1, epoch_id)?;
    if !weights.is_empty() {
        qb.z_weights = Some(ScalarBuffer::from(weights));
        qb.envelope.flags |= deltaring_core::frame_flags::HAS_Z_WEIGHTS;
    }
    let mut cb = ChangelogBatch::from_deltaring(qb).with_row_kinds(ScalarBuffer::from(kinds));
    if event_type == 31 && (0..schema_cols.min(ncols)).any(|i| (bm2[i / 8] & (1 << (i % 8))) == 0) {
        let mask: Vec<bool> = (0..schema_cols)
            .map(|i| reg.pk_indices.contains(&i) || (i < ncols && (bm2[i / 8] & (1 << (i % 8))) != 0))
            .collect();
        cb = cb.with_changed_cols(mask);
    }
    Ok(cb)
}
