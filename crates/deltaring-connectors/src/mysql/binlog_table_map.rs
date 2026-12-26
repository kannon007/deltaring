//! MySQL 8.0 `TABLE_MAP_EVENT` Optional Metadata Parser & Lagging Online DDL Schema Synthesizer
//! (`mysql::binlog_table_map`).

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema, TimeUnit};

use super::binlog_row::{MysqlTableMapEntry, RegisteredMysqlTable};
use super::decimal_bin::decode_col_metadata;
use super::wire::{read_lenenc_int, MysqlError};

const OPT_SIGNEDNESS: u8 = 1;
const OPT_DEFAULT_CHARSET: u8 = 2;
const OPT_COLUMN_CHARSET: u8 = 3;
const OPT_COLUMN_NAME: u8 = 4;
const OPT_SET_STR_VALUE: u8 = 5;
const OPT_ENUM_STR_VALUE: u8 = 6;
const OPT_SIMPLE_PRIMARY_KEY: u8 = 8;
const OPT_PRIMARY_KEY_WITH_PREFIX: u8 = 9;

/// Parsed MySQL 8.0+ `TABLE_MAP_EVENT` optional metadata fields (`binlog_row_metadata = MINIMAL|FULL`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableMapOptionalMeta {
    pub null_bitmap: Vec<u8>,
    pub signedness: Vec<Option<bool>>,
    pub col_collations: Vec<Option<u32>>,
    pub column_names: Vec<String>,
    pub enum_set_variants: Vec<Option<(bool, Vec<String>)>>,
    pub pk_indices: Vec<usize>,
}

#[inline]
fn is_numeric_col(ct: u8) -> bool { matches!(ct, 0 | 1 | 2 | 3 | 4 | 5 | 8 | 9 | 246) }
#[inline]
fn is_enum_col(ct: u8, cm: u16) -> bool { ct == 247 || (ct == 254 && (cm >> 8) == 247) }
#[inline]
fn is_set_col(ct: u8, cm: u16) -> bool { ct == 248 || (ct == 254 && (cm >> 8) == 248) }
#[inline]
fn is_char_or_blob_col(ct: u8, cm: u16) -> bool {
    matches!(ct, 15 | 249..=253) || (ct == 254 && !is_enum_col(ct, cm) && !is_set_col(ct, cm))
}

/// Maps MySQL collation IDs carried in `DEFAULT_CHARSET`/`COLUMN_CHARSET` to charset names.
pub(crate) fn collation_id_to_charset(collation_id: u32) -> Option<&'static str> {
    match collation_id {
        63 => Some("binary"),
        5 | 8 | 15 | 31 | 47 | 48 | 49 | 94 => Some("latin1"),
        11 | 65 => Some("ascii"),
        33 | 45 | 46 | 83 | 192..=247 | 255..=315 => Some("utf8mb4"),
        _ => None,
    }
}

fn read_opt_lenenc(buf: &[u8], off: &mut usize) -> Option<usize> {
    read_lenenc_int(buf, off).ok().flatten().and_then(|v| usize::try_from(v).ok())
}

fn parse_str_list(buf: &[u8], off: &mut usize) -> Option<Vec<String>> {
    let count = read_opt_lenenc(buf, off)?;
    let mut out = Vec::with_capacity(count.min(256));
    for _ in 0..count {
        let len = read_opt_lenenc(buf, off)?;
        let end = off.checked_add(len).filter(|&e| e <= buf.len())?;
        out.push(String::from_utf8_lossy(&buf[*off..end]).into_owned());
        *off = end;
    }
    Some(out)
}

/// Parses the nullability bitmap and MySQL 8.0+ optional metadata TLV stream from `TABLE_MAP_EVENT`.
pub(crate) fn parse_table_map_optional_meta(
    tail: &[u8],
    col_types: &[u8],
    col_meta: &[u16],
) -> TableMapOptionalMeta {
    let ncols = col_types.len();
    let null_len = ncols.div_ceil(8);
    if tail.len() < null_len {
        return TableMapOptionalMeta::default();
    }
    let mut meta = TableMapOptionalMeta {
        null_bitmap: tail[..null_len].to_vec(),
        signedness: vec![None; ncols],
        col_collations: vec![None; ncols],
        column_names: Vec::new(),
        enum_set_variants: vec![None; ncols],
        pk_indices: Vec::new(),
    };
    let char_cols: Vec<usize> = (0..ncols)
        .filter(|&i| is_char_or_blob_col(col_types[i], col_meta.get(i).copied().unwrap_or(0)))
        .collect();

    let mut off = null_len;
    while off < tail.len() {
        let ftype = tail[off];
        off += 1;
        let Some(flen) = read_opt_lenenc(tail, &mut off) else { break };
        let Some(fend) = off.checked_add(flen).filter(|&e| e <= tail.len()) else { break };
        let val = &tail[off..fend];
        off = fend;
        let mut p = 0usize;
        match ftype {
            OPT_SIGNEDNESS => {
                let mut num_i = 0usize;
                for (i, &ct) in col_types.iter().enumerate() {
                    if is_numeric_col(ct) {
                        if let Some(&b) = val.get(num_i / 8) {
                            meta.signedness[i] = Some((b & (0x80 >> (num_i % 8))) != 0);
                        }
                        num_i += 1;
                    }
                }
            }
            OPT_DEFAULT_CHARSET => if let Some(def_c) = read_opt_lenenc(val, &mut p) {
                for &ci in &char_cols { meta.col_collations[ci] = Some(def_c as u32); }
                while p < val.len() {
                    let (Some(cp), Some(c)) = (read_opt_lenenc(val, &mut p), read_opt_lenenc(val, &mut p)) else { break };
                    if let Some(&ci) = char_cols.get(cp) { meta.col_collations[ci] = Some(c as u32); }
                }
            },
            OPT_COLUMN_CHARSET => for &ci in &char_cols {
                let Some(c) = read_opt_lenenc(val, &mut p) else { break };
                meta.col_collations[ci] = Some(c as u32);
            },
            OPT_COLUMN_NAME => {
                let mut names = Vec::with_capacity(ncols);
                while p < val.len() && names.len() < ncols {
                    let Some(len) = read_opt_lenenc(val, &mut p) else { break };
                    let Some(end) = p.checked_add(len).filter(|&e| e <= val.len()) else { break };
                    names.push(String::from_utf8_lossy(&val[p..end]).into_owned());
                    p = end;
                }
                if names.len() == ncols { meta.column_names = names; }
            }
            OPT_SET_STR_VALUE | OPT_ENUM_STR_VALUE => {
                let is_set = ftype == OPT_SET_STR_VALUE;
                for (i, &ct) in col_types.iter().enumerate() {
                    let cm = col_meta.get(i).copied().unwrap_or(0);
                    if (is_set && is_set_col(ct, cm)) || (!is_set && is_enum_col(ct, cm)) {
                        let Some(labels) = parse_str_list(val, &mut p) else { break };
                        meta.enum_set_variants[i] = Some((is_set, labels));
                    }
                }
            }
            OPT_SIMPLE_PRIMARY_KEY | OPT_PRIMARY_KEY_WITH_PREFIX => {
                let with_prefix = ftype == OPT_PRIMARY_KEY_WITH_PREFIX;
                meta.pk_indices.clear();
                while p < val.len() {
                    let Some(ci) = read_opt_lenenc(val, &mut p) else { break };
                    if with_prefix && read_opt_lenenc(val, &mut p).is_none() { break; }
                    if ci < ncols { meta.pk_indices.push(ci); }
                }
            }
            _ => {}
        }
    }
    meta
}

/// Parses a full MySQL/MariaDB `TABLE_MAP_EVENT` body including MySQL 8.0 optional metadata.
pub(crate) fn parse_table_map_body(body: &[u8]) -> Result<MysqlTableMapEntry, MysqlError> {
    if body.len() < 10 { return Err(MysqlError::Protocol("truncated TABLE_MAP_EVENT".into())); }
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
    let opt_meta = parse_table_map_optional_meta(&body[meta_end..], &col_types, &col_meta);
    Ok(MysqlTableMapEntry { table_id, database, table, col_types, col_meta, opt_meta })
}

fn col_wire_matches_arrow(ct: u8, cm: u16, unsigned: Option<bool>, coll: Option<u32>, dt: &DataType) -> bool {
    use DataType as D;
    match ct {
        1 => match unsigned {
            Some(true) => matches!(dt, D::UInt8),
            Some(false) => matches!(dt, D::Int8 | D::Boolean),
            None => matches!(dt, D::Boolean | D::Int8 | D::UInt8 | D::Int16 | D::Int32 | D::Int64),
        },
        2 => match unsigned { Some(true) => matches!(dt, D::UInt16), Some(false) => matches!(dt, D::Int16), None => matches!(dt, D::Int16 | D::UInt16) },
        9 | 3 => match unsigned { Some(true) => matches!(dt, D::UInt32), Some(false) => matches!(dt, D::Int32), None => matches!(dt, D::Int32 | D::UInt32) },
        8 => match unsigned { Some(true) => matches!(dt, D::UInt64), Some(false) => matches!(dt, D::Int64), None => matches!(dt, D::Int64 | D::UInt64) },
        4 => matches!(dt, D::Float32),
        5 => matches!(dt, D::Float64),
        13 => matches!(dt, D::Int16 | D::UInt16 | D::Int32 | D::UInt32 | D::Int64 | D::UInt64),
        246 => {
            let (p, s) = ((cm >> 8) as u8, (cm & 0xFF) as i8);
            if p > 38 { matches!(dt, D::Utf8 | D::Utf8View | D::LargeUtf8) } else { matches!(dt, D::Decimal128(dp, ds) if *dp == p && *ds == s) }
        }
        10 | 14 => matches!(dt, D::Date32 | D::Utf8 | D::Utf8View),
        11 | 19 => matches!(dt, D::Time64(TimeUnit::Microsecond) | D::Utf8 | D::Utf8View),
        7 | 12 | 17 | 18 => matches!(dt, D::Timestamp(TimeUnit::Microsecond, _) | D::Utf8 | D::Utf8View),
        16 => matches!(dt, D::Boolean | D::Binary | D::BinaryView | D::LargeBinary),
        245 => matches!(dt, D::Utf8 | D::Utf8View | D::LargeUtf8),
        15 | 247..=255 => {
            if is_enum_col(ct, cm) || is_set_col(ct, cm) { matches!(dt, D::Utf8 | D::Utf8View | D::LargeUtf8) }
            else if coll == Some(63) { matches!(dt, D::Binary | D::BinaryView | D::LargeBinary | D::FixedSizeBinary(_)) }
            else if coll.is_some() { matches!(dt, D::Utf8 | D::Utf8View | D::LargeUtf8) }
            else { matches!(dt, D::Utf8 | D::Utf8View | D::LargeUtf8 | D::Binary | D::BinaryView | D::LargeBinary | D::FixedSizeBinary(_)) }
        }
        _ => true,
    }
}

/// Returns `true` when `tmap`'s column count, wire types, signedness, binary/text charset, and
/// optional column names are compatible with `reg`.
pub(crate) fn table_map_matches_registered(tmap: &MysqlTableMapEntry, reg: &RegisteredMysqlTable) -> bool {
    let ncols = tmap.col_types.len();
    if ncols != reg.schema.fields().len() { return false; }
    if tmap.opt_meta.column_names.len() == ncols
        && tmap.opt_meta.column_names.iter().zip(reg.schema.fields().iter()).any(|(a, f)| !a.eq_ignore_ascii_case(f.name()))
    {
        return false;
    }
    (0..ncols).all(|i| {
        col_wire_matches_arrow(
            tmap.col_types[i],
            tmap.col_meta.get(i).copied().unwrap_or(0),
            tmap.opt_meta.signedness.get(i).copied().flatten(),
            tmap.opt_meta.col_collations.get(i).copied().flatten(),
            reg.schema.field(i).data_type(),
        )
    })
}

fn wire_col_to_arrow_type(ct: u8, cm: u16, unsigned: Option<bool>, coll: Option<u32>, prior: Option<&DataType>) -> DataType {
    if let Some(dt) = prior.filter(|dt| col_wire_matches_arrow(ct, cm, unsigned, coll, dt)) {
        return dt.clone();
    }
    let is_u = unsigned.unwrap_or(false);
    match ct {
        1 => if is_u { DataType::UInt8 } else { DataType::Int8 },
        2 => if is_u { DataType::UInt16 } else { DataType::Int16 },
        9 | 3 => if is_u { DataType::UInt32 } else { DataType::Int32 },
        8 => if is_u { DataType::UInt64 } else { DataType::Int64 },
        4 => DataType::Float32,
        5 => DataType::Float64,
        13 => DataType::Int16,
        246 => {
            let (p, s) = ((cm >> 8) as u8, (cm & 0xFF) as i8);
            if (1..=38).contains(&p) && s >= 0 && (s as u8) <= p { DataType::Decimal128(p, s) } else { DataType::Utf8View }
        }
        10 | 14 => DataType::Date32,
        11 | 19 => DataType::Time64(TimeUnit::Microsecond),
        7 | 17 => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        12 | 18 => DataType::Timestamp(TimeUnit::Microsecond, None),
        16 => if ((cm >> 8) * 8 + (cm & 0xFF)) == 1 { DataType::Boolean } else { DataType::BinaryView },
        245 => DataType::Utf8View,
        15 | 247..=255 => {
            if is_enum_col(ct, cm) || is_set_col(ct, cm) { DataType::Utf8View }
            else if coll == Some(63) || ct == 255 || (coll.is_none() && matches!(ct, 249..=252)) { DataType::BinaryView }
            else { DataType::Utf8View }
        }
        _ => DataType::Utf8View,
    }
}

/// Synthesizes an exact versioned [`RegisteredMysqlTable`] directly from `tmap`'s wire types
/// and MySQL 8.0 optional metadata (falling back to `prior` for any omitted attributes).
pub(crate) fn synthesize_registered_table(
    tmap: &MysqlTableMapEntry,
    prior: Option<&RegisteredMysqlTable>,
) -> RegisteredMysqlTable {
    let ncols = tmap.col_types.len();
    let has_names = tmap.opt_meta.column_names.len() == ncols;
    let (mut fields, mut col_charsets, mut enum_set_variants) = (
        Vec::with_capacity(ncols),
        Vec::with_capacity(ncols),
        Vec::with_capacity(ncols),
    );
    for i in 0..ncols {
        let ct = tmap.col_types[i];
        let cm = tmap.col_meta.get(i).copied().unwrap_or(0);
        let prior_idx = if has_names {
            let nm = &tmap.opt_meta.column_names[i];
            prior.and_then(|p| p.schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(nm)))
        } else {
            prior.filter(|p| i < p.schema.fields().len()).map(|_| i)
        };
        let prior_field = prior.zip(prior_idx).map(|(p, idx)| p.schema.field(idx));
        let name = if has_names { tmap.opt_meta.column_names[i].clone() }
            else if let Some(pf) = prior_field { pf.name().clone() }
            else { format!("col_{i}") };
        let unsigned = tmap.opt_meta.signedness.get(i).copied().flatten();
        let coll = tmap.opt_meta.col_collations.get(i).copied().flatten();
        let dt = wire_col_to_arrow_type(ct, cm, unsigned, coll, prior_field.map(|f| f.data_type()));
        let nullable = tmap.opt_meta.null_bitmap.get(i / 8).is_none_or(|&b| (b & (1 << (i % 8))) != 0);
        let mut field = Field::new(&name, dt, nullable);
        if let Some(pf) = prior_field.filter(|pf| pf.data_type() == field.data_type() && !pf.metadata().is_empty()) {
            field = field.with_metadata(pf.metadata().clone());
        }
        fields.push(field);
        col_charsets.push(
            coll.and_then(collation_id_to_charset).map(str::to_string)
                .or_else(|| prior.zip(prior_idx).and_then(|(p, idx)| p.col_charsets.get(idx).cloned().flatten())),
        );
        enum_set_variants.push(
            tmap.opt_meta.enum_set_variants.get(i).cloned().flatten()
                .or_else(|| prior.zip(prior_idx).and_then(|(p, idx)| p.enum_set_variants.get(idx).cloned().flatten())),
        );
    }
    let schema = Arc::new(Schema::new(fields));
    let mut reg = RegisteredMysqlTable::from_schema(Arc::clone(&schema));
    reg.col_charsets = col_charsets;
    reg.enum_set_variants = enum_set_variants;
    reg.pk_indices = if !tmap.opt_meta.pk_indices.is_empty() {
        tmap.opt_meta.pk_indices.clone()
    } else if let Some(p) = prior {
        p.pk_indices.iter()
            .filter_map(|&pi| p.schema.fields().get(pi).map(|f| f.name()))
            .filter_map(|pk| schema.fields().iter().position(|f| f.name().eq_ignore_ascii_case(pk)))
            .collect()
    } else {
        Vec::new()
    };
    reg
}
