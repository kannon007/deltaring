use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringViewArray,
    UInt16Array, UInt32Array,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use deltaring_core::CoreError;

use crate::blob_column::FrozenBlobColumn;
use crate::free_list::OCCUPIED_WORDS_PER_PAGE;
use crate::key_entry::{decode_key_entry, EntityKeyRef, KeyEntry, ARENA_PAGE_BYTES};
use crate::paged_column::VNODE_PAGE_LEN;
use crate::snapshot_restore::{
    build_group_headers_meta, collect_flat_slots, FlatSlotRef, PARQUET_HEADERS_META_KEY,
};

/// Immutable zero-copy CoW snapshot of a single `VNode`'s SoA pages and key index.
#[derive(Clone, Debug)]
pub struct FrozenVNodeSnapshot {
    pub vnode_id: u16,
    pub high_water_mark: u32,
    pub active_entities: u32,
    pub occupied_pages: Vec<Arc<[u64; OCCUPIED_WORDS_PER_PAGE]>>,
    pub key_pages: Vec<Arc<[KeyEntry; VNODE_PAGE_LEN]>>,
    pub arena_pages: Vec<Arc<[u8; ARENA_PAGE_BYTES]>>,
    pub oversized_blobs: Vec<Arc<[u8]>>,
    pub f64_pages: BTreeMap<String, Vec<Arc<[f64; VNODE_PAGE_LEN]>>>,
    pub i64_pages: BTreeMap<String, Vec<Arc<[i64; VNODE_PAGE_LEN]>>>,
    pub blob_pages: BTreeMap<String, FrozenBlobColumn>,
    pub scalars_i64: BTreeMap<String, i64>,
    pub meta_blobs: BTreeMap<String, Arc<[u8]>>,
    pub extra_slots: Vec<FrozenVNodeSnapshot>,
}

/// Frozen snapshot of `1/32` (`SNAPSHOT_GROUPS = 32`) of the shard space, defeating the
/// Birthday Paradox CoW memory spike (`< 3%` peak memory delta during background flush).
#[derive(Clone, Debug)]
pub struct FrozenGroupSnapshot {
    pub group_idx: usize,
    pub epoch_id: u64,
    pub vnodes: Vec<FrozenVNodeSnapshot>,
}

impl FrozenGroupSnapshot {
    /// Serializes this staggered snapshot group directly into Zstd-compressed Apache Parquet bytes
    /// (Lakehouse-ready columnar snapshot readable directly by DuckDB / Trino / StarRocks).
    pub fn to_parquet_bytes(&self) -> Result<Vec<u8>, CoreError> {
        export_group_to_parquet(self)
    }
}

fn check_not_reserved(group_idx: usize, name: &str) -> Result<(), CoreError> {
    if matches!(
        name,
        "vnode_id" | "operator_slot" | "slot_path" | "entity_id" | "entity_key"
    ) || name.starts_with("__s")
    {
        return Err(CoreError::SchemaConflict {
            reason: format!(
                "snapshot group {group_idx} uses reserved state column name '{name}'"
            ),
        });
    }
    Ok(())
}

fn check_disjoint(
    group_idx: usize,
    a: &BTreeSet<String>,
    b: &BTreeSet<String>,
    label: &str,
) -> Result<(), CoreError> {
    if let Some(conflict) = a.intersection(b).next() {
        return Err(CoreError::SchemaConflict {
            reason: format!(
                "snapshot group {group_idx} has conflicting {label} state column '{conflict}'"
            ),
        });
    }
    Ok(())
}

/// Serializes a [`FrozenGroupSnapshot`] directly into Zstd-compressed Apache Parquet bytes.
///
/// - Slot `0` exports bare column names (`f64`, `i64`, and `blob_pages` as nullable `BinaryView`),
///   preserving 100% compatibility with Phase-0 snapshot consumers.
/// - Any non-empty `extra_slots` are flattened recursively with `__s{path}_{col}` column prefixes
///   and an `operator_slot: UInt16` discriminator column.
pub(crate) fn export_group_to_parquet(group: &FrozenGroupSnapshot) -> Result<Vec<u8>, CoreError> {
    let has_extra_slots = group.vnodes.iter().any(|v| !v.extra_slots.is_empty());
    let mut flat_slots: Vec<FlatSlotRef<'_>> = Vec::with_capacity(group.vnodes.len());
    for v in &group.vnodes {
        collect_flat_slots(v.vnode_id, 0, "", v, &mut flat_slots)?;
    }
    let has_nested_slots = flat_slots.iter().any(|s| s.slot_path.contains('_'));
    let headers_meta_json = build_group_headers_meta(group, &flat_slots)?;

    let total_rows: usize = flat_slots
        .iter()
        .map(|s| s.snap.active_entities as usize)
        .sum();

    let mut f64_set: BTreeSet<String> = BTreeSet::new();
    let mut i64_set: BTreeSet<String> = BTreeSet::new();
    let mut blob_set: BTreeSet<String> = BTreeSet::new();
    for entry in &flat_slots {
        for k in entry.snap.f64_pages.keys() {
            check_not_reserved(group.group_idx, k)?;
            f64_set.insert(format!("{}{k}", entry.prefix));
        }
        for k in entry.snap.i64_pages.keys() {
            check_not_reserved(group.group_idx, k)?;
            i64_set.insert(format!("{}{k}", entry.prefix));
        }
        for k in entry.snap.blob_pages.keys() {
            check_not_reserved(group.group_idx, k)?;
            blob_set.insert(format!("{}{k}", entry.prefix));
        }
    }
    check_disjoint(group.group_idx, &f64_set, &i64_set, "f64/i64")?;
    check_disjoint(group.group_idx, &f64_set, &blob_set, "f64/blob")?;
    check_disjoint(group.group_idx, &i64_set, &blob_set, "i64/blob")?;

    let f64_names: Vec<String> = f64_set.into_iter().collect();
    let i64_names: Vec<String> = i64_set.into_iter().collect();
    let blob_names: Vec<String> = blob_set.into_iter().collect();

    let mut fields = Vec::with_capacity(
        4 + f64_names.len() + i64_names.len() + blob_names.len(),
    );
    fields.push(Field::new("vnode_id", DataType::UInt16, false));
    if has_extra_slots {
        fields.push(Field::new("operator_slot", DataType::UInt16, false));
    }
    if has_nested_slots {
        fields.push(Field::new("slot_path", DataType::Utf8View, false));
    }
    fields.push(Field::new("entity_id", DataType::UInt32, false));
    fields.push(Field::new("entity_key", DataType::BinaryView, true));
    for name in &f64_names {
        fields.push(Field::new(name, DataType::Float64, false));
    }
    for name in &i64_names {
        fields.push(Field::new(name, DataType::Int64, false));
    }
    for name in &blob_names {
        fields.push(Field::new(name, DataType::BinaryView, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let mut vnode_col = Vec::with_capacity(total_rows);
    let mut slot_col = if has_extra_slots {
        Vec::with_capacity(total_rows)
    } else {
        Vec::new()
    };
    let mut slot_path_col: Vec<&str> = if has_nested_slots {
        Vec::with_capacity(total_rows)
    } else {
        Vec::new()
    };
    let mut eid_col = Vec::with_capacity(total_rows);
    let mut key_slices: Vec<Option<&[u8]>> = Vec::with_capacity(total_rows);
    let mut f64_builders: Vec<Vec<f64>> = f64_names
        .iter()
        .map(|_| Vec::with_capacity(total_rows))
        .collect();
    let mut i64_builders: Vec<Vec<i64>> = i64_names
        .iter()
        .map(|_| Vec::with_capacity(total_rows))
        .collect();
    let mut blob_builders: Vec<Vec<Option<&[u8]>>> = blob_names
        .iter()
        .map(|_| Vec::with_capacity(total_rows))
        .collect();

    for entry in &flat_slots {
        let v = entry.snap;
        let f64_lookup: Vec<Option<&Vec<Arc<[f64; VNODE_PAGE_LEN]>>>> = f64_names
            .iter()
            .map(|full| {
                full.strip_prefix(&entry.prefix)
                    .and_then(|raw| v.f64_pages.get(raw))
            })
            .collect();
        let i64_lookup: Vec<Option<&Vec<Arc<[i64; VNODE_PAGE_LEN]>>>> = i64_names
            .iter()
            .map(|full| {
                full.strip_prefix(&entry.prefix)
                    .and_then(|raw| v.i64_pages.get(raw))
            })
            .collect();
        let blob_lookup: Vec<Option<&FrozenBlobColumn>> = blob_names
            .iter()
            .map(|full| {
                full.strip_prefix(&entry.prefix)
                    .and_then(|raw| v.blob_pages.get(raw))
            })
            .collect();

        for (page_idx, occ_page) in v.occupied_pages.iter().enumerate() {
            for (word_idx, &word_val) in occ_page.iter().enumerate() {
                let mut w = word_val;
                while w != 0 {
                    let bit = w.trailing_zeros();
                    w &= w - 1;
                    let slot_idx = (word_idx << 6) + (bit as usize);
                    let eid = ((page_idx << 12) + slot_idx) as u32;
                    if eid >= v.high_water_mark {
                        break;
                    }
                    let Some(key_page) = v.key_pages.get(page_idx) else {
                        return Err(CoreError::StateStore(format!(
                            "missing key page {page_idx} for occupied eid {eid} in vnode {}",
                            entry.vnode_id
                        )));
                    };
                    let Some(decoded_key) =
                        decode_key_entry(&key_page[slot_idx], &v.arena_pages, &v.oversized_blobs)
                    else {
                        return Err(CoreError::StateStore(format!(
                            "undecodable key entry for occupied eid {eid} in vnode {}",
                            entry.vnode_id
                        )));
                    };

                    vnode_col.push(entry.vnode_id);
                    if has_extra_slots {
                        slot_col.push(entry.operator_slot);
                    }
                    if has_nested_slots {
                        slot_path_col.push(entry.slot_path.as_str());
                    }
                    eid_col.push(eid);
                    key_slices.push(match decoded_key {
                        EntityKeyRef::Null => None,
                        EntityKeyRef::Bytes(b) => Some(b),
                    });

                    for (c_idx, pages_opt) in f64_lookup.iter().enumerate() {
                        let val = pages_opt
                            .and_then(|pages| pages.get(page_idx))
                            .map_or(0.0, |p| p[slot_idx]);
                        f64_builders[c_idx].push(val);
                    }
                    for (c_idx, pages_opt) in i64_lookup.iter().enumerate() {
                        let val = pages_opt
                            .and_then(|pages| pages.get(page_idx))
                            .map_or(0, |p| p[slot_idx]);
                        i64_builders[c_idx].push(val);
                    }
                    for (c_idx, blob_opt) in blob_lookup.iter().enumerate() {
                        let val = blob_opt.and_then(|b| b.get_bytes(page_idx, slot_idx));
                        blob_builders[c_idx].push(val);
                    }
                }
            }
        }
    }

    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    columns.push(Arc::new(UInt16Array::from(vnode_col)));
    if has_extra_slots {
        columns.push(Arc::new(UInt16Array::from(slot_col)));
    }
    if has_nested_slots {
        columns.push(Arc::new(StringViewArray::from(slot_path_col)));
    }
    columns.push(Arc::new(UInt32Array::from(eid_col)));
    columns.push(Arc::new(BinaryViewArray::from(key_slices)));
    for vals in f64_builders {
        columns.push(Arc::new(Float64Array::from(vals)));
    }
    for vals in i64_builders {
        columns.push(Arc::new(Int64Array::from(vals)));
    }
    for vals in blob_builders {
        columns.push(Arc::new(BinaryViewArray::from(vals)));
    }

    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_key_value_metadata(Some(vec![KeyValue::new(
            PARQUET_HEADERS_META_KEY.to_string(),
            Some(headers_meta_json),
        )]))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    writer
        .write(&batch)
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    writer
        .close()
        .map_err(|e| CoreError::Arrow(arrow_schema::ArrowError::ExternalError(Box::new(e))))?;
    Ok(buf)
}
