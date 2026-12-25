//! Watermark-driven deterministic State TTL, `ORDER BY` key extraction, and upgrade-preflight
//! signature for [`PkDeduplicateUpsertCartridge`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::{
    Array, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray,
};
use arrow_schema::DataType;
use deltaring_core::{deterministic_hash64, CoreError};
use deltaring_ring::OperatorStateSchema;
use deltaring_state::{VNodeBlobColumn, VNodePagedColumn, VNodeState};

use crate::error::PlanError;
use crate::stdlib_sync::pk_dedup::PkDeduplicateUpsertConfig;

pub(crate) const COL_ORDER_KEY: &str = "__pk_dedup_order_key";
pub(crate) const COL_LAST_TS: &str = "__pk_dedup_last_ts";
const MAX_TTL_CACHE_ENTRIES: usize = 256;

/// Identity-verified transient `(last_ts, eid)` index per `(vnode_id, slot_id)`.
pub(crate) struct CachedPkTtl {
    pub(crate) tag: (u64, u64),
    pub(crate) ts_set: BTreeSet<(i64, u32)>,
    pub(crate) rebuilds: u64,
}

/// Rebuilds or validates transient `(last_ts, eid)` TTL set from `state` when tag changes.
pub(crate) fn ensure_pk_ttl_cache<'a>(
    cache: &'a mut BTreeMap<(u16, u16), CachedPkTtl>,
    state: &VNodeState,
    pre_tag: (u64, u64),
    active_col: &VNodePagedColumn<i64>,
    last_ts_col: &VNodePagedColumn<i64>,
) -> &'a mut CachedPkTtl {
    let key = (state.vnode_id, state.slot_id);
    if !cache.get(&key).is_some_and(|c| c.tag == pre_tag) {
        let prev_rebuilds = cache.get(&key).map_or(0, |c| c.rebuilds);
        let mut ts_set = BTreeSet::new();
        if state.index.active_entities() > 0 {
            for eid in 0..state.index.high_water_mark() {
                if state.index.is_occupied(eid) && active_col.get(eid) != 0 {
                    ts_set.insert((last_ts_col.get(eid), eid));
                }
            }
        }
        if !cache.contains_key(&key) {
            while cache.len() >= MAX_TTL_CACHE_ENTRIES {
                cache.pop_first();
            }
        }
        cache.insert(key, CachedPkTtl { tag: pre_tag, ts_set, rebuilds: prev_rebuilds + 1 });
    }
    cache.get_mut(&key).expect("pk ttl cache entry")
}

/// Advances `order_col` and refreshes `last_ts_col` + `ttl_entry` for an active winning PK row.
pub(crate) fn refresh_order_and_ttl(
    eid: u32,
    new_ord: i64,
    row_event_ts: i64,
    order_col: &mut Option<VNodePagedColumn<i64>>,
    last_ts_col: &mut Option<VNodePagedColumn<i64>>,
    ttl_entry: Option<&mut CachedPkTtl>,
) {
    if let Some(oc) = order_col.as_mut() {
        oc.write(eid, new_ord);
    }
    if let (Some(ltc), Some(c)) = (last_ts_col.as_mut(), ttl_entry) {
        let prev_ts = ltc.get(eid);
        if prev_ts != row_event_ts {
            c.ts_set.remove(&(prev_ts, eid));
            ltc.write(eid, row_event_ts);
            c.ts_set.insert((row_event_ts, eid));
        }
    }
}

/// Evicts all active PK slots with `last_ts <= watermark_ts - ttl` in deterministic ascending
/// `(last_ts, eid)` order, retiring slots back into `FreeListBitmap` without emitting `-1` rows.
#[allow(clippy::too_many_arguments)]
pub(crate) fn evict_expired_pk_slots(
    entry: &mut CachedPkTtl,
    state: &mut VNodeState,
    ttl: i64,
    watermark_ts: i64,
    has_order_col: bool,
    active_col: &mut VNodePagedColumn<i64>,
    hash_col: &mut VNodePagedColumn<i64>,
    val_blob_col: &mut VNodeBlobColumn,
    row_blob_col: &mut VNodeBlobColumn,
    order_col: &mut Option<VNodePagedColumn<i64>>,
    last_ts_col: &mut VNodePagedColumn<i64>,
) -> usize {
    if watermark_ts == i64::MIN || ttl < 0 {
        return 0;
    }
    let cutoff = watermark_ts.saturating_sub(ttl);
    let expired: Vec<(i64, u32)> = entry.ts_set.range(..=(cutoff, u32::MAX)).copied().collect();
    if expired.is_empty() {
        return 0;
    }
    for (ts, eid) in &expired {
        entry.ts_set.remove(&(*ts, *eid));
        active_col.reset_slot(*eid);
        hash_col.reset_slot(*eid);
        val_blob_col.reset_slot(*eid);
        row_blob_col.reset_slot(*eid);
        if has_order_col {
            if let Some(ref mut oc) = order_col {
                oc.reset_slot(*eid);
            }
        }
        last_ts_col.reset_slot(*eid);
        state.index.retire_entity(*eid);
    }
    expired.len()
}

/// Extracts a deterministic total-ordered `i64` key from `order_by_column` (`Int64`, `Int32`,
/// `Timestamp`, `Date32`, or `Float64` IEEE-754 order-preserving bits).
pub(crate) fn extract_order_keys_i64(
    payload: &RecordBatch,
    col_name: &str,
) -> Result<Vec<Option<i64>>, CoreError> {
    let idx = payload
        .schema()
        .index_of(col_name)
        .map_err(|_| CoreError::ColumnNotFound(col_name.to_string()))?;
    let col = payload.column(idx);
    let rows = payload.num_rows();
    let mut out = Vec::with_capacity(rows);
    match col.data_type() {
        DataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().expect("i64");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| a.value(r)));
            }
        }
        DataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().expect("i32");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| i64::from(a.value(r))));
            }
        }
        DataType::Date32 => {
            let a = col.as_any().downcast_ref::<Date32Array>().expect("date32");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| i64::from(a.value(r))));
            }
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, _) => {
            let a = col.as_any().downcast_ref::<TimestampMicrosecondArray>().expect("ts_us");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| a.value(r)));
            }
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, _) => {
            let a = col.as_any().downcast_ref::<TimestampMillisecondArray>().expect("ts_ms");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| a.value(r)));
            }
        }
        DataType::Timestamp(arrow_schema::TimeUnit::Second, _) => {
            let a = col.as_any().downcast_ref::<TimestampSecondArray>().expect("ts_s");
            for r in 0..rows {
                out.push(a.is_valid(r).then(|| a.value(r)));
            }
        }
        DataType::Float64 => {
            let a = col.as_any().downcast_ref::<Float64Array>().expect("f64");
            for r in 0..rows {
                if a.is_valid(r) && a.value(r).is_finite() {
                    let bits = a.value(r).to_bits() as i64;
                    let ordered = if bits < 0 { bits ^ i64::MAX } else { bits };
                    out.push(Some(ordered));
                } else {
                    out.push(None);
                }
            }
        }
        other => {
            return Err(CoreError::TypeMismatch {
                column: col_name.to_string(),
                expected: "Int64|Int32|Date32|Timestamp|Float64",
                actual: format!("{other:?}"),
            });
        }
    }
    Ok(out)
}

/// Validates [`PkDeduplicateUpsertConfig`] invariants at construction time.
pub(crate) fn validate_pk_dedup_config(config: &PkDeduplicateUpsertConfig) -> Result<(), PlanError> {
    if config.key_columns.is_empty() {
        return Err(PlanError::ExprEval(
            "pk_deduplicate_upsert requires at least one key column".to_string(),
        ));
    }
    let mut seen = BTreeSet::new();
    for col in &config.key_columns {
        if col.trim().is_empty() {
            return Err(PlanError::ExprEval(
                "pk_deduplicate_upsert key column name must be non-empty".to_string(),
            ));
        }
        if !seen.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!(
                "duplicate pk_deduplicate_upsert key column '{col}'"
            )));
        }
    }
    let mut seen_vals = BTreeSet::new();
    for col in &config.value_columns {
        if col.trim().is_empty() || !seen_vals.insert(col.as_str()) {
            return Err(PlanError::ExprEval(format!(
                "invalid or duplicate pk_deduplicate_upsert value column '{col}'"
            )));
        }
    }
    if config.weight_column.as_deref().is_some_and(|c| c.trim().is_empty()) {
        return Err(PlanError::ExprEval(
            "pk_deduplicate_upsert weight_column must be non-empty".to_string(),
        ));
    }
    if config.order_by_column.as_deref().is_some_and(|c| c.trim().is_empty()) {
        return Err(PlanError::ExprEval(
            "pk_deduplicate_upsert order_by_column must be non-empty".into(),
        ));
    }
    if config.state_ttl.is_some_and(|t| t < 0) {
        return Err(PlanError::ExprEval(
            "pk_deduplicate_upsert state_ttl must be >= 0".into(),
        ));
    }
    Ok(())
}

/// Builds the structural state schema signature for startup upgrade preflight.
pub(crate) fn pk_dedup_state_signature(cfg: &PkDeduplicateUpsertConfig) -> OperatorStateSchema {
    let mut state_cols = vec![
        "__pk_dedup_active:I64".to_string(),
        "__pk_dedup_hash:I64".to_string(),
        "__pk_dedup_val_blob:Blob".to_string(),
        "__row_blob:Blob".to_string(),
    ];
    if cfg.order_by_column.is_some() {
        state_cols.push("__pk_dedup_order_key:I64".to_string());
    }
    if cfg.state_ttl.is_some() {
        state_cols.push("__pk_dedup_last_ts:I64".to_string());
    }
    let structural = format!(
        "pk_dedup_v2|{:?}|{:?}|{}",
        cfg.value_columns, cfg.order_by_column, cfg.order_desc
    );
    OperatorStateSchema {
        slot_id: 0,
        operator_kind: "pk_deduplicate_upsert".to_string(),
        key_columns: cfg.key_columns.clone(),
        state_columns: state_cols,
        config_compat_hash: deterministic_hash64(structural.as_bytes()),
    }
}
