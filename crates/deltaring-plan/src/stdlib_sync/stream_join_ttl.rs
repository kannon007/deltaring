//! DBSP `LEFT JOIN` distinct-PK `SIDE_RCNT` algebra, watermark-driven deterministic State TTL,
//! and upgrade-preflight state schema signature for [`StreamJoinCartridge`].
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::collections::BTreeMap;

use deltaring_core::{deterministic_hash64, CoreError};
use deltaring_ring::OperatorStateSchema;
use deltaring_state::{StateStore, VNodeState};
use serde::{Deserialize, Serialize};

use crate::stdlib_sync::stream_join::StreamJoinConfig;
use crate::stdlib_sync::stream_join_cache::{
    overlay_get, overlay_visit_prefix_paged, EmitAcc, LocalModeBOverlay,
};
use crate::stdlib_sync::stream_join_codec::{
    encode_join_prefix, unpack_weighted_row, SIDE_LEFT, SIDE_RIGHT,
};

pub(crate) const SIDE_RCNT: u8 = 0x03;
pub(crate) const SIDE_TTL_IDX: u8 = 0x04;
pub(crate) const SIDE_TS: u8 = 0x05;
const TTL_SCAN_PAGE_ITEMS: usize = 256;
const TTL_SCAN_PAGE_BYTES: usize = 2 * 1024 * 1024;

/// Join semantics for [`StreamJoinCartridge`].
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamJoinType {
    #[default]
    Inner,
    Left,
}

#[inline]
fn encode_ts_order_preserving(ts: i64) -> [u8; 8] {
    ((ts as u64) ^ (1u64 << 63)).to_be_bytes()
}

#[inline]
fn decode_ts_order_preserving(bytes: &[u8]) -> Option<i64> {
    let arr: [u8; 8] = bytes.get(..8)?.try_into().ok()?;
    Some((u64::from_be_bytes(arr) ^ (1u64 << 63)) as i64)
}

#[inline]
fn encode_ttl_idx_key(ts: i64, primary_row_key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(9 + primary_row_key.len());
    k.push(SIDE_TTL_IDX);
    k.extend_from_slice(&encode_ts_order_preserving(ts));
    k.extend_from_slice(primary_row_key);
    k
}

#[inline]
fn encode_ts_meta_key(primary_row_key: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + primary_row_key.len());
    k.push(SIDE_TS);
    k.extend_from_slice(primary_row_key);
    k
}

pub(crate) fn read_rcnt(
    overlay: &LocalModeBOverlay,
    store: &dyn StateStore,
    vnode: u16,
    slot: u16,
    join_key: &[u8],
    rcnt_key_buf: &mut Vec<u8>,
) -> Result<u64, CoreError> {
    encode_join_prefix(SIDE_RCNT, join_key, rcnt_key_buf);
    match overlay_get(overlay, store, vnode, slot, rcnt_key_buf)? {
        Some(raw) if raw.len() == 8 => Ok(u64::from_le_bytes(raw.try_into().expect("8B"))),
        Some(_) => Err(CoreError::StateStore("corrupt stream_join SIDE_RCNT entry".into())),
        None => Ok(0),
    }
}

pub(crate) fn write_rcnt(overlay: &mut LocalModeBOverlay, rcnt_key: &[u8], count: u64) {
    if count == 0 {
        overlay.insert(rcnt_key.to_vec(), None);
    } else {
        overlay.insert(rcnt_key.to_vec(), Some(count.to_le_bytes().to_vec()));
    }
}

/// Updates distinct-PK `SIDE_RCNT` for a right-side PK weight transition and returns `(old_rcnt, new_rcnt)`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn update_right_distinct_rcnt(
    overlay: &mut LocalModeBOverlay,
    store: &dyn StateStore,
    vnode: u16,
    slot: u16,
    join_key: &[u8],
    old_w: i64,
    new_w: i64,
    rcnt_key_buf: &mut Vec<u8>,
) -> Result<(u64, u64), CoreError> {
    let old_rcnt = read_rcnt(overlay, store, vnode, slot, join_key, rcnt_key_buf)?;
    let was_live = old_w > 0;
    let is_live = new_w > 0;
    let new_rcnt = match (was_live, is_live) {
        (false, true) => old_rcnt.saturating_add(1),
        (true, false) => old_rcnt.saturating_sub(1),
        _ => old_rcnt,
    };
    if new_rcnt != old_rcnt {
        write_rcnt(overlay, rcnt_key_buf, new_rcnt);
    }
    Ok((old_rcnt, new_rcnt))
}

/// Maintains secondary TTL index (`SIDE_TS` + `SIDE_TTL_IDX`) inside `overlay` when `state_ttl` is set.
pub(crate) fn stage_ttl_index_mutation(
    overlay: &mut LocalModeBOverlay,
    store: &dyn StateStore,
    vnode: u16,
    slot: u16,
    primary_row_key: &[u8],
    new_w: i64,
    event_ts: i64,
) -> Result<(), CoreError> {
    let ts_key = encode_ts_meta_key(primary_row_key);
    let prev_ts = overlay_get(overlay, store, vnode, slot, &ts_key)?
        .and_then(|b| b.try_into().ok().map(i64::from_le_bytes));
    if let Some(old_ts) = prev_ts {
        if new_w == 0 || old_ts != event_ts {
            overlay.insert(encode_ttl_idx_key(old_ts, primary_row_key), None);
        }
    }
    if new_w == 0 {
        overlay.insert(ts_key, None);
    } else if prev_ts != Some(event_ts) {
        overlay.insert(ts_key, Some(event_ts.to_le_bytes().to_vec()));
        overlay.insert(encode_ttl_idx_key(event_ts, primary_row_key), Some(Vec::new()));
    }
    Ok(())
}

/// Executes exact DBSP `LEFT JOIN` probe & emission for one valid input row (`w_in != 0`),
/// returning exact emitted row count `E` for universal 5-term Iron Ledger conservation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn probe_left_join_row(
    overlay: &LocalModeBOverlay,
    store: &dyn StateStore,
    vnode: u16,
    slot: u16,
    is_right: bool,
    opp_may_exist: bool,
    join_key: &[u8],
    own_sid: u32,
    own_row_bytes: &[u8],
    w_in: i32,
    rcnt_transition: (u64, u64),
    opp_prefix_buf: &mut Vec<u8>,
    acc: &mut EmitAcc,
) -> Result<u64, CoreError> {
    let mut emitted = 0u64;
    if !is_right {
        let cur_rcnt = rcnt_transition.1;
        if cur_rcnt == 0 {
            acc.push_left_only(own_sid, own_row_bytes, w_in)?;
            return Ok(1);
        }
        if opp_may_exist {
            encode_join_prefix(SIDE_RIGHT, join_key, opp_prefix_buf);
            overlay_visit_prefix_paged(overlay, store, vnode, slot, opp_prefix_buf, |_, raw_opp| {
                let (w_opp, opp_sid, opp_bytes) = unpack_weighted_row(raw_opp)?;
                if w_opp <= 0 {
                    return Ok(());
                }
                let out_w = i64::from(w_in)
                    .saturating_mul(w_opp)
                    .clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32;
                if out_w != 0 {
                    acc.push_match(own_sid, own_row_bytes, opp_sid, opp_bytes, out_w)?;
                    emitted += 1;
                }
                Ok(())
            })?;
        }
        if emitted == 0 {
            acc.push_left_only(own_sid, own_row_bytes, w_in)?;
            emitted = 1;
        }
        return Ok(emitted);
    }

    let (old_rcnt, new_rcnt) = rcnt_transition;
    if !opp_may_exist || (old_rcnt == 0 && new_rcnt == 0) {
        return Ok(0);
    }
    encode_join_prefix(SIDE_LEFT, join_key, opp_prefix_buf);
    overlay_visit_prefix_paged(overlay, store, vnode, slot, opp_prefix_buf, |_, raw_opp| {
        let (w_l, l_sid, l_bytes) = unpack_weighted_row(raw_opp)?;
        if w_l == 0 {
            return Ok(());
        }
        let wl_i32 = w_l.clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32;
        let out_w = i64::from(w_in)
            .saturating_mul(w_l)
            .clamp(i64::from(i32::MIN), i64::from(i32::MAX)) as i32;
        if old_rcnt == 0 && new_rcnt > 0 {
            acc.push_left_only(l_sid, l_bytes, wl_i32.saturating_neg())?;
            emitted += 1;
            if out_w != 0 {
                acc.push_match(l_sid, l_bytes, own_sid, own_row_bytes, out_w)?;
                emitted += 1;
            }
        } else if old_rcnt > 0 && new_rcnt == 0 {
            if out_w != 0 {
                acc.push_match(l_sid, l_bytes, own_sid, own_row_bytes, out_w)?;
                emitted += 1;
            }
            acc.push_left_only(l_sid, l_bytes, wl_i32)?;
            emitted += 1;
        } else if out_w != 0 {
            acc.push_match(l_sid, l_bytes, own_sid, own_row_bytes, out_w)?;
            emitted += 1;
        }
        Ok(())
    })?;
    Ok(emitted)
}

/// Silently evicts expired Mode-B join rows with `ts <= watermark_ts - ttl` in bounded pages,
/// decrementing `SIDE_RCNT` whenever a live right PK is evicted under `StreamJoinType::Left`.
pub(crate) fn evict_expired_stream_join_ttl(
    state: &mut VNodeState,
    join_type: StreamJoinType,
    ttl: i64,
    watermark_ts: i64,
) -> Result<usize, CoreError> {
    if watermark_ts == i64::MIN || ttl < 0 {
        return Ok(0);
    }
    let Some(store) = state.mode_b() else {
        return Ok(0);
    };
    let cutoff = watermark_ts.saturating_sub(ttl);
    let (vnode, slot) = (state.vnode_id, state.slot_id);
    let prefix = [SIDE_TTL_IDX];
    let mut overlay: LocalModeBOverlay = BTreeMap::new();
    let mut rcnt_key_buf = Vec::with_capacity(64);
    let mut cursor: Option<Vec<u8>> = None;
    let mut evicted = 0usize;

    'scan: loop {
        let page = store.scan_prefix_page(
            vnode,
            slot,
            &prefix,
            cursor.as_deref(),
            TTL_SCAN_PAGE_ITEMS,
            TTL_SCAN_PAGE_BYTES,
        )?;
        for (ttl_key, _) in &page.items {
            if ttl_key.len() < 10 {
                continue;
            }
            let Some(entry_ts) = decode_ts_order_preserving(&ttl_key[1..9]) else {
                continue;
            };
            if entry_ts > cutoff {
                break 'scan;
            }
            let primary_key = &ttl_key[9..];
            if join_type == StreamJoinType::Left && primary_key.first() == Some(&SIDE_RIGHT) {
                if let Some(raw) = overlay_get(&overlay, store.as_ref(), vnode, slot, primary_key)? {
                    let (w_stored, _, _) = unpack_weighted_row(&raw)?;
                    if w_stored > 0 && primary_key.len() >= 5 {
                        let klen = u32::from_be_bytes([
                            primary_key[1],
                            primary_key[2],
                            primary_key[3],
                            primary_key[4],
                        ]) as usize;
                        if let Some(jk) = primary_key.get(5..5 + klen) {
                            let cur = read_rcnt(
                                &overlay,
                                store.as_ref(),
                                vnode,
                                slot,
                                jk,
                                &mut rcnt_key_buf,
                            )?;
                            write_rcnt(&mut overlay, &rcnt_key_buf, cur.saturating_sub(1));
                        }
                    }
                }
            }
            overlay.insert(primary_key.to_vec(), None);
            overlay.insert(encode_ts_meta_key(primary_key), None);
            overlay.insert(ttl_key.clone(), None);
            evicted += 1;
        }
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }

    if !overlay.is_empty() {
        let muts: Vec<(&[u8], Option<&[u8]>)> =
            overlay.iter().map(|(k, v)| (k.as_slice(), v.as_deref())).collect();
        store.write_batch(vnode, slot, &muts)?;
    }
    Ok(evicted)
}

/// Builds the structural state schema signature for startup upgrade preflight.
pub(crate) fn stream_join_state_signature(cfg: &StreamJoinConfig) -> OperatorStateSchema {
    let mut state_cols = vec![
        "__sj_bloom_l:Blob".to_string(),
        "__sj_bloom_r:Blob".to_string(),
        "__sj_left_schema:Blob".to_string(),
        "__sj_right_val_schema:Blob".to_string(),
    ];
    if cfg.join_type == StreamJoinType::Left {
        state_cols.push("__sj_side_rcnt:ModeB".to_string());
    }
    if cfg.state_ttl.is_some() {
        state_cols.push("__sj_ttl_idx:ModeB".to_string());
    }
    let structural_repr = format!(
        "stream_join|{:?}|{:?}|{:?}|{:?}|{}",
        cfg.join_type, cfg.left_pk_columns, cfg.right_pk_columns, cfg.right_value_columns, cfg.output_prefix
    );
    OperatorStateSchema {
        slot_id: 0,
        operator_kind: "stream_join".to_string(),
        key_columns: cfg.key_columns.clone(),
        state_columns: state_cols,
        config_compat_hash: deterministic_hash64(structural_repr.as_bytes()),
    }
}
