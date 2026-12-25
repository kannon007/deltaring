//! C1 Hot-Repair Fingerprint & `KeyTracked` Fjall Synchronization
//! (`deltaring-connector::runner::reconcile_fp_sync`).
//!
//! Strictly `#![forbid(unsafe_code)]`.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema};
use deltaring_core::deterministic_hash64;
use deltaring_state::{write_file_atomic, FjallStateStore, StateStore};

use crate::fingerprint::{
    encode_tracked_key, with_store_commit_lock, FINGERPRINT_OPERATOR_ID, MAX_FINGERPRINT_BUCKETS,
};
use crate::job::JobSpec;
use crate::model::{ConnectorError, TableId, TableSpec};
use crate::runner::checkpoint_store::{FsSyncCheckpointStore, SyncCheckpointStore};
use crate::runner::fingerprint_delta::fingerprint_bucket_delta_path;
use crate::runner::fingerprint_io::{
    encode_fingerprint_file, fingerprint_file_path, reconcile_staged_fingerprint_file, FP_MAGIC,
};
use crate::runner::reconcile::ReconcileReport;
use crate::runner::recover::clear_table_fingerprint_files;

const KEY_SYNC_PAGE_ITEMS: usize = 1024;
const KEY_SYNC_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// Checks BEFORE repair commits whether `fingerprints/t{ord}.bin` is epoch- and bucket-aligned
/// with the persisted checkpoint so we know whether non-drifted Fjall vnodes are valid.
pub(crate) fn is_prior_fingerprint_aligned(
    spec: &JobSpec,
    ckpt_store: &FsSyncCheckpointStore,
    key_store: Option<&dyn StateStore>,
    target_tbl: &TableId,
    table_ord: u32,
    vnode_count: u32,
) -> Result<bool, ConnectorError> {
    if !spec.reconcile.track_fingerprints || vnode_count != spec.reconcile.vnode_buckets {
        return Ok(false);
    }
    let prior_ep = ckpt_store
        .load()?
        .and_then(|c| c.table_epochs.get(&target_tbl.canonical_key()).copied())
        .unwrap_or(0);
    if prior_ep == 0 {
        return Ok(false);
    }
    Ok(reconcile_staged_fingerprint_file(
        &spec.state.checkpoint_dir,
        table_ord,
        prior_ep,
        key_store,
    )?
    .is_some_and(|f| f.table_epoch == prior_ep && f.vnode_count == vnode_count))
}

/// Synchronizes repaired/deleted per-PK hashes in Fjall (`FINGERPRINT_OPERATOR_ID`),
/// `fingerprints/t{ord}.bin`, and numeric checksums after a clean hot repair.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sync_repaired_table_fingerprints(
    spec: &JobSpec,
    ckpt_store: &mut FsSyncCheckpointStore,
    key_store: Option<&dyn StateStore>,
    target_tbl: &TableId,
    table_ord: u32,
    vnode_count: u32,
    prior_fp_aligned: bool,
    drifted_vnodes: &[u16],
    repaired_pk_hashes: &BTreeMap<Vec<u8>, u64>,
    post_src_buckets: &[u64],
    post_src_checksums: &BTreeMap<String, i128>,
) -> Result<(), ConnectorError> {
    let Some(mut ck) = ckpt_store.load()? else {
        return Ok(());
    };
    let tbl_key = target_tbl.canonical_key();
    let fp_path = fingerprint_file_path(&spec.state.checkpoint_dir, table_ord);

    let mut fp_updated = false;
    if let Some(&cur_ep) = ck.table_epochs.get(&tbl_key) {
        if spec.reconcile.key_tracked_fingerprints {
            if let (true, Some(store)) = (prior_fp_aligned, key_store) {
                sync_key_tracked_vnodes(
                    store,
                    table_ord,
                    vnode_count,
                    drifted_vnodes,
                    repaired_pk_hashes,
                )?;
                let encoded = encode_fingerprint_file(cur_ep, post_src_buckets)?;
                write_file_atomic(&fp_path, &encoded)?;
                let _ = fs::remove_file(fingerprint_bucket_delta_path(&spec.state.checkpoint_dir, table_ord));
                fp_updated = true;
            } else {
                // Avoid leaving a repaired t{ord}.bin backed by stale/missing Fjall PK hashes.
                clear_table_fingerprint_files(&spec.state.checkpoint_dir, table_ord);
                if let Some(store) = key_store {
                    purge_table_fingerprint_keys(store, table_ord, vnode_count.max(spec.reconcile.vnode_buckets))?;
                }
            }
        } else if vnode_count == spec.reconcile.vnode_buckets {
            let encoded = encode_fingerprint_file(cur_ep, post_src_buckets)?;
            write_file_atomic(&fp_path, &encoded)?;
            let _ = fs::remove_file(fingerprint_bucket_delta_path(&spec.state.checkpoint_dir, table_ord));
            fp_updated = true;
        } else {
            clear_table_fingerprint_files(&spec.state.checkpoint_dir, table_ord);
            if let Some(store) = key_store {
                purge_table_fingerprint_keys(store, table_ord, vnode_count.max(spec.reconcile.vnode_buckets))?;
            }
        }
    }
    if fp_updated && !post_src_checksums.is_empty() {
        ck.table_numeric_checksums.insert(tbl_key, post_src_checksums.clone());
        ckpt_store.save(&ck)?;
    } else if ck.table_numeric_checksums.remove(&tbl_key).is_some() {
        ckpt_store.save(&ck)?;
    }
    Ok(())
}

/// Removes stale persisted `table_numeric_checksums` for `target_tbl` from `sync_manifest.json`.
pub(crate) fn clear_table_numeric_checksums(
    ckpt_store: &mut FsSyncCheckpointStore,
    target_tbl: &TableId,
) -> Result<(), ConnectorError> {
    let Some(mut ck) = ckpt_store.load()? else {
        return Ok(());
    };
    if ck.table_numeric_checksums.remove(&target_tbl.canonical_key()).is_some() {
        ckpt_store.save(&ck)?;
    }
    Ok(())
}

fn sync_key_tracked_vnodes(
    store: &dyn StateStore,
    table_ord: u32,
    vnode_count: u32,
    drifted_vnodes: &[u16],
    repaired_pk_hashes: &BTreeMap<Vec<u8>, u64>,
) -> Result<(), ConnectorError> {
    let prefix = table_ord.to_be_bytes();
    let mut by_vnode: BTreeMap<u16, Vec<(&[u8], u64)>> = BTreeMap::new();
    for (pk, &row_hash) in repaired_pk_hashes {
        let vnode = (deterministic_hash64(pk) % u64::from(vnode_count)) as u16;
        by_vnode.entry(vnode).or_default().push((pk.as_slice(), row_hash));
    }

    with_store_commit_lock(store, || -> Result<(), ConnectorError> {
        let mut wrote = false;
        for &vnode in drifted_vnodes {
            let mut cursor: Option<Vec<u8>> = None;
            let mut stale_keys: Vec<Vec<u8>> = Vec::new();
            loop {
                let page = store.scan_prefix_page(
                    vnode,
                    FINGERPRINT_OPERATOR_ID,
                    &prefix,
                    cursor.as_deref(),
                    KEY_SYNC_PAGE_ITEMS,
                    KEY_SYNC_PAGE_BYTES,
                )?;
                for (phys_k, _) in page.items {
                    if let Some(pk) = phys_k.strip_prefix(&prefix) {
                        if !repaired_pk_hashes.contains_key(pk) {
                            stale_keys.push(phys_k);
                        }
                    }
                }
                cursor = page.next_cursor;
                if cursor.is_none() {
                    break;
                }
            }
            for chunk in stale_keys.chunks(KEY_SYNC_PAGE_ITEMS) {
                let batch: Vec<(&[u8], Option<&[u8]>)> =
                    chunk.iter().map(|k| (k.as_slice(), None)).collect();
                store.write_batch(vnode, FINGERPRINT_OPERATOR_ID, &batch)?;
                wrote = true;
            }
            if let Some(entries) = by_vnode.get(&vnode) {
                for chunk in entries.chunks(KEY_SYNC_PAGE_ITEMS) {
                    let encoded: Vec<(Vec<u8>, [u8; 8])> = chunk
                        .iter()
                        .map(|(pk, h)| (encode_tracked_key(Some(table_ord), pk), h.to_le_bytes()))
                        .collect();
                    let batch: Vec<(&[u8], Option<&[u8]>)> = encoded
                        .iter()
                        .map(|(k, v)| (k.as_slice(), Some(v.as_slice())))
                        .collect();
                    store.write_batch(vnode, FINGERPRINT_OPERATOR_ID, &batch)?;
                    wrote = true;
                }
            }
        }
        if wrote {
            let next_ep = store.committed_epoch()?.saturating_add(1);
            store.commit_epoch(next_ep)?;
            store.flush_durable()?;
        }
        Ok(())
    })
}

/// Purges all `KeyTracked` per-PK hashes for `table_ord` under [`FINGERPRINT_OPERATOR_ID`]
/// across `0..vnode_count` without touching sibling tables.
pub fn purge_table_fingerprint_keys(
    store: &dyn StateStore,
    table_ord: u32,
    vnode_count: u32,
) -> Result<usize, ConnectorError> {
    let prefix = table_ord.to_be_bytes();
    let limit = vnode_count.clamp(1, MAX_FINGERPRINT_BUCKETS);
    let mut to_delete: Vec<(u16, Vec<Vec<u8>>)> = Vec::new();
    let mut total = 0usize;
    for v in 0..limit {
        let vnode = v as u16;
        let mut cursor: Option<Vec<u8>> = None;
        let mut keys = Vec::new();
        loop {
            let page = store.scan_prefix_page(
                vnode,
                FINGERPRINT_OPERATOR_ID,
                &prefix,
                cursor.as_deref(),
                KEY_SYNC_PAGE_ITEMS,
                KEY_SYNC_PAGE_BYTES,
            )?;
            for (phys_k, _) in page.items {
                keys.push(phys_k);
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        if !keys.is_empty() {
            total = total.saturating_add(keys.len());
            to_delete.push((vnode, keys));
        }
    }
    if to_delete.is_empty() {
        return Ok(0);
    }
    with_store_commit_lock(store, || -> Result<(), ConnectorError> {
        for (vnode, keys) in &to_delete {
            for chunk in keys.chunks(KEY_SYNC_PAGE_ITEMS) {
                let batch: Vec<(&[u8], Option<&[u8]>)> =
                    chunk.iter().map(|k| (k.as_slice(), None)).collect();
                store.write_batch(*vnode, FINGERPRINT_OPERATOR_ID, &batch)?;
            }
        }
        let next_ep = store.committed_epoch()?.saturating_add(1);
        store.commit_epoch(next_ep)?;
        store.flush_durable()?;
        Ok(())
    })?;
    Ok(total)
}

/// Deletes `fingerprints/t{ord}.*` AND purges all `table_ord` keys from Fjall
/// [`FINGERPRINT_OPERATOR_ID`] (opening `<checkpoint_dir>/fjall` only if `key_store` is `None`
/// and the directory exists) so stale per-PK hashes never poison subsequent epochs.
pub fn invalidate_table_fingerprint_state(
    checkpoint_dir: &Path,
    table_ord: u32,
    vnode_buckets: u32,
    key_store: Option<&dyn StateStore>,
) -> Result<(), ConnectorError> {
    let existing_vnodes = fs::read(fingerprint_file_path(checkpoint_dir, table_ord))
        .ok()
        .filter(|b| b.len() >= 16 && b[0..4] == FP_MAGIC)
        .map(|b| u32::from_le_bytes(b[12..16].try_into().expect("4B")))
        .unwrap_or(0);
    let purge_vnodes = vnode_buckets.max(existing_vnodes).clamp(1, MAX_FINGERPRINT_BUCKETS);
    clear_table_fingerprint_files(checkpoint_dir, table_ord);
    if let Some(store) = key_store {
        let _ = purge_table_fingerprint_keys(store, table_ord, purge_vnodes)?;
    } else {
        let fjall_dir = checkpoint_dir.join("fjall");
        if fjall_dir.exists() {
            let store = FjallStateStore::open(&fjall_dir, 8 * 1024 * 1024)?;
            let _ = purge_table_fingerprint_keys(&store, table_ord, purge_vnodes)?;
        }
    }
    Ok(())
}

/// Filters numeric checksum map case-insensitively to `cols` (when non-empty).
pub(crate) fn filter_checksums(
    sums: &BTreeMap<String, i128>,
    cols: &[String],
) -> BTreeMap<String, i128> {
    if cols.is_empty() {
        return sums.clone();
    }
    sums.iter()
        .filter(|(k, _)| cols.iter().any(|c| c.eq_ignore_ascii_case(k)))
        .map(|(k, &v)| (k.clone(), v))
        .collect()
}

/// Builds the column list to scan on post-repair source verification so both configured
/// `spec_cols` (for durable checkpoint persistence) and CLI `requested_cols` are computed in 1 pass.
pub(crate) fn merge_checksum_scan_cols(
    spec_cols: &[String],
    requested_cols: &[String],
) -> Vec<String> {
    if spec_cols.is_empty() || requested_cols.is_empty() {
        return Vec::new();
    }
    let mut out = spec_cols.to_vec();
    for c in requested_cols {
        if !out.iter().any(|u| u.eq_ignore_ascii_case(c)) {
            out.push(c.clone());
        }
    }
    out
}

/// Builds a PK lookup [`RecordBatch`] using exact native/sink PK field casing.
pub(crate) fn build_pk_batch(
    pk_names: &[String],
    fallback: &[String],
    arrays: &[ArrayRef],
) -> Result<RecordBatch, ConnectorError> {
    let names = if pk_names.len() == arrays.len() { pk_names } else { fallback };
    let fields: Vec<Field> = names
        .iter()
        .zip(arrays.iter())
        .map(|(name, arr)| Field::new(name, arr.data_type().clone(), true))
        .collect();
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays.to_vec())?)
}

/// Zero-copy rebinds a canonicalized (lowercased) [`RecordBatch`]'s field names back to the exact
/// column casing of `sink_spec` before committing to case-sensitive sinks.
pub(crate) fn rebind_batch_to_sink_names(
    rb: RecordBatch,
    sink_spec: &TableSpec,
) -> Result<RecordBatch, ConnectorError> {
    let src_schema = rb.schema();
    let fields: Vec<Field> = src_schema
        .fields()
        .iter()
        .map(|f| {
            let name = sink_spec
                .schema
                .fields()
                .iter()
                .find(|sf| sf.name() == f.name())
                .or_else(|| {
                    sink_spec
                        .schema
                        .fields()
                        .iter()
                        .find(|sf| sf.name().eq_ignore_ascii_case(f.name()))
                })
                .map_or_else(|| f.name().clone(), |sf| sf.name().clone());
            Field::new(name, f.data_type().clone(), f.is_nullable())
                .with_metadata(f.metadata().clone())
        })
        .collect();
    let rebound = Arc::new(Schema::new_with_metadata(fields, src_schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(rb.num_rows()));
    Ok(RecordBatch::try_new_with_options(rebound, rb.columns().to_vec(), &opts)?)
}

/// Renders a [`ReconcileReport`] as an auditable CSV reconciliation sheet.
pub fn render_reconcile_csv(report: &ReconcileReport) -> String {
    let mut out = String::from(
        "table,target_table,mode,status,source_rows,sink_rows,vnode_count,drifted_vnode_count,drifted_vnodes,checksum_diffs,repaired_upserts,repaired_deletes\n",
    );
    for t in &report.tables {
        let status = if t.matched { "MATCHED" } else { "DRIFTED" };
        let sr = t.source_rows.map_or_else(|| "checkpoint".into(), |v| v.to_string());
        let drifted_str = t.drifted_vnodes.iter().map(u16::to_string).collect::<Vec<_>>().join(";");
        let csum_str = t.column_checksums.iter().filter(|c| c.diff_scaled_1e6 != 0)
            .map(|c| format!("{}={}", c.column, c.diff_scaled_1e6)).collect::<Vec<_>>().join(";");
        let (up, del) = t.repair.as_ref().map_or((0, 0), |r| (r.upserts_applied, r.deletes_applied));
        out.push_str(&format!(
            "\"{}\",\"{}\",{},{},{},{},{},{},\"{}\",\"{}\",{},{}\n",
            t.source_table.replace('"', "\"\""), t.target_table.replace('"', "\"\""),
            t.mode_used, status, sr, t.sink_rows, t.vnode_count, t.drifted_vnodes.len(),
            drifted_str, csum_str, up, del,
        ));
    }
    out
}
