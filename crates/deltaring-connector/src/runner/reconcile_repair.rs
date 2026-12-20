//! C1 Single-VNode Hot Repair (`deltaring-connector::runner::reconcile_repair`).
//!
//! Surgical 1/65,536th-bucket repair without full-table reload:
//! 1. Fast path (when `KeyTracked` Fjall index exists): R1-bounded `scan_prefix_page(..., 1024, 4 MiB)`
//!    + optional `SplitReader::read_rows_by_pks` indexed lookup.
//! 2. Universal streaming bucket-filtered fallback (also handles externally inserted rogue sink rows!):
//!    drops `65,535/65,536` non-drifted rows in flight (`O(drifted_rows)` RAM), computes exact
//!    `Upsert` (`+1`) & `DeleteByKey` (`-1`) delta, commits via real `commit_changelog_epoch_with_hooks`,
//!    and re-verifies zero drifted buckets.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_buffer::ScalarBuffer;
use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_core::{
    deterministic_hash64, frame_flags, normalize_schema_to_views, normalize_to_views, DeltaBatch,
    FrameEnvelope,
};
use deltaring_state::StateStore;
use serde::Serialize;

use crate::fingerprint::FINGERPRINT_OPERATOR_ID;
use crate::fingerprint_canon::{canonical_fingerprint_type, canonicalize_hash_column};
use crate::job::JobSpec;
use crate::model::{
    ChangelogBatch, ConnectorError, ReadMode, RowKind, SyncPhase, TableId, TableSpec,
    TableSyncProgress, WriteMode,
};
use crate::runner::checkpoint_store::{
    FsSyncCheckpointStore, PersistedSyncCheckpoint, SyncCheckpointStore,
};
use crate::runner::coercion::align_batch_to_sink_spec;
use crate::runner::job_runner::JobConnectorHost;
use crate::runner::pipeline_runner::{
    align_sink_table_schema, commit_changelog_epoch_with_stage, SyncFaultHook, SyncRunnerConfig,
};
use crate::runner::reconcile::scan_table_buckets_and_checksums;
use crate::runner::reconcile_fp_sync::{
    build_pk_batch, clear_table_numeric_checksums, filter_checksums,
    invalidate_table_fingerprint_state, is_prior_fingerprint_aligned, merge_checksum_scan_cols,
    rebind_batch_to_sink_names, sync_repaired_table_fingerprints,
};
use crate::runner::ring_stage::BatchTransformStage;
use crate::source_api::{ManagedBatchSource, SourceMetadata, SplitEnumerator, SplitReader};

const KEY_SCAN_PAGE_ITEMS: usize = 1024;
const KEY_SCAN_PAGE_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RepairSummary {
    pub repaired_vnodes: Vec<u16>,
    pub upserts_applied: u64,
    pub deletes_applied: u64,
    pub used_indexed_fast_path: bool,
    pub post_repair_drifted_vnodes: Vec<u16>,
    pub post_repair_sink_rows: u64,
    #[serde(skip)]
    pub post_repair_source_checksums: BTreeMap<String, i128>,
    #[serde(skip)]
    pub post_repair_sink_checksums: BTreeMap<String, i128>,
}

struct BucketRowEntry { row_hash: u64, batch_idx: usize, row_idx: u32 }
struct BucketRowCollection { batches: Vec<RecordBatch>, by_pk: BTreeMap<Vec<u8>, BucketRowEntry> }

#[allow(clippy::too_many_arguments)]
pub(crate) fn repair_drifted_table(
    spec: &JobSpec, host: &mut dyn JobConnectorHost, source: &mut dyn ManagedBatchSource,
    sink_reader: &mut dyn ManagedBatchSource, ckpt_store: &mut FsSyncCheckpointStore,
    key_store: Option<&dyn StateStore>, src_native_spec: &TableSpec, eff_spec: &TableSpec,
    canon_spec: &TableSpec, target_tbl: &TableId, table_ord: u32, vnode_count: u32,
    drifted_vnodes: &[u16], checksum_cols: &[String],
    mut transform: Option<&mut (dyn BatchTransformStage + 'static)>,
) -> Result<RepairSummary, ConnectorError> {
    let drifted_set: HashSet<u16> = drifted_vnodes.iter().copied().collect();
    let pipeline_id = spec.resolved_pipeline_id();
    let mut sink = host.open_table_sink(&spec.sink, target_tbl, &eff_spec.pk_columns, pipeline_id)?;
    let cfg = SyncRunnerConfig {
        pipeline_id, table_ord, read_mode: ReadMode::FullSnapshot, write_mode: WriteMode::Upsert,
        split_target_rows: spec.limits.split_target_rows, drop_policy: spec.sink.drop_policy(),
        require_exact_once: spec.sink.require_exact_once(), low_fence: None, fault_hook: SyncFaultHook::None,
        source_table_id: None,
    };
    let (sink_spec, _) = align_sink_table_schema(source.capabilities(), eff_spec, &mut *sink, &cfg)?;
    let prior_fp_aligned = is_prior_fingerprint_aligned(
        spec, ckpt_store, key_store, target_tbl, table_ord, vnode_count,
    )?;
    let (mut total_upserts, mut total_deletes, mut used_fast) = (0u64, 0u64, false);

    // 1. Optional bounded per-page KeyTracked Fjall index fast path (`scan_prefix_page` + `read_rows_by_pks`),
    // applying any active transform (e.g. PII privacy masking) to `src_fast` before writing!
    if let Some(store) = key_store {
        let (u, d, ran) = run_key_tracked_fast_path(
            store, table_ord, drifted_vnodes, &drifted_set, vnode_count,
            source, sink_reader, &mut *sink, ckpt_store, src_native_spec,
            canon_spec, &sink_spec, &cfg, pipeline_id, transform.as_deref_mut(),
        )?;
        used_fast = ran;
        total_upserts += u;
        total_deletes += d;
    }

    // 2. Universal streaming bucket-filtered pass (re-open sink reader if Step 1 committed).
    let mut step2_fresh = if used_fast && (total_upserts + total_deletes > 0) {
        Some(host.open_sink_as_batch_source(&spec.sink, target_tbl, &eff_spec.pk_columns, pipeline_id)?)
    } else {
        None
    };
    let step2_reader = step2_fresh.as_deref_mut().unwrap_or(sink_reader);
    let src_coll = stream_drifted_bucket_rows(
        source, &src_native_spec.id, canon_spec, spec.limits.split_target_rows, vnode_count, &drifted_set, transform.as_deref_mut(),
    )?;
    let dst_coll = stream_drifted_bucket_rows(
        step2_reader, target_tbl, canon_spec, spec.limits.split_target_rows, vnode_count, &drifted_set, None,
    )?;
    let (u, d) = apply_bucket_delta(
        &src_coll, &dst_coll, canon_spec, &sink_spec, &mut *sink, ckpt_store, &cfg, pipeline_id,
    )?;
    total_upserts += u;
    total_deletes += d;

    // 3. Post-repair verification scan across both sides (re-open sink reader so Iceberg/DB sees new commit!).
    let mut fresh_sink_reader =
        host.open_sink_as_batch_source(&spec.sink, target_tbl, &eff_spec.pk_columns, pipeline_id)?;
    let post_src_scan_cols = merge_checksum_scan_cols(&spec.reconcile.checksum_columns, checksum_cols);
    let post_src = scan_table_buckets_and_checksums(
        source, &src_native_spec.id, canon_spec, spec.limits.split_target_rows, vnode_count, &post_src_scan_cols, transform, None,
    )?;
    let post_dst = scan_table_buckets_and_checksums(
        &mut *fresh_sink_reader, target_tbl, canon_spec, spec.limits.split_target_rows, vnode_count, checksum_cols, None, None,
    )?;
    let post_drifted: Vec<u16> = post_src.buckets.iter().zip(post_dst.buckets.iter()).enumerate()
        .filter_map(|(i, (a, b))| (a != b).then_some(i as u16)).collect();
    let persist_checksums = filter_checksums(&post_src.checksums, &spec.reconcile.checksum_columns);
    let report_src_checksums = filter_checksums(&post_src.checksums, checksum_cols);

    // Keep persisted `fingerprints/t{ord}.bin`, `KeyTracked` Fjall PK hashes, and numeric checksums aligned.
    if post_drifted.is_empty() && spec.reconcile.track_fingerprints {
        let repaired_pk_hashes: BTreeMap<Vec<u8>, u64> =
            src_coll.by_pk.iter().map(|(k, v)| (k.clone(), v.row_hash)).collect();
        sync_repaired_table_fingerprints(
            spec, ckpt_store, key_store, target_tbl, table_ord, vnode_count, prior_fp_aligned,
            drifted_vnodes, &repaired_pk_hashes, &post_src.buckets, &persist_checksums,
        )?;
    } else if total_upserts + total_deletes > 0 {
        if spec.reconcile.track_fingerprints {
            invalidate_table_fingerprint_state(
                &spec.state.checkpoint_dir, table_ord, vnode_count.max(spec.reconcile.vnode_buckets), key_store,
            )?;
        }
        clear_table_numeric_checksums(ckpt_store, target_tbl)?;
    }

    Ok(RepairSummary {
        repaired_vnodes: drifted_vnodes.to_vec(),
        upserts_applied: total_upserts,
        deletes_applied: total_deletes,
        used_indexed_fast_path: used_fast,
        post_repair_drifted_vnodes: post_drifted,
        post_repair_sink_rows: post_dst.row_count,
        post_repair_source_checksums: report_src_checksums,
        post_repair_sink_checksums: post_dst.checksums,
    })
}

/// R1-bounded per-page Fjall prefix scan (`scan_prefix_page`) applying `read_rows_by_pks`
/// and optional `BatchTransformStage` one page (`<= 1024` PKs / `<= 4 MiB`) at a time.
#[allow(clippy::too_many_arguments)]
fn run_key_tracked_fast_path(
    store: &dyn StateStore, table_ord: u32, drifted_vnodes: &[u16], drifted_set: &HashSet<u16>,
    vnode_count: u32, source: &mut dyn ManagedBatchSource, sink_reader: &mut dyn ManagedBatchSource,
    sink: &mut dyn crate::runner::ManagedTableSink, ckpt_store: &mut FsSyncCheckpointStore,
    src_native_spec: &TableSpec, canon_spec: &TableSpec, sink_spec: &TableSpec,
    cfg: &SyncRunnerConfig, pipeline_id: u32,
    mut transform: Option<&mut (dyn BatchTransformStage + 'static)>,
) -> Result<(u64, u64, bool), ConnectorError> {
    let mut dst_native_spec = sink_reader.table_spec(&sink_spec.id)?;
    dst_native_spec.pk_columns = canon_spec.pk_columns.iter().map(|k| {
        dst_native_spec.schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(k)).map_or_else(|| k.clone(), |f| f.name().clone())
    }).collect();
    let prefix = table_ord.to_be_bytes();
    let pk_fields: Vec<SortField> = canon_spec.pk_columns.iter().map(|k| {
        let idx = canon_spec.schema.index_of(k)?;
        Ok(SortField::new(canonical_fingerprint_type(canon_spec.schema.field(idx))))
    }).collect::<Result<_, ConnectorError>>()?;
    let conv = RowConverter::new(pk_fields)?;
    let (mut upserts, mut deletes, mut used_fast, mut ep) = (0u64, 0u64, false, 1u64);
    'vnodes: for &vnode in drifted_vnodes {
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = store.scan_prefix_page(
                vnode, FINGERPRINT_OPERATOR_ID, &prefix, cursor.as_deref(), KEY_SCAN_PAGE_ITEMS, KEY_SCAN_PAGE_BYTES,
            )?;
            let raw_keys: Vec<Vec<u8>> = page.items.into_iter()
                .filter_map(|(k, _)| k.strip_prefix(&prefix).map(|pk| pk.to_vec()))
                .collect();
            cursor = page.next_cursor;
            if !raw_keys.is_empty() {
                let parser = conv.parser();
                let rows: Vec<_> = raw_keys.iter().map(|b| parser.parse(b)).collect();
                let arrays = conv.convert_rows(rows)?;
                let src_pk_batch = build_pk_batch(&src_native_spec.pk_columns, &canon_spec.pk_columns, &arrays)?;
                let dst_pk_batch = build_pk_batch(&dst_native_spec.pk_columns, &canon_spec.pk_columns, &arrays)?;
                let (Some(src_raw), Some(dst_fast)) = (
                    source.read_rows_by_pks(src_native_spec, &src_pk_batch)?,
                    sink_reader.read_rows_by_pks(&dst_native_spec, &dst_pk_batch)?,
                ) else { break 'vnodes; };
                used_fast = true;
                let src_eff = if let Some(tr) = transform.as_deref_mut() {
                    let cbs: Vec<_> = src_raw.into_iter().map(ChangelogBatch::from_deltaring).collect();
                    let out = tr.transform_and_stage_epoch(&src_native_spec.id, ep, &cbs)?;
                    if let Some(sr) = out.staged_ring { let _ = tr.abort_staged_epoch(sr); }
                    ep += 1;
                    out.batches.into_iter().map(|c| c.batch).collect()
                } else { src_raw };
                let src_coll = collect_rows_from_batches(&src_eff, canon_spec, vnode_count, drifted_set)?;
                let dst_coll = collect_rows_from_batches(&dst_fast, canon_spec, vnode_count, drifted_set)?;
                let (u, d) = apply_bucket_delta(&src_coll, &dst_coll, canon_spec, sink_spec, sink, ckpt_store, cfg, pipeline_id)?;
                upserts += u; deletes += d;
            }
            if cursor.is_none() { break; }
        }
    }
    Ok((upserts, deletes, used_fast))
}

struct BucketRowCollector {
    view_schema: SchemaRef,
    pk_indices: Vec<usize>,
    pk_conv: RowConverter,
    full_conv: RowConverter,
    vnode_count: u32,
    kept_batches: Vec<RecordBatch>,
    by_pk: BTreeMap<Vec<u8>, BucketRowEntry>,
}

impl BucketRowCollector {
    fn new(canon_spec: &TableSpec, vnode_count: u32) -> Result<Self, ConnectorError> {
        let view_schema = normalize_schema_to_views(&canon_spec.schema);
        let pk_indices: Vec<usize> = canon_spec.pk_columns.iter()
            .map(|pk| view_schema.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("missing pk '{pk}'"))))
            .collect::<Result<_, _>>()?;
        let pk_fields: Vec<SortField> = pk_indices.iter()
            .map(|&i| SortField::new(canonical_fingerprint_type(view_schema.field(i)))).collect();
        let full_fields: Vec<SortField> = view_schema.fields().iter()
            .map(|f| SortField::new(canonical_fingerprint_type(f))).collect();
        Ok(Self {
            view_schema,
            pk_indices,
            pk_conv: RowConverter::new(pk_fields)?,
            full_conv: RowConverter::new(full_fields)?,
            vnode_count,
            kept_batches: Vec::new(),
            by_pk: BTreeMap::new(),
        })
    }

    fn push_batch(&mut self, qb: &DeltaBatch, canon_spec: &TableSpec, drifted_set: &HashSet<u16>) -> Result<(), ConnectorError> {
        let (aligned, _) = align_batch_to_sink_spec(qb, canon_spec, None, false)?;
        let dlq_mask = aligned.dlq_mask;
        let norm_rb = normalize_to_views(aligned.payload)?;
        if norm_rb.num_rows() == 0 { return Ok(()); }
        let norm_cols: Vec<ArrayRef> = norm_rb.columns().iter().enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.view_schema.field(i))).collect();
        let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
        let pk_rows = self.pk_conv.convert_columns(&pk_cols)?;
        let full_rows = self.full_conv.convert_columns(&norm_cols)?;
        let mut keep_idx: Vec<u32> = Vec::new();
        let mut keep_meta: Vec<(Vec<u8>, u64)> = Vec::new();
        for r in 0..norm_rb.num_rows() {
            if dlq_mask.as_ref().is_some_and(|m| m.value(r)) || pk_cols.iter().any(|c| c.is_null(r)) {
                continue;
            }
            let pk_bytes = pk_rows.row(r);
            let vnode = (deterministic_hash64(pk_bytes.as_ref()) % u64::from(self.vnode_count)) as u16;
            if drifted_set.contains(&vnode) {
                keep_idx.push(r as u32);
                keep_meta.push((pk_bytes.as_ref().to_vec(), deterministic_hash64(full_rows.row(r).as_ref())));
            }
        }
        if !keep_idx.is_empty() {
            let filtered = take_record_batch(&norm_rb, &UInt32Array::from(keep_idx))?;
            let bidx = self.kept_batches.len();
            for (local_r, (pk_vec, row_hash)) in keep_meta.into_iter().enumerate() {
                self.by_pk.insert(pk_vec, BucketRowEntry { row_hash, batch_idx: bidx, row_idx: local_r as u32 });
            }
            self.kept_batches.push(filtered);
        }
        Ok(())
    }

    fn finish(self) -> BucketRowCollection {
        BucketRowCollection { batches: self.kept_batches, by_pk: self.by_pk }
    }
}

fn stream_drifted_bucket_rows<S: SourceMetadata + SplitEnumerator + SplitReader + ?Sized>(
    reader: &mut S, table: &TableId, canon_spec: &TableSpec, split_rows: usize,
    vnode_count: u32, drifted_set: &HashSet<u16>,
    mut transform: Option<&mut (dyn BatchTransformStage + 'static)>,
) -> Result<BucketRowCollection, ConnectorError> {
    let native_spec = reader.table_spec(table)?;
    let mut collector = BucketRowCollector::new(canon_spec, vnode_count)?;
    let mut cur = None;
    let mut ep = 1u64;
    while let Some((split, next_cur)) = reader.next_split(&native_spec, cur.as_ref(), split_rows.max(1))? {
        cur = Some(next_cur);
        if let Some(tr) = transform.as_deref_mut() {
            let raw_batches: Vec<DeltaBatch> = reader.read_split(&native_spec, &split)?.collect::<Result<Vec<_>, _>>()?;
            let cbs: Vec<_> = raw_batches.into_iter().map(ChangelogBatch::from_deltaring).collect();
            let out = tr.transform_and_stage_epoch(table, ep, &cbs)?;
            if let Some(sr) = out.staged_ring { let _ = tr.abort_staged_epoch(sr); }
            ep += 1;
            for cb in out.batches { collector.push_batch(&cb.batch, canon_spec, drifted_set)?; }
        } else {
            for qb_res in reader.read_split(&native_spec, &split)? {
                collector.push_batch(&qb_res?, canon_spec, drifted_set)?;
            }
        }
    }
    Ok(collector.finish())
}

fn collect_rows_from_batches(
    batches: &[DeltaBatch], canon_spec: &TableSpec, vnode_count: u32, drifted_set: &HashSet<u16>,
) -> Result<BucketRowCollection, ConnectorError> {
    let mut collector = BucketRowCollector::new(canon_spec, vnode_count)?;
    for qb in batches { collector.push_batch(qb, canon_spec, drifted_set)?; }
    Ok(collector.finish())
}

#[allow(clippy::too_many_arguments)]
fn apply_bucket_delta(
    src: &BucketRowCollection, dst: &BucketRowCollection, canon_spec: &TableSpec,
    sink_spec: &TableSpec, sink: &mut dyn crate::runner::ManagedTableSink,
    ckpt_store: &mut FsSyncCheckpointStore, cfg: &SyncRunnerConfig, pipeline_id: u32,
) -> Result<(u64, u64), ConnectorError> {
    let mut upsert_rows = Vec::new();
    for (pk, s_ent) in &src.by_pk {
        let needs_upsert = dst.by_pk.get(pk).is_none_or(|d_ent| d_ent.row_hash != s_ent.row_hash);
        if needs_upsert {
            let b = &src.batches[s_ent.batch_idx];
            upsert_rows.push(b.slice(s_ent.row_idx as usize, 1));
        }
    }
    let mut delete_rows = Vec::new();
    for (pk, d_ent) in &dst.by_pk {
        if !src.by_pk.contains_key(pk) {
            let b = &dst.batches[d_ent.batch_idx];
            delete_rows.push(b.slice(d_ent.row_idx as usize, 1));
        }
    }
    let upserts = upsert_rows.len() as u64;
    let deletes = delete_rows.len() as u64;
    if upserts == 0 && deletes == 0 {
        return Ok((0, 0));
    }

    let schema: SchemaRef = normalize_schema_to_views(&canon_spec.schema);
    let mut cbs = Vec::new();
    if !delete_rows.is_empty() {
        let rb = rebind_batch_to_sink_names(concat_batches(&schema, &delete_rows)?, sink_spec)?;
        let n = rb.num_rows();
        let mut env = FrameEnvelope::new_data(pipeline_id, cfg.table_ord, 0, 1, 0, 1, n as u32);
        env.flags |= frame_flags::KEY_ONLY_DELETES;
        let qb = DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(vec![-1i32; n])))?;
        cbs.push(ChangelogBatch::from_deltaring(qb).with_row_kinds(ScalarBuffer::from(vec![RowKind::Delete as u8; n])));
    }
    if !upsert_rows.is_empty() {
        let rb = rebind_batch_to_sink_names(concat_batches(&schema, &upsert_rows)?, sink_spec)?;
        let n = rb.num_rows();
        let env = FrameEnvelope::new_data(pipeline_id, cfg.table_ord, 0, 1, 0, 1, n as u32);
        let qb = DeltaBatch::try_new(env, rb, None, None)?;
        cbs.push(ChangelogBatch::from_deltaring(qb));
    }

    let mut ckpt = ckpt_store
        .load()?
        .unwrap_or_else(|| PersistedSyncCheckpoint { pipeline_id, ..Default::default() });
    let tbl_key = sink.table_id().canonical_key();
    let existing_prog = ckpt.state.table_progress.get(&tbl_key).cloned().unwrap_or(TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    });
    let _ = commit_changelog_epoch_with_stage(
        &cbs, sink_spec, sink, &mut ckpt, ckpt_store, WriteMode::Upsert, existing_prog, cfg, None,
    )?;
    Ok((upserts, deletes))
}
