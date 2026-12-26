//! DML / Relation Decoding, Partition Column Permutation & Bounded Staged TOAST Helpers
//! for [`PgMultiplexedCdcStream`].

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_connector::{CdcEvent, ConnectorError, OpaqueCursor, RowKind, TableSpec};
use deltaring_core::deterministic_hash64;

use crate::pg_wal::catalog::discover_single_pg_table;
use crate::pg_wal::cdc_stream_ctrl::stage_toast;
use crate::pg_wal::cdc_stream_meta::{
    build_changelog, lookup_partition_root_by_oid, normalize_child_relation_to_parent,
    permute_tuple_to_parent, should_query_pg_pk, with_pg_meta_retry,
};
use crate::pg_wal::client::PgReplicationClientConfig;
use crate::pg_wal::pg_copy_binary::schema_supports_binary_wal;
use crate::pg_wal::pg_types::PG_OID_META_KEY;
use crate::pg_wal::pgoutput::{OldTupleRef, PgRelation, TupleField};
use crate::pg_wal::pk_codec::PgPkCodec;
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::toast_cache::{
    BoundedToastCache, CachedRow, FastHashMap, StagedToastLookup, StagedToastOp, TxnStagedToast,
    DEFAULT_TOAST_CACHE_MAX_BYTES,
};
use crate::pg_wal::toast_partial::decode_tuple_for_update;
use crate::pg_wal::tuple_codec::{
    decode_cached_cols_to_row, decode_pk_only_tuple, decode_tuple_to_row,
    overlay_key_tuple_on_cached, schemas_same_columns,
};
use crate::pg_wal::wal_columnar::nullable_schema;
use crate::pg_wal::wire::PgWalError;

pub(super) fn pg_err(e: PgWalError) -> ConnectorError {
    ConnectorError::Transport(e.to_string())
}

pub(super) struct PgTrackedTable {
    pub(super) spec: TableSpec,
    pub(super) dlq_schema: SchemaRef,
    pub(super) table_ord: u32,
    pub(super) rel_id: Option<u32>,
    pub(super) active_rel: Option<PgRelation>,
    pub(super) toast_cache: BoundedToastCache,
    pub(super) staged_toast: FastHashMap<u64, TxnStagedToast>,
    pub(super) staged_toast_bytes: usize,
    pub(super) pk_row_conv: Option<(Vec<usize>, PgPkCodec)>,
    pub(super) pk_scratch: Vec<u8>,
    pub(super) pending_schema_spec: Option<TableSpec>,
    pub(super) pending_schema_emitted: BTreeMap<u64, Option<u64>>,
}

pub(super) fn build_pk_row_conv(spec: &TableSpec) -> Option<(Vec<usize>, PgPkCodec)> {
    PgPkCodec::from_spec(spec)
}

impl PgTrackedTable {
    pub(super) fn new(spec: TableSpec) -> Self {
        let ord = ((deterministic_hash64(spec.id.canonical_key().as_bytes()) as u32) & 0x7FFF_FFFF).max(1);
        let dlq_schema = nullable_schema(&spec.schema);
        let pk_row_conv = build_pk_row_conv(&spec);
        Self {
            spec, dlq_schema, table_ord: ord, rel_id: None, active_rel: None,
            toast_cache: BoundedToastCache::new(DEFAULT_TOAST_CACHE_MAX_BYTES),
            staged_toast: FastHashMap::default(), staged_toast_bytes: 0, pk_row_conv,
            pk_scratch: Vec::with_capacity(32),
            pending_schema_spec: None, pending_schema_emitted: BTreeMap::new(),
        }
    }

    pub(super) fn set_spec(&mut self, spec: TableSpec) {
        self.dlq_schema = nullable_schema(&spec.schema);
        self.spec = spec;
    }

    pub(super) fn encode_pk(&self, batch: &RecordBatch) -> Result<Option<Vec<u8>>, ConnectorError> {
        let Some((ref idxs, ref codec)) = self.pk_row_conv else { return Ok(None); };
        let mut out = Vec::with_capacity(32);
        Ok(codec.encode_batch_row0_into(idxs, batch, &mut out)?.then_some(out))
    }

    #[inline]
    pub(super) fn resolve_cached_ref(&self, xid: Option<u64>, pk: &[u8]) -> Option<&CachedRow> {
        if let Some(x) = xid {
            if let Some(txn) = self.staged_toast.get(&x) {
                match txn.lookup(pk) {
                    StagedToastLookup::Hit(row) => return Some(row),
                    StagedToastLookup::Evicted => return None,
                    StagedToastLookup::NotStaged => {}
                }
            }
        }
        self.toast_cache.get(pk)
    }

    pub(super) fn apply_commit(&mut self, xid: u64) {
        if self.pending_schema_emitted.contains_key(&xid) {
            self.clear_pending_schema();
        }
        if let Some(txn) = self.staged_toast.remove(&xid) {
            self.staged_toast_bytes = self.staged_toast_bytes.saturating_sub(txn.approx_bytes());
            txn.apply_to_cache(&mut self.toast_cache);
        }
    }

    pub(super) fn abort_xid(&mut self, xid: u64) {
        self.pending_schema_emitted.remove(&xid);
        if let Some(txn) = self.staged_toast.remove(&xid) {
            self.staged_toast_bytes = self.staged_toast_bytes.saturating_sub(txn.approx_bytes());
        }
    }

    pub(super) fn abort_subxid(&mut self, xid: u64, subxid: u64) {
        if self.pending_schema_emitted.get(&xid) == Some(&Some(subxid)) {
            self.pending_schema_emitted.remove(&xid);
        }
        let remove_empty = if let Some(txn) = self.staged_toast.get_mut(&xid) {
            let before = txn.approx_bytes();
            txn.abort_subxid(subxid);
            self.staged_toast_bytes = self
                .staged_toast_bytes
                .saturating_sub(before)
                .saturating_add(txn.approx_bytes());
            txn.is_empty()
        } else {
            false
        };
        if remove_empty {
            self.staged_toast.remove(&xid);
        }
    }
}

pub(super) struct RelationRoutingCtx<'a> {
    pub(super) tables: &'a mut BTreeMap<(String, String), PgTrackedTable>,
    pub(super) rel_to_key: &'a mut BTreeMap<u32, (String, String)>,
    pub(super) rel_meta: &'a mut BTreeMap<u32, PgRelation>,
    pub(super) rel_is_child: &'a mut BTreeSet<u32>,
    pub(super) child_to_root: &'a mut BTreeMap<(String, String), (String, String)>,
    pub(super) meta: &'a mut PgQueryClient,
    pub(super) cfg: &'a PgReplicationClientConfig,
    pub(super) fold_partitioned: bool,
    pub(super) pubviaroot: bool,
    pub(super) binary_active: bool,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum RelationOutcome {
    Handled,
    NeedsTextDowngrade,
}

pub(super) fn handle_relation(
    ctx: &mut RelationRoutingCtx<'_>, current_xid: Option<u64>, current_subxid: Option<u64>,
    queued: &mut VecDeque<CdcEvent>, rel: PgRelation, cur: OpaqueCursor,
) -> Result<RelationOutcome, ConnectorError> {
    let raw_key = (rel.namespace.clone(), rel.name.clone());
    let (target_key, is_child) = if ctx.tables.contains_key(&raw_key) {
        (raw_key, false)
    } else if ctx.fold_partitioned && !ctx.pubviaroot {
        let resolved = match ctx.child_to_root.get(&raw_key).cloned() {
            Some(r) => Some(r),
            None => with_pg_meta_retry(ctx.meta, ctx.cfg, |m| lookup_partition_root_by_oid(m, rel.rel_id))?
                .inspect(|r| { ctx.child_to_root.insert(raw_key.clone(), r.clone()); }),
        };
        match resolved {
            Some(root_key) if ctx.tables.contains_key(&root_key) => (root_key, true),
            _ => return Ok(RelationOutcome::Handled),
        }
    } else {
        return Ok(RelationOutcome::Handled);
    };

    let is_reemission = ctx.rel_meta.contains_key(&rel.rel_id);
    let (same_cols, check_pk, normalized_rel, new_schema) = {
        let entry = ctx.tables.get(&target_key).expect("tracked");
        let parent_cols: Vec<String> = entry.spec.schema.fields().iter().map(|f| f.name().clone()).collect();
        let norm_rel = if is_child { normalize_child_relation_to_parent(&rel, &parent_cols) } else { rel.clone() };
        let new_schema = norm_rel.to_arrow_schema().map_err(pg_err)?;
        if ctx.binary_active && !schema_supports_binary_wal(&new_schema) {
            return Ok(RelationOutcome::NeedsTextDowngrade);
        }
        let same_cols = schemas_same_columns(&entry.spec.schema, &new_schema);
        let check_pk = should_query_pg_pk(
            same_cols, is_child, is_reemission, entry.active_rel.as_ref(), &norm_rel, &entry.spec.pk_columns,
        );
        (same_cols, check_pk, norm_rel, new_schema)
    };
    let discovered_pks = if check_pk {
        with_pg_meta_retry(ctx.meta, ctx.cfg, |m| {
            discover_single_pg_table(m, &target_key.0, &target_key.1).map_err(pg_err)
        })?.map(|d| d.pk_columns)
    } else {
        None
    };

    ctx.rel_to_key.insert(rel.rel_id, target_key.clone());
    ctx.rel_meta.insert(rel.rel_id, rel);
    if is_child { ctx.rel_is_child.insert(normalized_rel.rel_id); }

    let entry = ctx.tables.get_mut(&target_key).expect("tracked");
    let new_pks = match discovered_pks {
        Some(pks) => pks,
        None => entry.spec.pk_columns.iter().filter(|pk| new_schema.field_with_name(pk).is_ok()).cloned().collect(),
    };
    if same_cols && new_pks == entry.spec.pk_columns {
        if entry.active_rel.is_none() || !is_child {
            entry.rel_id = Some(normalized_rel.rel_id);
            entry.active_rel = Some(normalized_rel);
        }
        if let Some(ev) = entry.take_pending_schema_event(current_xid, current_subxid, cur) {
            queued.push_back(ev);
        }
        return Ok(RelationOutcome::Handled);
    }
    let new_spec = TableSpec::new(entry.spec.id.clone(), new_schema, new_pks);
    let pk_key_changed = new_spec.pk_columns != entry.spec.pk_columns
        || new_spec.pk_columns.iter().any(|pk| {
            let old_f = entry.spec.schema.field_with_name(pk).ok();
            let new_f = new_spec.schema.field_with_name(pk).ok();
            old_f.map(|f| (f.data_type(), f.metadata().get(PG_OID_META_KEY)))
                != new_f.map(|f| (f.data_type(), f.metadata().get(PG_OID_META_KEY)))
        });
    if pk_key_changed {
        entry.toast_cache.clear();
        entry.staged_toast.clear();
        entry.staged_toast_bytes = 0;
    } else if let Some(old_rel) = entry.active_rel.as_ref() {
        entry.toast_cache.remap(old_rel, &normalized_rel);
        for txn in entry.staged_toast.values_mut() {
            txn.remap(old_rel, &normalized_rel);
        }
        entry.staged_toast_bytes = entry.staged_toast.values().map(TxnStagedToast::approx_bytes).sum();
    } else {
        entry.toast_cache.clear();
        entry.staged_toast.clear();
        entry.staged_toast_bytes = 0;
    }
    entry.pk_row_conv = build_pk_row_conv(&new_spec);
    entry.set_spec(new_spec.clone());
    entry.rel_id = Some(normalized_rel.rel_id);
    entry.active_rel = Some(normalized_rel);
    entry.record_pending_schema(new_spec.clone(), current_xid, current_subxid);
    queued.push_back(CdcEvent::SchemaChanged { xid: current_xid, table: new_spec.id.clone(), new_spec, cursor: cur });
    Ok(RelationOutcome::Handled)
}

fn align_tuple<'a>(
    rel_meta: &BTreeMap<u32, PgRelation>, rel_id: u32, parent_rel: &PgRelation, tuple: &[TupleField<'a>],
) -> Vec<TupleField<'a>> {
    match rel_meta.get(&rel_id) {
        Some(child_rel) => permute_tuple_to_parent(child_rel, parent_rel, tuple),
        None => tuple.to_vec(),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_insert(
    tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>, pipeline_id: u32, last_ts: i64,
    current_xid: Option<u64>, current_subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>,
    rel_id: u32, tuple: &[TupleField<'_>], cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id).cloned() else { return Ok(()); };
    let entry = tables.get_mut(&key).expect("tracked");
    let parent_rel = entry.active_rel.as_ref().ok_or_else(|| ConnectorError::Protocol("unknown PG rel".into()))?.clone();
    let aligned = align_tuple(rel_meta, rel_id, &parent_rel, tuple);
    let dec = decode_tuple_to_row(&entry.spec.schema, &parent_rel, &aligned, None).map_err(pg_err)?;
    let pk = if dec.has_parse_error { None } else { entry.encode_pk(&dec.batch)? };
    let (tid, ord) = (entry.spec.id.clone(), entry.table_ord);
    if let Some(pk) = pk {
        stage_toast(entry, current_xid, current_subxid, StagedToastOp::Upsert(pk, dec.raw_cols));
    }
    let cb = build_changelog(pipeline_id, ord, last_ts, dec.batch, RowKind::Insert, dec.has_parse_error, None)?;
    queued.push_back(CdcEvent::Data { xid: current_xid, table: tid, cursor: cur, batch: cb });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_update(
    tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>, pipeline_id: u32, last_ts: i64,
    current_xid: Option<u64>, current_subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>,
    rel_id: u32, old_tuple: Option<OldTupleRef<'_>>, new_tuple: &[TupleField<'_>], cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id).cloned() else { return Ok(()); };
    let entry = tables.get_mut(&key).expect("tracked");
    let rel = entry.active_rel.as_ref().ok_or_else(|| ConnectorError::Protocol("unknown PG rel".into()))?.clone();
    let aligned_new = align_tuple(rel_meta, rel_id, &rel, new_tuple);
    let (tid, ord, schema) = (
        entry.spec.id.clone(), entry.table_ord, Arc::clone(&entry.spec.schema),
    );
    let (old_dec, old_pk, new_d) = {
        type OldRowState<'a> = (Option<(RecordBatch, bool)>, Option<Vec<u8>>, Option<Cow<'a, CachedRow>>);
        let e_ref: &PgTrackedTable = entry;
        let (old_dec, old_pk, fallback): OldRowState<'_> = match old_tuple {
            Some(OldTupleRef::Full(fs)) => {
                let afs = align_tuple(rel_meta, rel_id, &rel, fs);
                let (pk_b, pk_err) = decode_pk_only_tuple(&schema, &e_ref.spec.pk_columns, &afs).map_err(pg_err)?;
                let probe_pk = if pk_err { None } else { e_ref.encode_pk(&pk_b)? };
                let old_cached = probe_pk.as_deref().and_then(|p| e_ref.resolve_cached_ref(current_xid, p));
                let d = decode_tuple_to_row(&schema, &rel, &afs, old_cached).map_err(pg_err)?;
                let pk = if d.has_parse_error { probe_pk } else { e_ref.encode_pk(&d.batch)? };
                (Some((d.batch, d.has_parse_error)), pk, Some(Cow::Owned(d.raw_cols)))
            }
            Some(OldTupleRef::Key(ks)) => {
                let aks = align_tuple(rel_meta, rel_id, &rel, ks);
                let d = decode_cached_cols_to_row(&schema, &overlay_key_tuple_on_cached(&aks, None)).map_err(pg_err)?;
                let pk = if d.has_parse_error { None } else { e_ref.encode_pk(&d.batch)? };
                let cached = pk.as_deref().and_then(|p| e_ref.resolve_cached_ref(current_xid, p)).map(Cow::Borrowed);
                (Some((d.batch, d.has_parse_error)), pk, cached)
            }
            None => {
                let (pk_b, pk_err) = decode_pk_only_tuple(&schema, &e_ref.spec.pk_columns, &aligned_new).map_err(pg_err)?;
                let pk = if pk_err { None } else { e_ref.encode_pk(&pk_b)? };
                let cached = pk.as_deref().and_then(|p| e_ref.resolve_cached_ref(current_xid, p)).map(Cow::Borrowed);
                (None, pk, cached)
            }
        };
        let new_d = decode_tuple_for_update(&schema, &rel, &e_ref.spec.pk_columns, &aligned_new, fallback.as_deref()).map_err(pg_err)?;
        (old_dec, old_pk, new_d)
    };
    let pair_err = old_dec.as_ref().is_some_and(|(_, e)| *e) || new_d.row.has_parse_error;
    let new_pk = if pair_err { None } else { entry.encode_pk(&new_d.row.batch)? };
    let pk_changed = !pair_err && old_pk.is_some() && old_pk != new_pk;
    if pk_changed && new_d.had_unresolved_toast {
        let col = new_d.changed_cols_mask.as_deref()
            .and_then(|m| m.iter().position(|&b| !b))
            .and_then(|i| rel.columns.get(i))
            .map_or_else(|| "unknown".into(), |c| c.name.clone());
        return Err(pg_err(PgWalError::UnresolvedToastColumn { relation: rel.name, column: col }));
    }
    if let Some((old_batch, old_err)) = old_dec {
        if pk_changed {
            let cb_del = build_changelog(pipeline_id, ord, last_ts, old_batch, RowKind::Delete, false, None)?;
            queued.push_back(CdcEvent::Data { xid: current_xid, table: tid.clone(), cursor: cur.clone(), batch: cb_del });
        } else if old_err || matches!(old_tuple, Some(OldTupleRef::Full(_))) {
            let kind = if old_err && matches!(old_tuple, Some(OldTupleRef::Key(_))) { RowKind::Delete } else { RowKind::UpdateBefore };
            let cb_before = build_changelog(pipeline_id, ord, last_ts, old_batch, kind, pair_err, None)?;
            queued.push_back(CdcEvent::Data { xid: current_xid, table: tid.clone(), cursor: cur.clone(), batch: cb_before });
        }
    }
    let evict_new = pair_err || new_d.had_unresolved_toast;
    if let Some(opk) = old_pk {
        if evict_new || new_pk.as_deref() != Some(opk.as_slice()) {
            stage_toast(entry, current_xid, current_subxid, StagedToastOp::Evict(opk));
        }
    }
    if evict_new {
        if let Some(npk) = new_pk {
            stage_toast(entry, current_xid, current_subxid, StagedToastOp::Evict(npk));
        }
    } else if let Some(npk) = new_pk {
        stage_toast(entry, current_xid, current_subxid, StagedToastOp::Upsert(npk, new_d.row.raw_cols));
    }
    let cb_new = build_changelog(pipeline_id, ord, last_ts, new_d.row.batch, RowKind::UpdateAfter, pair_err, new_d.changed_cols_mask)?;
    queued.push_back(CdcEvent::Data { xid: current_xid, table: tid, cursor: cur, batch: cb_new });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_delete(
    tables: &mut BTreeMap<(String, String), PgTrackedTable>, rel_to_key: &BTreeMap<u32, (String, String)>,
    rel_meta: &BTreeMap<u32, PgRelation>, pipeline_id: u32, last_ts: i64,
    current_xid: Option<u64>, current_subxid: Option<u64>, queued: &mut VecDeque<CdcEvent>,
    rel_id: u32, old_tuple: OldTupleRef<'_>, cur: OpaqueCursor,
) -> Result<(), ConnectorError> {
    let Some(key) = rel_to_key.get(&rel_id).cloned() else { return Ok(()); };
    let entry = tables.get_mut(&key).expect("tracked");
    let rel = entry.active_rel.as_ref().ok_or_else(|| ConnectorError::Protocol("unknown PG rel".into()))?.clone();
    let (dec, pk) = match old_tuple {
        OldTupleRef::Full(fs) => {
            let afs = align_tuple(rel_meta, rel_id, &rel, fs);
            let (pk_b, pk_err) = decode_pk_only_tuple(&entry.spec.schema, &entry.spec.pk_columns, &afs).map_err(pg_err)?;
            let probe_pk = if pk_err { None } else { entry.encode_pk(&pk_b)? };
            let cached = probe_pk.as_deref().and_then(|p| entry.resolve_cached_ref(current_xid, p));
            let d = decode_tuple_to_row(&entry.spec.schema, &rel, &afs, cached).map_err(pg_err)?;
            let pk = if d.has_parse_error { probe_pk } else { entry.encode_pk(&d.batch)? };
            (d, pk)
        }
        OldTupleRef::Key(ks) => {
            let aks = align_tuple(rel_meta, rel_id, &rel, ks);
            let d = decode_cached_cols_to_row(&entry.spec.schema, &overlay_key_tuple_on_cached(&aks, None)).map_err(pg_err)?;
            let pk = if d.has_parse_error { None } else { entry.encode_pk(&d.batch)? };
            (d, pk)
        }
    };
    let (tid, ord) = (entry.spec.id.clone(), entry.table_ord);
    if let Some(pk) = pk {
        stage_toast(entry, current_xid, current_subxid, StagedToastOp::Evict(pk));
    }
    let cb = build_changelog(pipeline_id, ord, last_ts, dec.batch, RowKind::Delete, dec.has_parse_error, None)?;
    queued.push_back(CdcEvent::Data { xid: current_xid, table: tid, cursor: cur, batch: cb });
    Ok(())
}
