//! PostgreSQL `pgoutput` v1 -> DBLog Watermark State Machine -> `DeltaBatch` bridge.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use deltaring_core::{FrameEnvelope, FrameKind, DeltaBatch};

use deltaring_connector::dblog::schema_align::{align_batch_to_evolved_schema, normalize_schema_to_views};
use deltaring_connector::dblog::{DbLogError, DbLogWatermarkMachine, WalMutation};
use crate::pg_wal::pgoutput::{
    decode_pgoutput, parse_dblog_watermark_scoped, OldTuple, PgOutputMessage, PgRelation,
    TupleField,
};
use crate::pg_wal::toast_cache::{
    remap_staged_toast, BoundedToastCache, CachedRow, FastHashMap, StagedToastOp, StagedToastOps,
    DEFAULT_TOAST_CACHE_MAX_BYTES,
};
use crate::pg_wal::tuple_codec::{
    decode_cached_cols_to_row, decode_pk_only_tuple, decode_tuple_to_row,
    overlay_key_tuple_on_cached, schemas_same_columns,
};
use crate::pg_wal::wire::{
    decode_copy_data, encode_standby_status_update, pg_ts_us_to_unix_us, CopyDataMessage,
    PgWalError, StandbyStatusUpdate,
};

/// Output of processing a single CopyData (`'w'` or `'k'`) frame through [`PgWalDbLogBridge`].
#[derive(Debug)]
pub struct PgWalStepOutput {
    pub frames: Vec<DeltaBatch>,
    pub status_reply: Option<[u8; 34]>,
}

/// Pure-synchronous bridge from PostgreSQL `pgoutput` v1 WAL streams to [`DbLogWatermarkMachine`].
pub struct PgWalDbLogBridge {
    pub(super) dblog: DbLogWatermarkMachine,
    target_table: Option<(String, String)>,
    target_rel_id: Option<u32>,
    active_rel: Option<PgRelation>,
    pub(super) current_xid: Option<u64>,
    pub(super) txn_prior_safe_lsn: Option<u64>,
    pub(super) last_server_ts_us: i64,
    pub(super) received_lsn: u64,
    durable_flush_lsn: u64,
    pub(super) toast_cache: BoundedToastCache,
    pub(super) staged_toast: FastHashMap<u64, StagedToastOps>,
    pub(super) staged_dlq: BTreeMap<u64, Vec<RecordBatch>>,
    pub(super) staged_truncates: BTreeMap<u64, u64>,
    pub(super) truncate_count: u64,
}

impl PgWalDbLogBridge {
    pub fn new(dblog: DbLogWatermarkMachine) -> Self {
        let lsn = dblog.cursor().confirmed_lsn;
        Self {
            dblog, target_table: None, target_rel_id: None, active_rel: None, current_xid: None,
            txn_prior_safe_lsn: None, last_server_ts_us: 0, received_lsn: lsn, durable_flush_lsn: lsn,
            toast_cache: BoundedToastCache::new(DEFAULT_TOAST_CACHE_MAX_BYTES),
            staged_toast: FastHashMap::default(), staged_dlq: BTreeMap::new(),
            staged_truncates: BTreeMap::new(), truncate_count: 0,
        }
    }

    /// Restricts decoding to a specific `(namespace, table_name)` relation; other tables are ignored.
    pub fn with_target_table(mut self, namespace: impl Into<String>, name: impl Into<String>) -> Self {
        self.target_table = Some((namespace.into(), name.into()));
        self
    }

    /// Overrides the byte budget for the FIFO TOAST cache (default `4 MiB`).
    pub fn with_toast_cache_max_bytes(mut self, max_bytes: usize) -> Self { self.toast_cache = BoundedToastCache::new(max_bytes); self }

    #[inline] pub fn dblog(&self) -> &DbLogWatermarkMachine { &self.dblog }
    #[inline] pub fn dblog_mut(&mut self) -> &mut DbLogWatermarkMachine { &mut self.dblog }
    #[inline] pub fn received_lsn(&self) -> u64 { self.received_lsn }
    #[inline] pub fn durable_flush_lsn(&self) -> u64 { self.durable_flush_lsn }
    #[inline] pub fn toast_cache_used_bytes(&self) -> usize { self.toast_cache.used_bytes() }
    #[inline] pub fn toast_cache_evictions(&self) -> u64 { self.toast_cache.evictions() }
    #[inline] pub fn truncate_count(&self) -> u64 { self.truncate_count }

    /// Advances `durable_flush_lsn` ONLY after downstream `EpochBarrier` durability is confirmed,
    /// capped at `min(received_lsn, dblog.cursor().confirmed_lsn)` and pre-`Begin` safe LSN while
    /// a transaction is open.
    pub fn confirm_epoch_durable(&mut self, lsn: u64) {
        let mut safe_lsn = lsn.min(self.received_lsn).min(self.dblog.cursor().confirmed_lsn);
        if self.current_xid.is_some() {
            if let Some(txn_lsn) = self.txn_prior_safe_lsn { safe_lsn = safe_lsn.min(txn_lsn); }
        }
        self.durable_flush_lsn = self.durable_flush_lsn.max(safe_lsn);
    }

    /// Builds a `StandbyStatusUpdate` (`'r'`) reflecting current `write_lsn` and durable `flush_lsn`/`apply_lsn`.
    pub fn build_standby_status_update(&self, reply: bool) -> StandbyStatusUpdate {
        StandbyStatusUpdate {
            write_lsn: self.received_lsn, flush_lsn: self.durable_flush_lsn,
            apply_lsn: self.durable_flush_lsn, client_ts_us: self.last_server_ts_us, reply,
        }
    }

    /// Encodes a 34-byte `StandbyStatusUpdate` (`'r'`) wire frame.
    pub fn encode_status_update(&self, reply: bool) -> [u8; 34] { encode_standby_status_update(&self.build_standby_status_update(reply)) }

    /// Aborts an open transaction, dropping staged TOAST updates and staged DLQ rows cleanly.
    pub fn on_abort(&mut self, xid: u64) -> Result<(), PgWalError> {
        self.staged_toast.remove(&xid);
        self.staged_dlq.remove(&xid);
        self.staged_truncates.remove(&xid);
        if self.current_xid == Some(xid) { self.current_xid = None; self.txn_prior_safe_lsn = None; }
        let _ = self.dblog.on_wal_mutation(WalMutation::Abort { xid })?;
        Ok(())
    }

    /// Processes a PostgreSQL logical replication CopyData frame (`b'w'` or `b'k'`).
    pub fn on_copy_data(&mut self, frame: &[u8]) -> Result<PgWalStepOutput, PgWalError> {
        match decode_copy_data(frame)? {
            CopyDataMessage::XLogData(xlog) => {
                let msg = decode_pgoutput(xlog.payload)?;
                let frames = self.on_pgoutput(msg)?;
                self.received_lsn = self.received_lsn.max(xlog.wal_start);
                self.last_server_ts_us = self.last_server_ts_us.max(xlog.server_ts_us);
                Ok(PgWalStepOutput { frames, status_reply: None })
            }
            CopyDataMessage::PrimaryKeepalive(ka) => {
                self.last_server_ts_us = self.last_server_ts_us.max(ka.server_ts_us);
                let status_reply = ka.reply_requested.then(|| self.encode_status_update(false));
                Ok(PgWalStepOutput { frames: Vec::new(), status_reply })
            }
        }
    }

    /// Processes a single decoded `pgoutput` v1 message.
    pub fn on_pgoutput(&mut self, msg: PgOutputMessage<'_>) -> Result<Vec<DeltaBatch>, PgWalError> {
        match msg {
            PgOutputMessage::Relation(rel) => self.handle_relation(rel),
            PgOutputMessage::Begin { final_lsn, commit_ts_us, xid } => {
                if let Some(orphan) = self.current_xid {
                    self.on_abort(orphan)?;
                }
                let xid64 = u64::from(xid);
                self.current_xid = Some(xid64);
                self.txn_prior_safe_lsn = Some(self.received_lsn);
                self.last_server_ts_us = self.last_server_ts_us.max(commit_ts_us);
                let ts = pg_ts_us_to_unix_us(commit_ts_us);
                Ok(self.dblog.on_wal_mutation(WalMutation::Begin { xid: xid64, lsn: final_lsn, ts })?)
            }
            PgOutputMessage::Insert { rel_id, tuple } => self.handle_insert(rel_id, &tuple),
            PgOutputMessage::Update { rel_id, old_tuple, new_tuple } => {
                self.handle_update(rel_id, old_tuple.as_ref(), &new_tuple)
            }
            PgOutputMessage::Delete { rel_id, old_tuple } => self.handle_delete(rel_id, &old_tuple),
            PgOutputMessage::Truncate { options: _, rel_ids } => self.handle_truncate(&rel_ids),
            PgOutputMessage::Origin { .. } | PgOutputMessage::Type { .. } => Ok(Vec::new()),
            PgOutputMessage::Message { flags, lsn, prefix, content } => {
                let Some(wm) = parse_dblog_watermark_scoped(prefix, content)? else { return Ok(Vec::new()); };
                if wm.table_id.is_some_and(|tid| tid != self.dblog.config().table_id) { return Ok(Vec::new()); }
                let xid = if (flags & 1) != 0 { Some(self.active_xid()?) } else { None };
                Ok(self.dblog.on_wal_mutation(WalMutation::Watermark { xid, lsn, chunk_id: wm.chunk_id, bound: wm.bound })?)
            }
            PgOutputMessage::Commit { flags: _, commit_lsn, end_lsn, commit_ts_us } => {
                self.handle_commit(commit_lsn, end_lsn, commit_ts_us)
            }
            PgOutputMessage::StreamStart { .. }
            | PgOutputMessage::StreamStop
            | PgOutputMessage::StreamCommit { .. }
            | PgOutputMessage::StreamAbort { .. } => Err(PgWalError::Protocol(
                "pgoutput v2 streaming messages require PgMultiplexedCdcStream".into(),
            )),
        }
    }

    pub(super) fn active_xid(&self) -> Result<u64, PgWalError> {
        self.current_xid.ok_or_else(|| PgWalError::Protocol("DML/Commit outside Begin".into()))
    }

    #[inline]
    fn stage_toast_evict(&mut self, xid: u64, pk: Option<Vec<u8>>) {
        if let Some(opk) = pk { self.staged_toast.entry(xid).or_default().push(StagedToastOp::Evict(opk)); }
    }

    #[inline]
    fn stage_toast_replace(&mut self, xid: u64, old_pk: Option<Vec<u8>>, new_pk: Option<Vec<u8>>, new_cols: CachedRow) {
        let ops = self.staged_toast.entry(xid).or_default();
        if let Some(opk) = old_pk {
            if new_pk.as_deref() != Some(opk.as_slice()) { ops.push(StagedToastOp::Evict(opk)); }
        }
        if let Some(npk) = new_pk { ops.push(StagedToastOp::Upsert(npk, new_cols)); }
    }

    #[inline]
    fn check_staged_budget(&self, xid: u64, additional: usize) -> Result<(), PgWalError> {
        let limit = self.dblog.max_staged_ops_per_txn();
        let used = self.dblog.staged_op_count(xid) + self.staged_dlq.get(&xid).map_or(0, Vec::len);
        if used.saturating_add(additional) > limit {
            return Err(PgWalError::DbLog(DbLogError::TxnBufferLimitExceeded { xid, limit }));
        }
        Ok(())
    }

    #[inline]
    fn stage_parse_dlq(&mut self, xid: u64, evict_pk: Option<Vec<u8>>, batch: RecordBatch) -> Result<(), PgWalError> {
        self.check_staged_budget(xid, 1)?;
        self.stage_toast_evict(xid, evict_pk);
        self.staged_dlq.entry(xid).or_default().push(batch);
        Ok(())
    }

    fn handle_relation(&mut self, rel: PgRelation) -> Result<Vec<DeltaBatch>, PgWalError> {
        if let Some((ref ns, ref name)) = self.target_table {
            if &rel.namespace != ns || &rel.name != name { return Ok(Vec::new()); }
        } else if let Some(bound_id) = self.target_rel_id {
            if rel.rel_id != bound_id { return Ok(Vec::new()); }
        }
        let new_schema = rel.to_arrow_schema()?;
        if schemas_same_columns(self.dblog.table_schema(), &new_schema) {
            self.target_rel_id = Some(rel.rel_id);
            self.active_rel = Some(rel);
            return Ok(Vec::new());
        }

        let norm_target = normalize_schema_to_views(&new_schema);
        let mut aligned_dlq: BTreeMap<u64, Vec<RecordBatch>> = BTreeMap::new();
        for (&xid, batches) in &self.staged_dlq {
            let aligned = batches.iter().map(|b| align_batch_to_evolved_schema(b, &norm_target)).collect::<Result<Vec<_>, _>>()?;
            aligned_dlq.insert(xid, aligned);
        }

        let new_ver = self.dblog.config().schema_ver + 1;
        self.dblog.evolve_schema(Arc::clone(&new_schema), new_ver)?;
        if let Some(old_rel) = self.active_rel.as_ref() {
            self.toast_cache.remap(old_rel, &rel);
            remap_staged_toast(&mut self.staged_toast, old_rel, &rel);
        }
        self.staged_dlq = aligned_dlq;
        self.target_rel_id = Some(rel.rel_id);
        self.active_rel = Some(rel);

        let target_schema = Arc::clone(self.dblog.table_schema());
        let cfg = self.dblog.config();
        let env = FrameEnvelope::new_control(
            FrameKind::SchemaEvolution, cfg.pipeline_id, cfg.table_id, cfg.vnode_id, cfg.epoch_id,
            pg_ts_us_to_unix_us(self.last_server_ts_us), new_ver,
        );
        Ok(vec![DeltaBatch::new_control(env, target_schema)])
    }

    fn handle_insert(&mut self, rel_id: u32, tuple: &[TupleField<'_>]) -> Result<Vec<DeltaBatch>, PgWalError> {
        if self.target_rel_id != Some(rel_id) { return Ok(Vec::new()); }
        let xid = self.active_xid()?;
        let rel = self.active_rel.as_ref().ok_or(PgWalError::UnknownRelation(rel_id))?;
        let decoded = decode_tuple_to_row(self.dblog.table_schema(), rel, tuple, None)?;
        if decoded.has_parse_error {
            self.stage_parse_dlq(xid, None, decoded.batch)?;
            return Ok(Vec::new());
        }
        self.check_staged_budget(xid, 1)?;
        let pk = self.encode_single_pk(&decoded.batch)?;
        let out = self.dblog.on_wal_mutation(WalMutation::Insert { xid, row: decoded.batch })?;
        if let Some(pk) = pk {
            self.staged_toast.entry(xid).or_default().push(StagedToastOp::Upsert(pk, decoded.raw_cols));
        }
        Ok(out)
    }

    fn handle_update(
        &mut self, rel_id: u32, old_tuple: Option<&OldTuple<'_>>, new_tuple: &[TupleField<'_>],
    ) -> Result<Vec<DeltaBatch>, PgWalError> {
        if self.target_rel_id != Some(rel_id) { return Ok(Vec::new()); }
        let xid = self.active_xid()?;
        let rel = self.active_rel.as_ref().ok_or(PgWalError::UnknownRelation(rel_id))?.clone();
        let schema = Arc::clone(self.dblog.table_schema());

        match old_tuple {
            Some(OldTuple::Full(fields)) => {
                let old_d = decode_tuple_to_row(&schema, &rel, fields, None)?;
                let old_pk = self.encode_single_pk(&old_d.batch)?;
                if old_d.has_parse_error { self.stage_parse_dlq(xid, old_pk, old_d.batch)?; return Ok(Vec::new()); }
                let new_d = decode_tuple_to_row(&schema, &rel, new_tuple, Some(&old_d.raw_cols))?;
                if new_d.has_parse_error {
                    let out = if !self.dblog.cursor().backfill_complete {
                        self.check_staged_budget(xid, 2)?;
                        self.dblog.on_wal_mutation(WalMutation::Delete { xid, old_row: old_d.batch })?
                    } else { Vec::new() };
                    self.stage_parse_dlq(xid, old_pk, new_d.batch)?;
                    return Ok(out);
                }
                self.check_staged_budget(xid, 1)?;
                let new_pk = self.encode_single_pk(&new_d.batch)?;
                let out = self.dblog.on_wal_mutation(WalMutation::Update { xid, old_row: old_d.batch, new_row: new_d.batch })?;
                self.stage_toast_replace(xid, old_pk, new_pk, new_d.raw_cols);
                Ok(out)
            }
            None => {
                let has_toast = new_tuple.iter().any(|f| matches!(f, TupleField::UnchangedToast));
                let (probe_batch, probe_pk_err, old_pk, cached) = if has_toast {
                    let (pb, pk_err) = decode_pk_only_tuple(&schema, &self.dblog.config().pk_columns, new_tuple)?;
                    let pk = self.encode_single_pk(&pb)?;
                    let c = pk.as_deref().and_then(|p| self.resolve_cached_row(xid, p));
                    (Some(pb), pk_err, pk, c)
                } else {
                    (None, false, None, None)
                };
                let new_d = decode_tuple_to_row(&schema, &rel, new_tuple, cached.as_ref())?;
                if new_d.has_parse_error {
                    let (pb, pk_err) = match probe_batch {
                        Some(pb) => (pb, probe_pk_err),
                        None => decode_pk_only_tuple(&schema, &self.dblog.config().pk_columns, new_tuple)?,
                    };
                    let eff_pk = if pk_err { None } else { match old_pk { Some(p) => Some(p), None => self.encode_single_pk(&pb)? } };
                    let mut out = Vec::new();
                    if !self.dblog.cursor().backfill_complete && !pk_err && eff_pk.is_some() {
                        self.check_staged_budget(xid, 2)?;
                        out = self.dblog.on_wal_mutation(WalMutation::DeleteByKey { xid, key_row: pb })?;
                    }
                    self.stage_parse_dlq(xid, eff_pk, new_d.batch)?;
                    return Ok(out);
                }
                self.check_staged_budget(xid, 1)?;
                let new_pk = match old_pk { Some(p) => Some(p), None => self.encode_single_pk(&new_d.batch)? };
                let out = self.dblog.on_wal_mutation(WalMutation::Upsert { xid, row: new_d.batch })?;
                self.stage_toast_replace(xid, None, new_pk, new_d.raw_cols);
                Ok(out)
            }
            Some(OldTuple::Key(key_fields)) => {
                let key_d = decode_cached_cols_to_row(&schema, &overlay_key_tuple_on_cached(key_fields, None))?;
                let old_pk = self.encode_single_pk(&key_d.batch)?;
                if key_d.has_parse_error { self.stage_parse_dlq(xid, old_pk, key_d.batch)?; return Ok(Vec::new()); }
                let cached = old_pk.as_deref().and_then(|pk| self.resolve_cached_row(xid, pk));
                let new_d = decode_tuple_to_row(&schema, &rel, new_tuple, cached.as_ref())?;
                if new_d.has_parse_error {
                    let out = if !self.dblog.cursor().backfill_complete {
                        self.check_staged_budget(xid, 2)?;
                        self.dblog.on_wal_mutation(WalMutation::DeleteByKey { xid, key_row: key_d.batch })?
                    } else { Vec::new() };
                    self.stage_parse_dlq(xid, old_pk, new_d.batch)?;
                    return Ok(out);
                }
                self.check_staged_budget(xid, 2)?;
                let new_pk = self.encode_single_pk(&new_d.batch)?;
                let mut out = self.dblog.on_wal_mutation(WalMutation::DeleteByKey { xid, key_row: key_d.batch })?;
                out.extend(self.dblog.on_wal_mutation(WalMutation::Upsert { xid, row: new_d.batch })?);
                self.stage_toast_replace(xid, old_pk, new_pk, new_d.raw_cols);
                Ok(out)
            }
        }
    }

    fn handle_delete(&mut self, rel_id: u32, old_tuple: &OldTuple<'_>) -> Result<Vec<DeltaBatch>, PgWalError> {
        if self.target_rel_id != Some(rel_id) { return Ok(Vec::new()); }
        let xid = self.active_xid()?;
        let rel = self.active_rel.as_ref().ok_or(PgWalError::UnknownRelation(rel_id))?.clone();
        let schema = Arc::clone(self.dblog.table_schema());
        let (old_pk, old_d, is_key_only) = match old_tuple {
            OldTuple::Full(fields) => { let d = decode_tuple_to_row(&schema, &rel, fields, None)?; (self.encode_single_pk(&d.batch)?, d, false) }
            OldTuple::Key(key_fields) => { let d = decode_cached_cols_to_row(&schema, &overlay_key_tuple_on_cached(key_fields, None))?; (self.encode_single_pk(&d.batch)?, d, true) }
        };
        if old_d.has_parse_error { self.stage_parse_dlq(xid, old_pk, old_d.batch)?; return Ok(Vec::new()); }
        self.check_staged_budget(xid, 1)?;
        let mutation = if is_key_only { WalMutation::DeleteByKey { xid, key_row: old_d.batch } } else { WalMutation::Delete { xid, old_row: old_d.batch } };
        let out = self.dblog.on_wal_mutation(mutation)?;
        self.stage_toast_evict(xid, old_pk);
        Ok(out)
    }

    fn handle_truncate(&mut self, rel_ids: &[u32]) -> Result<Vec<DeltaBatch>, PgWalError> {
        let xid = self.active_xid()?;
        let Some(target) = self.target_rel_id else { return Ok(Vec::new()); };
        if !rel_ids.contains(&target) { return Ok(Vec::new()); }
        self.staged_toast.entry(xid).or_default().push(StagedToastOp::ClearAll);
        *self.staged_truncates.entry(xid).or_insert(0) += 1;
        Ok(Vec::new())
    }

    fn handle_commit(&mut self, commit_lsn: u64, end_lsn: u64, commit_ts_us: i64) -> Result<Vec<DeltaBatch>, PgWalError> {
        let plan = self.prepare_commit(commit_lsn, end_lsn, commit_ts_us)?;
        Ok(self.apply_prepared_commit(plan))
    }

    fn encode_single_pk(&self, batch: &RecordBatch) -> Result<Option<Vec<u8>>, PgWalError> {
        Ok(self.dblog.planner().encode_batch_pks(batch)?.into_iter().next().flatten())
    }

    fn resolve_cached_row(&self, xid: u64, pk: &[u8]) -> Option<CachedRow> {
        if let Some(ops) = self.staged_toast.get(&xid) {
            for op in ops.iter().rev() {
                match op {
                    StagedToastOp::Upsert(k, row) if k.as_slice() == pk => return Some(row.clone()),
                    StagedToastOp::Evict(k) if k.as_slice() == pk => return None,
                    StagedToastOp::ClearAll => return None,
                    _ => {}
                }
            }
        }
        self.toast_cache.get(pk).cloned()
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, StringViewArray};

    use super::*;
    use deltaring_connector::dblog::{DbLogConfig, DbLogCursor};
    use crate::pg_wal::pgoutput::PgColumn;

    fn pack_typmod(p: i32, s: i32) -> i32 { (((p & 0xFFFF) << 16) | (s & 0x7ff)) + 4 }

    fn make_bridge(rel: &PgRelation) -> PgWalDbLogBridge {
        let schema = rel.to_arrow_schema().unwrap();
        let cfg = DbLogConfig {
            pipeline_id: 1, table_id: 1, vnode_id: 0, schema_ver: 1, epoch_id: 1,
            pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 100,
            initial_chunk_rows: 10, target_chunk_bytes: 65536, target_chunk_delta_ts: 1000,
        };
        let mut cursor = DbLogCursor::initial(1, 10);
        cursor.backfill_complete = true;
        let dblog = DbLogWatermarkMachine::from_cursor(cfg, schema, cursor).unwrap();
        let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table(&rel.namespace, &rel.name);
        bridge.on_pgoutput(PgOutputMessage::Relation(rel.clone())).unwrap();
        bridge
    }

    #[test]
    fn transactional_truncate_abort_intra_txn_toast_and_origin_type_noops() {
        let rel = PgRelation {
            rel_id: 100, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "amt".into(), type_oid: 1700, atttypmod: pack_typmod(10, 2) },
            ],
        };
        let mut bridge = make_bridge(&rel);

        // Origin & Type outside Begin are valid no-ops; Truncate outside Begin fails
        assert!(bridge.on_pgoutput(PgOutputMessage::Origin { commit_lsn: 10, name: "o1" }).unwrap().is_empty());
        assert!(bridge.on_pgoutput(PgOutputMessage::Type { type_oid: 30000, namespace: "public", name: "e1" }).unwrap().is_empty());
        assert!(bridge.on_pgoutput(PgOutputMessage::Truncate { options: 0, rel_ids: vec![100] }).is_err());

        // Commit row id=1 so toast_cache holds body="old_toast"
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 1 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"old_toast"), TupleField::Text(b"10.25")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 100, end_lsn: 110, commit_ts_us: 10 }).unwrap();
        assert!(bridge.toast_cache_used_bytes() > 0);
        assert_eq!(bridge.truncate_count(), 0);

        // Aborted TRUNCATE MUST preserve committed toast_cache and truncate_count == 0
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 20, xid: 2 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Truncate { options: 1, rel_ids: vec![100] }).unwrap();
        bridge.on_abort(2).unwrap();
        assert!(bridge.toast_cache_used_bytes() > 0);
        assert_eq!(bridge.truncate_count(), 0);

        // Intra-txn TRUNCATE -> INSERT(2) -> UPDATE(2, 'u') resolves new TOAST, while UPDATE(1, 'u') errors!
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 300, commit_ts_us: 30, xid: 3 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Truncate { options: 2, rel_ids: vec![100] }).unwrap();
        assert!(matches!(
            bridge.on_pgoutput(PgOutputMessage::Update {
                rel_id: 100, old_tuple: None,
                new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"11.00")],
            }),
            Err(PgWalError::UnresolvedToastColumn { .. })
        ));
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 100, tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"new_toast"), TupleField::Text(b"20.50")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"2"), TupleField::UnchangedToast, TupleField::Text(b"21.50")],
        }).unwrap();
        let frames = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 300, end_lsn: 320, commit_ts_us: 30 }).unwrap();
        assert_eq!(bridge.truncate_count(), 1);
        let last = frames.last().unwrap();
        let bodies = last.payload.column_by_name("body").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(bodies.value(bodies.len() - 1), "new_toast");

        // DDL altering NUMERIC(10,2) -> NUMERIC(12,4) (same OID 1700, diff atttypmod) marks cached amt Unknown -> fail-closed!
        let mut rel_v2 = rel.clone();
        rel_v2.columns[2].atttypmod = pack_typmod(12, 4);
        let ddl = bridge.on_pgoutput(PgOutputMessage::Relation(rel_v2)).unwrap();
        assert_eq!(ddl.len(), 1);
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 400, commit_ts_us: 40, xid: 4 }).unwrap();
        let err = bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 100, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"2"), TupleField::UnchangedToast, TupleField::UnchangedToast],
        }).unwrap_err();
        assert!(
            matches!(err, PgWalError::UnresolvedToastColumn { ref column, .. } if column == "amt"),
            "incompatible atttypmod remap must fail closed with UnresolvedToastColumn, got {err:?}"
        );
        bridge.on_abort(4).unwrap();
    }

    #[test]
    fn dirty_non_toast_update_during_backfill_deletes_stale_snapshot_key() {
        use arrow_array::{Date32Array, Int64Array};
        use deltaring_connector::dblog::WatermarkBound;
        let rel = PgRelation {
            rel_id: 200, namespace: "public".into(), name: "events".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "dt".into(), type_oid: 1082, atttypmod: -1 },
            ],
        };
        let schema = rel.to_arrow_schema().unwrap();
        let cfg = DbLogConfig {
            pipeline_id: 1, table_id: 1, vnode_id: 0, schema_ver: 1, epoch_id: 1,
            pk_columns: vec!["id".into()], min_chunk_rows: 1, max_chunk_rows: 100,
            initial_chunk_rows: 10, target_chunk_bytes: 65536, target_chunk_delta_ts: 1000,
        };
        let cursor = DbLogCursor::initial(1, 10);
        let dblog = DbLogWatermarkMachine::from_cursor(cfg, Arc::clone(&schema), cursor).unwrap();
        let mut bridge = PgWalDbLogBridge::new(dblog).with_target_table("public", "events");
        bridge.on_pgoutput(PgOutputMessage::Relation(rel)).unwrap();

        // Open chunk 1 watermark window with snapshot rows id=0 (clean control), id=1 (target), id=2 (clean)
        let chunk_spec = bridge.dblog().plan_next_chunk(None, true);
        let cid = chunk_spec.chunk_id;
        bridge.dblog_mut().register_chunk(chunk_spec).unwrap();
        let snap_rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2])),
                Arc::new(Date32Array::from(vec![Some(19000), Some(19001), Some(19002)])),
            ],
        ).unwrap();
        bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 10, chunk_id: cid, bound: WatermarkBound::Low }).unwrap();
        bridge.dblog_mut().supply_chunk_snapshot(cid, snap_rb, None, true).unwrap();

        // Non-TOAST UPDATE on REPLICA IDENTITY DEFAULT (old_tuple=None) with valid PK id=1 + dirty non-PK date='infinity'
        // AND a second UPDATE with invalid PK id='bad_pk' (must NOT delete fallback id=0!)
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 100, xid: 50 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 200, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"infinity")],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 200, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"not_an_int"), TupleField::Text(b"2026-01-01")],
        }).unwrap();
        let mut emitted = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 20, end_lsn: 25, commit_ts_us: 100 }).unwrap();
        emitted.extend(bridge.dblog_mut().on_wal_mutation(WalMutation::Watermark { xid: None, lsn: 30, chunk_id: cid, bound: WatermarkBound::High }).unwrap());

        let mut live_ids = Vec::new();
        let mut dlq_total = 0usize;
        for f in &emitted {
            dlq_total += f.dlq_count();
            let ids = f.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..f.num_rows() {
                if f.is_row_valid(r) {
                    live_ids.push(ids.value(r));
                }
            }
        }
        assert_eq!(dlq_total, 2, "both dirty updates must route to DLQ");
        assert!(!live_ids.contains(&1), "stale backfill row id=1 must be removed by DeleteByKey: {live_ids:?}");
        assert!(live_ids.contains(&0), "dirty PK update must NOT falsely delete fallback row id=0: {live_ids:?}");
        assert!(live_ids.contains(&2), "untouched row id=2 must survive: {live_ids:?}");
    }

    #[test]
    fn handle_relation_detects_oid_only_text_to_jsonb_change_and_decodes_binary_jsonb() {
        let rel_v1 = PgRelation {
            rel_id: 300, namespace: "public".into(), name: "jdocs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
            ],
        };
        let mut bridge = make_bridge(&rel_v1);
        let mut rel_v2 = rel_v1;
        rel_v2.columns[1].type_oid = 3802; // TEXT(25) -> JSONB(3802), same Utf8View Arrow DataType!
        let ddl = bridge.on_pgoutput(PgOutputMessage::Relation(rel_v2)).unwrap();
        assert_eq!(ddl.len(), 1, "TEXT->JSONB OID change must emit SchemaEvolution");
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 20, commit_ts_us: 100, xid: 1 }).unwrap();
        let id_bin = 7i64.to_be_bytes();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 300, tuple: vec![TupleField::Binary(&id_bin), TupleField::Binary(b"\x01{\"k\":1}")],
        }).unwrap();
        let out = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 20, end_lsn: 25, commit_ts_us: 100 }).unwrap();
        assert_eq!(out[0].dlq_count(), 0);
        let vs = out[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(vs.value(0), "{\"k\":1}", "bridge must strip JSONB 0x01 header after OID evolution");
    }

    #[test]
    fn toast_remap_preserves_varchar_widenings_and_fails_closed_on_incompatible_type() {
        let rel_v1 = PgRelation {
            rel_id: 400, namespace: "public".into(), name: "docs".into(), replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "id".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "flag".into(), type_oid: 23, atttypmod: -1 },
                PgColumn { flags: 0, name: "body".into(), type_oid: 1043, atttypmod: 10_004 }, // VARCHAR(10000)
            ],
        };
        let mut bridge = make_bridge(&rel_v1);
        let big_body = "A".repeat(5000);

        // Insert row 1 (TOASTed 5000-byte body) and row 2 (genuine SQL NULL body)
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 100, commit_ts_us: 10, xid: 1 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 400,
            tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"0"), TupleField::Text(big_body.as_bytes())],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Insert {
            rel_id: 400,
            tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"0"), TupleField::Null],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 100, end_lsn: 110, commit_ts_us: 10 }).unwrap();

        // 1) Metadata-only widening VARCHAR(10000) -> VARCHAR(20000): UnchangedToast MUST preserve cached bytes & SQL NULL!
        let mut rel_v2 = rel_v1.clone();
        rel_v2.columns[2].atttypmod = 20_004;
        assert_eq!(bridge.on_pgoutput(PgOutputMessage::Relation(rel_v2.clone())).unwrap().len(), 1);
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 200, commit_ts_us: 20, xid: 2 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 400, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"1"), TupleField::UnchangedToast],
        }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 400, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"1"), TupleField::UnchangedToast],
        }).unwrap();
        let f2 = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 200, end_lsn: 210, commit_ts_us: 20 }).unwrap();
        let bodies2 = f2[0].payload.column_by_name("body").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(bodies2.value(0), big_body, "VARCHAR(10000)->VARCHAR(20000) must preserve TOAST bytes");
        assert!(bodies2.is_null(1), "genuine SQL NULL must remain NULL across widening");

        // 2) Metadata-only widening VARCHAR(20000) -> TEXT (OID 25): UnchangedToast MUST still preserve cached bytes!
        let mut rel_v3 = rel_v2;
        rel_v3.columns[2].type_oid = 25;
        rel_v3.columns[2].atttypmod = -1;
        assert_eq!(bridge.on_pgoutput(PgOutputMessage::Relation(rel_v3.clone())).unwrap().len(), 1);
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 300, commit_ts_us: 30, xid: 3 }).unwrap();
        bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 400, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"2"), TupleField::UnchangedToast],
        }).unwrap();
        let f3 = bridge.on_pgoutput(PgOutputMessage::Commit { flags: 0, commit_lsn: 300, end_lsn: 310, commit_ts_us: 30 }).unwrap();
        let bodies3 = f3[0].payload.column_by_name("body").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(bodies3.value(0), big_body, "VARCHAR->TEXT must preserve TOAST bytes");

        // 3) Incompatible remap TEXT(25) -> JSONB(3802): UnchangedToast MUST fail closed with UnresolvedToastColumn (never silent NULL)!
        let mut rel_v4 = rel_v3;
        rel_v4.columns[2].type_oid = 3802;
        assert_eq!(bridge.on_pgoutput(PgOutputMessage::Relation(rel_v4)).unwrap().len(), 1);
        bridge.on_pgoutput(PgOutputMessage::Begin { final_lsn: 400, commit_ts_us: 40, xid: 4 }).unwrap();
        let err = bridge.on_pgoutput(PgOutputMessage::Update {
            rel_id: 400, old_tuple: None,
            new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"3"), TupleField::UnchangedToast],
        }).unwrap_err();
        assert!(
            matches!(err, PgWalError::UnresolvedToastColumn { ref relation, ref column } if relation == "docs" && column == "body"),
            "incompatible TEXT->JSONB remap must fail closed with UnresolvedToastColumn, got {err:?}"
        );
    }
}
