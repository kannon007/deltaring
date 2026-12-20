//! Bounded In-Flight MySQL XA Transaction Staging Tracker (`mysql::binlog_xa`).

use std::collections::{BTreeMap, VecDeque};

use deltaring_connector::{CdcEvent, ChangelogBatch, OpaqueCursor, TableId};

use super::binlog::MysqlBinlogCursor;
use super::wire::MysqlError;

pub(crate) const DEFAULT_MAX_STAGED_XA_BYTES: usize = 64 * 1024 * 1024;

pub(crate) enum StagedXaOp {
    Data(TableId, Box<ChangelogBatch>),
    Truncate(TableId),
}

struct StagedXaTxn {
    start_seq: u64,
    start_cursor: MysqlBinlogCursor,
    prepared: bool,
    approx_bytes: usize,
    ops: Vec<StagedXaOp>,
}

/// Decodes MySQL `XA_PREPARE_LOG_EVENT` (type `38`) -> `(one_phase, canonical_xid_key)`.
/// Format: `[one_phase: u8][format_id: u32 LE][gtrid_len: u32 LE][bqual_len: u32 LE][gtrid][bqual]`.
pub(crate) fn decode_xa_prepare_event_body(body: &[u8]) -> Option<(bool, String)> {
    if body.len() < 13 {
        return None;
    }
    let one_phase = body[0] != 0;
    let fmt_id = u64::from(u32::from_le_bytes(body[1..5].try_into().ok()?));
    let gtrid_len = u32::from_le_bytes(body[5..9].try_into().ok()?) as usize;
    let bqual_len = u32::from_le_bytes(body[9..13].try_into().ok()?) as usize;
    if gtrid_len > 64 || bqual_len > 64 || 13 + gtrid_len + bqual_len > body.len() {
        return None;
    }
    let to_hex = |bs: &[u8]| -> String {
        let mut s = String::with_capacity(bs.len() * 2);
        for &b in bs {
            use std::fmt::Write;
            let _ = write!(&mut s, "{b:02x}");
        }
        s
    };
    let gtrid = &body[13..13 + gtrid_len];
    let bqual = &body[13 + gtrid_len..13 + gtrid_len + bqual_len];
    Some((one_phase, format!("{}:{}:{fmt_id}", to_hex(gtrid), to_hex(bqual))))
}

pub(crate) struct XaStager {
    active_key: Option<String>,
    staged: BTreeMap<String, StagedXaTxn>,
    staged_bytes: usize,
    max_bytes: usize,
}

impl XaStager {
    pub(crate) fn new(max_bytes: usize) -> Self {
        Self {
            active_key: None,
            staged: BTreeMap::new(),
            staged_bytes: 0,
            max_bytes: max_bytes.max(1),
        }
    }

    pub(crate) fn set_max_bytes(&mut self, max_bytes: usize) {
        self.max_bytes = max_bytes.max(1);
    }

    pub(crate) fn is_active(&self) -> bool {
        self.active_key.is_some()
    }

    pub(crate) fn on_transport_disconnect(&mut self) {
        self.active_key = None;
        let mut dropped_bytes = 0usize;
        self.staged.retain(|_, tx| {
            if tx.prepared {
                true
            } else {
                dropped_bytes = dropped_bytes.saturating_add(tx.approx_bytes);
                false
            }
        });
        self.staged_bytes = self.staged_bytes.saturating_sub(dropped_bytes);
    }

    pub(crate) fn oldest_start_cursor(&self) -> Option<&MysqlBinlogCursor> {
        self.staged.values().min_by_key(|t| t.start_seq).map(|t| &t.start_cursor)
    }

    pub(crate) fn start(&mut self, key: String, seq: u64, start_cursor: MysqlBinlogCursor) {
        if let Some(prev) = self.staged.remove(&key) {
            self.staged_bytes = self.staged_bytes.saturating_sub(prev.approx_bytes);
        }
        self.active_key = Some(key.clone());
        self.staged.insert(key, StagedXaTxn {
            start_seq: seq,
            start_cursor,
            prepared: false,
            approx_bytes: 0,
            ops: Vec::new(),
        });
    }

    pub(crate) fn end(&mut self, key: &str) {
        if self.active_key.as_deref() == Some(key) {
            self.active_key = None;
        }
    }

    pub(crate) fn mark_prepared(&mut self, key: Option<&str>) {
        let target = key.map(str::to_string).or_else(|| self.active_key.clone());
        if let Some(ref k) = target {
            if self.active_key.as_deref() == Some(k.as_str()) {
                self.active_key = None;
            }
            if let Some(tx) = self.staged.get_mut(k) {
                tx.prepared = true;
            }
        } else {
            self.active_key = None;
        }
    }

    pub(crate) fn rollback(&mut self, key: &str) {
        self.end(key);
        if let Some(removed) = self.staged.remove(key) {
            self.staged_bytes = self.staged_bytes.saturating_sub(removed.approx_bytes);
        }
    }

    pub(crate) fn push_truncate(&mut self, tid: TableId) -> bool {
        let Some(ref xkey) = self.active_key else { return false };
        if let Some(tx) = self.staged.get_mut(xkey) {
            tx.ops.push(StagedXaOp::Truncate(tid));
        }
        true
    }

    pub(crate) fn push_data(
        &mut self,
        tid: TableId,
        batch: ChangelogBatch,
    ) -> Result<Option<ChangelogBatch>, MysqlError> {
        let Some(ref xkey) = self.active_key else { return Ok(Some(batch)) };
        let add = batch.batch.payload.get_array_memory_size().max(64);
        if self.staged_bytes.saturating_add(add) > self.max_bytes {
            return Err(MysqlError::Protocol(format!(
                "MySQL binlog staged XA buffer exceeds {}B cap",
                self.max_bytes
            )));
        }
        if let Some(tx) = self.staged.get_mut(xkey) {
            tx.approx_bytes = tx.approx_bytes.saturating_add(add);
            self.staged_bytes = self.staged_bytes.saturating_add(add);
            tx.ops.push(StagedXaOp::Data(tid, Box::new(batch)));
        }
        Ok(None)
    }

    pub(crate) fn take_staged(&mut self, key: &str) -> Vec<StagedXaOp> {
        self.end(key);
        let Some(txn) = self.staged.remove(key) else { return Vec::new() };
        self.staged_bytes = self.staged_bytes.saturating_sub(txn.approx_bytes);
        txn.ops
    }

    pub(crate) fn emit_committed(
        ops: Vec<StagedXaOp>,
        synthetic_xid: &mut u64,
        cur: OpaqueCursor,
        commit_ts_ms: i64,
        ready_queue: &mut VecDeque<CdcEvent>,
    ) {
        if ops.is_empty() {
            return;
        }
        let xid = *synthetic_xid;
        *synthetic_xid += 1;
        ready_queue.push_back(CdcEvent::Begin { xid, cursor: cur.clone(), commit_ts_ms });
        for op in ops {
            match op {
                StagedXaOp::Data(table, batch) => {
                    ready_queue.push_back(CdcEvent::Data { xid: Some(xid), table, cursor: cur.clone(), batch: *batch });
                }
                StagedXaOp::Truncate(t) => {
                    ready_queue.push_back(CdcEvent::Truncate { xid: Some(xid), tables: vec![t], cursor: cur.clone() });
                }
            }
        }
        ready_queue.push_back(CdcEvent::Commit { xid, cursor: cur, commit_ts_ms });
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_core::{DeltaBatch, FrameEnvelope};
    use super::*;

    fn mk_cb(id: i64) -> ChangelogBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 1);
        ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, None).unwrap())
    }

    #[test]
    fn xa_stager_disconnect_drops_unprepared_keeps_prepared_and_start_replaces_on_replay() {
        let mut stager = XaStager::new(1024 * 1024);
        let cur1 = MysqlBinlogCursor { file: "bin.000001".into(), pos: 100, gtid: None };
        let cur2 = MysqlBinlogCursor { file: "bin.000001".into(), pos: 200, gtid: None };
        let tid = TableId::new("shop", "orders");

        // 1) Start unprepared XA 'u1' and prepared XA 'p1'
        stager.start("7531::1".into(), 1, cur1.clone());
        assert!(stager.push_data(tid.clone(), mk_cb(1)).unwrap().is_none());
        let bytes_u1 = stager.staged_bytes;
        assert!(bytes_u1 > 0);
        stager.end("7531::1"); // XA END only -> NOT prepared!

        stager.start("7031::1".into(), 2, cur2.clone());
        assert!(stager.push_data(tid.clone(), mk_cb(2)).unwrap().is_none());
        let bytes_both = stager.staged_bytes;
        assert!(bytes_both > bytes_u1);
        stager.mark_prepared(Some("7031::1"));

        // 2) Transport disconnect drops unprepared 'u1', frees its bytes, and retains prepared 'p1'
        stager.on_transport_disconnect();
        assert!(!stager.is_active());
        assert_eq!(stager.staged_bytes, bytes_both - bytes_u1);
        assert_eq!(stager.oldest_start_cursor(), Some(&cur2), "cursor must no longer be pinned by dropped unprepared XA");
        assert!(stager.take_staged("7531::1").is_empty());

        // 3) Replay of prepared 'p1' (e.g. file+pos re-seek) replaces existing entry instead of duplicating ops/bytes!
        let bytes_p1 = stager.staged_bytes;
        stager.start("7031::1".into(), 3, cur2.clone());
        assert_eq!(stager.staged_bytes, 0, "start() replacement must subtract prior approx_bytes");
        assert!(stager.push_data(tid, mk_cb(2)).unwrap().is_none());
        assert_eq!(stager.staged_bytes, bytes_p1, "replayed staged_bytes must match 1x (not 2x)");
        stager.mark_prepared(Some("7031::1"));
        let ops = stager.take_staged("7031::1");
        assert_eq!(ops.len(), 1, "XA COMMIT after replay must emit exact 1x ops, not 2x");
        assert_eq!(stager.staged_bytes, 0);
        assert!(stager.oldest_start_cursor().is_none());
    }

    #[test]
    fn decode_xa_prepare_event_body_handles_two_phase_and_one_phase_xids() {
        let mut body = Vec::new();
        body.push(0); // two-phase XA PREPARE
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&3u32.to_le_bytes()); // gtrid "tx1"
        body.extend_from_slice(&2u32.to_le_bytes()); // bqual "b1"
        body.extend_from_slice(b"tx1b1");
        assert_eq!(decode_xa_prepare_event_body(&body), Some((false, "747831:6231:1".into())));

        body[0] = 1; // one-phase XA COMMIT ONE PHASE
        assert_eq!(decode_xa_prepare_event_body(&body), Some((true, "747831:6231:1".into())));
        assert_eq!(decode_xa_prepare_event_body(&[0u8; 4]), None);
    }
}
