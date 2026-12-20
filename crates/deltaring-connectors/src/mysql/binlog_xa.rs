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
    approx_bytes: usize,
    ops: Vec<StagedXaOp>,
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

    pub(crate) fn clear_active(&mut self) {
        self.active_key = None;
    }

    pub(crate) fn oldest_start_cursor(&self) -> Option<&MysqlBinlogCursor> {
        self.staged.values().min_by_key(|t| t.start_seq).map(|t| &t.start_cursor)
    }

    pub(crate) fn start(&mut self, key: String, seq: u64, start_cursor: MysqlBinlogCursor) {
        self.active_key = Some(key.clone());
        self.staged.entry(key).or_insert(StagedXaTxn {
            start_seq: seq,
            start_cursor,
            approx_bytes: 0,
            ops: Vec::new(),
        });
    }

    pub(crate) fn end_or_prepare(&mut self, key: &str) {
        if self.active_key.as_deref() == Some(key) {
            self.active_key = None;
        }
    }

    pub(crate) fn rollback(&mut self, key: &str) {
        self.end_or_prepare(key);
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
        self.end_or_prepare(key);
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
