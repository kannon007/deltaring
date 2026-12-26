//! In-Flight MySQL XA Transaction Lifecycle Tracker (`mysql::binlog_xa`).
//!
//! Tracks open and prepared MySQL XA branches (`XA START / END / PREPARE / COMMIT / ROLLBACK`)
//! with synthetic concurrent transaction IDs (`xid`) so `VoqCoordinator.staged_txns` stages
//! XA operations natively, pins `global_min_cursor` via `prior_safe`, and lets concurrent
//! non-XA transactions commit with strictly monotonic cursors.

use std::collections::BTreeMap;

use super::binlog::MysqlBinlogCursor;
use super::gtid::PendingGtid;

pub(crate) const DEFAULT_MAX_STAGED_XA_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum XaStartAction {
    Begin(u64),
    Replace { abort_xid: u64, begin_xid: u64 },
    SuppressReplay,
}

struct TrackedXaTxn {
    xid: u64,
    start_seq: u64,
    start_cursor: MysqlBinlogCursor,
    prepared: bool,
    replaying: bool,
    prepared_gtid: Option<PendingGtid>,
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
    tracked: BTreeMap<String, TrackedXaTxn>,
}

impl XaStager {
    pub(crate) fn new(_max_bytes: usize) -> Self {
        Self {
            active_key: None,
            tracked: BTreeMap::new(),
        }
    }

    pub(crate) fn set_max_bytes(&mut self, _max_bytes: usize) {}

    pub(crate) fn is_active(&self) -> bool {
        self.active_key.is_some()
    }

    pub(crate) fn active_xid(&self) -> Option<u64> {
        self.active_key
            .as_deref()
            .and_then(|k| self.tracked.get(k))
            .map(|tx| tx.xid)
    }

    pub(crate) fn is_replaying(&self) -> bool {
        self.active_key
            .as_deref()
            .and_then(|k| self.tracked.get(k))
            .is_some_and(|tx| tx.replaying)
    }

    /// Drops unprepared XA branches on disconnect (returning their `xid`s to abort) while
    /// preserving prepared XA branches so `XA COMMIT` after reconnect matches staged ops.
    pub(crate) fn on_transport_disconnect(&mut self) -> Vec<u64> {
        self.active_key = None;
        let mut aborted = Vec::new();
        self.tracked.retain(|_, tx| {
            tx.replaying = false;
            if tx.prepared {
                true
            } else {
                aborted.push(tx.xid);
                false
            }
        });
        aborted
    }

    pub(crate) fn oldest_start_cursor(&self) -> Option<&MysqlBinlogCursor> {
        self.tracked.values().min_by_key(|t| t.start_seq).map(|t| &t.start_cursor)
    }

    pub(crate) fn start(
        &mut self,
        key: String,
        seq: u64,
        start_cursor: MysqlBinlogCursor,
        synthetic_xid: &mut u64,
    ) -> XaStartAction {
        if let Some(existing) = self.tracked.get_mut(&key) {
            if existing.prepared {
                existing.replaying = true;
                self.active_key = Some(key);
                return XaStartAction::SuppressReplay;
            }
            let abort_xid = existing.xid;
            let begin_xid = *synthetic_xid;
            *synthetic_xid += 1;
            existing.xid = begin_xid;
            existing.start_seq = seq;
            existing.start_cursor = start_cursor;
            existing.prepared = false;
            existing.replaying = false;
            existing.prepared_gtid = None;
            self.active_key = Some(key);
            return XaStartAction::Replace { abort_xid, begin_xid };
        }
        let begin_xid = *synthetic_xid;
        *synthetic_xid += 1;
        self.active_key = Some(key.clone());
        self.tracked.insert(key, TrackedXaTxn {
            xid: begin_xid,
            start_seq: seq,
            start_cursor,
            prepared: false,
            replaying: false,
            prepared_gtid: None,
        });
        XaStartAction::Begin(begin_xid)
    }

    pub(crate) fn end(&mut self, key: &str) {
        if self.active_key.as_deref() == Some(key) {
            self.active_key = None;
        }
        if let Some(tx) = self.tracked.get_mut(key) {
            tx.replaying = false;
        }
    }

    pub(crate) fn mark_prepared(&mut self, key: Option<&str>, prepared_gtid: Option<PendingGtid>) {
        let target = key.map(str::to_string).or_else(|| self.active_key.clone());
        if let Some(ref k) = target {
            if self.active_key.as_deref() == Some(k.as_str()) {
                self.active_key = None;
            }
            if let Some(tx) = self.tracked.get_mut(k) {
                tx.prepared = true;
                tx.replaying = false;
                if prepared_gtid.is_some() {
                    tx.prepared_gtid = prepared_gtid;
                }
            }
        } else {
            self.active_key = None;
        }
    }

    pub(crate) fn rollback(&mut self, key: &str) -> Option<(u64, Option<PendingGtid>)> {
        self.end(key);
        self.tracked.remove(key).map(|tx| (tx.xid, tx.prepared_gtid))
    }

    pub(crate) fn take_xid(&mut self, key: &str) -> Option<(u64, Option<PendingGtid>)> {
        self.end(key);
        self.tracked.remove(key).map(|tx| (tx.xid, tx.prepared_gtid))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xa_stager_disconnect_aborts_unprepared_keeps_prepared_and_suppresses_prepared_replay() {
        let mut stager = XaStager::new(1024 * 1024);
        let cur1 = MysqlBinlogCursor { file: "bin.000001".into(), pos: 100, gtid: None };
        let cur2 = MysqlBinlogCursor { file: "bin.000001".into(), pos: 200, gtid: None };
        let mut next_xid = 10u64;

        // 1) Start unprepared XA 'u1' and prepared XA 'p1'
        assert_eq!(stager.start("7531::1".into(), 1, cur1.clone(), &mut next_xid), XaStartAction::Begin(10));
        assert_eq!(stager.active_xid(), Some(10));
        assert!(!stager.is_replaying());
        stager.end("7531::1"); // XA END only -> NOT prepared!

        assert_eq!(stager.start("7031::1".into(), 2, cur2.clone(), &mut next_xid), XaStartAction::Begin(11));
        assert_eq!(stager.active_xid(), Some(11));
        stager.mark_prepared(Some("7031::1"), None);
        assert_eq!(stager.active_xid(), None);

        // 2) Transport disconnect drops unprepared 'u1' (returning xid=10 to abort) and retains prepared 'p1' (xid=11)
        let aborted = stager.on_transport_disconnect();
        assert_eq!(aborted, vec![10]);
        assert!(!stager.is_active());
        assert_eq!(stager.oldest_start_cursor(), Some(&cur2), "cursor must no longer be pinned by dropped unprepared XA");
        assert_eq!(stager.take_xid("7531::1"), None);

        // 3) Replay of prepared 'p1' (e.g. file+pos re-seek) suppresses duplicate emission while preserving xid=11!
        assert_eq!(stager.start("7031::1".into(), 3, cur2.clone(), &mut next_xid), XaStartAction::SuppressReplay);
        assert!(stager.is_replaying());
        assert_eq!(stager.active_xid(), Some(11));
        stager.mark_prepared(Some("7031::1"), None);
        assert!(!stager.is_replaying());
        assert_eq!(stager.take_xid("7031::1"), Some((11, None)));
        assert!(stager.oldest_start_cursor().is_none());

        // 4) Duplicate unprepared XA key emits Replace { abort_xid, begin_xid }
        assert_eq!(stager.start("6162::1".into(), 4, cur1.clone(), &mut next_xid), XaStartAction::Begin(12));
        assert_eq!(
            stager.start("6162::1".into(), 5, cur2, &mut next_xid),
            XaStartAction::Replace { abort_xid: 12, begin_xid: 13 }
        );
        assert_eq!(stager.rollback("6162::1"), Some((13, None)));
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
