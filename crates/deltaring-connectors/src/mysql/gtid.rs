//! MySQL 8.0 & MariaDB GTID Set Algebra, `COM_BINLOG_DUMP_GTID (0x1E)` Encoder, and
//! MariaDB `GTID_EVENT (0xA2)` / `GTID_LIST_EVENT (0xA3)` Decoders (`mysql::gtid`).

use std::collections::BTreeMap;

use super::wire::MysqlError;

/// Canonical MySQL 8.0 GTID set (`uuid:start-end:...`) with automatic interval coalescing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MysqlGtidSet {
    /// Map from 16-byte server UUID to sorted, disjoint, coalesced INCLUSIVE `(start, end)` intervals.
    pub sids: BTreeMap<[u8; 16], Vec<(u64, u64)>>,
}

impl MysqlGtidSet {
    pub fn is_empty(&self) -> bool {
        self.sids.values().all(Vec::is_empty)
    }

    /// Parses a MySQL GTID set string such as `"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:7"`.
    pub fn parse(raw: &str) -> Result<Self, MysqlError> {
        let mut set = Self::default();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(set);
        }
        for entry in trimmed.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let mut parts = entry.split(':');
            let uuid_s = parts
                .next()
                .ok_or_else(|| MysqlError::Protocol(format!("missing UUID in GTID '{entry}'")))?
                .trim();
            let sid = parse_uuid16(uuid_s)?;
            for seg in parts {
                let seg = seg.trim();
                if seg.is_empty() {
                    continue;
                }
                let (s, e) = if let Some((a, b)) = seg.split_once('-') {
                    let sv = a.parse::<u64>().map_err(|_| MysqlError::Protocol(format!("bad GTID start '{a}'")))?;
                    let ev = b.parse::<u64>().map_err(|_| MysqlError::Protocol(format!("bad GTID end '{b}'")))?;
                    if sv == 0 || ev < sv {
                        return Err(MysqlError::Protocol(format!("invalid GTID interval '{seg}'")));
                    }
                    (sv, ev)
                } else {
                    let v = seg.parse::<u64>().map_err(|_| MysqlError::Protocol(format!("bad GTID gno '{seg}'")))?;
                    if v == 0 {
                        return Err(MysqlError::Protocol("GTID gno must be >= 1".into()));
                    }
                    (v, v)
                };
                set.add_interval(sid, s, e);
            }
        }
        Ok(set)
    }

    pub fn add(&mut self, sid: [u8; 16], gno: u64) {
        if gno > 0 {
            self.add_interval(sid, gno, gno);
        }
    }

    pub fn add_interval(&mut self, sid: [u8; 16], start: u64, end: u64) {
        if start == 0 || end < start {
            return;
        }
        let list = self.sids.entry(sid).or_default();
        list.push((start, end));
        list.sort_unstable();
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(list.len());
        for (s, e) in list.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1.saturating_add(1) {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        *list = merged;
    }

    pub fn merge(&mut self, other: &Self) {
        for (&sid, intervals) in &other.sids {
            for &(s, e) in intervals {
                self.add_interval(sid, s, e);
            }
        }
    }

    pub fn to_text(&self) -> String {
        let mut entries = Vec::with_capacity(self.sids.len());
        for (sid, intervals) in &self.sids {
            if intervals.is_empty() {
                continue;
            }
            let mut s = format_uuid16(sid);
            for &(lo, hi) in intervals {
                s.push(':');
                if lo == hi {
                    s.push_str(&lo.to_string());
                } else {
                    s.push_str(&format!("{lo}-{hi}"));
                }
            }
            entries.push(s);
        }
        entries.join(",")
    }

    /// Encodes the binary `sid_block` shared by `PREVIOUS_GTIDS_EVENT` and `COM_BINLOG_DUMP_GTID`.
    /// Note: MySQL wire format uses EXCLUSIVE `end` (`end_incl + 1`).
    pub fn encode_wire_sid_block(&self) -> Vec<u8> {
        let non_empty: Vec<_> = self.sids.iter().filter(|(_, iv)| !iv.is_empty()).collect();
        let mut out = Vec::with_capacity(8 + non_empty.len() * 40);
        out.extend_from_slice(&(non_empty.len() as u64).to_le_bytes());
        for (sid, intervals) in non_empty {
            out.extend_from_slice(sid);
            out.extend_from_slice(&(intervals.len() as u64).to_le_bytes());
            for &(start, end_incl) in intervals {
                out.extend_from_slice(&start.to_le_bytes());
                out.extend_from_slice(&end_incl.saturating_add(1).to_le_bytes());
            }
        }
        out
    }

    /// Builds a complete MySQL 8.0 `COM_BINLOG_DUMP_GTID (0x1E)` command packet payload.
    pub fn encode_binlog_dump_gtid_packet(&self, server_id: u32, nonblock: bool) -> Vec<u8> {
        let sid_block = self.encode_wire_sid_block();
        let mut pkt = Vec::with_capacity(23 + sid_block.len());
        pkt.push(0x1E); // COM_BINLOG_DUMP_GTID
        let mut flags: u16 = 0x0004; // BINLOG_THROUGH_GTID
        if nonblock {
            flags |= 0x0001; // BINLOG_DUMP_NON_BLOCK
        }
        pkt.extend_from_slice(&flags.to_le_bytes());
        pkt.extend_from_slice(&server_id.to_le_bytes());
        pkt.extend_from_slice(&0u32.to_le_bytes()); // binlog_filename_len = 0
        pkt.extend_from_slice(&4u64.to_le_bytes()); // binlog_pos = 4
        pkt.extend_from_slice(&(sid_block.len() as u32).to_le_bytes());
        pkt.extend_from_slice(&sid_block);
        pkt
    }

    /// Decodes a MySQL `PREVIOUS_GTIDS_EVENT (35)` binary payload (wire `end` is exclusive).
    pub fn decode_previous_gtids_body(body: &[u8]) -> Result<Self, MysqlError> {
        if body.len() < 8 {
            return Err(MysqlError::Protocol("truncated PREVIOUS_GTIDS_EVENT header".into()));
        }
        let n_sids = usize::try_from(u64::from_le_bytes(body[0..8].try_into().expect("8B")))
            .map_err(|_| MysqlError::Protocol("PREVIOUS_GTIDS SID count overflow".into()))?;
        if n_sids.checked_mul(24).and_then(|b| 8usize.checked_add(b)).is_none_or(|min| min > body.len()) {
            return Err(MysqlError::Protocol("truncated PREVIOUS_GTIDS SIDs".into()));
        }
        let mut off = 8usize;
        let mut set = Self::default();
        for _ in 0..n_sids {
            if off.checked_add(24).is_none_or(|end| end > body.len()) {
                return Err(MysqlError::Protocol("truncated PREVIOUS_GTIDS SID header".into()));
            }
            let mut sid = [0u8; 16];
            sid.copy_from_slice(&body[off..off + 16]);
            off += 16;
            let n_iv = usize::try_from(u64::from_le_bytes(body[off..off + 8].try_into().expect("8B")))
                .map_err(|_| MysqlError::Protocol("PREVIOUS_GTIDS interval count overflow".into()))?;
            off += 8;
            if n_iv.checked_mul(16).and_then(|b| off.checked_add(b)).is_none_or(|end| end > body.len()) {
                return Err(MysqlError::Protocol("truncated PREVIOUS_GTIDS intervals".into()));
            }
            for _ in 0..n_iv {
                let start = u64::from_le_bytes(body[off..off + 8].try_into().expect("8B"));
                let end_excl = u64::from_le_bytes(body[off + 8..off + 16].try_into().expect("8B"));
                off += 16;
                if end_excl > start && start > 0 {
                    set.add_interval(sid, start, end_excl - 1);
                }
            }
        }
        Ok(set)
    }
}

/// MariaDB GTID state map (`domain_id -> (server_id, seq_no)`), formatted as `"d-s-seq,..."`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MariaDbGtidSet {
    pub domains: BTreeMap<u32, (u32, u64)>,
}

impl MariaDbGtidSet {
    pub fn is_empty(&self) -> bool {
        self.domains.is_empty()
    }

    pub fn parse(raw: &str) -> Result<Self, MysqlError> {
        let mut out = Self::default();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(out);
        }
        for tok in trimmed.split(',') {
            let tok = tok.trim();
            if tok.is_empty() {
                continue;
            }
            let parts: Vec<&str> = tok.split('-').collect();
            if parts.len() != 3 {
                return Err(MysqlError::Protocol(format!("invalid MariaDB GTID '{tok}'")));
            }
            let domain_id = parts[0].parse::<u32>().map_err(|_| MysqlError::Protocol(format!("bad MariaDB domain '{tok}'")))?;
            let server_id = parts[1].parse::<u32>().map_err(|_| MysqlError::Protocol(format!("bad MariaDB server_id '{tok}'")))?;
            let seq_no = parts[2].parse::<u64>().map_err(|_| MysqlError::Protocol(format!("bad MariaDB seq_no '{tok}'")))?;
            out.update(domain_id, server_id, seq_no);
        }
        Ok(out)
    }

    pub fn update(&mut self, domain_id: u32, server_id: u32, seq_no: u64) {
        self.domains
            .entry(domain_id)
            .and_modify(|e| {
                if seq_no >= e.1 {
                    *e = (server_id, seq_no);
                }
            })
            .or_insert((server_id, seq_no));
    }

    pub fn merge(&mut self, other: &Self) {
        for (&d, &(s, seq)) in &other.domains {
            self.update(d, s, seq);
        }
    }

    pub fn to_text(&self) -> String {
        self.domains
            .iter()
            .map(|(d, (s, seq))| format!("{d}-{s}-{seq}"))
            .collect::<Vec<_>>()
            .join(",")
    }
}

/// Decoded MariaDB `GTID_EVENT (0xA2)`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MariaDbGtidEvent {
    pub domain_id: u32,
    pub server_id: u32,
    pub seq_no: u64,
    pub flags: u8,
}

impl MariaDbGtidEvent {
    /// `FL_STANDALONE (0x01)` indicates a non-transactional / single-statement event (no XID/COMMIT).
    pub fn is_standalone(self) -> bool {
        (self.flags & 0x01) != 0
    }

    /// `FL_PREPARED_XA (0x40)` indicates a MariaDB XA PREPARE group (`XA START ... XA_PREPARE_LOG_EVENT`).
    pub fn is_prepared_xa(self) -> bool {
        (self.flags & 0x40) != 0
    }

    /// `FL_COMPLETED_XA (0x80)` indicates a MariaDB XA completion group (`XA COMMIT` / `XA ROLLBACK`).
    pub fn is_completed_xa(self) -> bool {
        (self.flags & 0x80) != 0
    }
}

/// Decodes MariaDB `GTID_EVENT (0xA2)`: `seq_no: u64 LE`, `domain_id: u32 LE`, `flags: u8`.
pub fn decode_mariadb_gtid_event(
    body: &[u8],
    header_server_id: u32,
) -> Result<MariaDbGtidEvent, MysqlError> {
    if body.len() < 13 {
        return Err(MysqlError::Protocol("truncated MariaDB GTID_EVENT (0xA2)".into()));
    }
    let seq_no = u64::from_le_bytes(body[0..8].try_into().expect("8B"));
    let domain_id = u32::from_le_bytes(body[8..12].try_into().expect("4B"));
    let flags = body[12];
    Ok(MariaDbGtidEvent { domain_id, server_id: header_server_id, seq_no, flags })
}

/// Decodes MariaDB `GTID_LIST_EVENT (0xA3)`: `u32 LE (count in low 28 bits) + count * (domain:u32, server:u32, seq:u64)`.
pub fn decode_mariadb_gtid_list_event(body: &[u8]) -> Result<MariaDbGtidSet, MysqlError> {
    if body.len() < 4 {
        return Err(MysqlError::Protocol("truncated MariaDB GTID_LIST_EVENT (0xA3)".into()));
    }
    let count = (u32::from_le_bytes(body[0..4].try_into().expect("4B")) & 0x0FFF_FFFF) as usize;
    if count.checked_mul(16).and_then(|b| 4usize.checked_add(b)).is_none_or(|end| end > body.len()) {
        return Err(MysqlError::Protocol("truncated MariaDB GTID_LIST_EVENT entries".into()));
    }
    let mut set = MariaDbGtidSet::default();
    let mut off = 4usize;
    for _ in 0..count {
        let domain_id = u32::from_le_bytes(body[off..off + 4].try_into().expect("4B"));
        let server_id = u32::from_le_bytes(body[off + 4..off + 8].try_into().expect("4B"));
        let seq_no = u64::from_le_bytes(body[off + 8..off + 16].try_into().expect("8B"));
        off += 16;
        set.update(domain_id, server_id, seq_no);
    }
    Ok(set)
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum PendingGtid {
    Mysql { sid: [u8; 16], gno: u64 },
    MariaDb { domain_id: u32, server_id: u32, seq_no: u64, standalone: bool },
}

/// Returns `true` when a MySQL/MariaDB server error indicates purged/missing binlogs or GTIDs
/// that cannot be resolved by reconnect retries (must fast-fail with `PreflightRejected`).
pub fn is_binlog_purged_error(err: &MysqlError) -> bool {
    match err {
        MysqlError::Server { code, message, .. } => {
            if matches!(code, 1789 | 1790 | 1937 | 1955) {
                return true;
            }
            if *code == 1236 {
                let m = message.to_ascii_lowercase();
                return m.contains("purged")
                    || m.contains("could not find first log file")
                    || m.contains("no longer exists")
                    || m.contains("cannot replicate because the source has purged");
            }
            false
        }
        _ => false,
    }
}

pub fn format_uuid16(s: &[u8; 16]) -> String {
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
        s[8], s[9], s[10], s[11], s[12], s[13], s[14], s[15]
    )
}

pub fn parse_uuid16(raw: &str) -> Result<[u8; 16], MysqlError> {
    let hex: String = raw.chars().filter(|&c| c != '-').collect();
    if hex.len() != 32 || !hex.is_ascii() {
        return Err(MysqlError::Protocol(format!("invalid MySQL UUID '{raw}'")));
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16)
            .map_err(|_| MysqlError::Protocol(format!("invalid hex in MySQL UUID '{raw}'")))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_gtid_set_coalesces_encodes_exclusive_end_and_roundtrips_prev_gtids() {
        let mut set = MysqlGtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-3:5").unwrap();
        let sid = parse_uuid16("3e11fa47-71ca-11e1-9e33-c80aa9429562").unwrap();
        set.add(sid, 4);
        assert_eq!(set.to_text(), "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5");

        let wire = set.encode_wire_sid_block();
        // Verify exclusive end == 6 on wire
        assert_eq!(u64::from_le_bytes(wire[40..48].try_into().unwrap()), 6);
        let decoded = MysqlGtidSet::decode_previous_gtids_body(&wire).unwrap();
        assert_eq!(decoded, set);
    }

    #[test]
    fn mariadb_gtid_event_and_list_decode() {
        let mut ev = Vec::new();
        ev.extend_from_slice(&42u64.to_le_bytes());
        ev.extend_from_slice(&0u32.to_le_bytes());
        ev.push(0x01); // standalone
        let dec = decode_mariadb_gtid_event(&ev, 7).unwrap();
        assert_eq!(dec, MariaDbGtidEvent { domain_id: 0, server_id: 7, seq_no: 42, flags: 1 });
        assert!(dec.is_standalone());

        let mut list_body = Vec::new();
        list_body.extend_from_slice(&2u32.to_le_bytes());
        list_body.extend_from_slice(&0u32.to_le_bytes());
        list_body.extend_from_slice(&1u32.to_le_bytes());
        list_body.extend_from_slice(&100u64.to_le_bytes());
        list_body.extend_from_slice(&2u32.to_le_bytes());
        list_body.extend_from_slice(&9u32.to_le_bytes());
        list_body.extend_from_slice(&55u64.to_le_bytes());
        let set = decode_mariadb_gtid_list_event(&list_body).unwrap();
        assert_eq!(set.to_text(), "0-1-100,2-9-55");

        // Overflowing interval count must reject cleanly without wrapping panic
        let mut bad_prev = Vec::new();
        bad_prev.extend_from_slice(&1u64.to_le_bytes());
        bad_prev.extend_from_slice(&[0x11u8; 16]);
        bad_prev.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(MysqlGtidSet::decode_previous_gtids_body(&bad_prev).is_err());

        let bad_md = 0x0FFF_FFFFu32.to_le_bytes();
        assert!(decode_mariadb_gtid_list_event(&bad_md).is_err());
    }

    #[test]
    fn parse_uuid16_and_gtid_reject_multibyte_utf8_without_panicking() {
        let mb32 = "\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}\u{554a}ab";
        assert_eq!(mb32.len(), 32);
        assert!(parse_uuid16(mb32).is_err());
        assert!(MysqlGtidSet::parse(&format!("{mb32}:1")).is_err());
        let latin32 = "a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}a\u{00e9}ab";
        assert_eq!(latin32.len(), 32);
        assert!(parse_uuid16(latin32).is_err());
    }
}
