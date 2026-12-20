//! Redis Cluster CRC16-XMODEM Hash Slot Routing, `CLUSTER SLOTS` Cache & Redirects (`redis::cluster`).
//!
//! Implements official Redis Cluster `{hash_tag}` CRC16-XMODEM slot calculation, topology cache,
//! slot-grouped pipelining, `-MOVED` / `-ASK` (`ASKING` + retry) redirection, and a unified
//! [`RedisSession`] shared across Sink, Source, CDC, and Doctor.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use deltaring_connector::ConnectorError;

use crate::tcp_util::split_host_port;

use super::client::{RedisClient, RedisClientConfig};
use super::resp::{encode_command, encode_command_strs, RespValue};

const MAX_CLUSTER_REDIRECTS: usize = 5;

/// Extracts `{hash_tag}` (if non-empty) and computes its CRC16-XMODEM slot (`0..16384`).
#[inline]
pub fn hash_slot(key: &[u8]) -> u16 {
    let slice = match key.iter().position(|&b| b == b'{') {
        Some(s) => match key[s + 1..].iter().position(|&b| b == b'}') {
            Some(e) if e > 0 => &key[s + 1..s + 1 + e],
            _ => key,
        },
        None => key,
    };
    let mut crc: u16 = 0;
    for &b in slice {
        crc ^= u16::from(b) << 8;
        for _ in 0..8 {
            crc = if (crc & 0x8000) != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 };
        }
    }
    crc & 0x3FFF
}

/// Alias preserving scaffold symbol name; delegates to `{hash_tag}`-aware [`hash_slot`].
#[inline]
pub fn key_hash_slot(key: &[u8]) -> u16 {
    hash_slot(key)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClusterRedirect {
    Moved { slot: u16, host: String, port: u16 },
    Ask { slot: u16, host: String, port: u16 },
}

/// Parses `"MOVED <slot> <host>:<port>"` or `"ASK <slot> <host>:<port>"`.
pub fn parse_cluster_redirect(err_msg: &str) -> Option<ClusterRedirect> {
    let mut parts = err_msg.split_whitespace();
    let kind = parts.next()?;
    let slot = parts.next()?.parse::<u16>().ok().filter(|&s| s < 16_384)?;
    let (host, port) = split_host_port(parts.next()?, 6379).ok()?;
    match kind {
        "MOVED" => Some(ClusterRedirect::Moved { slot, host, port }),
        "ASK" => Some(ClusterRedirect::Ask { slot, host, port }),
        _ => None,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SlotRange {
    pub start: u16,
    pub end: u16,
    pub host: String,
    pub port: u16,
}

/// Flat pre-encoded command batch for cluster-routed pipelining (zero per-command heap allocs).
#[derive(Clone, Debug, Default)]
pub struct PreparedClusterBatch {
    pub buf: Vec<u8>,
    pub slots: Vec<u16>,
    pub offsets: Vec<usize>,
}

impl PreparedClusterBatch {
    pub fn push_encoded(&mut self, slot: u16, args: &[&[u8]]) {
        if self.offsets.is_empty() {
            self.offsets.push(0);
        }
        encode_command(&mut self.buf, args);
        self.slots.push(slot);
        self.offsets.push(self.buf.len());
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    #[inline]
    pub fn cmd_bytes(&self, idx: usize) -> &[u8] {
        &self.buf[self.offsets[idx]..self.offsets[idx + 1]]
    }
}

/// Synchronous Cluster-aware Redis / Valkey client maintaining `CLUSTER SLOTS` cache & peer pool.
pub struct RedisClusterClient {
    seed_cfg: RedisClientConfig,
    slots: Vec<SlotRange>,
    conns: HashMap<(String, u16), RedisClient>,
}

impl RedisClusterClient {
    pub fn connect(seed_cfg: RedisClientConfig) -> Result<Self, ConnectorError> {
        let seed_ep = (seed_cfg.host.clone(), seed_cfg.port);
        let mut conns = HashMap::new();
        conns.insert(seed_ep, RedisClient::connect(seed_cfg.clone())?);
        let mut client = Self { seed_cfg, slots: Vec::new(), conns };
        client.refresh_slots()?;
        Ok(client)
    }

    /// Queries `CLUSTER SLOTS` and rebuilds the sorted slot ownership table.
    pub fn refresh_slots(&mut self) -> Result<(), ConnectorError> {
        let (sh, sp) = (self.seed_cfg.host.clone(), self.seed_cfg.port);
        let reply = self.conn_for(&sh, sp)?.exec_str_cmd(&["CLUSTER", "SLOTS"])?;
        RedisClient::check_reply_ok(&reply, "CLUSTER SLOTS")?;
        let items = reply
            .into_array()
            .ok_or_else(|| ConnectorError::Protocol("Redis CLUSTER SLOTS returned non-array".into()))?;
        let mut parsed = Vec::with_capacity(items.len());
        for entry in items {
            let Some(arr) = entry.as_array().filter(|a| a.len() >= 3) else { continue };
            let (Some(s), Some(e)) = (arr[0].as_i64(), arr[1].as_i64()) else { continue };
            let Some(m) = arr[2].as_array().filter(|m| m.len() >= 2) else { continue };
            let raw_host = m[0].as_str().unwrap_or("").trim();
            let host = if raw_host.is_empty() { sh.clone() } else { raw_host.to_string() };
            let Some(port) = m[1].as_i64().and_then(|p| u16::try_from(p).ok()) else { continue };
            if (0..16_384).contains(&s) && (s..16_384).contains(&e) {
                parsed.push(SlotRange { start: s as u16, end: e as u16, host, port });
            }
        }
        parsed.sort_by_key(|r| r.start);
        self.slots = parsed;
        Ok(())
    }

    pub fn slot_ranges(&self) -> &[SlotRange] {
        &self.slots
    }

    pub fn slot_owner(&self, slot: u16) -> (&str, u16) {
        let idx = self.slots.partition_point(|r| r.end < slot);
        if let Some(r) = self.slots.get(idx).filter(|r| slot >= r.start && slot <= r.end) {
            return (&r.host, r.port);
        }
        (&self.seed_cfg.host, self.seed_cfg.port)
    }

    pub fn master_endpoints(&self) -> Vec<(String, u16)> {
        let mut uniq: Vec<(String, u16)> = self.slots.iter().map(|r| (r.host.clone(), r.port)).collect();
        uniq.sort();
        uniq.dedup();
        if uniq.is_empty() {
            uniq.push((self.seed_cfg.host.clone(), self.seed_cfg.port));
        }
        uniq
    }

    pub fn conn_for(&mut self, host: &str, port: u16) -> Result<&mut RedisClient, ConnectorError> {
        let key = (host.to_string(), port);
        if !self.conns.contains_key(&key) {
            let conn = RedisClient::connect(self.seed_cfg.with_endpoint(host, port))?;
            self.conns.insert(key.clone(), conn);
        }
        Ok(self.conns.get_mut(&key).expect("connection inserted"))
    }

    fn update_single_slot(&mut self, slot: u16, host: String, port: u16) {
        let mut updated = Vec::with_capacity(self.slots.len() + 2);
        for r in self.slots.drain(..) {
            if slot < r.start || slot > r.end {
                updated.push(r);
            } else {
                if r.start < slot {
                    updated.push(SlotRange { start: r.start, end: slot - 1, host: r.host.clone(), port: r.port });
                }
                if slot < r.end {
                    updated.push(SlotRange { start: slot + 1, end: r.end, host: r.host, port: r.port });
                }
            }
        }
        updated.push(SlotRange { start: slot, end: slot, host, port });
        updated.sort_by_key(|r| r.start);
        self.slots = updated;
    }

    /// Executes one keyed command routed by `hash_slot(key)` with `-MOVED` / `-ASK` redirects.
    pub fn exec_keyed_cmd(&mut self, key: &[u8], args: &[&[u8]]) -> Result<RespValue, ConnectorError> {
        let mut batch = PreparedClusterBatch::default();
        batch.push_encoded(hash_slot(key), args);
        let mut replies = self.exec_prepared_batch(&batch, 2, 64 * 1024)?;
        Ok(replies.pop().unwrap_or(RespValue::Null))
    }

    /// Executes a pre-encoded batch grouped by slot owner with chunked pipelining and automatic
    /// per-command `-MOVED` / `-ASK` (`ASKING` + cmd) retry.
    pub fn exec_prepared_batch(
        &mut self,
        batch: &PreparedClusterBatch,
        pipeline_batch: usize,
        max_pipeline_bytes: usize,
    ) -> Result<Vec<RespValue>, ConnectorError> {
        let total = batch.len();
        if total == 0 {
            return Ok(Vec::new());
        }
        let mut results: Vec<Option<RespValue>> = vec![None; total];
        let mut pending: Vec<(usize, String, u16, bool)> = (0..total)
            .map(|i| {
                let (h, p) = self.slot_owner(batch.slots[i]);
                (i, h.to_string(), p, false)
            })
            .collect();
        let mut saw_moved = false;
        let max_cmds = pipeline_batch.max(2);
        let max_bytes = max_pipeline_bytes.max(1024);

        for attempt in 0..=MAX_CLUSTER_REDIRECTS {
            if pending.is_empty() {
                break;
            }
            if attempt == MAX_CLUSTER_REDIRECTS {
                return Err(ConnectorError::Protocol("Redis cluster redirect limit exceeded".into()));
            }
            let mut by_node: BTreeMap<(String, u16), Vec<(usize, bool)>> = BTreeMap::new();
            for (idx, h, p, ask) in pending.drain(..) {
                by_node.entry((h, p)).or_default().push((idx, ask));
            }
            let mut next_pending = Vec::new();
            for ((host, port), items) in by_node {
                let mut wire_buf = Vec::new();
                let mut sent_meta: Vec<(usize, bool)> = Vec::new();
                let mut wire_cmds = 0usize;
                for &(idx, ask) in &items {
                    let cmd_slice = batch.cmd_bytes(idx);
                    let add_cmds = if ask { 2 } else { 1 };
                    let add_bytes = cmd_slice.len() + if ask { 16 } else { 0 };
                    if wire_cmds > 0 && (wire_cmds + add_cmds > max_cmds || wire_buf.len() + add_bytes > max_bytes) {
                        self.flush_chunk(&host, port, &wire_buf, wire_cmds, &sent_meta, &mut results, &mut next_pending, &mut saw_moved)?;
                        wire_buf.clear();
                        sent_meta.clear();
                        wire_cmds = 0;
                    }
                    if ask {
                        encode_command_strs(&mut wire_buf, &["ASKING"]);
                    }
                    wire_buf.extend_from_slice(cmd_slice);
                    sent_meta.push((idx, ask));
                    wire_cmds += add_cmds;
                }
                if wire_cmds > 0 {
                    self.flush_chunk(&host, port, &wire_buf, wire_cmds, &sent_meta, &mut results, &mut next_pending, &mut saw_moved)?;
                }
            }
            pending = next_pending;
        }
        if saw_moved {
            let _ = self.refresh_slots();
        }
        Ok(results.into_iter().map(|v| v.unwrap_or(RespValue::Null)).collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_chunk(
        &mut self,
        host: &str,
        port: u16,
        wire_buf: &[u8],
        wire_cmds: usize,
        sent_meta: &[(usize, bool)],
        results: &mut [Option<RespValue>],
        next_pending: &mut Vec<(usize, String, u16, bool)>,
        saw_moved: &mut bool,
    ) -> Result<(), ConnectorError> {
        let replies = self.conn_for(host, port)?.exec_pipeline(wire_buf, wire_cmds)?;
        let mut r_iter = replies.into_iter();
        for &(idx, ask) in sent_meta {
            if ask {
                if let Some(ask_rep) = r_iter.next() {
                    RedisClient::check_reply_ok(&ask_rep, "ASKING")?;
                }
            }
            let rep = r_iter.next().unwrap_or(RespValue::Null);
            if let RespValue::Error(ref msg) = rep {
                if let Some(redir) = parse_cluster_redirect(msg) {
                    match redir {
                        ClusterRedirect::Moved { slot, host: h, port: p } => {
                            self.update_single_slot(slot, h.clone(), p);
                            *saw_moved = true;
                            next_pending.push((idx, h, p, false));
                        }
                        ClusterRedirect::Ask { host: h, port: p, .. } => {
                            next_pending.push((idx, h, p, true));
                        }
                    }
                    continue;
                }
            }
            results[idx] = Some(rep);
        }
        Ok(())
    }
}

/// Unified Standalone or Cluster Redis session shared by Sink, Source, CDC, and Doctor.
pub enum RedisSession {
    Standalone(RedisClient),
    Cluster(RedisClusterClient),
}

impl RedisSession {
    pub fn connect(cfg: RedisClientConfig) -> Result<Self, ConnectorError> {
        if cfg.cluster_mode {
            Ok(Self::Cluster(RedisClusterClient::connect(cfg)?))
        } else {
            Ok(Self::Standalone(RedisClient::connect(cfg)?))
        }
    }

    #[inline]
    pub fn is_cluster(&self) -> bool {
        matches!(self, Self::Cluster(_))
    }

    pub fn scan_nodes(&self) -> Vec<(String, u16)> {
        match self {
            Self::Standalone(c) => vec![(c.endpoint().0.to_string(), c.endpoint().1)],
            Self::Cluster(cl) => cl.master_endpoints(),
        }
    }

    pub fn conn_for(&mut self, host: &str, port: u16) -> Result<&mut RedisClient, ConnectorError> {
        match self {
            Self::Standalone(c) => Ok(c),
            Self::Cluster(cl) => cl.conn_for(host, port),
        }
    }

    pub fn exec_keyed_cmd(&mut self, key: &[u8], args: &[&[u8]]) -> Result<RespValue, ConnectorError> {
        match self {
            Self::Standalone(c) => c.exec_cmd(args),
            Self::Cluster(cl) => cl.exec_keyed_cmd(key, args),
        }
    }

    pub fn group_keys_by_owner(&self, keys: &[String]) -> Vec<((String, u16), Vec<String>)> {
        match self {
            Self::Standalone(c) => vec![((c.endpoint().0.to_string(), c.endpoint().1), keys.to_vec())],
            Self::Cluster(cl) => {
                let mut groups: BTreeMap<(String, u16), Vec<String>> = BTreeMap::new();
                for k in keys {
                    let (h, p) = cl.slot_owner(hash_slot(k.as_bytes()));
                    groups.entry((h.to_string(), p)).or_default().push(k.clone());
                }
                groups.into_iter().collect()
            }
        }
    }

    pub fn set_read_timeout_all(&mut self, dur: Option<Duration>) -> Result<(), ConnectorError> {
        match self {
            Self::Standalone(c) => c.set_read_timeout(dur),
            Self::Cluster(cl) => cl.conns.values().try_for_each(|c| c.set_read_timeout(dur)),
        }
    }
}
