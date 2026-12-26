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

    /// Queries `CLUSTER SLOTS` across known live masters (falling back to seed) and rebuilds slot map.
    pub fn refresh_slots(&mut self) -> Result<(), ConnectorError> {
        let mut candidates = self.master_endpoints();
        let seed = (self.seed_cfg.host.clone(), self.seed_cfg.port);
        if !candidates.contains(&seed) { candidates.push(seed); }
        let mut last_err = None;
        for (h, p) in candidates {
            let reply = match self.conn_for(&h, p).and_then(|c| c.exec_str_cmd(&["CLUSTER", "SLOTS"])) {
                Ok(v) => v,
                Err(e) => {
                    self.evict_conn(&h, p);
                    last_err = Some(e);
                    continue;
                }
            };
            if let Err(e) = RedisClient::check_reply_ok(&reply, "CLUSTER SLOTS") {
                last_err = Some(e);
                continue;
            }
            let Some(items) = reply.into_array() else {
                last_err = Some(ConnectorError::Protocol("Redis CLUSTER SLOTS returned non-array".into()));
                continue;
            };
            let mut parsed = Vec::with_capacity(items.len());
            for entry in items {
                let Some(arr) = entry.as_array().filter(|a| a.len() >= 3) else { continue };
                let (Some(s), Some(e)) = (arr[0].as_i64(), arr[1].as_i64()) else { continue };
                let Some(m) = arr[2].as_array().filter(|m| m.len() >= 2) else { continue };
                let raw_host = m[0].as_str().unwrap_or("").trim();
                let host = if raw_host.is_empty() { h.clone() } else { raw_host.to_string() };
                let Some(port) = m[1].as_i64().and_then(|pt| u16::try_from(pt).ok()) else { continue };
                if (0..16_384).contains(&s) && (s..16_384).contains(&e) {
                    parsed.push(SlotRange { start: s as u16, end: e as u16, host, port });
                }
            }
            if parsed.is_empty() {
                last_err = Some(ConnectorError::Protocol("Redis CLUSTER SLOTS returned empty slot map".into()));
                continue;
            }
            parsed.sort_by_key(|r| r.start);
            self.slots = parsed;
            return Ok(());
        }
        Err(last_err.unwrap_or_else(|| ConnectorError::Transport("Redis CLUSTER SLOTS failed on all nodes".into())))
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

    pub fn evict_conn(&mut self, host: &str, port: u16) {
        self.conns.remove(&(host.to_string(), port));
    }

    pub fn conn_for(&mut self, host: &str, port: u16) -> Result<&mut RedisClient, ConnectorError> {
        let key = (host.to_string(), port);
        if self.conns.get(&key).is_some_and(RedisClient::is_poisoned) {
            self.conns.remove(&key);
        }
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
        let (mut saw_moved, mut refreshed_on_transport, mut redirects) = (false, false, 0usize);
        let max_cmds = pipeline_batch.max(2);
        let max_bytes = max_pipeline_bytes.max(1024);

        while !pending.is_empty() {
            let mut by_node: BTreeMap<(String, u16), Vec<(usize, bool)>> = BTreeMap::new();
            for (idx, h, p, ask) in pending.drain(..) {
                by_node.entry((h, p)).or_default().push((idx, ask));
            }
            let mut next_pending = Vec::new();
            let mut transport_err: Option<ConnectorError> = None;
            let (mut wire_buf, mut sent_meta) = (Vec::new(), Vec::new());
            for ((host, port), items) in by_node {
                wire_buf.clear(); sent_meta.clear();
                let mut wire_cmds = 0usize;
                for &(idx, ask) in &items {
                    let cmd_slice = batch.cmd_bytes(idx);
                    let (add_cmds, add_bytes) = if ask { (2, cmd_slice.len() + 16) } else { (1, cmd_slice.len()) };
                    if wire_cmds > 0 && (wire_cmds + add_cmds > max_cmds || wire_buf.len() + add_bytes > max_bytes) {
                        if let Err(e) = self.flush_chunk(&host, port, &wire_buf, wire_cmds, &sent_meta, &mut results, &mut next_pending, &mut saw_moved) {
                            if !refreshed_on_transport && matches!(e, ConnectorError::Transport(_) | ConnectorError::Io(_)) {
                                transport_err = Some(e); break;
                            }
                            return Err(e);
                        }
                        wire_buf.clear(); sent_meta.clear(); wire_cmds = 0;
                    }
                    if ask { encode_command_strs(&mut wire_buf, &["ASKING"]); }
                    wire_buf.extend_from_slice(cmd_slice);
                    sent_meta.push((idx, ask));
                    wire_cmds += add_cmds;
                }
                if transport_err.is_some() { break; }
                if wire_cmds > 0 {
                    if let Err(e) = self.flush_chunk(&host, port, &wire_buf, wire_cmds, &sent_meta, &mut results, &mut next_pending, &mut saw_moved) {
                        if !refreshed_on_transport && matches!(e, ConnectorError::Transport(_) | ConnectorError::Io(_)) {
                            transport_err = Some(e); break;
                        }
                        return Err(e);
                    }
                }
            }
            if let Some(orig_err) = transport_err {
                refreshed_on_transport = true;
                self.refresh_slots().map_err(|_| orig_err)?;
                pending = (0..total).filter(|&i| results[i].is_none()).map(|i| {
                    let (h, p) = self.slot_owner(batch.slots[i]);
                    (i, h.to_string(), p, false)
                }).collect();
                continue;
            }
            if !next_pending.is_empty() {
                redirects += 1;
                if redirects >= MAX_CLUSTER_REDIRECTS {
                    return Err(ConnectorError::Protocol("Redis cluster redirect limit exceeded".into()));
                }
            }
            pending = next_pending;
        }
        if saw_moved { let _ = self.refresh_slots(); }
        Ok(results.into_iter().map(|v| v.unwrap_or(RespValue::Null)).collect())
    }

    /// Evicts a dead endpoint, refreshes `CLUSTER SLOTS`, and returns the new owner for `route_key`.
    pub fn failover_slot_owner(
        &mut self, dead_host: &str, dead_port: u16, route_key: &[u8],
    ) -> Result<(String, u16), ConnectorError> {
        self.evict_conn(dead_host, dead_port);
        self.refresh_slots()?;
        let (h, p) = self.slot_owner(hash_slot(route_key));
        Ok((h.to_string(), p))
    }

    #[allow(clippy::too_many_arguments)]
    fn flush_chunk(
        &mut self, host: &str, port: u16, wire_buf: &[u8], wire_cmds: usize, sent_meta: &[(usize, bool)],
        results: &mut [Option<RespValue>], next_pending: &mut Vec<(usize, String, u16, bool)>, saw_moved: &mut bool,
    ) -> Result<(), ConnectorError> {
        let replies = match self.conn_for(host, port).and_then(|c| c.exec_pipeline(wire_buf, wire_cmds)) {
            Ok(r) => r,
            Err(e) => {
                if matches!(e, ConnectorError::Transport(_) | ConnectorError::Io(_)) {
                    self.evict_conn(host, port);
                }
                return Err(e);
            }
        };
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

    pub fn set_read_timeout_all(&mut self, dur: Option<Duration>) -> Result<(), ConnectorError> {
        self.conns.values_mut().try_for_each(|c| c.set_read_timeout(dur))
    }
}

pub use super::session::RedisSession;
