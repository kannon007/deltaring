//! Synchronous NATS JetStream `$JS.API.*` Pull Consumer & Pipelined Publish Client
//! (`nats::jetstream`).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use deltaring_connector::ConnectorError;
use serde::Deserialize;

use super::jetstream_consumer::{
    encode_create_pull_consumer_req, encode_ephemeral_pull_consumer_req, encode_pull_next_req,
    parse_consumer_info_resp, validate_existing_pull_consumer,
};
use super::wire::{
    append_hpub_frame, append_pub_frame, append_sub_unsub, NatsConnectOptions, NatsServerInfo,
    NatsWireConn,
};

static NEXT_CLIENT_NONCE: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Default, Deserialize)]
pub struct JsApiError {
    #[serde(default)] pub code: u16,
    #[serde(default)] pub err_code: u32,
    #[serde(default)] pub description: String,
}

#[derive(Clone, Debug, Default)]
pub struct StreamInfo {
    pub name: String, pub subjects: Vec<String>, pub messages: u64, pub bytes: u64,
    pub first_seq: u64, pub last_seq: u64, pub consumer_count: u64,
}

#[derive(Clone, Debug, Default)]
pub struct ConsumerInfo {
    pub stream_name: String, pub name: String, pub durable_name: String,
    pub ack_policy: String, pub ack_wait_ns: u64,
    pub deliver_subject: Option<String>, pub filter_subject: Option<String>,
    pub filter_subjects: Vec<String>, pub delivered_stream_seq: u64,
    pub ack_floor_stream_seq: u64, pub ack_floor_consumer_seq: u64, pub num_pending: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsAckMeta {
    pub delivered: u64, pub stream_seq: u64, pub consumer_seq: u64,
    pub timestamp_ms: i64, pub num_pending: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsMessage {
    pub subject: String, pub stream_seq: u64, pub consumer_seq: u64, pub timestamp_ms: i64,
    pub ack_reply: Option<String>, pub headers: Vec<(String, String)>, pub payload: Vec<u8>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct PubAck {
    #[serde(default)] pub stream: String, #[serde(default)] pub seq: u64,
    #[serde(default)] pub duplicate: bool, #[serde(default)] pub error: Option<JsApiError>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PublishBatchReport {
    pub total_acked: u64, pub duplicate_count: u64, pub max_seq: u64, pub dup_flags: Vec<bool>,
}

#[derive(Deserialize)]
struct StreamInfoResp {
    #[serde(default)] config: Option<StreamCfgWire>,
    #[serde(default)] state: Option<StreamStateWire>,
    #[serde(default)] error: Option<JsApiError>,
}
#[derive(Default, Deserialize)]
struct StreamCfgWire { #[serde(default)] name: String, #[serde(default)] subjects: Vec<String> }
#[derive(Default, Deserialize)]
struct StreamStateWire {
    #[serde(default)] messages: u64, #[serde(default)] bytes: u64,
    #[serde(default)] first_seq: u64, #[serde(default)] last_seq: u64, #[serde(default)] consumer_count: u64,
}

/// Parses JetStream `$JS.ACK.*` reply subject (v1 9-token, v2 11/12-token domain, or 6-token).
pub fn parse_js_ack_reply(reply: &str) -> Option<JsAckMeta> {
    let parts: Vec<&str> = reply.split('.').collect();
    if parts.len() < 6 || parts[0] != "$JS" || parts[1] != "ACK" { return None; }
    if parts.len() >= 11 {
        return Some(JsAckMeta {
            delivered: parts[6].parse().ok()?, stream_seq: parts[7].parse().ok()?,
            consumer_seq: parts[8].parse().ok()?, timestamp_ms: parts[9].parse::<i64>().ok()? / 1_000_000,
            num_pending: parts[10].parse().ok()?,
        });
    }
    let (delivered, stream_seq) = (parts[4].parse().ok()?, parts[5].parse().ok()?);
    let consumer_seq = parts.get(6).and_then(|s| s.parse().ok()).unwrap_or(stream_seq);
    let ts_ns = parts.get(7).and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
    let num_pending = parts.get(8).and_then(|s| s.parse().ok()).unwrap_or(0);
    Some(JsAckMeta { delivered, stream_seq, consumer_seq, timestamp_ms: ts_ns / 1_000_000, num_pending })
}

pub struct JetStreamClient {
    connect_opts: NatsConnectOptions,
    conn: NatsWireConn,
    inbox_prefix: String,
    next_sid: u64,
    next_req: u64,
    tx_buf: Vec<u8>,
}

fn fresh_inbox_prefix() -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as u64;
    let seq = NEXT_CLIENT_NONCE.fetch_add(1, Ordering::Relaxed);
    format!("_INBOX.dr.{:x}.{:x}.{:x}", std::process::id(), ns, seq)
}

fn is_dead_socket_err(err: &ConnectorError) -> bool {
    let ConnectorError::Transport(msg) = err else { return false };
    let lower = msg.to_ascii_lowercase();
    !lower.contains("timed out")
        && (lower.contains("eof")
            || lower.contains("write failed")
            || lower.contains("read failed")
            || lower.contains("read nats")
            || lower.contains("reset")
            || lower.contains("broken pipe")
            || lower.contains("aborted")
            || lower.contains("closed"))
}

impl JetStreamClient {
    pub fn connect(opts: &NatsConnectOptions) -> Result<Self, ConnectorError> {
        let conn = NatsWireConn::connect(opts)?;
        Ok(Self {
            connect_opts: opts.clone(),
            conn,
            inbox_prefix: fresh_inbox_prefix(),
            next_sid: 1,
            next_req: 1,
            tx_buf: Vec::with_capacity(16 * 1024),
        })
    }

    /// Re-establishes the underlying NATS TCP/TLS connection using stored [`NatsConnectOptions`].
    pub fn reconnect(&mut self) -> Result<(), ConnectorError> {
        let conn = NatsWireConn::connect(&self.connect_opts)?;
        self.conn = conn;
        self.inbox_prefix = fresh_inbox_prefix();
        self.next_sid = 1;
        self.next_req = 1;
        Ok(())
    }

    pub fn server_info(&self) -> &NatsServerInfo { self.conn.server_info() }
    pub fn is_tls(&self) -> bool { self.conn.is_tls() }
    pub fn ping(&mut self) -> Result<(), ConnectorError> { self.conn.ping() }

    pub fn alloc_reply_inbox(&mut self, tag: &str) -> String {
        let n = self.next_req;
        self.next_req = self.next_req.wrapping_add(1);
        format!("{}.{tag}.{n}", self.inbox_prefix)
    }

    fn alloc_sid(&mut self) -> u64 { let s = self.next_sid; self.next_sid = self.next_sid.wrapping_add(1).max(1); s }

    pub fn check_max_payload(&self, wire_payload_bytes: usize) -> Result<(), ConnectorError> {
        let limit = self.conn.server_info().max_payload;
        if limit > 0 && wire_payload_bytes > limit {
            return Err(ConnectorError::InvalidInput(format!("NATS payload size {wire_payload_bytes} exceeds server max_payload {limit}")));
        }
        Ok(())
    }

    fn request_raw(&mut self, subject: &str, body: &[u8]) -> Result<Vec<u8>, ConnectorError> {
        self.check_max_payload(body.len())?;
        let (sid, inbox) = (self.alloc_sid(), self.alloc_reply_inbox("api"));
        self.tx_buf.clear();
        append_sub_unsub(&mut self.tx_buf, &inbox, sid, Some(1))?;
        append_pub_frame(&mut self.tx_buf, subject, Some(&inbox), body)?;
        self.conn.write_raw_and_flush(&self.tx_buf)?;
        let timeout = self.conn.io_timeout();
        let msg = self.conn.next_msg_for_sid(sid, Some(timeout))?
            .ok_or_else(|| ConnectorError::Transport(format!("NATS request '{subject}' timed out")))?;
        if msg.status == Some(503) {
            return Err(ConnectorError::Protocol(format!("NATS JetStream no responders on '{subject}'")));
        }
        if let Some(st) = msg.status.filter(|&s| s >= 400) {
            return Err(ConnectorError::Protocol(format!(
                "NATS request '{subject}' status={st} ({})", msg.status_description.as_deref().unwrap_or("")
            )));
        }
        Ok(msg.payload)
    }

    fn request_raw_idempotent(&mut self, subject: &str, body: &[u8]) -> Result<Vec<u8>, ConnectorError> {
        match self.request_raw(subject, body) {
            Ok(v) => Ok(v),
            Err(e) if is_dead_socket_err(&e) => {
                self.reconnect()?;
                self.request_raw(subject, body)
            }
            Err(e) => Err(e),
        }
    }

    pub fn stream_info(&mut self, stream: &str) -> Result<StreamInfo, ConnectorError> {
        let raw = self.request_raw_idempotent(&format!("$JS.API.STREAM.INFO.{stream}"), b"{}")?;
        let resp: StreamInfoResp = serde_json::from_slice(&raw)
            .map_err(|e| ConnectorError::Protocol(format!("parse STREAM.INFO.{stream}: {e}")))?;
        check_js_err(&format!("STREAM.INFO.{stream}"), resp.error.as_ref())?;
        let (cfg, st) = (resp.config.unwrap_or_default(), resp.state.unwrap_or_default());
        Ok(StreamInfo {
            name: if cfg.name.is_empty() { stream.to_string() } else { cfg.name },
            subjects: cfg.subjects, messages: st.messages, bytes: st.bytes,
            first_seq: st.first_seq, last_seq: st.last_seq, consumer_count: st.consumer_count,
        })
    }

    pub fn consumer_info(&mut self, stream: &str, durable: &str) -> Result<Option<ConsumerInfo>, ConnectorError> {
        let raw = self.request_raw_idempotent(&format!("$JS.API.CONSUMER.INFO.{stream}.{durable}"), b"{}")?;
        parse_consumer_info_resp(&raw, &format!("CONSUMER.INFO.{stream}.{durable}"), stream, durable, true)
    }

    pub fn create_pull_consumer(
        &mut self, stream: &str, durable: &str, filter_subject: &str, ack_wait_ms: u64, start_seq: Option<u64>,
    ) -> Result<ConsumerInfo, ConnectorError> {
        let body = encode_create_pull_consumer_req(stream, durable, filter_subject, ack_wait_ms, start_seq)?;
        let raw = self.request_raw(&format!("$JS.API.CONSUMER.CREATE.{stream}.{durable}"), &body)?;
        parse_consumer_info_resp(&raw, &format!("CONSUMER.CREATE.{stream}.{durable}"), stream, durable, false)?
            .ok_or_else(|| ConnectorError::Protocol(format!("empty CONSUMER.CREATE.{stream}.{durable}")))
    }

    pub fn ensure_pull_consumer(
        &mut self, stream: &str, durable: &str, filter_subject: &str, ack_wait_ms: u64, start_seq: Option<u64>,
    ) -> Result<ConsumerInfo, ConnectorError> {
        if let Some(existing) = self.consumer_info(stream, durable)? {
            validate_existing_pull_consumer(&existing, filter_subject)?;
            return Ok(existing);
        }
        self.create_pull_consumer(stream, durable, filter_subject, ack_wait_ms, start_seq)
    }

    /// Creates an ephemeral ordered pull consumer (`ack_policy: "none"`, `opt_start_seq`) for snapshot splits.
    pub fn create_ephemeral_pull_consumer(&mut self, stream: &str, filter_subject: &str, start_seq: u64) -> Result<String, ConnectorError> {
        let body = encode_ephemeral_pull_consumer_req(stream, filter_subject, start_seq)?;
        let raw = self.request_raw(&format!("$JS.API.CONSUMER.CREATE.{stream}"), &body)?;
        let info = parse_consumer_info_resp(&raw, &format!("CONSUMER.CREATE.{stream}"), stream, "", false)?
            .ok_or_else(|| ConnectorError::Protocol(format!("empty ephemeral CONSUMER.CREATE.{stream}")))?;
        if info.name.is_empty() {
            return Err(ConnectorError::Protocol(format!("JetStream ephemeral CONSUMER.CREATE.{stream} returned empty name")));
        }
        Ok(info.name)
    }

    pub fn delete_consumer(&mut self, stream: &str, consumer: &str) -> Result<(), ConnectorError> {
        let _ = self.request_raw(&format!("$JS.API.CONSUMER.DELETE.{stream}.{consumer}"), b"{}")?;
        Ok(())
    }

    /// Pulls up to `batch_size` messages via `$JS.API.CONSUMER.MSG.NEXT.<stream>.<durable>`,
    /// handling `404`/`408` idle/timeout status HMSG frames cleanly and reconnecting once on dead sockets.
    pub fn pull_batch(
        &mut self, stream: &str, durable: &str, batch_size: usize, expires: Duration, no_wait: bool,
    ) -> Result<Vec<JsMessage>, ConnectorError> {
        match self.pull_batch_once(stream, durable, batch_size, expires, no_wait) {
            Ok(msgs) => Ok(msgs),
            Err(e) if is_dead_socket_err(&e) => {
                self.reconnect()?;
                self.pull_batch_once(stream, durable, batch_size, expires, no_wait)
            }
            Err(e) => Err(e),
        }
    }

    fn pull_batch_once(
        &mut self, stream: &str, durable: &str, batch_size: usize, expires: Duration, no_wait: bool,
    ) -> Result<Vec<JsMessage>, ConnectorError> {
        let (batch, sid, inbox) = (batch_size.max(1), self.alloc_sid(), self.alloc_reply_inbox("pull"));
        let (body, budget) = encode_pull_next_req(batch, expires, self.conn.io_timeout(), no_wait)?;
        let subj = format!("$JS.API.CONSUMER.MSG.NEXT.{stream}.{durable}");
        self.tx_buf.clear();
        append_sub_unsub(&mut self.tx_buf, &inbox, sid, None)?;
        append_pub_frame(&mut self.tx_buf, &subj, Some(&inbox), &body)?;
        self.conn.write_raw_and_flush(&self.tx_buf)?;

        let deadline = Instant::now() + budget;
        let (mut out, mut err_out) = (Vec::with_capacity(batch.min(256)), None);
        while out.len() < batch {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() { break; }
            let msg = match self.conn.next_msg_for_sid(sid, Some(rem)) {
                Ok(Some(m)) => m, Ok(None) => break, Err(e) => { err_out = Some(e); break; }
            };
            if let Some(st) = msg.status {
                match st {
                    100 => continue,
                    404 | 408 => break,
                    409 if msg.status_description.as_deref().is_some_and(|d| d.contains("Batch Completed") || d.contains("MaxBytes")) => break,
                    _ => { err_out = Some(ConnectorError::Protocol(format!("JetStream pull status={st} ({})", msg.status_description.as_deref().unwrap_or("")))); break; }
                }
            }
            let meta = msg.reply_to.as_deref().and_then(parse_js_ack_reply);
            out.push(JsMessage {
                subject: msg.subject, stream_seq: meta.as_ref().map_or(0, |m| m.stream_seq),
                consumer_seq: meta.as_ref().map_or(0, |m| m.consumer_seq),
                timestamp_ms: meta.as_ref().map_or(0, |m| m.timestamp_ms),
                ack_reply: msg.reply_to, headers: msg.headers, payload: msg.payload,
            });
        }
        let _ = self.conn.unsub(sid, None);
        if let Some(e) = err_out { return Err(e); }
        Ok(out)
    }

    pub fn ack_batch(&mut self, replies: &[String]) -> Result<(), ConnectorError> { self.ack_signal_batch(replies, b"+ACK") }
    pub fn nak_batch(&mut self, replies: &[String]) -> Result<(), ConnectorError> { self.ack_signal_batch(replies, b"-NAK") }

    fn ack_signal_batch(&mut self, replies: &[String], sig: &[u8]) -> Result<(), ConnectorError> {
        if replies.is_empty() { return Ok(()); }
        self.tx_buf.clear();
        for r in replies { append_pub_frame(&mut self.tx_buf, r, None, sig)?; }
        self.conn.write_raw_and_flush(&self.tx_buf)
    }

    /// Allocates a fresh reply inbox and re-frames `HPUB` bytes on every attempt (incl. reconnect).
    pub fn publish_framed_with_retry<F>(
        &mut self, msg_count: usize, wire_buf: &mut Vec<u8>, mut frame_fn: F,
    ) -> Result<PublishBatchReport, ConnectorError>
    where F: FnMut(&str, &mut Vec<u8>) -> Result<(), ConnectorError> {
        if msg_count == 0 { return Ok(PublishBatchReport::default()); }
        let inbox0 = self.alloc_reply_inbox("pub");
        wire_buf.clear(); frame_fn(&inbox0, wire_buf)?;
        match self.publish_preframed_chunk(&inbox0, msg_count, wire_buf) {
            Ok(rep) => Ok(rep),
            Err(e) if is_dead_socket_err(&e) => {
                self.reconnect()?;
                let inbox1 = self.alloc_reply_inbox("pub");
                wire_buf.clear(); frame_fn(&inbox1, wire_buf)?;
                self.publish_preframed_chunk(&inbox1, msg_count, wire_buf)
            }
            Err(e) => Err(e),
        }
    }

    /// Pipelines pre-framed `HPUB` bytes in 1 flush and drains `msg_count` JetStream `PubAck`s.
    pub fn publish_preframed_chunk(
        &mut self, reply_inbox: &str, msg_count: usize, hpub_wire_bytes: &[u8],
    ) -> Result<PublishBatchReport, ConnectorError> {
        if msg_count == 0 { return Ok(PublishBatchReport::default()); }
        let sid = self.alloc_sid();
        self.tx_buf.clear();
        append_sub_unsub(&mut self.tx_buf, reply_inbox, sid, Some(msg_count as u64))?;
        self.tx_buf.extend_from_slice(hpub_wire_bytes);
        self.conn.write_raw_and_flush(&self.tx_buf)?;

        let deadline = Instant::now() + self.conn.io_timeout();
        let mut rep = PublishBatchReport { dup_flags: Vec::with_capacity(msg_count), ..Default::default() };
        let res = (|| -> Result<(), ConnectorError> {
            for idx in 0..msg_count {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() { return Err(ConnectorError::Transport(format!("JetStream PubAck timed out at {idx}/{msg_count}"))); }
                let msg = self.conn.next_msg_for_sid(sid, Some(rem))?
                    .ok_or_else(|| ConnectorError::Transport(format!("JetStream PubAck timed out at {idx}/{msg_count}")))?;
                if msg.status == Some(503) { return Err(ConnectorError::Protocol("JetStream publish 503 No Responders".into())); }
                if let Some(st) = msg.status.filter(|&s| s >= 400) {
                    return Err(ConnectorError::Protocol(format!("JetStream publish status={st} ({})", msg.status_description.as_deref().unwrap_or(""))));
                }
                let ack: PubAck = serde_json::from_slice(&msg.payload)
                    .map_err(|e| ConnectorError::Protocol(format!("invalid JetStream PubAck JSON: {e}")))?;
                check_js_err("PubAck", ack.error.as_ref())?;
                rep.total_acked += 1;
                if ack.duplicate { rep.duplicate_count += 1; }
                rep.dup_flags.push(ack.duplicate);
                rep.max_seq = rep.max_seq.max(ack.seq);
            }
            Ok(())
        })();
        if let Err(e) = res { let _ = self.conn.unsub(sid, None); return Err(e); }
        Ok(rep)
    }

    pub fn publish_batch(&mut self, subject: &str, items: &[(&str, &[u8])]) -> Result<PublishBatchReport, ConnectorError> {
        for &(msg_id, payload) in items {
            self.check_max_payload((12 + "Nats-Msg-Id".len() + 2 + msg_id.len() + 2).saturating_add(payload.len()))?;
        }
        let mut framed = Vec::with_capacity(items.len() * 96);
        self.publish_framed_with_retry(items.len(), &mut framed, |inbox, buf| {
            for &(msg_id, payload) in items { append_hpub_frame(buf, subject, Some(inbox), &[("Nats-Msg-Id", msg_id)], payload)?; }
            Ok(())
        })
    }
}

pub(super) fn check_js_err(op: &str, err: Option<&JsApiError>) -> Result<(), ConnectorError> {
    if let Some(e) = err {
        return Err(ConnectorError::Protocol(format!("JetStream {op} error {}: {} (err_code={})", e.code, e.description, e.err_code)));
    }
    Ok(())
}
