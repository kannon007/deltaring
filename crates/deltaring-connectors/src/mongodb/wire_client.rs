//! Pure Safe-Rust Synchronous MongoDB Wire Protocol Client (`OP_MSG` + `SCRAM-SHA-256`).
//!
//! Zero C driver, zero `tokio`, zero external crates (`#![forbid(unsafe_code)]`).
//! Direct-connect safe behind Docker port mappings, socket-hardened via `tcp_util::configure_sync_tcp`,
//! and reuses `crate::scram::ScramSha256Client` verbatim for mutual RFC 7677 authentication.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use deltaring_connector::ConnectorError;
use serde_json::{json, Map, Value};

use crate::auth_crypto::{base64_decode, base64_encode, crc32c};
use crate::scram::ScramSha256Client;
use crate::tcp_util::{configure_sync_tcp, DEFAULT_TCP_KEEPALIVE_IDLE, DEFAULT_TCP_KEEPALIVE_INTERVAL};

use super::bson_codec::{
    decode_bson_doc_extjson, encode_bson_ordered_doc, extjson_as_f64, extjson_as_i64, BsonArg,
};

pub const OP_MSG: i32 = 2013;
pub const MAX_MONGO_MSG_BYTES: usize = 48 * 1024 * 1024;
const FLAG_CHECKSUM_PRESENT: u32 = 1 << 0;

/// Direct-connect MongoDB wire client configuration.
#[derive(Clone, Debug)]
pub struct MongoWireConfig {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_source: String,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub app_name: String,
}

impl MongoWireConfig {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(), port, username: None, password: None,
            auth_source: "admin".to_string(),
            connect_timeout: Duration::from_secs(5), io_timeout: Duration::from_secs(10),
            app_name: "deltaring-mongo-sidecar".to_string(),
        }
    }
}

/// Decoded MongoDB command reply preserving both Canonical Extended JSON v2 and raw BSON bytes.
#[derive(Clone, Debug)]
pub struct MongoCommandReply {
    pub doc: Map<String, Value>,
    pub raw_bson: Vec<u8>,
}

/// Synchronous direct-connect MongoDB `OP_MSG` wire client.
pub struct MongoWireClient {
    stream: TcpStream,
    next_req_id: i32,
    replica_set_name: Option<String>,
    is_writable_primary: bool,
    max_bson_object_size: usize,
    max_write_batch_size: usize,
}

impl MongoWireClient {
    pub fn connect(cfg: &MongoWireConfig) -> Result<Self, ConnectorError> {
        if cfg.host.trim().is_empty() || cfg.port == 0 {
            return Err(ConnectorError::InvalidInput("MongoDB host and port must be non-empty".into()));
        }
        let addrs: Vec<_> = (cfg.host.as_str(), cfg.port)
            .to_socket_addrs()
            .map_err(|e| ConnectorError::Transport(format!("resolve MongoDB {}:{}: {e}", cfg.host, cfg.port)))?
            .collect();
        if addrs.is_empty() {
            return Err(ConnectorError::Transport(format!("no socket addresses for {}:{}", cfg.host, cfg.port)));
        }
        let (mut last_err, mut connected) = (None, None);
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, cfg.connect_timeout.max(Duration::from_millis(50))) {
                Ok(s) => { connected = Some(s); break; }
                Err(e) => last_err = Some(e),
            }
        }
        let stream = connected.ok_or_else(|| {
            ConnectorError::Transport(format!(
                "connect MongoDB {}:{} failed: {}",
                cfg.host, cfg.port, last_err.map_or_else(|| "unknown".into(), |e| e.to_string())
            ))
        })?;
        configure_sync_tcp(
            &stream, cfg.io_timeout.max(Duration::from_millis(100)),
            DEFAULT_TCP_KEEPALIVE_IDLE, DEFAULT_TCP_KEEPALIVE_INTERVAL,
        ).map_err(|e| ConnectorError::Transport(format!("configure MongoDB TCP socket: {e}")))?;

        let mut client = Self {
            stream, next_req_id: 1, replica_set_name: None, is_writable_primary: false,
            max_bson_object_size: 16 * 1024 * 1024, max_write_batch_size: 100_000,
        };
        client.handshake(&cfg.app_name)?;
        if let Some(user) = cfg.username.as_deref().filter(|u| !u.is_empty()) {
            let pw = cfg.password.as_deref().unwrap_or("");
            let auth_db = if cfg.auth_source.trim().is_empty() { "admin" } else { cfg.auth_source.as_str() };
            client.authenticate_scram_sha256(user, pw, auth_db)?;
        }
        Ok(client)
    }

    pub fn is_replica_set(&self) -> bool { self.replica_set_name.is_some() }
    pub fn replica_set_name(&self) -> Option<&str> { self.replica_set_name.as_deref() }
    pub fn is_writable_primary(&self) -> bool { self.is_writable_primary }
    pub fn max_bson_object_size(&self) -> usize { self.max_bson_object_size }
    pub fn max_write_batch_size(&self) -> usize { self.max_write_batch_size }

    fn handshake(&mut self, app_name: &str) -> Result<(), ConnectorError> {
        let one = json!(1);
        let client_meta = json!({
            "application": { "name": app_name },
            "driver": { "name": "deltaring", "version": "0.1.0" },
            "os": { "type": std::env::consts::OS },
        });
        let reply = self.run_command("admin", &[("hello", BsonArg::Json(&one)), ("client", BsonArg::Json(&client_meta))])?;
        self.replica_set_name = reply.doc.get("setName").and_then(Value::as_str).map(str::to_string);
        self.is_writable_primary = reply
            .doc.get("isWritablePrimary").or_else(|| reply.doc.get("ismaster"))
            .and_then(Value::as_bool).unwrap_or(false);
        if let Some(sz) = reply.doc.get("maxBsonObjectSize").and_then(extjson_as_i64).filter(|&v| v > 0) {
            self.max_bson_object_size = sz as usize;
        }
        if let Some(wb) = reply.doc.get("maxWriteBatchSize").and_then(extjson_as_i64).filter(|&v| v > 0) {
            self.max_write_batch_size = wb as usize;
        }
        Ok(())
    }

    fn authenticate_scram_sha256(&mut self, username: &str, password: &str, auth_source: &str) -> Result<(), ConnectorError> {
        let mut scram = ScramSha256Client::new(username, password)
            .map_err(|e| ConnectorError::InvalidInput(format!("SCRAM-SHA-256 init: {e}")))?;
        let (one, mech, opts) = (json!(1), json!("SCRAM-SHA-256"), json!({ "skipEmptyExchange": true }));
        let first_payload = binary_extjson(scram.client_first_message().as_bytes());
        let r1 = self.run_command(auth_source, &[
            ("saslStart", BsonArg::Json(&one)), ("mechanism", BsonArg::Json(&mech)),
            ("payload", BsonArg::Json(&first_payload)), ("autoAuthorize", BsonArg::Json(&one)),
            ("options", BsonArg::Json(&opts)),
        ])?;
        let conv_id = r1.doc.get("conversationId").and_then(extjson_as_i64)
            .ok_or_else(|| ConnectorError::Protocol("MongoDB saslStart missing conversationId".into()))?;
        let sf_bytes = extract_binary_payload(&r1.doc)?;
        let server_first = std::str::from_utf8(&sf_bytes).map_err(|_| ConnectorError::Protocol("non-UTF8 SCRAM server-first".into()))?;
        let client_final = scram.process_server_first(server_first)
            .map_err(|e| ConnectorError::Transport(format!("MongoDB SCRAM-SHA-256 challenge failed: {e}")))?;

        let (conv_val, final_payload) = (json!(conv_id as i32), binary_extjson(client_final.as_bytes()));
        let r2 = self.run_command(auth_source, &[
            ("saslContinue", BsonArg::Json(&one)), ("conversationId", BsonArg::Json(&conv_val)),
            ("payload", BsonArg::Json(&final_payload)),
        ])?;
        let fin_bytes = extract_binary_payload(&r2.doc)?;
        let server_final = std::str::from_utf8(&fin_bytes).map_err(|_| ConnectorError::Protocol("non-UTF8 SCRAM server-final".into()))?;
        scram.verify_server_final(server_final)
            .map_err(|e| ConnectorError::Transport(format!("MongoDB SCRAM-SHA-256 server verify failed: {e}")))?;

        let mut done = r2.doc.get("done").and_then(Value::as_bool).unwrap_or(false);
        if !done {
            let empty_payload = binary_extjson(&[]);
            let r3 = self.run_command(auth_source, &[
                ("saslContinue", BsonArg::Json(&one)), ("conversationId", BsonArg::Json(&conv_val)),
                ("payload", BsonArg::Json(&empty_payload)),
            ])?;
            done = r3.doc.get("done").and_then(Value::as_bool).unwrap_or(false);
        }
        if !done || !scram.is_verified() {
            return Err(ConnectorError::Transport("MongoDB SCRAM-SHA-256 did not complete".into()));
        }
        Ok(())
    }

    pub fn run_command(&mut self, db: &str, entries: &[(&str, BsonArg<'_>)]) -> Result<MongoCommandReply, ConnectorError> {
        self.run_command_with_seq(db, entries, None)
    }

    pub fn run_command_with_seq(
        &mut self,
        db: &str,
        entries: &[(&str, BsonArg<'_>)],
        doc_seq: Option<(&str, &[Vec<u8>])>,
    ) -> Result<MongoCommandReply, ConnectorError> {
        let db_val = Value::String(db.to_string());
        let mut all_entries: Vec<(&str, BsonArg<'_>)> = Vec::with_capacity(entries.len() + 1);
        let mut has_db = false;
        for (k, v) in entries {
            if *k == "$db" { has_db = true; }
            all_entries.push((*k, match v {
                BsonArg::Json(j) => BsonArg::Json(j),
                BsonArg::RawDoc(r) => BsonArg::RawDoc(r),
                BsonArg::RawArray(a) => BsonArg::RawArray(a),
            }));
        }
        if !has_db { all_entries.push(("$db", BsonArg::Json(&db_val))); }
        let body_bson = encode_bson_ordered_doc(&all_entries)?;
        let req_id = self.next_req_id;
        self.next_req_id = self.next_req_id.wrapping_add(1).max(1);

        let mut payload = Vec::with_capacity(21 + body_bson.len() + 64);
        payload.extend_from_slice(&0i32.to_le_bytes());
        payload.extend_from_slice(&req_id.to_le_bytes());
        payload.extend_from_slice(&0i32.to_le_bytes());
        payload.extend_from_slice(&OP_MSG.to_le_bytes());
        payload.extend_from_slice(&0u32.to_le_bytes());
        payload.push(0u8);
        payload.extend_from_slice(&body_bson);

        if let Some((ident, docs)) = doc_seq {
            if ident.as_bytes().contains(&0) {
                return Err(ConnectorError::InvalidInput("OP_MSG sequence identifier contains NUL".into()));
            }
            payload.push(1u8);
            let sec_start = payload.len();
            payload.extend_from_slice(&0i32.to_le_bytes());
            payload.extend_from_slice(ident.as_bytes());
            payload.push(0);
            for d in docs { payload.extend_from_slice(d); }
            let sec_len = payload.len() - sec_start;
            payload[sec_start..sec_start + 4].copy_from_slice(&(sec_len as i32).to_le_bytes());
        }
        if payload.len() > MAX_MONGO_MSG_BYTES {
            return Err(ConnectorError::Protocol(format!("MongoDB OP_MSG request {}B exceeds {}B limit", payload.len(), MAX_MONGO_MSG_BYTES)));
        }
        let msg_len = payload.len() as i32;
        payload[0..4].copy_from_slice(&msg_len.to_le_bytes());
        self.stream.write_all(&payload).and_then(|()| self.stream.flush())
            .map_err(|e| ConnectorError::Transport(format!("MongoDB write OP_MSG: {e}")))?;
        self.read_op_msg_reply(req_id)
    }

    fn read_op_msg_reply(&mut self, expected_req_id: i32) -> Result<MongoCommandReply, ConnectorError> {
        let mut hdr = [0u8; 16];
        self.stream.read_exact(&mut hdr).map_err(|e| ConnectorError::Transport(format!("MongoDB read OP_MSG header: {e}")))?;
        let msg_len = i32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let resp_to = i32::from_le_bytes([hdr[8], hdr[9], hdr[10], hdr[11]]);
        let op_code = i32::from_le_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
        if msg_len < 21 || (msg_len as usize) > MAX_MONGO_MSG_BYTES {
            return Err(ConnectorError::Protocol(format!("invalid MongoDB OP_MSG length {msg_len}")));
        }
        if resp_to != expected_req_id {
            return Err(ConnectorError::Protocol(format!("MongoDB responseTo mismatch: expected {expected_req_id}, got {resp_to}")));
        }
        if op_code != OP_MSG {
            return Err(ConnectorError::Protocol(format!("unexpected MongoDB opCode {op_code} (expected {OP_MSG})")));
        }
        let mut full = vec![0u8; msg_len as usize];
        full[..16].copy_from_slice(&hdr);
        self.stream.read_exact(&mut full[16..]).map_err(|e| ConnectorError::Transport(format!("MongoDB read OP_MSG body: {e}")))?;

        let flags = u32::from_le_bytes([full[16], full[17], full[18], full[19]]);
        if (flags & 0x0000_FFFE) != 0 {
            return Err(ConnectorError::Protocol(format!("unsupported required OP_MSG flags {flags:#010x}")));
        }
        let body_end = if (flags & FLAG_CHECKSUM_PRESENT) != 0 {
            if full.len() < 25 { return Err(ConnectorError::Protocol("truncated OP_MSG checksum".into())); }
            let end = full.len() - 4;
            let expected_crc = u32::from_le_bytes(full[end..].try_into().expect("4B"));
            if expected_crc != crc32c(&full[..end]) {
                return Err(ConnectorError::Protocol("MongoDB OP_MSG CRC32C checksum mismatch".into()));
            }
            end
        } else {
            full.len()
        };

        let (mut pos, mut body_raw) = (20usize, None);
        while pos < body_end {
            let kind = full[pos];
            pos += 1;
            if pos + 4 > body_end { return Err(ConnectorError::Protocol("truncated OP_MSG section".into())); }
            let slen = i32::from_le_bytes(full[pos..pos + 4].try_into().expect("4B"));
            if slen < 5 || pos + (slen as usize) > body_end {
                return Err(ConnectorError::Protocol("invalid OP_MSG section length".into()));
            }
            match kind {
                0 => body_raw = Some(full[pos..pos + (slen as usize)].to_vec()),
                1 => {}
                other => return Err(ConnectorError::Protocol(format!("unsupported OP_MSG section kind {other}"))),
            }
            pos += slen as usize;
        }
        let raw_bson = body_raw.ok_or_else(|| ConnectorError::Protocol("OP_MSG reply missing section 0 body".into()))?;
        let doc = decode_bson_doc_extjson(&raw_bson)?;
        if (doc.get("ok").and_then(extjson_as_f64).unwrap_or(0.0) - 1.0).abs() > f64::EPSILON {
            let code = doc.get("code").and_then(extjson_as_i64).unwrap_or(-1);
            let errmsg = doc.get("errmsg").and_then(Value::as_str).unwrap_or("unknown MongoDB error");
            return Err(ConnectorError::Transport(format!("MongoDB command failed (code {code}): {errmsg}")));
        }
        Ok(MongoCommandReply { doc, raw_bson })
    }
}

fn binary_extjson(bytes: &[u8]) -> Value {
    json!({ "$binary": { "base64": base64_encode(bytes), "subType": "00" } })
}

fn extract_binary_payload(doc: &Map<String, Value>) -> Result<Vec<u8>, ConnectorError> {
    let b64 = doc.get("payload").and_then(Value::as_object)
        .and_then(|o| o.get("$binary")).and_then(Value::as_object)
        .and_then(|b| b.get("base64")).and_then(Value::as_str)
        .ok_or_else(|| ConnectorError::Protocol("MongoDB SCRAM reply missing $binary payload".into()))?;
    base64_decode(b64).map_err(|e| ConnectorError::Protocol(format!("decode SCRAM base64: {e}")))
}
