//! Pure Safe Rust synchronous PostgreSQL v3 non-replication TCP query client (`deltaring-connector` / `deltaring-connectors` / `deltaring-gateway`).
//!
//! Connects without `replication=database`, sets canonical ISO/UTC/UTF8/hex session GUCs,
//! executes Simple Query (`'Q'`) requests, parses `RowDescription` (`'T'`) and raw-byte
//! `DataRow` (`'D'`) payloads, and ALWAYS drains until `ReadyForQuery` (`'Z'`) after
//! `ErrorResponse` (`'E'`) so the TCP stream never desynchronizes across queries.

use std::collections::HashSet;
use std::io::{Read, Write};

use crate::pg_wal::auth::{
    build_pg_startup_packet, connect_pg_transport, parse_pg_error_fields, run_pg_startup_auth,
};
use crate::pg_wal::client::PgReplicationClientConfig;
use crate::pg_wal::cloud_compat::PgServerCapabilities;
use crate::pg_wal::wire::PgWalError;
use crate::tls_transport::BufferedTransport;

const MAX_BACKEND_FRAME_BYTES: usize = 64 * 1024 * 1024;

#[inline]
fn proto(msg: impl Into<String>) -> PgWalError { PgWalError::Protocol(msg.into()) }

#[inline]
pub(crate) fn cell_utf8(row: &[Option<Vec<u8>>], idx: usize) -> Option<&str> {
    row.get(idx).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok())
}

/// Column metadata parsed from a PostgreSQL `RowDescription` (`'T'`) message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgQueryColumn {
    pub name: String,
    pub type_oid: u32,
    pub atttypmod: i32,
}

/// Raw result set returned by a PostgreSQL Simple Query (`'Q'`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgQueryResult {
    pub columns: Vec<PgQueryColumn>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub command_tag: Option<String>,
}

/// Pure Safe Rust synchronous PostgreSQL v3 non-replication TCP/TLS query client.
pub struct PgQueryClient {
    stream: BufferedTransport,
    tx_status: u8,
    capabilities: PgServerCapabilities,
    closed: bool,
    ensured_ledgers: HashSet<String>,
}

impl PgQueryClient {
    /// Connects to PostgreSQL over TCP/TLS with standard non-replication session GUCs.
    pub fn connect(cfg: &PgReplicationClientConfig) -> Result<Self, PgWalError> {
        let stream = connect_pg_transport(cfg)?;
        let mut client = Self {
            stream,
            tx_status: b'I',
            capabilities: PgServerCapabilities::default(),
            closed: false,
            ensured_ledgers: HashSet::new(),
        };
        client.send_startup(cfg)?;
        client.finish_startup(cfg)?;
        client.apply_session_gucs()?;
        Ok(client)
    }

    /// Returns `true` if this query connection is encrypted with `rustls` TLS.
    #[inline] pub fn is_tls(&self) -> bool { self.stream.is_tls() }

    /// Returns `true` if this query connection was closed or poisoned by a framing/transport error.
    #[inline] pub fn is_closed(&self) -> bool { self.closed }

    /// Returns server capabilities detected from startup `ParameterStatus` & flavor config.
    #[inline] pub fn capabilities(&self) -> &PgServerCapabilities { &self.capabilities }

    /// Returns the last PostgreSQL transaction status byte reported by `ReadyForQuery` (`'I'`, `'T'`, `'E'`).
    #[inline] pub fn tx_status(&self) -> u8 { self.tx_status }

    /// Executes a Simple Query (`'Q'`), draining through `ReadyForQuery` (`'Z'`) even on `ErrorResponse` (`'E'`).
    pub fn query_rows(&mut self, sql: &str) -> Result<PgQueryResult, PgWalError> {
        if self.closed { return Err(proto("PgQueryClient is already closed")); }
        if sql.as_bytes().contains(&0) { return Err(proto("SQL query must not contain embedded NUL bytes")); }
        self.send_cstr_frame(b'Q', sql)?;

        let (mut columns, mut rows, mut command_tag, mut pending_err) = (Vec::new(), Vec::new(), None, None);
        loop {
            let (tag, body) = self.read_backend_frame()?;
            match tag {
                b'T' if pending_err.is_none() => columns = parse_row_description(&body)?,
                b'D' if pending_err.is_none() => rows.push(parse_data_row_raw(&body)?),
                b'C' if pending_err.is_none() => command_tag = Some(parse_cstr_lossy(&body)),
                b'T' | b'D' | b'C' | b'I' | b'N' | b'S' | b'A' => {}
                b'E' => if pending_err.is_none() { pending_err = Some(parse_pg_error_fields(&body)); },
                b'Z' => {
                    self.tx_status = body.first().copied().unwrap_or(b'I');
                    if let Some(err) = pending_err { return Err(proto(format!("PostgreSQL query error: {err}"))); }
                    return Ok(PgQueryResult { columns, rows, command_tag });
                }
                other => {
                    self.closed = true;
                    return Err(proto(format!("unexpected backend tag 0x{other:02x} during Simple Query")));
                }
            }
        }
    }

    /// Executes a SQL statement that does not return rows (e.g., `BEGIN`, `COMMIT`, `ROLLBACK`).
    pub fn execute(&mut self, sql: &str) -> Result<(), PgWalError> { self.query_rows(sql).map(|_| ()) }

    /// Returns `true` if `_deltaring_sink_commits` was already created in `namespace` on this session.
    pub fn is_ledger_ensured(&self, namespace: &str) -> bool {
        self.ensured_ledgers.contains(namespace)
    }

    /// Records `namespace` as having `_deltaring_sink_commits` confirmed on this session.
    pub fn record_ledger_ensured(&mut self, namespace: &str) {
        self.ensured_ledgers.insert(namespace.to_string());
    }

    /// Streams pre-encoded `PGCOPY` binary chunks (`CopyData` `'d'`) for `COPY ... FROM STDIN (FORMAT BINARY)`,
    /// sends `CopyDone` (`'c'`), and drains through `ReadyForQuery` (`'Z'`).
    pub fn copy_in_binary(&mut self, copy_sql: &str, data_chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
        if self.closed { return Err(proto("PgQueryClient is already closed")); }
        if copy_sql.as_bytes().contains(&0) { return Err(proto("COPY SQL must not contain NUL bytes")); }
        self.send_cstr_frame(b'Q', copy_sql)?;

        // Phase 1: Await `CopyInResponse` (`'G'`), or drain to `'Z'` if PostgreSQL rejected `COPY`.
        let mut pre_err: Option<String> = None;
        loop {
            let (tag, body) = self.read_backend_frame()?;
            match tag {
                b'G' if pre_err.is_none() => {
                    if body.first().copied() != Some(1) {
                        if self.send_cstr_frame(b'f', "expected binary CopyInResponse").is_err()
                            || self.drain_until_ready().is_err()
                        {
                            self.closed = true;
                        }
                        return Err(proto("PostgreSQL CopyInResponse is not FORMAT BINARY"));
                    }
                    break;
                }
                b'E' => if pre_err.is_none() { pre_err = Some(parse_pg_error_fields(&body)); },
                b'N' | b'S' | b'A' => {}
                b'Z' => {
                    self.tx_status = body.first().copied().unwrap_or(b'I');
                    let msg = pre_err.unwrap_or_else(|| "COPY terminated without CopyInResponse".into());
                    return Err(proto(format!("PostgreSQL COPY init error: {msg}")));
                }
                other => {
                    self.closed = true;
                    return Err(proto(format!("unexpected backend tag 0x{other:02x} awaiting CopyInResponse")));
                }
            }
        }

        // Phase 2: Stream `CopyData` (`'d'`) frames and final `CopyDone` (`'c'`), flushing once at the end.
        for chunk in data_chunks.iter().filter(|c| !c.is_empty()) {
            let len = i32::try_from(chunk.len() + 4).map_err(|_| proto("CopyData chunk too large"))?;
            let mut hdr = [0u8; 5];
            hdr[0] = b'd';
            hdr[1..5].copy_from_slice(&len.to_be_bytes());
            if let Err(e) = self.stream.write_all(&hdr).and_then(|()| self.stream.write_all(chunk)) {
                self.closed = true;
                return Err(proto(format!("TCP write CopyData failed: {e}")));
            }
        }
        let mut done_hdr = [0u8; 5];
        done_hdr[0] = b'c';
        done_hdr[1..5].copy_from_slice(&4i32.to_be_bytes());
        if let Err(e) = self.stream.write_all(&done_hdr).and_then(|()| self.stream.flush()) {
            self.closed = true;
            return Err(proto(format!("TCP write CopyDone failed: {e}")));
        }

        // Phase 3: Drain `CommandComplete` (`'C'`) / `ErrorResponse` (`'E'`) until `ReadyForQuery` (`'Z'`).
        let (tag_opt, err_opt) = self.drain_until_ready()?;
        if let Some(err) = err_opt {
            return Err(proto(format!("PostgreSQL COPY execution error: {err}")));
        }
        let rows = tag_opt
            .as_deref()
            .and_then(|t| t.strip_prefix("COPY "))
            .and_then(|n| n.trim().parse::<u64>().ok())
            .unwrap_or(0);
        Ok(rows)
    }

    /// Streams `COPY ... TO STDOUT` `CopyData` (`'d'`) frames directly to `on_chunk`, always
    /// draining through `CopyDone` (`'c'`) and `ReadyForQuery` (`'Z'`) even on callback or server errors.
    pub fn copy_out_stream<F>(&mut self, copy_sql: &str, mut on_chunk: F) -> Result<u64, PgWalError>
    where
        F: FnMut(&[u8]) -> Result<(), PgWalError>,
    {
        if self.closed { return Err(proto("PgQueryClient is already closed")); }
        if copy_sql.as_bytes().contains(&0) { return Err(proto("COPY SQL must not contain NUL bytes")); }
        self.send_cstr_frame(b'Q', copy_sql)?;

        let (mut saw_copy, mut command_tag, mut pg_err, mut cb_err) = (false, None, None, None);
        let mut frame_buf = Vec::with_capacity(4096);
        loop {
            let tag = self.read_backend_frame_into(&mut frame_buf)?;
            match tag {
                b'H' => saw_copy = true,
                b'd' => if cb_err.is_none() && pg_err.is_none() {
                    if let Err(e) = on_chunk(&frame_buf) { cb_err = Some(e); }
                },
                b'c' => {}
                b'C' if pg_err.is_none() => command_tag = Some(parse_cstr_lossy(&frame_buf)),
                b'E' => if pg_err.is_none() { pg_err = Some(parse_pg_error_fields(&frame_buf)); },
                b'C' | b'N' | b'S' | b'A' | b'I' => {}
                b'Z' => {
                    self.tx_status = frame_buf.first().copied().unwrap_or(b'I');
                    if let Some(err) = pg_err { return Err(proto(format!("PostgreSQL COPY OUT error: {err}"))); }
                    if let Some(err) = cb_err { return Err(err); }
                    if !saw_copy { return Err(proto("COPY OUT terminated without CopyOutResponse")); }
                    let rows = command_tag.as_deref()
                        .and_then(|t| t.strip_prefix("COPY "))
                        .and_then(|n| n.trim().parse::<u64>().ok())
                        .unwrap_or(0);
                    return Ok(rows);
                }
                other => {
                    self.closed = true;
                    return Err(proto(format!("unexpected backend tag 0x{other:02x} during COPY OUT")));
                }
            }
        }
    }

    fn drain_until_ready(&mut self) -> Result<(Option<String>, Option<String>), PgWalError> {
        let (mut command_tag, mut pending_err) = (None, None);
        loop {
            let (tag, body) = self.read_backend_frame()?;
            match tag {
                b'C' if pending_err.is_none() => command_tag = Some(parse_cstr_lossy(&body)),
                b'E' => if pending_err.is_none() { pending_err = Some(parse_pg_error_fields(&body)); },
                b'C' | b'N' | b'S' | b'A' | b'I' => {}
                b'Z' => {
                    self.tx_status = body.first().copied().unwrap_or(b'I');
                    return Ok((command_tag, pending_err));
                }
                other => {
                    self.closed = true;
                    return Err(proto(format!("unexpected backend tag 0x{other:02x} draining COPY")));
                }
            }
        }
    }

    /// Gracefully closes the session by sending `Terminate` (`'X'`).
    pub fn close(mut self) -> Result<(), PgWalError> { self.send_terminate(); Ok(()) }

    fn send_terminate(&mut self) {
        if !self.closed { self.closed = true; let _ = self.send_frontend_frame(b'X', &[]); }
    }

    fn send_startup(&mut self, cfg: &PgReplicationClientConfig) -> Result<(), PgWalError> {
        let packet = build_pg_startup_packet(
            &[("user", cfg.user.as_str()), ("database", cfg.database.as_str()), ("client_encoding", "UTF8")],
            cfg.startup_options.as_deref(),
        )?;
        self.write_all_flushed(&packet)
    }

    fn apply_session_gucs(&mut self) -> Result<(), PgWalError> {
        self.execute(
            "SET DateStyle = 'ISO, MDY'; SET TimeZone = 'UTC'; SET bytea_output = 'hex'; SET standard_conforming_strings = 'on'; SET extra_float_digits = 3",
        )
    }

    pub(crate) fn send_cstr_frame(&mut self, tag: u8, text: &str) -> Result<(), PgWalError> {
        let mut payload = Vec::with_capacity(text.len() + 1);
        payload.extend_from_slice(text.as_bytes()); payload.push(0);
        self.send_frontend_frame(tag, &payload)
    }

    #[inline] pub(crate) fn set_tx_status(&mut self, tx: u8) { self.tx_status = tx; }
    #[inline] pub(crate) fn mark_closed(&mut self) { self.closed = true; }

    fn send_frontend_frame(&mut self, tag: u8, payload: &[u8]) -> Result<(), PgWalError> {
        let len = i32::try_from(payload.len() + 4).map_err(|_| proto("frontend frame too large"))?;
        let mut frame = Vec::with_capacity(1 + len as usize);
        frame.push(tag); frame.extend_from_slice(&len.to_be_bytes()); frame.extend_from_slice(payload);
        self.write_all_flushed(&frame)
    }

    fn write_all_flushed(&mut self, bytes: &[u8]) -> Result<(), PgWalError> {
        if let Err(e) = self.stream.write_all(bytes).and_then(|()| self.stream.flush()) {
            self.closed = true;
            return Err(proto(format!("TCP write failed: {e}")));
        }
        Ok(())
    }

    fn read_backend_frame(&mut self) -> Result<(u8, Vec<u8>), PgWalError> {
        let mut body = Vec::new();
        let tag = self.read_backend_frame_into(&mut body)?;
        Ok((tag, body))
    }

    pub(crate) fn finish_startup(&mut self, cfg: &PgReplicationClientConfig) -> Result<(), PgWalError> {
        let outcome = run_pg_startup_auth(&mut self.stream, cfg).inspect_err(|_| { self.closed = true; })?;
        self.tx_status = outcome.tx_status;
        self.capabilities = outcome.capabilities;
        Ok(())
    }

    pub(crate) fn read_backend_frame_into(&mut self, buf: &mut Vec<u8>) -> Result<u8, PgWalError> {
        let mut hdr = [0u8; 5];
        if let Err(e) = self.stream.read_exact(&mut hdr) {
            self.closed = true;
            return Err(proto(format!("TCP read backend header failed: {e}")));
        }
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
        if len < 4 {
            self.closed = true;
            return Err(proto(format!("invalid PostgreSQL frame length {len}")));
        }
        let body_len = (len as usize) - 4;
        if body_len > MAX_BACKEND_FRAME_BYTES {
            self.closed = true;
            return Err(proto(format!("PostgreSQL frame {body_len}B exceeds {MAX_BACKEND_FRAME_BYTES}B limit")));
        }
        buf.clear();
        buf.resize(body_len, 0);
        if body_len > 0 {
            if let Err(e) = self.stream.read_exact(buf) {
                self.closed = true;
                return Err(proto(format!("TCP read body ({body_len}B) failed: {e}")));
            }
        }
        Ok(hdr[0])
    }
}

impl Drop for PgQueryClient { fn drop(&mut self) { self.send_terminate(); } }

fn parse_ncols(body: &[u8], ctx: &str, min_per_col: usize) -> Result<usize, PgWalError> {
    if body.len() < 2 { return Err(proto(format!("truncated {ctx}"))); }
    let ncols = i16::from_be_bytes([body[0], body[1]]);
    if ncols < 0 { return Err(proto(format!("negative {ctx} column count {ncols}"))); }
    let n = ncols as usize;
    if n.checked_mul(min_per_col).is_none_or(|min| min > body.len() - 2) {
        return Err(proto(format!("truncated {ctx} fields")));
    }
    Ok(n)
}

fn parse_row_description(body: &[u8]) -> Result<Vec<PgQueryColumn>, PgWalError> {
    let n = parse_ncols(body, "RowDescription", 19)?;
    let (mut off, mut cols) = (2usize, Vec::with_capacity(n));
    for _ in 0..n {
        let Some(rel_nul) = body[off..].iter().position(|&b| b == 0) else {
            return Err(proto("unterminated column name in RowDescription"));
        };
        let name = std::str::from_utf8(&body[off..off + rel_nul]).map_err(PgWalError::InvalidUtf8)?.to_string();
        off += rel_nul + 1;
        if off + 18 > body.len() { return Err(proto("truncated RowDescription field metadata")); }
        let type_oid = u32::from_be_bytes([body[off + 6], body[off + 7], body[off + 8], body[off + 9]]);
        let atttypmod = i32::from_be_bytes([body[off + 12], body[off + 13], body[off + 14], body[off + 15]]);
        let format_code = i16::from_be_bytes([body[off + 16], body[off + 17]]);
        if format_code != 0 { return Err(proto(format!("unsupported non-text format code {format_code} for '{name}'"))); }
        off += 18;
        cols.push(PgQueryColumn { name, type_oid, atttypmod });
    }
    Ok(cols)
}

fn parse_data_row_raw(body: &[u8]) -> Result<Vec<Option<Vec<u8>>>, PgWalError> {
    let n = parse_ncols(body, "DataRow", 4)?;
    let (mut off, mut row) = (2usize, Vec::with_capacity(n));
    for _ in 0..n {
        if off + 4 > body.len() { return Err(proto("truncated DataRow field length")); }
        let len = i32::from_be_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        if len == -1 { row.push(None); continue; }
        if len < -1 { return Err(proto(format!("invalid DataRow field length {len}"))); }
        let end = off.checked_add(len as usize).ok_or_else(|| proto("DataRow field length overflow"))?;
        if end > body.len() { return Err(proto("truncated DataRow field payload")); }
        row.push(Some(body[off..end].to_vec()));
        off = end;
    }
    Ok(row)
}

fn parse_cstr_lossy(body: &[u8]) -> String {
    let slice = body.iter().position(|&b| b == 0).map_or(body, |nul| &body[..nul]);
    String::from_utf8_lossy(slice).into_owned()
}

#[cfg(test)]
mod tests {
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use super::*;

    const PG_PROTOCOL_V3: i32 = 196_608;

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
    }

    fn read_frontend_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() { s.read_exact(&mut body).unwrap(); }
        (hdr[0], body)
    }

    fn encode_row_desc(cols: &[(&str, u32, i32)]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for &(name, oid, typmod) in cols {
            b.extend_from_slice(name.as_bytes()); b.push(0);
            b.extend_from_slice(&0u32.to_be_bytes());
            b.extend_from_slice(&0i16.to_be_bytes());
            b.extend_from_slice(&oid.to_be_bytes());
            b.extend_from_slice(&(-1i16).to_be_bytes());
            b.extend_from_slice(&typmod.to_be_bytes());
            b.extend_from_slice(&0i16.to_be_bytes());
        }
        b
    }

    fn encode_data_row(fields: &[Option<&[u8]>]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for f in fields {
            match f {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(v) => {
                    b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                    b.extend_from_slice(v);
                }
            }
        }
        b
    }

    #[test]
    fn startup_gucs_auth_error_drain_and_subsequent_query_stay_in_sync() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let expected_cred = "test_ephemeral_token";

        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            s.read_exact(&mut len_buf).unwrap();
            let slen = i32::from_be_bytes(len_buf) as usize;
            let mut sbody = vec![0u8; slen - 4];
            s.read_exact(&mut sbody).unwrap();
            assert_eq!(i32::from_be_bytes([sbody[0], sbody[1], sbody[2], sbody[3]]), PG_PROTOCOL_V3);
            let params: Vec<&str> = sbody[4..].split(|&b| b == 0)
                .filter(|p| !p.is_empty())
                .map(|p| std::str::from_utf8(p).unwrap())
                .collect();
            let kv: Vec<(&str, &str)> = params.as_chunks::<2>().0.iter().map(|c| (c[0], c[1])).collect();
            assert!(!kv.iter().any(|(k, _)| *k == "replication"));
            assert!(kv.contains(&("client_encoding", "UTF8")));
            assert!(!kv.iter().any(|(k, _)| matches!(*k, "DateStyle" | "TimeZone" | "bytea_output" | "standard_conforming_strings")),
                "PgBouncer/Supavisor reject non-standard startup GUCs: {kv:?}");

            write_frame(&mut s, b'R', &3i32.to_be_bytes());
            let (tag, pbody) = read_frontend_frame(&mut s);
            assert_eq!(tag, b'p');
            assert_eq!(pbody, format!("{expected_cred}\0").into_bytes());
            write_frame(&mut s, b'R', &0i32.to_be_bytes());
            write_frame(&mut s, b'S', b"server_version\x0016.2\0");
            write_frame(&mut s, b'K', &[0; 8]);
            write_frame(&mut s, b'Z', b"I");

            // Post-startup session GUCs sent via Simple Query (PgBouncer/Supavisor-compatible)
            let (guc_tag, guc_body) = read_frontend_frame(&mut s);
            assert_eq!(guc_tag, b'Q');
            let guc_sql = std::str::from_utf8(&guc_body[..guc_body.len() - 1]).unwrap();
            assert!(guc_sql.contains("SET DateStyle = 'ISO, MDY'"));
            assert!(guc_sql.contains("SET TimeZone = 'UTC'"));
            assert!(guc_sql.contains("SET bytea_output = 'hex'"));
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"I");

            // Query 1: ErrorResponse + NoticeResponse + ReadyForQuery ('Z')
            let (q1_tag, q1_body) = read_frontend_frame(&mut s);
            assert_eq!(q1_tag, b'Q');
            assert_eq!(q1_body, b"SELECT broken\0");
            write_frame(&mut s, b'E', b"SERROR\0C42703\0Mcolumn broken does not exist\0\0");
            write_frame(&mut s, b'N', b"SNOTICE\0Mtrailing notice before Z\0\0");
            write_frame(&mut s, b'Z', b"I");

            // Query 2: MUST arrive cleanly aligned if client drained through 'Z'
            let (q2_tag, q2_body) = read_frontend_frame(&mut s);
            assert_eq!(q2_tag, b'Q');
            assert_eq!(q2_body, b"SELECT id, amt FROM t\0");
            let typmod_10_2 = ((10i32 << 16) | 2) + 4;
            write_frame(&mut s, b'T', &encode_row_desc(&[("id", 20, -1), ("amt", 1700, typmod_10_2)]));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"42"), Some(b"19.95")]));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"43"), None]));
            write_frame(&mut s, b'C', b"SELECT 2\0");
            write_frame(&mut s, b'Z', b"I");

            // Expect Terminate ('X') on close/Drop
            let (x_tag, x_body) = read_frontend_frame(&mut s);
            assert_eq!(x_tag, b'X');
            assert!(x_body.is_empty());
        });

        let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        cfg.auth_credential = Some(expected_cred.into());
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        assert_eq!(client.tx_status(), b'I');

        let err = client.query_rows("SELECT broken").unwrap_err();
        assert!(err.to_string().contains("column broken does not exist"));

        let res = client.query_rows("SELECT id, amt FROM t").unwrap();
        assert_eq!(res.columns.len(), 2);
        assert_eq!(res.columns[0], PgQueryColumn { name: "id".into(), type_oid: 20, atttypmod: -1 });
        assert_eq!(res.columns[1].type_oid, 1700);
        assert_eq!(res.rows.len(), 2);
        assert_eq!(res.rows[0], vec![Some(b"42".to_vec()), Some(b"19.95".to_vec())]);
        assert_eq!(res.rows[1], vec![Some(b"43".to_vec()), None]);
        assert_eq!(res.command_tag.as_deref(), Some("SELECT 2"));

        client.close().unwrap();
        srv.join().unwrap();
    }

    #[test]
    fn drop_sends_terminate_and_parsers_reject_malformed_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            s.read_exact(&mut len_buf).unwrap();
            let slen = i32::from_be_bytes(len_buf) as usize;
            let mut sbody = vec![0u8; slen - 4];
            s.read_exact(&mut sbody).unwrap();
            write_frame(&mut s, b'R', &0i32.to_be_bytes());
            write_frame(&mut s, b'Z', b"I");
            let (g_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(g_tag, b'Q');
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"I");
            let (x_tag, x_body) = read_frontend_frame(&mut s);
            assert_eq!(x_tag, b'X');
            assert!(x_body.is_empty());
        });
        {
            let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
            let _client = PgQueryClient::connect(&cfg).unwrap();
        }
        srv.join().unwrap();

        assert!(parse_row_description(&[0xFF, 0xFF]).is_err());
        assert!(parse_row_description(&[0x7F, 0xFF, 0x00]).is_err());
        assert!(parse_data_row_raw(&[0xFF, 0xFF]).is_err());
        assert!(parse_data_row_raw(&[0x7F, 0xFF, 0x00, 0x00]).is_err());
        assert!(parse_data_row_raw(&[0x00, 0x01, 0xFF, 0xFF, 0xFF, 0xFE]).is_err());
    }

    #[test]
    fn copy_in_binary_streams_chunks_and_recovers_on_errors() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            s.read_exact(&mut len_buf).unwrap();
            let slen = i32::from_be_bytes(len_buf) as usize;
            let mut sbody = vec![0u8; slen - 4];
            s.read_exact(&mut sbody).unwrap();
            write_frame(&mut s, b'R', &0i32.to_be_bytes());
            write_frame(&mut s, b'Z', b"I");
            let (g_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(g_tag, b'Q');
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"I");

            // 1. Happy-path binary COPY (`'G'` format=1 -> `'d'` x 2 -> `'c'` -> `'C'` -> `'Z'`)
            let (q_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(q_tag, b'Q');
            write_frame(&mut s, b'G', &[1, 0, 1, 0, 1]);
            let (d1_tag, d1_body) = read_frontend_frame(&mut s);
            assert_eq!(d1_tag, b'd');
            assert_eq!(d1_body, b"chunk1");
            let (d2_tag, d2_body) = read_frontend_frame(&mut s);
            assert_eq!(d2_tag, b'd');
            assert_eq!(d2_body, b"chunk2");
            let (c_tag, c_body) = read_frontend_frame(&mut s);
            assert_eq!(c_tag, b'c');
            assert!(c_body.is_empty());
            write_frame(&mut s, b'C', b"COPY 42\0");
            write_frame(&mut s, b'Z', b"T");

            // 2. Rejected COPY before `'G'` (`'E'` -> `'Z'`), followed by clean query
            let (q2_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(q2_tag, b'Q');
            write_frame(&mut s, b'E', b"SERROR\0C42P01\0Mmissing stage\0\0");
            write_frame(&mut s, b'Z', b"E");

            let (q3_tag, q3_body) = read_frontend_frame(&mut s);
            assert_eq!(q3_tag, b'Q');
            assert_eq!(q3_body, b"ROLLBACK\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");

            let (x_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(x_tag, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        assert!(!client.is_ledger_ensured("public"));
        client.record_ledger_ensured("public");
        assert!(client.is_ledger_ensured("public"));

        let copied = client
            .copy_in_binary(
                "COPY s FROM STDIN (FORMAT BINARY)",
                &[b"chunk1".to_vec(), Vec::new(), b"chunk2".to_vec()],
            )
            .unwrap();
        assert_eq!(copied, 42);
        assert_eq!(client.tx_status(), b'T');

        let err = client.copy_in_binary("COPY bad FROM STDIN (FORMAT BINARY)", &[b"x".to_vec()]).unwrap_err();
        assert!(err.to_string().contains("missing stage"));
        assert_eq!(client.tx_status(), b'E');
        client.execute("ROLLBACK").unwrap();
        assert_eq!(client.tx_status(), b'I');
        client.close().unwrap();
        srv.join().unwrap();
    }

    #[test]
    fn copy_out_stream_handles_chunks_callback_error_drain_and_server_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut len_buf = [0u8; 4];
            s.read_exact(&mut len_buf).unwrap();
            let slen = i32::from_be_bytes(len_buf) as usize;
            let mut sbody = vec![0u8; slen - 4];
            s.read_exact(&mut sbody).unwrap();
            write_frame(&mut s, b'R', &0i32.to_be_bytes());
            write_frame(&mut s, b'Z', b"I");
            let (g_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(g_tag, b'Q');
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"I");

            // 1. Happy-path COPY OUT ('H' -> 'd' x 2 -> 'c' -> 'C' -> 'Z')
            let (q1_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(q1_tag, b'Q');
            write_frame(&mut s, b'H', &[1, 0, 1, 0, 1]);
            write_frame(&mut s, b'N', b"SNOTICE\0Mmid-copy notice\0\0");
            write_frame(&mut s, b'd', b"part1");
            write_frame(&mut s, b'd', b"part2");
            write_frame(&mut s, b'c', &[]);
            write_frame(&mut s, b'C', b"COPY 7\0");
            write_frame(&mut s, b'Z', b"I");

            // 2. Callback error on first 'd' MUST still drain remaining 'd'/'c'/'C'/'Z'
            let (q2_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(q2_tag, b'Q');
            write_frame(&mut s, b'H', &[0, 0, 1, 0, 0]);
            write_frame(&mut s, b'd', b"boom");
            write_frame(&mut s, b'd', b"trailing_must_be_drained");
            write_frame(&mut s, b'c', &[]);
            write_frame(&mut s, b'C', b"COPY 2\0");
            write_frame(&mut s, b'Z', b"I");

            // 3. Server ErrorResponse ('E' -> 'Z') followed by clean follow-up query
            let (q3_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(q3_tag, b'Q');
            write_frame(&mut s, b'E', b"SERROR\0C42P01\0Mmissing table\0\0");
            write_frame(&mut s, b'Z', b"I");

            let (q4_tag, q4_body) = read_frontend_frame(&mut s);
            assert_eq!(q4_tag, b'Q');
            assert_eq!(q4_body, b"SELECT 1\0");
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            let (x_tag, _) = read_frontend_frame(&mut s);
            assert_eq!(x_tag, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();

        let mut got = Vec::new();
        let rows = client
            .copy_out_stream("COPY t TO STDOUT (FORMAT BINARY)", |chunk| {
                got.extend_from_slice(chunk);
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, 7);
        assert_eq!(got, b"part1part2");

        let mut calls = 0usize;
        let cb_err = client
            .copy_out_stream("COPY t TO STDOUT", |_| {
                calls += 1;
                Err(PgWalError::Protocol("downstream full".into()))
            })
            .unwrap_err();
        assert_eq!(calls, 1);
        assert!(cb_err.to_string().contains("downstream full"));

        let srv_err = client.copy_out_stream("COPY missing TO STDOUT", |_| Ok(())).unwrap_err();
        assert!(srv_err.to_string().contains("missing table"));

        // Stream MUST remain perfectly synchronized for subsequent queries
        client.execute("SELECT 1").unwrap();
        client.close().unwrap();
        srv.join().unwrap();
    }
}
