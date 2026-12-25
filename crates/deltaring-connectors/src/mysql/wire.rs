//! Pure Safe Rust Synchronous MySQL 8.0 Wire Protocol v10 Client (`mysql::wire`).

use std::collections::HashSet;
use std::fmt;
use std::io::{Read, Write};
use std::time::Duration;

use deltaring_connector::{ConnectorError, TlsConfigSpec, TlsModeSpec};

pub(crate) use super::auth_codec::{
    build_handshake_response41, caching_sha2_scramble, mysql_native_scramble, parse_column_def41,
    parse_err_packet, parse_handshake_v10, read_lenenc_bytes, read_lenenc_int,
};
use super::compat::MysqlServerCapabilities;
use super::flavor::{apply_startup_session_setup, MysqlServerFlavor};
use super::gtid::MysqlGtidSet;
use super::rsa_oaep::encrypt_caching_sha2_rsa;
use crate::tcp_util::connect_sync_tcp;
use crate::tls_transport::{BufferedTransport, SyncTransport};

const CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
const CLIENT_FOUND_ROWS: u32 = 0x0000_0002;
const CLIENT_LONG_FLAG: u32 = 0x0000_0004;
const CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
const CLIENT_SSL: u32 = 0x0000_0800;
const CLIENT_TRANSACTIONS: u32 = 0x0000_2000;
const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
const CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;
const MAX_MYSQL_PACKET_BYTES: usize = 64 * 1024 * 1024;
const MAX_MYSQL_COLUMNS: usize = 4096;

#[derive(Debug)]
pub enum MysqlError { Protocol(String), Server { code: u16, sqlstate: String, message: String }, Io(String) }

impl fmt::Display for MysqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(m) => write!(f, "MySQL protocol error: {m}"),
            Self::Server { code, sqlstate, message } => write!(f, "MySQL error {code} ({sqlstate}): {message}"),
            Self::Io(m) => write!(f, "MySQL I/O error: {m}"),
        }
    }
}
impl std::error::Error for MysqlError {}

#[derive(Clone)]
pub struct MysqlClientConfig {
    pub host: String, pub port: u16, pub user: String, pub auth_credential: Option<String>,
    pub database: Option<String>, pub allow_cleartext_auth: bool,
    pub connect_timeout: Duration, pub io_timeout: Duration, pub tls: Option<TlsConfigSpec>,
}

impl fmt::Debug for MysqlClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MysqlClientConfig")
            .field("host", &self.host).field("port", &self.port).field("user", &self.user)
            .field("auth_credential", &self.auth_credential.as_ref().map(|_| "[REDACTED]"))
            .field("database", &self.database).field("allow_cleartext_auth", &self.allow_cleartext_auth)
            .field("connect_timeout", &self.connect_timeout).field("io_timeout", &self.io_timeout)
            .field("tls", &self.tls).finish()
    }
}

impl MysqlClientConfig {
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>, database: Option<String>) -> Self {
        Self {
            host: host.into(), port, user: user.into(), auth_credential: None, database,
            allow_cleartext_auth: false, connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30), tls: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MysqlQueryColumn { pub name: String, pub col_type: u8, pub flags: u16 }
pub type MysqlColumnMeta = MysqlQueryColumn;

#[inline]
fn wire_to_conn(e: MysqlError) -> ConnectorError { ConnectorError::Transport(e.to_string()) }

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MysqlQueryResult { pub columns: Vec<MysqlQueryColumn>, pub rows: Vec<Vec<Option<Vec<u8>>>>, pub affected_rows: u64 }

pub struct MysqlWireClient {
    cfg: MysqlClientConfig, stream: BufferedTransport, server_version: String,
    capabilities: MysqlServerCapabilities, server_caps: u32, closed: bool, ensured_ledgers: HashSet<String>,
}

impl MysqlWireClient {
    pub fn connect(cfg: &MysqlClientConfig) -> Result<Self, MysqlError> {
        if let Some(ref tls) = cfg.tls {
            tls.validate_for_tcp("mysql", true).map_err(|e| MysqlError::Protocol(e.to_string()))?;
        }
        let mut raw = connect_sync_tcp(&cfg.host, cfg.port, cfg.connect_timeout, cfg.io_timeout)
            .map_err(|e| MysqlError::Io(format!("connect {}:{}: {e}", cfg.host, cfg.port)))?;
        let (seq, init) = read_packet_raw(&mut raw)?;
        let hs = parse_handshake_v10(&init)?;
        let has_plugin_auth = (hs.server_caps & CLIENT_PLUGIN_AUTH) != 0;
        let mut flags = CLIENT_LONG_PASSWORD | CLIENT_FOUND_ROWS | CLIENT_LONG_FLAG
            | CLIENT_PROTOCOL_41 | CLIENT_TRANSACTIONS | CLIENT_SECURE_CONNECTION;
        if has_plugin_auth { flags |= CLIENT_PLUGIN_AUTH; }
        if cfg.database.is_some() { flags |= CLIENT_CONNECT_WITH_DB; }

        let mut next_seq = seq.wrapping_add(1);
        let transport = match cfg.tls.as_ref() {
            Some(tls) if tls.mode.is_enabled() => {
                if (hs.server_caps & CLIENT_SSL) != 0 {
                    flags |= CLIENT_SSL;
                    let mut ssl_req = [0u8; 32];
                    ssl_req[0..4].copy_from_slice(&flags.to_le_bytes());
                    ssl_req[4..8].copy_from_slice(&(MAX_MYSQL_PACKET_BYTES as u32).to_le_bytes());
                    ssl_req[8] = 45u8; // utf8mb4
                    write_packet_raw(&mut raw, next_seq, &ssl_req)?;
                    next_seq = next_seq.wrapping_add(1);
                    SyncTransport::plain(raw).upgrade_tls(&cfg.host, tls)
                        .map_err(|e| MysqlError::Io(format!("MySQL TLS handshake failed: {e}")))?
                } else if tls.mode == TlsModeSpec::Prefer {
                    SyncTransport::plain(raw)
                } else {
                    return Err(MysqlError::Protocol("MySQL server does not advertise CLIENT_SSL while TLS is required".into()));
                }
            }
            _ => SyncTransport::plain(raw),
        };
        let capabilities = MysqlServerCapabilities::from_handshake(&hs.server_version);
        let mut client = Self {
            cfg: cfg.clone(), stream: BufferedTransport::new(transport), server_version: hs.server_version,
            capabilities, server_caps: hs.server_caps, closed: false, ensured_ledgers: HashSet::new(),
        };
        client.finish_handshake(cfg, flags, next_seq, has_plugin_auth, &hs.plugin_name, hs.seed)?;
        apply_startup_session_setup(&mut client)?;
        Ok(client)
    }

    pub fn is_closed(&self) -> bool { self.closed }
    pub fn is_tls(&self) -> bool { self.stream.is_tls() }
    pub fn server_version(&self) -> &str { &self.server_version }
    pub fn server_flavor(&self) -> MysqlServerFlavor { self.capabilities.flavor }
    pub fn server_capabilities(&self) -> MysqlServerCapabilities { self.capabilities }
    pub fn is_mariadb(&self) -> bool { self.capabilities.flavor.uses_mariadb_gtid() }
    pub fn config(&self) -> &MysqlClientConfig { &self.cfg }
    pub fn open_sibling(&self) -> Result<Self, MysqlError> { Self::connect(&self.cfg) }
    pub fn reconnect(&mut self) -> Result<(), MysqlError> {
        let fresh = Self::connect(&self.cfg)?;
        (self.stream, self.server_version, self.capabilities, self.server_caps, self.closed) =
            (fresh.stream, fresh.server_version, fresh.capabilities, fresh.server_caps, false);
        Ok(())
    }
    pub fn reconnect_to(&mut self, host: &str, port: u16) -> Result<(), MysqlError> {
        (self.cfg.host, self.cfg.port) = (host.to_string(), port);
        self.reconnect()
    }

    pub fn is_ledger_ensured(&self, db: &str) -> bool { self.ensured_ledgers.contains(db) }
    pub fn record_ledger_ensured(&mut self, db: &str) { self.ensured_ledgers.insert(db.to_string()); }

    fn complete_caching_sha2(&mut self, mut rseq: u8, mut rpkt: Vec<u8>, cred: &str, seed: &[u8]) -> Result<(u8, Vec<u8>), MysqlError> {
        if rpkt.first() == Some(&0x01) {
            match rpkt.get(1).copied() {
                Some(0x03) => return self.read_packet(),
                Some(0x04) => {
                    if self.stream.is_tls() {
                        let mut plain = Vec::with_capacity(cred.len() + 1);
                        plain.extend_from_slice(cred.as_bytes());
                        plain.push(0);
                        self.write_packet(rseq.wrapping_add(1), &plain)?;
                    } else {
                        self.write_packet(rseq.wrapping_add(1), &[0x02])?;
                        let (kseq, kpkt) = self.read_packet()?;
                        if kpkt.first() == Some(&0xFF) { return Err(parse_err_packet(&kpkt)); }
                        let pem = if kpkt.first() == Some(&0x01) { &kpkt[1..] } else { &kpkt[..] };
                        let enc = encrypt_caching_sha2_rsa(cred, seed, pem)?;
                        self.write_packet(kseq.wrapping_add(1), &enc)?;
                    }
                    let next = self.read_packet()?;
                    rseq = next.0;
                    rpkt = next.1;
                }
                _ => {}
            }
        }
        Ok((rseq, rpkt))
    }

    fn finish_handshake(
        &mut self, cfg: &MysqlClientConfig, flags: u32, next_seq: u8,
        has_plugin_auth: bool, init_plugin: &str, init_seed: Vec<u8>,
    ) -> Result<(), MysqlError> {
        let use_sha2 = init_plugin == "caching_sha2_password";
        let cred = cfg.auth_credential.as_deref().unwrap_or("");
        let (plugin_name, auth_resp) = if use_sha2 {
            ("caching_sha2_password", caching_sha2_scramble(cred, &init_seed))
        } else {
            ("mysql_native_password", mysql_native_scramble(cred, &init_seed))
        };
        let resp = build_handshake_response41(
            flags, MAX_MYSQL_PACKET_BYTES as u32, &cfg.user, &auth_resp,
            cfg.database.as_deref(), has_plugin_auth, plugin_name,
        );
        self.write_packet(next_seq, &resp)?;

        let (mut rseq, mut rpkt) = self.read_packet()?;
        let mut active_seed = init_seed;
        let mut active_sha2 = use_sha2;
        if rpkt.first() == Some(&0xFE) && rpkt.len() > 1 {
            let nul = rpkt[1..].iter().position(|&b| b == 0).ok_or_else(|| MysqlError::Protocol("unterminated AuthSwitch plugin".into()))? + 1;
            let plugin = std::str::from_utf8(&rpkt[1..nul]).unwrap_or("");
            let switch_data = &rpkt[nul + 1..];
            active_seed = switch_data.strip_suffix(&[0]).unwrap_or(switch_data).to_vec();
            let switch_reply = match plugin {
                "mysql_native_password" => { active_sha2 = false; mysql_native_scramble(cred, &active_seed) }
                "caching_sha2_password" => { active_sha2 = true; caching_sha2_scramble(cred, &active_seed) }
                "mysql_clear_password" if cfg.allow_cleartext_auth || self.stream.is_tls() => {
                    active_sha2 = false;
                    let mut c = cred.as_bytes().to_vec();
                    c.push(0);
                    c
                }
                "mysql_clear_password" => return Err(MysqlError::Protocol("refusing mysql_clear_password over unencrypted TCP".into())),
                other => return Err(MysqlError::Protocol(format!("unsupported MySQL auth plugin '{other}'"))),
            };
            self.write_packet(rseq.wrapping_add(1), &switch_reply)?;
            let next = self.read_packet()?;
            rseq = next.0;
            rpkt = next.1;
        }
        if active_sha2 {
            let next = self.complete_caching_sha2(rseq, rpkt, cred, &active_seed)?;
            rpkt = next.1;
        }
        match rpkt.first() {
            Some(&0x00) => Ok(()),
            Some(&0xFF) => Err(parse_err_packet(&rpkt)),
            other => Err(MysqlError::Protocol(format!("unexpected MySQL auth completion byte {other:?}"))),
        }
    }

    pub fn query(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
        let mut rows = Vec::new();
        let (columns, affected_rows) = self.stream_query_inner(sql, Self::read_packet_into_mysql, |e| e, |cells| {
            rows.push(cells.iter().map(|c| c.map(<[u8]>::to_vec)).collect());
            Ok(())
        })?;
        Ok(MysqlQueryResult { columns, rows, affected_rows })
    }

    pub fn execute(&mut self, sql: &str) -> Result<u64, MysqlError> {
        Ok(self.query(sql)?.affected_rows)
    }

    /// Streams a `COM_QUERY` text result set row-by-row reusing a single packet buffer,
    /// passing zero-copy cell slices directly to `on_row` with zero per-cell heap allocations.
    pub fn query_rows_streaming<F>(&mut self, sql: &str, on_row: F) -> Result<Vec<MysqlColumnMeta>, ConnectorError>
    where F: FnMut(&[Option<&[u8]>]) -> Result<(), ConnectorError> {
        Ok(self.stream_query_inner(sql, Self::read_packet_into, wire_to_conn, on_row)?.0)
    }

    pub(crate) fn query_rows_streaming_mysql<F>(&mut self, sql: &str, on_row: F) -> Result<(), MysqlError>
    where F: FnMut(&[Option<&[u8]>]) -> Result<(), MysqlError> {
        self.stream_query_inner(sql, Self::read_packet_into_mysql, |e| e, on_row).map(|_| ())
    }

    fn stream_query_inner<E, F>(
        &mut self, sql: &str, read_pkt: fn(&mut Self, &mut Vec<u8>) -> Result<(), E>,
        map_err: fn(MysqlError) -> E, mut on_row: F,
    ) -> Result<(Vec<MysqlQueryColumn>, u64), E>
    where F: FnMut(&[Option<&[u8]>]) -> Result<(), E> {
        if self.closed { return Err(map_err(MysqlError::Protocol("MysqlWireClient is closed".into()))); }
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &cmd).map_err(map_err)?;

        let mut pkt = Vec::with_capacity(4096);
        read_pkt(self, &mut pkt)?;
        if pkt.is_empty() { return Err(map_err(MysqlError::Protocol("empty COM_QUERY response".into()))); }
        if pkt[0] == 0xFF { return Err(map_err(parse_err_packet(&pkt))); }
        if pkt[0] == 0x00 {
            let mut off = 1usize;
            let affected = read_lenenc_int(&pkt, &mut off).map_err(map_err)?.unwrap_or(0);
            return Ok((Vec::new(), affected));
        }

        let mut off = 0usize;
        let col_u64 = read_lenenc_int(&pkt, &mut off).map_err(map_err)?.unwrap_or(0);
        if col_u64 == 0 || col_u64 > MAX_MYSQL_COLUMNS as u64 {
            return Err(map_err(MysqlError::Protocol(format!("invalid MySQL column count {col_u64}"))));
        }
        let col_count = col_u64 as usize;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            read_pkt(self, &mut pkt)?;
            columns.push(parse_column_def41(&pkt).map_err(map_err)?);
        }
        read_pkt(self, &mut pkt)?;
        if pkt.first() == Some(&0xFF) { return Err(map_err(parse_err_packet(&pkt))); }

        loop {
            read_pkt(self, &mut pkt)?;
            if pkt.first() == Some(&0xFF) { return Err(map_err(parse_err_packet(&pkt))); }
            if pkt.first() == Some(&0xFE) && pkt.len() < 9 { break; }
            let mut roff = 0usize;
            if col_count <= 64 {
                let mut cells = [None::<&[u8]>; 64];
                for slot in &mut cells[..col_count] {
                    *slot = read_lenenc_bytes(&pkt, &mut roff).map_err(|e| { self.closed = true; map_err(e) })?;
                }
                if let Err(e) = on_row(&cells[..col_count]) { self.closed = true; return Err(e); }
            } else {
                let mut cells = Vec::with_capacity(col_count);
                for _ in 0..col_count {
                    cells.push(read_lenenc_bytes(&pkt, &mut roff).map_err(|e| { self.closed = true; map_err(e) })?);
                }
                if let Err(e) = on_row(&cells) { self.closed = true; return Err(e); }
            }
        }
        Ok((columns, 0))
    }

    pub fn send_binlog_dump_gtid(&mut self, server_id: u32, gtid_set: &MysqlGtidSet, nonblock: bool) -> Result<(), MysqlError> {
        if self.closed { return Err(MysqlError::Protocol("MysqlWireClient is closed".into())); }
        let pkt = gtid_set.encode_binlog_dump_gtid_packet(server_id, nonblock);
        self.write_packet(0, &pkt)
    }

    pub fn read_binlog_packet_into<'a>(&mut self, pkt: &'a mut Vec<u8>) -> Result<Option<&'a [u8]>, MysqlError> {
        if self.closed { return Err(MysqlError::Protocol("MysqlWireClient is closed".into())); }
        read_packet_raw_into(&mut self.stream, pkt).map_err(|(e, ok)| { if !ok { self.closed = true; } e })?;
        match pkt.first() {
            Some(&0x00) => Ok(Some(&pkt[1..])),
            Some(&0xFE) if pkt.len() < 9 => Ok(None),
            Some(&0xFF) => Err(parse_err_packet(pkt)),
            other => Err(MysqlError::Protocol(format!("unexpected binlog packet marker {other:?}"))),
        }
    }
    pub fn read_binlog_packet(&mut self) -> Result<Option<Vec<u8>>, MysqlError> {
        let mut pkt = Vec::new();
        if self.read_binlog_packet_into(&mut pkt)?.is_some() { pkt.remove(0); Ok(Some(pkt)) } else { Ok(None) }
    }
    pub fn write_packet(&mut self, seq_id: u8, payload: &[u8]) -> Result<(), MysqlError> { write_packet_raw(&mut self.stream, seq_id, payload).inspect_err(|_| { self.closed = true; }) }
    pub fn read_packet(&mut self) -> Result<(u8, Vec<u8>), MysqlError> { read_packet_raw(&mut self.stream).inspect_err(|_| { self.closed = true; }) }
    fn read_packet_into_mysql(&mut self, buf: &mut Vec<u8>) -> Result<(), MysqlError> { read_packet_raw_into(&mut self.stream, buf).map(|_| ()).map_err(|(e, _)| { self.closed = true; e }) }
    fn read_packet_into(&mut self, buf: &mut Vec<u8>) -> Result<(), ConnectorError> { self.read_packet_into_mysql(buf).map_err(wire_to_conn) }
}

fn write_packet_raw<W: Write>(stream: &mut W, mut seq_id: u8, payload: &[u8]) -> Result<(), MysqlError> {
    if payload.len() > MAX_MYSQL_PACKET_BYTES { return Err(MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into())); }
    let mut rem = payload;
    loop {
        let chunk_len = rem.len().min(0xFF_FFFF);
        let hdr = [(chunk_len & 0xFF) as u8, ((chunk_len >> 8) & 0xFF) as u8, ((chunk_len >> 16) & 0xFF) as u8, seq_id];
        stream.write_all(&hdr).and_then(|()| stream.write_all(&rem[..chunk_len])).map_err(|e| MysqlError::Io(e.to_string()))?;
        seq_id = seq_id.wrapping_add(1);
        rem = &rem[chunk_len..];
        if chunk_len < 0xFF_FFFF { break; }
    }
    stream.flush().map_err(|e| MysqlError::Io(e.to_string()))
}

fn read_packet_raw_into<R: Read>(stream: &mut R, out: &mut Vec<u8>) -> Result<u8, (MysqlError, bool)> {
    use std::io::ErrorKind;
    out.clear();
    let mut last_seq;
    loop {
        let (mut hdr, mut got) = ([0u8; 4], 0usize);
        while got < 4 {
            match stream.read(&mut hdr[got..]) {
                Ok(0) => return Err((MysqlError::Io("read packet header: failed to fill whole buffer".into()), false)),
                Ok(n) => got += n,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => {
                    let intact = out.is_empty() && got == 0 && matches!(e.kind(), ErrorKind::TimedOut | ErrorKind::WouldBlock);
                    return Err((MysqlError::Io(format!("read packet header: {e}")), intact));
                }
            }
        }
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        last_seq = hdr[3];
        if out.len() + len > MAX_MYSQL_PACKET_BYTES { return Err((MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()), false)); }
        let prev = out.len();
        out.resize(prev + len, 0);
        if len > 0 { stream.read_exact(&mut out[prev..]).map_err(|e| (MysqlError::Io(format!("read packet body: {e}")), false))?; }
        if len < 0xFF_FFFF { break; }
    }
    Ok(last_seq)
}

fn read_packet_raw<R: Read>(stream: &mut R) -> Result<(u8, Vec<u8>), MysqlError> {
    let mut out = Vec::new();
    Ok((read_packet_raw_into(stream, &mut out).map_err(|(e, _)| e)?, out))
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::thread;

    use super::*;

    fn encode_lenenc_str(out: &mut Vec<u8>, s: &[u8]) {
        out.push(s.len() as u8);
        out.extend_from_slice(s);
    }

    fn make_col_def(name: &str) -> Vec<u8> {
        let mut p = Vec::new();
        for part in [b"def".as_slice(), b"db", b"t", b"t", name.as_bytes(), name.as_bytes()] {
            encode_lenenc_str(&mut p, part);
        }
        p.push(0x0c);
        p.extend_from_slice(&[33, 0, 10, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
        p
    }

    #[test]
    fn query_rows_streaming_reuses_buffer_and_streams_zero_copy_slices() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            // HandshakeV10
            let mut hs = vec![10u8];
            hs.extend_from_slice(b"8.0.36\0");
            hs.extend_from_slice(&1u32.to_le_bytes());
            hs.extend_from_slice(&[1u8; 8]);
            hs.push(0);
            hs.extend_from_slice(&0xF7FFu16.to_le_bytes());
            hs.push(45);
            hs.extend_from_slice(&0x0002u16.to_le_bytes());
            hs.extend_from_slice(&0x0008u16.to_le_bytes());
            hs.push(21);
            hs.extend_from_slice(&[0u8; 10]);
            hs.extend_from_slice(&[2u8; 12]);
            hs.push(0);
            hs.extend_from_slice(b"mysql_native_password\0");
            write_packet_raw(&mut s, 0, &hs).unwrap();

            let (seq, _) = read_packet_raw(&mut s).unwrap();
            write_packet_raw(&mut s, seq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]).unwrap();

            // SET NAMES ... on connect
            let (_, _) = read_packet_raw(&mut s).unwrap();
            write_packet_raw(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]).unwrap();

            // Streaming query: 2 columns, 2 rows (second row has NULL second col)
            let (_, cmd) = read_packet_raw(&mut s).unwrap();
            assert_eq!(cmd[0], 0x03);
            write_packet_raw(&mut s, 1, &[2]).unwrap();
            write_packet_raw(&mut s, 2, &make_col_def("id")).unwrap();
            write_packet_raw(&mut s, 3, &make_col_def("name")).unwrap();
            write_packet_raw(&mut s, 4, &[0xFE, 0, 0, 2, 0]).unwrap();

            let mut r1 = Vec::new();
            encode_lenenc_str(&mut r1, b"101");
            encode_lenenc_str(&mut r1, b"alice");
            write_packet_raw(&mut s, 5, &r1).unwrap();

            let mut r2 = Vec::new();
            encode_lenenc_str(&mut r2, b"102");
            r2.push(0xFB); // NULL
            write_packet_raw(&mut s, 6, &r2).unwrap();

            write_packet_raw(&mut s, 7, &[0xFE, 0, 0, 2, 0]).unwrap();
        });

        let cfg = MysqlClientConfig::new("127.0.0.1", port, "root", None);
        let mut client = MysqlWireClient::connect(&cfg).unwrap();
        let mut seen = Vec::new();
        let cols = client
            .query_rows_streaming("SELECT id, name FROM t", |cells| {
                seen.push((
                    cells[0].map(|b| std::str::from_utf8(b).unwrap().to_string()),
                    cells[1].map(|b| std::str::from_utf8(b).unwrap().to_string()),
                ));
                Ok(())
            })
            .unwrap();
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "id");
        assert_eq!(cols[1].name, "name");
        assert_eq!(
            seen,
            vec![
                (Some("101".into()), Some("alice".into())),
                (Some("102".into()), None),
            ]
        );
        srv.join().unwrap();
    }

    #[test]
    fn debug_redacts_credential_and_on_row_err_poisons_connection() {
        let mut cfg = MysqlClientConfig::new("127.0.0.1", 3306, "u", None);
        cfg.auth_credential = Some("secret_mysql_pass_777".into());
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("secret_mysql_pass_777"));

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut hs = vec![10u8];
            hs.extend_from_slice(b"8.0.36\0");
            hs.extend_from_slice(&1u32.to_le_bytes());
            hs.extend_from_slice(&[1u8; 8]); hs.push(0);
            hs.extend_from_slice(&0xF7FFu16.to_le_bytes()); hs.push(45);
            hs.extend_from_slice(&0x0002u16.to_le_bytes());
            hs.extend_from_slice(&0x0008u16.to_le_bytes()); hs.push(21);
            hs.extend_from_slice(&[0u8; 10]); hs.extend_from_slice(&[2u8; 12]); hs.push(0);
            hs.extend_from_slice(b"mysql_native_password\0");
            write_packet_raw(&mut s, 0, &hs).unwrap();
            let (seq, _) = read_packet_raw(&mut s).unwrap();
            write_packet_raw(&mut s, seq.wrapping_add(1), &[0x00, 0, 0, 2, 0, 0, 0]).unwrap();
            let (_, _) = read_packet_raw(&mut s).unwrap();
            write_packet_raw(&mut s, 1, &[0x00, 0, 0, 2, 0, 0, 0]).unwrap();
            let (_, _) = read_packet_raw(&mut s).unwrap();
            write_packet_raw(&mut s, 1, &[1]).unwrap();
            write_packet_raw(&mut s, 2, &make_col_def("id")).unwrap();
            write_packet_raw(&mut s, 3, &[0xFE, 0, 0, 2, 0]).unwrap();
            let mut r1 = Vec::new(); encode_lenenc_str(&mut r1, b"1");
            write_packet_raw(&mut s, 4, &r1).unwrap();
            write_packet_raw(&mut s, 5, &[0xFE, 0, 0, 2, 0]).unwrap();
        });
        let mut client = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", port, "root", None)).unwrap();
        let err = client.query_rows_streaming("SELECT id FROM t", |_| Err(ConnectorError::Protocol("abort mid-stream".into()))).unwrap_err();
        assert!(err.to_string().contains("abort mid-stream"));
        assert!(client.is_closed(), "mid-stream on_row error must mark client closed to prevent TCP desync");
        assert!(client.query("SELECT 1").is_err());
        srv.join().unwrap();
    }
}
