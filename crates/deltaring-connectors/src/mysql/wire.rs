//! Pure Safe Rust Synchronous MySQL 8.0 Wire Protocol v10 Client (`mysql::wire`).

use std::collections::HashSet;
use std::fmt;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

pub(crate) use super::auth_codec::{
    caching_sha2_scramble, mysql_native_scramble, parse_column_def41, parse_err_packet,
    read_lenenc_bytes, read_lenenc_int,
};
use super::rsa_oaep::encrypt_caching_sha2_rsa;

const CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
const CLIENT_FOUND_ROWS: u32 = 0x0000_0002;
const CLIENT_LONG_FLAG: u32 = 0x0000_0004;
const CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
const CLIENT_TRANSACTIONS: u32 = 0x0000_2000;
const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
const CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;
const MAX_MYSQL_PACKET_BYTES: usize = 64 * 1024 * 1024;
const MAX_MYSQL_COLUMNS: usize = 4096;

#[derive(Debug)]
pub enum MysqlError {
    Protocol(String),
    Server { code: u16, sqlstate: String, message: String },
    Io(String),
}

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

#[derive(Clone, Debug)]
pub struct MysqlClientConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub auth_credential: Option<String>,
    pub database: Option<String>,
    pub allow_cleartext_auth: bool,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
}

impl MysqlClientConfig {
    pub fn new(host: impl Into<String>, port: u16, user: impl Into<String>, database: Option<String>) -> Self {
        Self {
            host: host.into(),
            port,
            user: user.into(),
            auth_credential: None,
            database,
            allow_cleartext_auth: false,
            connect_timeout: Duration::from_secs(5),
            io_timeout: Duration::from_secs(30),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MysqlQueryColumn {
    pub name: String,
    pub col_type: u8,
    pub flags: u16,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MysqlQueryResult {
    pub columns: Vec<MysqlQueryColumn>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub affected_rows: u64,
}

pub struct MysqlWireClient {
    cfg: MysqlClientConfig,
    stream: TcpStream,
    closed: bool,
    ensured_ledgers: HashSet<String>,
}

impl MysqlWireClient {
    pub fn connect(cfg: &MysqlClientConfig) -> Result<Self, MysqlError> {
        let addr = (cfg.host.as_str(), cfg.port)
            .to_socket_addrs()
            .map_err(|e| MysqlError::Io(format!("resolve {}:{}: {e}", cfg.host, cfg.port)))?
            .next()
            .ok_or_else(|| MysqlError::Io("no socket addr resolved".into()))?;
        let stream = TcpStream::connect_timeout(&addr, cfg.connect_timeout)
            .map_err(|e| MysqlError::Io(format!("connect {addr}: {e}")))?;
        let _ = stream.set_nodelay(true);
        stream.set_read_timeout(Some(cfg.io_timeout)).map_err(|e| MysqlError::Io(e.to_string()))?;
        stream.set_write_timeout(Some(cfg.io_timeout)).map_err(|e| MysqlError::Io(e.to_string()))?;
        let mut client = Self { cfg: cfg.clone(), stream, closed: false, ensured_ledgers: HashSet::new() };
        client.handshake(cfg)?;
        client.execute(
            "SET NAMES utf8mb4, time_zone = '+00:00', \
             sql_mode = TRIM(BOTH ',' FROM REPLACE(CONCAT(',', @@sql_mode, ','), ',NO_BACKSLASH_ESCAPES,', ','))",
        )?;
        Ok(client)
    }

    pub fn is_closed(&self) -> bool { self.closed }
    pub fn open_sibling(&self) -> Result<Self, MysqlError> { Self::connect(&self.cfg) }
    pub fn reconnect(&mut self) -> Result<(), MysqlError> {
        let fresh = Self::connect(&self.cfg)?;
        self.stream = fresh.stream;
        self.closed = false;
        Ok(())
    }

    pub fn is_ledger_ensured(&self, db: &str) -> bool { self.ensured_ledgers.contains(db) }
    pub fn record_ledger_ensured(&mut self, db: &str) { self.ensured_ledgers.insert(db.to_string()); }

    fn complete_caching_sha2(
        &mut self,
        mut rseq: u8,
        mut rpkt: Vec<u8>,
        cred: &str,
        seed: &[u8],
    ) -> Result<(u8, Vec<u8>), MysqlError> {
        if rpkt.first() == Some(&0x01) {
            match rpkt.get(1).copied() {
                Some(0x03) => {
                    // Fast auth hit in MySQL 8.0 cache; read final OK/ERR packet.
                    return self.read_packet();
                }
                Some(0x04) => {
                    // Request server's RSA public key (`0x02`) and encrypt under RSA-OAEP-SHA1.
                    self.write_packet(rseq.wrapping_add(1), &[0x02])?;
                    let (kseq, kpkt) = self.read_packet()?;
                    if kpkt.first() == Some(&0xFF) {
                        return Err(parse_err_packet(&kpkt));
                    }
                    let pem = if kpkt.first() == Some(&0x01) { &kpkt[1..] } else { &kpkt[..] };
                    let enc = encrypt_caching_sha2_rsa(cred, seed, pem)?;
                    self.write_packet(kseq.wrapping_add(1), &enc)?;
                    let next = self.read_packet()?;
                    rseq = next.0;
                    rpkt = next.1;
                }
                _ => {}
            }
        }
        Ok((rseq, rpkt))
    }

    fn handshake(&mut self, cfg: &MysqlClientConfig) -> Result<(), MysqlError> {
        let (seq, init) = self.read_packet()?;
        if init.first() == Some(&0xFF) { return Err(parse_err_packet(&init)); }
        if init.first() != Some(&10) {
            return Err(MysqlError::Protocol(format!("unsupported MySQL handshake version {:?}", init.first())));
        }
        let ver_nul = init[1..].iter().position(|&b| b == 0).ok_or_else(|| MysqlError::Protocol("unterminated server_version".into()))? + 1;
        let mut off = ver_nul + 1 + 4;
        if off + 27 > init.len() {
            return Err(MysqlError::Protocol("truncated MySQL HandshakeV10".into()));
        }
        let mut seed = Vec::with_capacity(20);
        seed.extend_from_slice(&init[off..off + 8]);
        off += 9;
        let cap_lo = u16::from_le_bytes([init[off], init[off + 1]]);
        off += 5;
        let cap_hi = u16::from_le_bytes([init[off], init[off + 1]]);
        let server_caps = u32::from(cap_lo) | (u32::from(cap_hi) << 16);
        let auth_len = init[off + 2] as usize;
        off += 13;
        if (server_caps & CLIENT_SECURE_CONNECTION) != 0 {
            let part2_total = auth_len.saturating_sub(8).max(13);
            if off + part2_total > init.len() {
                return Err(MysqlError::Protocol("truncated auth_plugin_data_part_2".into()));
            }
            seed.extend_from_slice(&init[off..off + 12]);
            off += part2_total;
        }
        let srv_plugin = if (server_caps & CLIENT_PLUGIN_AUTH) != 0 && off < init.len() {
            let end = init[off..].iter().position(|&b| b == 0).map_or(init.len(), |p| off + p);
            std::str::from_utf8(&init[off..end]).unwrap_or("mysql_native_password")
        } else {
            "mysql_native_password"
        };
        let use_sha2 = srv_plugin == "caching_sha2_password";

        let mut flags = CLIENT_LONG_PASSWORD | CLIENT_FOUND_ROWS | CLIENT_LONG_FLAG | CLIENT_PROTOCOL_41
            | CLIENT_TRANSACTIONS | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
        if cfg.database.is_some() { flags |= CLIENT_CONNECT_WITH_DB; }
        let cred = cfg.auth_credential.as_deref().unwrap_or("");
        let (plugin_name, auth_resp) = if use_sha2 {
            ("caching_sha2_password", caching_sha2_scramble(cred, &seed))
        } else {
            ("mysql_native_password", mysql_native_scramble(cred, &seed))
        };

        let mut resp = Vec::with_capacity(140);
        resp.extend_from_slice(&flags.to_le_bytes());
        resp.extend_from_slice(&(MAX_MYSQL_PACKET_BYTES as u32).to_le_bytes());
        resp.push(45u8);
        resp.extend_from_slice(&[0u8; 23]);
        resp.extend_from_slice(cfg.user.as_bytes());
        resp.push(0);
        resp.push(auth_resp.len() as u8);
        resp.extend_from_slice(&auth_resp);
        if let Some(ref db) = cfg.database {
            resp.extend_from_slice(db.as_bytes());
            resp.push(0);
        }
        resp.extend_from_slice(plugin_name.as_bytes());
        resp.push(0);
        self.write_packet(seq.wrapping_add(1), &resp)?;

        let (mut rseq, mut rpkt) = self.read_packet()?;
        let mut active_seed = seed;
        let mut active_sha2 = use_sha2;
        if rpkt.first() == Some(&0xFE) && rpkt.len() > 1 {
            let nul = rpkt[1..].iter().position(|&b| b == 0).ok_or_else(|| MysqlError::Protocol("unterminated AuthSwitch plugin".into()))? + 1;
            let plugin = std::str::from_utf8(&rpkt[1..nul]).unwrap_or("");
            let switch_data = &rpkt[nul + 1..];
            active_seed = switch_data.strip_suffix(&[0]).unwrap_or(switch_data).to_vec();
            let switch_reply = match plugin {
                "mysql_native_password" => {
                    active_sha2 = false;
                    mysql_native_scramble(cred, &active_seed)
                }
                "caching_sha2_password" => {
                    active_sha2 = true;
                    caching_sha2_scramble(cred, &active_seed)
                }
                "mysql_clear_password" if cfg.allow_cleartext_auth => {
                    active_sha2 = false;
                    let mut c = cred.as_bytes().to_vec();
                    c.push(0);
                    c
                }
                "mysql_clear_password" => {
                    return Err(MysqlError::Protocol("refusing mysql_clear_password over unencrypted TCP".into()));
                }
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
        if self.closed { return Err(MysqlError::Protocol("MysqlWireClient is closed".into())); }
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(0, &cmd)?;
        self.read_query_result()
    }

    pub fn execute(&mut self, sql: &str) -> Result<u64, MysqlError> {
        Ok(self.query(sql)?.affected_rows)
    }

    fn read_query_result(&mut self) -> Result<MysqlQueryResult, MysqlError> {
        let (_, first) = self.read_packet()?;
        if first.is_empty() { return Err(MysqlError::Protocol("empty COM_QUERY response".into())); }
        if first[0] == 0xFF { return Err(parse_err_packet(&first)); }
        if first[0] == 0x00 {
            let mut off = 1usize;
            let affected = read_lenenc_int(&first, &mut off)?.unwrap_or(0);
            return Ok(MysqlQueryResult { columns: Vec::new(), rows: Vec::new(), affected_rows: affected });
        }
        let mut off = 0usize;
        let col_u64 = read_lenenc_int(&first, &mut off)?.unwrap_or(0);
        if col_u64 == 0 || col_u64 > MAX_MYSQL_COLUMNS as u64 {
            return Err(MysqlError::Protocol(format!("invalid MySQL column count {col_u64}")));
        }
        let col_count = col_u64 as usize;
        let mut columns = Vec::with_capacity(col_count);
        for _ in 0..col_count {
            let (_, cpkt) = self.read_packet()?;
            columns.push(parse_column_def41(&cpkt)?);
        }
        let (_, eof1) = self.read_packet()?;
        if eof1.first() == Some(&0xFF) { return Err(parse_err_packet(&eof1)); }

        let mut rows = Vec::new();
        loop {
            let (_, rpkt) = self.read_packet()?;
            if rpkt.first() == Some(&0xFF) { return Err(parse_err_packet(&rpkt)); }
            if rpkt.first() == Some(&0xFE) && rpkt.len() < 9 { break; }
            let mut roff = 0usize;
            let mut row = Vec::with_capacity(col_count);
            for _ in 0..col_count {
                row.push(read_lenenc_bytes(&rpkt, &mut roff)?.map(|b| b.to_vec()));
            }
            rows.push(row);
        }
        Ok(MysqlQueryResult { columns, rows, affected_rows: 0 })
    }

    pub fn send_binlog_dump_nonblock(&mut self, server_id: u32, binlog_file: &str, binlog_pos: u32) -> Result<(), MysqlError> {
        let mut pkt = Vec::with_capacity(11 + binlog_file.len());
        pkt.push(0x12);
        pkt.extend_from_slice(&binlog_pos.max(4).to_le_bytes());
        pkt.extend_from_slice(&0x0001u16.to_le_bytes());
        pkt.extend_from_slice(&server_id.to_le_bytes());
        pkt.extend_from_slice(binlog_file.as_bytes());
        self.write_packet(0, &pkt)
    }

    pub fn read_binlog_packet(&mut self) -> Result<Option<Vec<u8>>, MysqlError> {
        let (_, pkt) = self.read_packet()?;
        match pkt.first() {
            Some(&0x00) => Ok(Some(pkt[1..].to_vec())),
            Some(&0xFE) if pkt.len() < 9 => Ok(None),
            Some(&0xFF) => Err(parse_err_packet(&pkt)),
            other => Err(MysqlError::Protocol(format!("unexpected binlog packet marker {other:?}"))),
        }
    }

    pub fn write_packet(&mut self, mut seq_id: u8, payload: &[u8]) -> Result<(), MysqlError> {
        if payload.len() > MAX_MYSQL_PACKET_BYTES {
            return Err(MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()));
        }
        let mut rem = payload;
        loop {
            let chunk_len = rem.len().min(0xFF_FFFF);
            let hdr = [(chunk_len & 0xFF) as u8, ((chunk_len >> 8) & 0xFF) as u8, ((chunk_len >> 16) & 0xFF) as u8, seq_id];
            if let Err(e) = self.stream.write_all(&hdr).and_then(|()| self.stream.write_all(&rem[..chunk_len])) {
                self.closed = true;
                return Err(MysqlError::Io(e.to_string()));
            }
            seq_id = seq_id.wrapping_add(1);
            rem = &rem[chunk_len..];
            if chunk_len < 0xFF_FFFF { break; }
        }
        self.stream.flush().map_err(|e| { self.closed = true; MysqlError::Io(e.to_string()) })
    }

    pub fn read_packet(&mut self) -> Result<(u8, Vec<u8>), MysqlError> {
        let mut out = Vec::new();
        let mut last_seq;
        loop {
            let mut hdr = [0u8; 4];
            if let Err(e) = self.stream.read_exact(&mut hdr) {
                self.closed = true;
                return Err(MysqlError::Io(format!("read packet header: {e}")));
            }
            let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
            last_seq = hdr[3];
            if out.len() + len > MAX_MYSQL_PACKET_BYTES {
                self.closed = true;
                return Err(MysqlError::Protocol("MySQL packet exceeds 64 MiB limit".into()));
            }
            let prev = out.len();
            out.resize(prev + len, 0);
            if len > 0 {
                if let Err(e) = self.stream.read_exact(&mut out[prev..]) {
                    self.closed = true;
                    return Err(MysqlError::Io(format!("read packet body: {e}")));
                }
            }
            if len < 0xFF_FFFF { break; }
        }
        Ok((last_seq, out))
    }
}
