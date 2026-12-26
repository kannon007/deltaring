//! Synchronous Pipelined TCP/TLS Redis / Valkey Client (`redis::client`).
//!
//! Built atop `connect_sync_tcp`, `SyncTransport`, and 64 KiB `BufferedTransport`:
//! negotiates `HELLO 3 [AUTH user pass]` with clean fallback to `AUTH [user] pass` + `SELECT db`,
//! and provides single-RTT pipelined `exec_pipeline`.

use std::fmt;
use std::io::{BufReader, Write};
use std::time::Duration;

use deltaring_connector::{ConnectorError, RedisSinkConfig, RedisSourceConfig, TlsConfigSpec};

use crate::tcp_util::connect_sync_tcp;
use crate::tls_transport::{BufferedTransport, SyncTransport, DEFAULT_READ_BUF_BYTES};

use super::resp::{encode_command, encode_command_strs, read_resp_value, RespValue};

/// Connection parameters for a single synchronous Redis / Valkey endpoint.
#[derive(Clone)]
pub struct RedisClientConfig {
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub db: u8,
    pub cluster_mode: bool,
    pub connect_timeout: Duration,
    pub io_timeout: Duration,
    pub tls: Option<TlsConfigSpec>,
}

impl fmt::Debug for RedisClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedisClientConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "[REDACTED]"))
            .field("db", &self.db)
            .field("cluster_mode", &self.cluster_mode)
            .field("connect_timeout", &self.connect_timeout)
            .field("io_timeout", &self.io_timeout)
            .field("tls", &self.tls.is_some())
            .finish()
    }
}

impl RedisClientConfig {
    pub fn from_source_config(cfg: &RedisSourceConfig) -> Self {
        Self {
            host: cfg.host.clone(),
            port: cfg.port,
            username: cfg.username.clone(),
            password: cfg.password.as_ref().map(|p| p.as_str().to_string()),
            db: cfg.db,
            cluster_mode: cfg.cluster_mode,
            connect_timeout: Duration::from_millis(cfg.connect_timeout_ms.max(100)),
            io_timeout: Duration::from_millis(cfg.io_timeout_ms.max(100)),
            tls: cfg.tls.clone(),
        }
    }

    pub fn from_sink_config(cfg: &RedisSinkConfig) -> Self {
        Self {
            host: cfg.host.clone(),
            port: cfg.port,
            username: cfg.username.clone(),
            password: cfg.password.as_ref().map(|p| p.as_str().to_string()),
            db: cfg.db,
            cluster_mode: cfg.cluster_mode,
            connect_timeout: Duration::from_millis(cfg.connect_timeout_ms.max(100)),
            io_timeout: Duration::from_millis(cfg.io_timeout_ms.max(100)),
            tls: cfg.tls.clone(),
        }
    }

    /// Clones credentials/TLS/timeouts targeting a cluster peer endpoint `(host, port)`.
    pub fn with_endpoint(&self, host: impl Into<String>, port: u16) -> Self {
        let mut cloned = self.clone();
        cloned.host = host.into();
        cloned.port = port;
        cloned
    }
}

/// Synchronous RESP2/RESP3 pipelined client over TCP or `rustls` TLS.
pub struct RedisClient {
    cfg: RedisClientConfig,
    stream: BufReader<BufferedTransport>,
    resp3: bool,
    cmd_buf: Vec<u8>,
    poisoned: bool,
    custom_read_timeout: Option<Duration>,
}

impl RedisClient {
    /// Opens TCP (+ optional `rustls` TLS), negotiates `HELLO 3` / `AUTH` fallback, and `SELECT db`.
    pub fn connect(cfg: RedisClientConfig) -> Result<Self, ConnectorError> {
        let tcp = connect_sync_tcp(&cfg.host, cfg.port, cfg.connect_timeout, cfg.io_timeout)
            .map_err(|e| {
                ConnectorError::Transport(format!(
                    "Redis TCP connect {}:{} failed: {e}",
                    cfg.host, cfg.port
                ))
            })?;
        let transport = match cfg.tls.as_ref() {
            Some(tls) if tls.mode.is_enabled() => SyncTransport::plain(tcp)
                .upgrade_tls(&cfg.host, tls)
                .map_err(|e| {
                    ConnectorError::Transport(format!(
                        "Redis TLS handshake {}:{} failed: {e}",
                        cfg.host, cfg.port
                    ))
                })?,
            _ => SyncTransport::plain(tcp),
        };
        let buffered = BufferedTransport::new(transport);
        let stream = BufReader::with_capacity(DEFAULT_READ_BUF_BYTES, buffered);
        let mut client = Self {
            cfg,
            stream,
            resp3: false,
            cmd_buf: Vec::with_capacity(1024),
            poisoned: false,
            custom_read_timeout: None,
        };
        client.handshake()?;
        Ok(client)
    }

    #[inline]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    #[inline]
    pub fn is_resp3(&self) -> bool {
        self.resp3
    }

    #[inline]
    pub fn is_tls(&self) -> bool {
        self.stream.get_ref().is_tls()
    }

    #[inline]
    pub fn endpoint(&self) -> (&str, u16) {
        (&self.cfg.host, self.cfg.port)
    }

    pub fn config(&self) -> &RedisClientConfig {
        &self.cfg
    }

    pub fn set_read_timeout(&mut self, dur: Option<Duration>) -> Result<(), ConnectorError> {
        self.custom_read_timeout = dur;
        self.stream
            .get_ref()
            .set_read_timeout(dur)
            .map_err(ConnectorError::Io)
    }

    /// Re-establishes TCP/TLS + handshake using the stored configuration.
    pub fn reconnect(&mut self) -> Result<(), ConnectorError> {
        let fresh = Self::connect(self.cfg.clone())?;
        self.stream = fresh.stream;
        self.resp3 = fresh.resp3;
        self.poisoned = false;
        if let Some(dur) = self.custom_read_timeout {
            let _ = self.stream.get_ref().set_read_timeout(Some(dur));
        }
        Ok(())
    }

    fn handshake(&mut self) -> Result<(), ConnectorError> {
        let user_opt = self
            .cfg
            .username
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let pass_opt = self
            .cfg
            .password
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let hello_reply = match pass_opt.as_deref() {
            Some(pass) => {
                let user = user_opt.as_deref().unwrap_or("default");
                self.exec_str_cmd(&["HELLO", "3", "AUTH", user, pass])?
            }
            None => self.exec_str_cmd(&["HELLO", "3"])?,
        };

        match hello_reply {
            RespValue::Map(_) | RespValue::Array(_) => {
                self.resp3 = true;
            }
            RespValue::Error(msg) => {
                let lower = msg.to_ascii_lowercase();
                if lower.contains("wrongpass")
                    || lower.contains("noauth")
                    || lower.contains("invalid password")
                    || lower.contains("invalid username")
                    || lower.contains("noperm")
                {
                    return Err(ConnectorError::Protocol(format!(
                        "Redis authentication failed during HELLO 3: {msg}"
                    )));
                }
                // Clean fallback to RESP2 + AUTH for Redis 5 / proxies / RESP2-only servers.
                self.resp3 = false;
                if let Some(pass) = pass_opt.as_deref() {
                    let auth_reply = match user_opt.as_deref() {
                        Some(u) => self.exec_str_cmd(&["AUTH", u, pass])?,
                        None => self.exec_str_cmd(&["AUTH", pass])?,
                    };
                    if let RespValue::Error(err) = auth_reply {
                        return Err(ConnectorError::Protocol(format!(
                            "Redis AUTH failed: {err}"
                        )));
                    }
                }
            }
            _ => {
                self.resp3 = false;
            }
        }

        if self.cfg.db > 0 && !self.cfg.cluster_mode {
            let db_s = self.cfg.db.to_string();
            let sel = self.exec_str_cmd(&["SELECT", &db_s])?;
            if let RespValue::Error(err) = sel {
                return Err(ConnectorError::Protocol(format!(
                    "Redis SELECT {} failed: {err}",
                    self.cfg.db
                )));
            }
        }
        Ok(())
    }

    fn read_next_reply(&mut self) -> Result<RespValue, ConnectorError> {
        loop {
            let val = match read_resp_value(&mut self.stream) {
                Ok(v) => v,
                Err(e) => {
                    self.poisoned = true;
                    return Err(e);
                }
            };
            if matches!(val, RespValue::Push(_)) {
                continue;
            }
            return Ok(val);
        }
    }

    fn write_and_flush_buf(&mut self, data: &[u8]) -> Result<(), ConnectorError> {
        if let Err(e) = self.stream.get_mut().write_all(data).and_then(|()| self.stream.get_mut().flush()) {
            self.poisoned = true;
            return Err(ConnectorError::Io(e));
        }
        Ok(())
    }

    /// Executes a single binary-safe Redis command using the reusable internal encode buffer.
    pub fn exec_cmd(&mut self, args: &[&[u8]]) -> Result<RespValue, ConnectorError> {
        if self.poisoned {
            self.reconnect()?;
        }
        let mut buf = std::mem::take(&mut self.cmd_buf);
        buf.clear();
        encode_command(&mut buf, args);
        let wres = self.write_and_flush_buf(&buf);
        self.cmd_buf = buf;
        wres?;
        self.read_next_reply()
    }

    /// Executes a single UTF-8 Redis command using the reusable internal encode buffer.
    pub fn exec_str_cmd(&mut self, args: &[&str]) -> Result<RespValue, ConnectorError> {
        if self.poisoned {
            self.reconnect()?;
        }
        let mut buf = std::mem::take(&mut self.cmd_buf);
        buf.clear();
        encode_command_strs(&mut buf, args);
        let wres = self.write_and_flush_buf(&buf);
        self.cmd_buf = buf;
        wres?;
        self.read_next_reply()
    }

    /// Sends one pre-encoded RESP pipeline buffer in a single `write_all + flush` and drains
    /// `cmd_count` replies in 1 RTT (poisons socket on any mid-pipeline read/write error).
    pub fn exec_pipeline(
        &mut self,
        encoded_buf: &[u8],
        cmd_count: usize,
    ) -> Result<Vec<RespValue>, ConnectorError> {
        if cmd_count == 0 {
            return Ok(Vec::new());
        }
        if self.poisoned {
            self.reconnect()?;
        }
        self.write_and_flush_buf(encoded_buf)?;
        let mut replies = Vec::with_capacity(cmd_count);
        for _ in 0..cmd_count {
            replies.push(self.read_next_reply()?);
        }
        Ok(replies)
    }

    /// Verifies that a reply is not a `RespValue::Error`.
    #[inline]
    pub fn check_reply_ok(val: &RespValue, ctx: &str) -> Result<(), ConnectorError> {
        if let RespValue::Error(e) = val {
            return Err(ConnectorError::Protocol(format!("Redis {ctx} failed: {e}")));
        }
        Ok(())
    }
}
