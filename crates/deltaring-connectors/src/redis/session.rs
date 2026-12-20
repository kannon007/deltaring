//! Unified Standalone or Cluster Redis Session (`redis::session`).

use std::collections::BTreeMap;
use std::time::Duration;

use deltaring_connector::ConnectorError;

use super::client::{RedisClient, RedisClientConfig};
use super::cluster::{hash_slot, PreparedClusterBatch, RedisClusterClient};
use super::resp::RespValue;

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

    pub fn evict_conn(&mut self, host: &str, port: u16) {
        if let Self::Cluster(cl) = self {
            cl.evict_conn(host, port);
        }
    }

    pub fn exec_keyed_cmd(&mut self, key: &[u8], args: &[&[u8]]) -> Result<RespValue, ConnectorError> {
        match self {
            Self::Standalone(c) => c.exec_cmd(args),
            Self::Cluster(cl) => cl.exec_keyed_cmd(key, args),
        }
    }

    pub fn exec_prepared_batch(
        &mut self,
        batch: &PreparedClusterBatch,
        pipeline_batch: usize,
        max_pipeline_bytes: usize,
    ) -> Result<Vec<RespValue>, ConnectorError> {
        match self {
            Self::Cluster(cl) => cl.exec_prepared_batch(batch, pipeline_batch, max_pipeline_bytes),
            Self::Standalone(cli) => {
                if batch.is_empty() {
                    return Ok(Vec::new());
                }
                let (max_cmds, max_bytes) = (pipeline_batch.max(1), max_pipeline_bytes.max(1024));
                let (mut out, mut wire, mut cnt) = (Vec::with_capacity(batch.len()), Vec::new(), 0usize);
                for idx in 0..batch.len() {
                    let sl = batch.cmd_bytes(idx);
                    if cnt > 0 && (cnt >= max_cmds || wire.len() + sl.len() > max_bytes) {
                        out.extend(cli.exec_pipeline(&wire, cnt)?);
                        wire.clear();
                        cnt = 0;
                    }
                    wire.extend_from_slice(sl);
                    cnt += 1;
                }
                if cnt > 0 {
                    out.extend(cli.exec_pipeline(&wire, cnt)?);
                }
                Ok(out)
            }
        }
    }

    pub fn group_keys_by_slot(&self, keys: &[String]) -> Vec<((String, u16), Vec<String>)> {
        match self {
            Self::Standalone(c) => vec![((c.endpoint().0.to_string(), c.endpoint().1), keys.to_vec())],
            Self::Cluster(cl) => {
                let mut groups: BTreeMap<((String, u16), u16), Vec<String>> = BTreeMap::new();
                for k in keys {
                    let slot = hash_slot(k.as_bytes());
                    let (h, p) = cl.slot_owner(slot);
                    groups.entry(((h.to_string(), p), slot)).or_default().push(k.clone());
                }
                groups.into_iter().map(|((ep, _), ks)| (ep, ks)).collect()
            }
        }
    }

    pub fn set_read_timeout_all(&mut self, dur: Option<Duration>) -> Result<(), ConnectorError> {
        match self {
            Self::Standalone(c) => c.set_read_timeout(dur),
            Self::Cluster(cl) => cl.set_read_timeout_all(dur),
        }
    }
}
