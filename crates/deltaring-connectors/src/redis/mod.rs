//! Pure Safe-Rust Synchronous Redis / Valkey RESP2/RESP3 Connector (`deltaring-connectors::redis`).

pub mod cdc;
pub mod client;
pub mod cluster;
mod codec;
pub mod doctor;
pub mod resp;
mod session;
pub mod sink;
mod sink_encode;
pub mod source;

pub use cdc::{RedisCdcStream, RedisStreamCursor};
pub use client::{RedisClient, RedisClientConfig};
pub use cluster::{
    hash_slot, key_hash_slot, parse_cluster_redirect, ClusterRedirect, PreparedClusterBatch,
    RedisClusterClient, RedisSession, SlotRange,
};
pub use resp::{
    encode_command, encode_command_strs, encode_resp_value, read_resp_value, write_command,
    write_resp_value, RespValue,
};
pub use sink::RedisSink;
pub use source::RedisSource;
