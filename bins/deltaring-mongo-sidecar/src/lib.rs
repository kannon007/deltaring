//! Official `mongodb = "=3.6.0"` + `bson 3.1` Out-of-Process Arrow IPC Sidecar Library.
//!
//! Strictly `#![forbid(unsafe_code)]`, isolated from core engine crates (`deltaring-core`,
//! `deltaring-ring`, `deltaring-connector`, `deltaring-connectors`), running a local
//! current-thread Tokio runtime exclusively inside this sidecar binary.

#![forbid(unsafe_code)]

pub mod config;
pub mod doctor_mode;
pub mod driver_backend;
mod driver_ops;
pub mod extjson;
mod tls_opts;
