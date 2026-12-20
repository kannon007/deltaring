//! Host Bridges for Traditional RDBMS (`AdbcBatchIngress` + `RdbmsDialect`) and Out-of-Process
//! Sidecars (`ipc_sidecar`).

pub mod adbc_bridge;
pub mod adbc_session;
pub mod ipc_sidecar;
mod ipc_zstd_guard;
pub mod sidecar_bridge;
pub mod sidecar_rpc;
pub mod sidecar_transport;

pub use adbc_bridge::{
    AdbcBatchIngress, AdbcBatchSink, AdbcPortConfig, AdbcPortError, DmlKind, RdbmsDialect,
};
pub use adbc_session::{
    validate_adbc_isolation_level, validate_adbc_timezone, AdbcIsolationMode, AdbcSessionConfig,
    DEFAULT_ADBC_LOB_CHUNK_BYTES, DEFAULT_ADBC_MAX_LOB_BYTES, DEFAULT_ADBC_STMT_CACHE_CAP,
    DEFAULT_ADBC_TIMEZONE,
};
pub use ipc_sidecar::{
    decode_batch_from_aux, encode_batch_aux, EncodedBatchAux, SidecarAck, SidecarError,
    SidecarFrame, SidecarFrameKind, SidecarFrameReader, SidecarFrameWriter,
    DEFAULT_MAX_SIDECAR_FRAME_BYTES, SIDECAR_MAGIC,
};
pub use sidecar_bridge::IpcSidecarBridge;
pub use sidecar_rpc::{
    SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarDataTypeWire,
    SidecarEvolutionWire, SidecarFieldWire, SidecarPlanWire, SidecarTableSpecWire,
    SidecarTimeUnitWire, SidecarWriteKind,
};
pub use sidecar_transport::{
    build_command_spawner, default_sidecar_env_allowlist, ChildProcessSidecarTransport,
    SidecarLimits, SidecarSpawner, SidecarTransport, StreamSidecarTransport,
    DEFAULT_SIDECAR_MAX_MEMORY_BYTES, DEFAULT_SIDECAR_MAX_RESPAWNS,
    DEFAULT_SIDECAR_MAX_STDERR_BYTES, DEFAULT_SIDECAR_RPC_TIMEOUT,
};
