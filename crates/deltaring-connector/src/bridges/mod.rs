//! Host Bridges for Traditional RDBMS (`AdbcSqlBridge` + `RdbmsDialect`) and Out-of-Process
//! Sidecars (`ipc_sidecar`).

pub mod adbc_bridge;
pub mod ipc_sidecar;
pub mod sidecar_bridge;
pub mod sidecar_rpc;
pub mod sidecar_transport;

pub use adbc_bridge::{
    AdbcBatchIngress, AdbcBatchSink, AdbcPortConfig, AdbcPortError, AdbcSqlBridge, DmlKind,
    RdbmsDialect,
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
    ChildProcessSidecarTransport, SidecarSpawner, SidecarTransport, StreamSidecarTransport,
};
