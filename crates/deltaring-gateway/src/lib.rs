//! L2 Control-Plane & Protocol Gateway (`deltaring-gateway`).
//!
//! Houses PostgreSQL v3 wire protocol (`pgwire_srv`), Arrow Flight SQL & Shuffle mesh (`flight_mesh`),
//! and bounded external callout / L0 deterministic replay cache (`async_batch`).
//! Default build stays strictly free of `tokio` and `tonic`.

#![forbid(unsafe_code)]

pub mod async_batch;
#[cfg(feature = "flight")]
pub mod flight_mesh;
#[cfg(feature = "legacy-pgwire")]
pub mod pgwire_srv;

pub use async_batch::{
    encode_arrow_row_to_json, AsyncBatchConfig, BudgetSnapshot, CacheStats, CachedResponse,
    DegradePolicy, DeterministicCacheEnrichCartridge, InputHash128, L0DeterministicCache,
    OutputColumnType, SessionBudgetGuard, SyncBatchCalloutExecutor, SyncBatchCalloutProvider,
    SyncCalloutMetricsSnapshot, DEFAULT_SYNC_CALLOUT_BATCH_SIZE, MAX_SYNC_CALLOUT_BATCH_SIZE,
};
#[cfg(feature = "async-callout")]
pub use async_batch::{
    AsyncBatchMetricsSnapshot, AsyncBatchOperator, AsyncBatchProvider, BoxFuture,
};
#[cfg(feature = "flight")]
pub use flight_mesh::{
    serve_flight_mesh, CreatePipelineActionRequest, DropPipelineActionRequest,
    FlightShuffleClient, FlightShuffleError, FugueMigrateActionRequest, FugueMigrateActionResponse,
    HotswapPipelineActionRequest, PipelineActionResponse, DeltaFlightNode, TcpIncoming,
    ACTION_CREATE_PIPELINE, ACTION_DROP_PIPELINE, ACTION_FUGUE_MIGRATE_VNODE,
    ACTION_HOTSWAP_PIPELINE,
};
#[cfg(feature = "legacy-pgwire")]
pub use pgwire_srv::{
    backpressure_schema, iron_ledgers_schema, pipelines_schema, BackpressureCatalogRow,
    CatalogError, CatalogQueryResult, ControlPlaneCatalog, LedgerCatalogRow, PgFrontendMessage,
    PgStartupPacket, PgWireError, PgWireSession, PipelineDescriptor, PipelineStatus,
    MAX_PG_FRAME_BYTES, PG_PROTOCOL_V3, PG_SERVER_VERSION, PG_SSL_REQUEST_CODE,
};
