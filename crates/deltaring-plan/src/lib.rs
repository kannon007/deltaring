//! L2 Logical/Physical Planner, DataFusion Expr Bridge, StdLib & `Eject` Codegen (`deltaring-plan`).
//!
//! Strictly `#![forbid(unsafe_code)]`. Pull-based `DataFusion ExecutionPlan` scheduler is
//! intentionally excluded in favor of DeltaRing's push-based deterministic microkernel ring.

#![forbid(unsafe_code)]

pub mod assembler;
mod dag_validate;
pub mod eject;
mod eject_emit;
pub mod error;
pub mod expr;
mod expr_cmp;
mod expr_coerce;
mod expr_decimal;
mod expr_eval;
pub mod expr_funcs;
mod expr_kernels;
mod expr_list;
mod expr_math;
mod expr_nested;
mod expr_str;
mod expr_val;
pub mod privacy_crypto;
mod privacy_eval;
mod privacy_json;
pub mod privacy_mask;
pub mod proto;
pub mod spec_compiler;
#[cfg(feature = "sql-compiler")]
mod sql_asof;
#[cfg(feature = "sql-compiler")]
pub mod sql_compiler;
#[cfg(feature = "df-bridge")]
mod sql_expr_bridge;
#[cfg(feature = "sql-compiler")]
mod sql_join_lower;
#[cfg(feature = "sql-compiler")]
mod sql_stateful;
#[cfg(feature = "sql-compiler")]
mod sql_stubs;
#[cfg(feature = "sql-compiler")]
mod sql_validate;
#[cfg(feature = "sql-compiler")]
mod sql_window;
pub mod stdlib_quant;
pub mod stdlib_sync;
#[cfg(feature = "wasm")]
mod wasm_loader;

/// Unified prelude imported by `deltaring eject` generated Rust cartridges so ejected files
/// depend solely on `deltaring_plan` with zero external crate version ambiguity.
pub mod eject_prelude {
    pub use arrow_array;
    pub use arrow_schema;
    pub use deltaring_core::{CartridgeContract, CoreError, FrameEnvelope, FrameKind, DeltaBatch};
    pub use deltaring_ring::{
        slice_into_deltaring_frames, CausalVwapCartridge, DeterministicRingRuntime, EvalContext,
        MinVolumeFilterCartridge, OperatorCartridge, OperatorStateSchema,
    };
    pub use deltaring_state::VNodeState;

    pub use crate::eject::{combine_ejected_state_schemas, parse_ejected_config};
    pub use crate::error::PlanError;
    pub use crate::expr::VectorProjectFilterConfig;
    pub use crate::privacy_mask::{
        JsonFieldMaskRule, MaskRuleKind, PrivacyColumnRule, PrivacyMaskCartridge, PrivacyMaskConfig,
    };
    pub use crate::stdlib_quant::{
        CausalAsOfJoinCartridge, CausalAsOfJoinConfig, EventTimeWindowCartridge,
        EventTimeWindowConfig, MultiTableRegexRouter, MultiTableRegexRouterConfig,
        OnlineMomentsFaerCartridge, OnlineMomentsFaerConfig,
    };
    pub use crate::stdlib_sync::{
        PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, ScdType2Cartridge, ScdType2Config,
        StreamJoinCartridge, StreamJoinConfig, StringViewJsonExtractCartridge,
        StringViewJsonExtractConfig, VectorProjectFilterCartridge,
    };
}

pub use assembler::{
    AssembledPipeline, CausalVwapConfig, MinVolumeFilterConfig, OperatorRegistry,
    PipelineAssembler, WasmNodeLoader,
};
pub use eject::{eject_rust_cartridge, parse_ejected_config};
pub use error::PlanError;
pub use expr::{
    BinaryOp, CastTargetType, DlqSafeExpr, LiteralValue, NamedExpr, ScalarFunc,
    VectorProjectFilterConfig,
};
pub use privacy_mask::{
    JsonFieldMaskRule, MaskRuleKind, PrivacyColumnRule, PrivacyMaskCartridge, PrivacyMaskConfig,
};
pub use proto::{
    decode_compiled_job, decode_topology, encode_compiled_job, encode_topology,
    is_compiled_job_bytes, CartridgeSpec, ChannelEdge, CompiledJob, OperatorNode,
    PartitionStrategy, PipelineTopology, JOB_PB_MAGIC,
};
#[cfg(feature = "wasm")]
pub use deltaring_wasm::{WasmHotSwapHandle, WasmRuntimeEngine};
pub use spec_compiler::{
    compile_json_spec, DeclarativeContractSpec, DeclarativeEdgeSpec, DeclarativeNodeSpec,
    DeclarativePipelineSpec,
};
#[cfg(feature = "sql-compiler")]
pub use sql_compiler::SqlCompiler;
pub use stdlib_quant::{
    CausalAsOfJoinCartridge, CausalAsOfJoinConfig, EventTimeWindowCartridge,
    EventTimeWindowConfig, MultiTableRegexRouter, MultiTableRegexRouterConfig,
    OnlineMomentsFaerCartridge, OnlineMomentsFaerConfig, RegexRouteRule, UnmatchedRouteAction,
    WindowAggKind, WindowKind,
};
pub use stdlib_sync::{
    JsonExtractField, PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig, ScdType2Cartridge,
    ScdType2Config, StreamJoinCartridge, StreamJoinConfig, StreamJoinType,
    StringViewJsonExtractCartridge, StringViewJsonExtractConfig, VectorProjectFilterCartridge,
};
