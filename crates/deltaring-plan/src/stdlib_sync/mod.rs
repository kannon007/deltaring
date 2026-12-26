//! Core Incremental Sync StdLib Operators (T1.3).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and 100% bit-exact
//! determinism across stream (`batch=64`) and FastLanes batch (`batch=16,384`) execution modes.

pub(crate) mod common;
mod json_extract;
pub(crate) mod json_scanner;
mod pk_dedup;
mod pk_dedup_ttl;
mod project_filter;
pub(crate) mod row_cache;
pub(crate) mod row_codec;
pub(crate) mod row_restore;
mod row_restore_dict;
mod scd_type2;
mod stream_join;
mod stream_join_cache;
mod stream_join_codec;
mod stream_join_schema;
mod stream_join_ttl;

pub use json_extract::{
    JsonExtractField, StringViewJsonExtractCartridge, StringViewJsonExtractConfig,
};
pub use pk_dedup::{PkDeduplicateUpsertCartridge, PkDeduplicateUpsertConfig};
pub use project_filter::VectorProjectFilterCartridge;
pub use scd_type2::{ScdType2Cartridge, ScdType2Config};
pub use stream_join::{StreamJoinCartridge, StreamJoinConfig, StreamJoinType};

use crate::assembler::OperatorRegistry;

/// Registers all T1.3 core incremental sync cartridges (and their aliases) into `registry`.
pub(crate) fn register_sync_builtins(registry: &mut OperatorRegistry) {
    registry.register(
        "vector_project_filter",
        VectorProjectFilterCartridge::from_node,
    );
    registry.register(
        "pk_deduplicate_upsert",
        PkDeduplicateUpsertCartridge::from_node,
    );
    registry.register("pk_dedup_upsert", PkDeduplicateUpsertCartridge::from_node);
    registry.register(
        "string_view_json_extract",
        StringViewJsonExtractCartridge::from_node,
    );
    registry.register("json_extract", StringViewJsonExtractCartridge::from_node);
    registry.register("scd_type2", ScdType2Cartridge::from_node);
    registry.register("scd_type2_tracker", ScdType2Cartridge::from_node);
    registry.register("stream_join", StreamJoinCartridge::from_node);
    registry.register("wide_stream_join", StreamJoinCartridge::from_node);
    registry.register(
        "privacy_mask",
        crate::privacy_mask::PrivacyMaskCartridge::from_node,
    );
}
