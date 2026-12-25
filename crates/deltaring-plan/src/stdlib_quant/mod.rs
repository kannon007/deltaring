//! Core Stream-Batch & Quant Stateful StdLib Operators (T1.4).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads, and 100% bit-exact
//! determinism across stream (`batch=64`) and FastLanes batch (`batch=16,384`) execution modes.

mod asof_blocks;
mod asof_prune;
mod causal_asof_join;
mod event_time_window;
mod online_moments_faer;
mod regex_router;
mod ridge_buffer;
mod window_acc;
mod window_extremes;

pub use causal_asof_join::{CausalAsOfJoinCartridge, CausalAsOfJoinConfig};
pub use event_time_window::{EventTimeWindowCartridge, EventTimeWindowConfig};
pub use online_moments_faer::{OnlineMomentsFaerCartridge, OnlineMomentsFaerConfig};
pub use regex_router::{
    MultiTableRegexRouter, MultiTableRegexRouterConfig, RegexRouteRule, UnmatchedRouteAction,
};
pub use window_acc::{WindowAggKind, WindowKind};

use crate::assembler::OperatorRegistry;

/// Registers all T1.4 stream-batch & quant stateful cartridges (and aliases) into `registry`.
pub(crate) fn register_quant_builtins(registry: &mut OperatorRegistry) {
    registry.register("causal_asof_join", CausalAsOfJoinCartridge::from_node);
    registry.register("asof_join", CausalAsOfJoinCartridge::from_node);
    registry.register("event_time_window", EventTimeWindowCartridge::from_node);
    registry.register(
        "event_time_window_agg",
        EventTimeWindowCartridge::from_node,
    );
    registry.register(
        "online_moments_faer",
        OnlineMomentsFaerCartridge::from_node,
    );
    registry.register("online_moments", OnlineMomentsFaerCartridge::from_node);
    registry.register(
        "multi_table_regex_router",
        MultiTableRegexRouter::from_node,
    );
    registry.register("regex_router", MultiTableRegexRouter::from_node);
}
