//! Configuration and strictly linearizable 3D session budget guard for `AsyncBatchOperator`.
//!
//! Pure synchronous: zero `tokio`, zero `.await`, zero wall-clock reads.

use std::sync::Mutex;

use arrow_schema::DataType;
use deltaring_core::CoreError;
use serde::{Deserialize, Serialize};

const fn default_max_in_flight_batches() -> usize {
    4
}

pub const MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES: usize = 64;

const fn default_batch_timeout_ms() -> u64 {
    5_000
}

const fn default_max_session_calls() -> u64 {
    1_000
}

const fn default_max_session_items() -> u64 {
    100_000
}

/// Supported Arrow output column types produced by external callout enrichment.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutputColumnType {
    Float64,
    Int64,
    Utf8View,
    BinaryView,
}

impl OutputColumnType {
    /// Returns the canonical Arrow [`DataType`] (strictly `Utf8View`/`BinaryView` for var-len).
    #[inline]
    pub fn to_arrow_data_type(self) -> DataType {
        match self {
            Self::Float64 => DataType::Float64,
            Self::Int64 => DataType::Int64,
            Self::Utf8View => DataType::Utf8View,
            Self::BinaryView => DataType::BinaryView,
        }
    }
}

/// Row-level degradation strategy when external callout fails, times out, hits quota, or misses
/// offline replay cache.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum DegradePolicy {
    /// Route affected valid rows to the 1-bit `Aux DLQ` with [`deltaring_core::DlqErrorCode::ExternalCalloutDegraded`].
    #[default]
    MarkDlq,
    /// Emit `NULL` in the enriched output column without marking `dlq_mask`.
    NullFallback,
}

/// Wire-serializable configuration for [`crate::async_batch::AsyncBatchOperator`] and
/// [`crate::async_batch::DeterministicCacheEnrichCartridge`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AsyncBatchConfig {
    pub input_columns: Vec<String>,
    pub output_column: String,
    pub output_type: OutputColumnType,
    #[serde(default = "default_max_in_flight_batches")]
    pub max_in_flight_batches: usize,
    #[serde(default = "default_batch_timeout_ms")]
    pub batch_timeout_ms: u64,
    #[serde(default = "default_max_session_calls")]
    pub max_session_calls: u64,
    #[serde(default = "default_max_session_items")]
    pub max_session_items: u64,
    #[serde(default)]
    pub degrade_policy: DegradePolicy,
}

impl AsyncBatchConfig {
    /// Validates structural invariants before operator or cartridge construction.
    ///
    /// Rejects:
    /// - empty `input_columns`
    /// - blank input or output column names
    /// - `output_column` colliding with any entry in `input_columns`
    /// - `max_in_flight_batches == 0` or `> MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES` or `batch_timeout_ms == 0`
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.input_columns.is_empty() {
            return Err(CoreError::SchemaConflict {
                reason: "AsyncBatchConfig.input_columns must not be empty".to_string(),
            });
        }
        if self.output_column.trim().is_empty() {
            return Err(CoreError::SchemaConflict {
                reason: "AsyncBatchConfig.output_column must not be blank".to_string(),
            });
        }
        for col in &self.input_columns {
            if col.trim().is_empty() {
                return Err(CoreError::SchemaConflict {
                    reason: "AsyncBatchConfig.input_columns contains a blank column name"
                        .to_string(),
                });
            }
            if col == &self.output_column {
                return Err(CoreError::SchemaConflict {
                    reason: format!(
                        "AsyncBatchConfig.output_column '{}' must not collide with input_columns",
                        self.output_column
                    ),
                });
            }
        }
        if self.max_in_flight_batches == 0
            || self.max_in_flight_batches > MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES
        {
            return Err(CoreError::SchemaConflict {
                reason: format!(
                    "AsyncBatchConfig.max_in_flight_batches must be in 1..={MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES}"
                ),
            });
        }
        if self.batch_timeout_ms == 0 {
            return Err(CoreError::SchemaConflict {
                reason: "AsyncBatchConfig.batch_timeout_ms must be >= 1".to_string(),
            });
        }
        Ok(())
    }
}

/// Point-in-time atomic snapshot of [`SessionBudgetGuard`] counters.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub used_calls: u64,
    pub used_items: u64,
    pub max_calls: u64,
    pub max_items: u64,
    pub rejected_batches: u64,
}

#[derive(Copy, Clone, Debug, Default)]
struct BudgetCounters {
    used_calls: u64,
    used_items: u64,
    rejected_batches: u64,
}

/// Strictly linearizable session quota guard enforcing hard ceilings on both total external
/// callout invocations (`max_calls`) and total unique billed items (`max_items`).
#[derive(Debug)]
pub struct SessionBudgetGuard {
    max_calls: u64,
    max_items: u64,
    counters: Mutex<BudgetCounters>,
}

impl SessionBudgetGuard {
    pub const fn new(max_session_calls: u64, max_session_items: u64) -> Self {
        Self {
            max_calls: max_session_calls,
            max_items: max_session_items,
            counters: Mutex::new(BudgetCounters {
                used_calls: 0,
                used_items: 0,
                rejected_batches: 0,
            }),
        }
    }

    /// Atomically reserves `(1 call, unique_items)` against the hard session ceiling.
    ///
    /// - If `unique_items == 0`, returns `true` without locking or mutating any counter.
    /// - Checks and updates `used_calls`, `used_items`, and `rejected_batches` under a single
    ///   short critical section with zero transient false rejections or rollbacks.
    pub fn try_reserve(&self, unique_items: u64) -> bool {
        if unique_items == 0 {
            return true;
        }
        let mut c = self.counters.lock().unwrap_or_else(|e| e.into_inner());
        let next_calls = c.used_calls.checked_add(1);
        let next_items = c.used_items.checked_add(unique_items);
        match (next_calls, next_items) {
            (Some(nc), Some(ni)) if nc <= self.max_calls && ni <= self.max_items => {
                c.used_calls = nc;
                c.used_items = ni;
                true
            }
            _ => {
                c.rejected_batches = c.rejected_batches.saturating_add(1);
                false
            }
        }
    }

    /// Returns `true` once either hard ceiling (`max_calls` or `max_items`) has been reached.
    #[inline]
    pub fn is_exhausted(&self) -> bool {
        let c = self.counters.lock().unwrap_or_else(|e| e.into_inner());
        c.used_calls >= self.max_calls || c.used_items >= self.max_items
    }

    /// Captures a strictly linearizable point-in-time snapshot of budget consumption.
    pub fn snapshot(&self) -> BudgetSnapshot {
        let c = self.counters.lock().unwrap_or_else(|e| e.into_inner());
        BudgetSnapshot {
            used_calls: c.used_calls,
            used_items: c.used_items,
            max_calls: self.max_calls,
            max_items: self.max_items,
            rejected_batches: c.rejected_batches,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r6_pe_8_rejects_max_in_flight_batches_above_cap() {
        let mut cfg = AsyncBatchConfig {
            input_columns: vec!["sym".into()],
            output_column: "score".into(),
            output_type: OutputColumnType::Float64,
            max_in_flight_batches: MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES,
            batch_timeout_ms: 500,
            max_session_calls: 10,
            max_session_items: 100,
            degrade_policy: DegradePolicy::MarkDlq,
        };
        assert!(cfg.validate().is_ok());
        cfg.max_in_flight_batches = MAX_SYNC_CALLOUT_IN_FLIGHT_BATCHES + 1;
        assert!(cfg.validate().is_err());
    }
}
