//! Pure-synchronous offline replay cartridge (`DeterministicCacheEnrichCartridge`) for
//! `DeterministicRingRuntime`.
//!
//! Zero I/O, zero `tokio`, zero `.await`, zero physical wall-clock reads.

use std::sync::Arc;

use deltaring_core::{CartridgeContract, CoreError, FrameKind, DeltaBatch};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

use crate::async_batch::budget::AsyncBatchConfig;
use crate::async_batch::cache::L0DeterministicCache;
use crate::async_batch::column::{
    attach_empty_output_column, attach_enriched_column, EncodedBatchKeys,
};

/// Synchronous `O(1)` L0 cache replay operator executing inside [`deltaring_ring::DeterministicRingRuntime`].
///
/// Replays recorded external callout responses loaded via [`L0DeterministicCache::from_bytes`],
/// guaranteeing 100% bit-exact Parquet and Epoch Iron Ledger parity across `batch=64` and
/// `batch=16,384` runs.
#[derive(Clone, Debug)]
pub struct DeterministicCacheEnrichCartridge {
    config: AsyncBatchConfig,
    cache: Arc<L0DeterministicCache>,
}

impl DeterministicCacheEnrichCartridge {
    pub fn try_new(
        config: AsyncBatchConfig,
        cache: Arc<L0DeterministicCache>,
    ) -> Result<Self, CoreError> {
        config.validate()?;
        Ok(Self { config, cache })
    }

    #[inline]
    pub fn config(&self) -> &AsyncBatchConfig {
        &self.config
    }

    #[inline]
    pub fn cache(&self) -> &Arc<L0DeterministicCache> {
        &self.cache
    }
}

impl OperatorCartridge for DeterministicCacheEnrichCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "deterministic_cache_enrich",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        (
            self.config.input_columns.clone(),
            vec![self.config.output_column.clone()],
        )
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        if batch.envelope.kind != FrameKind::Data {
            return Ok(batch);
        }
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return attach_empty_output_column(batch, &self.config);
        }

        let encoded = EncodedBatchKeys::encode(&batch.payload, &self.config.input_columns)?;
        // Both valid +1 inserts and valid <=0 retractions resolve under a SINGLE L0 cache lock
        // and degrade on miss, preventing un-retracted +1 leaks without per-row mutex thrashing.
        let (row_values, mut degraded_mask) = self.cache.get_batch(num_rows, |row| {
            batch.is_row_valid(row).then(|| encoded.hash_of(row))
        });

        let (out_batch, _) =
            attach_enriched_column(batch, &self.config, &row_values, &mut degraded_mask)?;
        Ok(out_batch)
    }
}
