//! `HotSwappableWasmCartridge`: synchronous `OperatorCartridge` with sub-5ms atomic hot-swap,
//! canonical 64-row L1-tiled fuel metering, contiguous guest slab zero-fill, and trap isolation.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, and zero system wall-clock reads.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use arrow_array::Float64Array;
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DlqErrorCode, LazyDlqBuilder, DeltaBatch,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

use crate::abi::{
    TrapPolicy, WasmError, WasmSandboxConfig, ABI_PROBE_FUEL, CANONICAL_WASM_TILE_ROWS,
};
use crate::engine::{PreparedWasmPlugin, WasmInstanceHandle};
use crate::tile_exec::{execute_tile_in_guest, CANONICAL_SLAB_BYTES};

struct SwapSlotInner {
    published_gen: AtomicU64,
    plugin: RwLock<Arc<PreparedWasmPlugin>>,
}

/// Thread-safe, lock-free-on-fast-path handle for atomically hot-swapping a cartridge's Wasm plugin.
#[derive(Clone)]
pub struct WasmHotSwapHandle {
    inner: Arc<SwapSlotInner>,
}

impl WasmHotSwapHandle {
    fn new(initial: Arc<PreparedWasmPlugin>) -> Self {
        Self {
            inner: Arc::new(SwapSlotInner {
                published_gen: AtomicU64::new(1),
                plugin: RwLock::new(initial),
            }),
        }
    }

    /// Atomically publishes a new pre-compiled plugin and returns the incremented generation.
    pub fn hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> u64 {
        let mut guard = self
            .inner
            .plugin
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = plugin;
        let next_gen = self.inner.published_gen.fetch_add(1, Ordering::Release) + 1;
        drop(guard);
        next_gen
    }

    /// Returns the latest published plugin generation (lock-free atomic load).
    pub fn generation(&self) -> u64 {
        self.inner.published_gen.load(Ordering::Acquire)
    }

    fn load_plugin(&self) -> (u64, Arc<PreparedWasmPlugin>) {
        let guard = self
            .inner
            .plugin
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let gen = self.inner.published_gen.load(Ordering::Acquire);
        (gen, Arc::clone(&guard))
    }
}

/// Synchronous, hot-swappable Wasm sandbox operator implementing `OperatorCartridge`.
pub struct HotSwappableWasmCartridge {
    config: WasmSandboxConfig,
    slot: WasmHotSwapHandle,
    active_generation: u64,
    active_plugin: Arc<PreparedWasmPlugin>,
    instance: Option<WasmInstanceHandle>,
    staging: Vec<u8>,
    trap_count: Arc<AtomicU64>,
}

impl HotSwappableWasmCartridge {
    /// Creates a new hot-swappable Wasm cartridge and eagerly validates `config`.
    pub fn new(
        config: WasmSandboxConfig,
        initial_plugin: Arc<PreparedWasmPlugin>,
    ) -> Result<Self, WasmError> {
        config.validate()?;
        let initial_inst =
            initial_plugin.instantiate(config.max_memory_bytes, ABI_PROBE_FUEL)?;
        let active_plugin = Arc::clone(&initial_plugin);
        let slot = WasmHotSwapHandle::new(initial_plugin);
        Ok(Self {
            config,
            slot,
            active_generation: 1,
            active_plugin,
            instance: Some(initial_inst),
            staging: Vec::with_capacity(CANONICAL_SLAB_BYTES),
            trap_count: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Atomically swaps in a new `PreparedWasmPlugin`, returning the new published generation.
    pub fn hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> u64 {
        self.slot.hot_swap(plugin)
    }

    /// Returns a cloneable handle allowing external control planes to trigger live hot-swaps.
    pub fn hot_swap_handle(&self) -> WasmHotSwapHandle {
        self.slot.clone()
    }

    /// Returns the latest published generation.
    pub fn generation(&self) -> u64 {
        self.slot.generation()
    }

    /// Returns the generation currently instantiated inside the synchronous ring.
    pub fn active_generation(&self) -> u64 {
        self.active_generation
    }

    /// Returns the cumulative number of isolated guest traps observed by this cartridge.
    pub fn trap_count(&self) -> u64 {
        self.trap_count.load(Ordering::Acquire)
    }

    /// Returns a shared atomic handle to the trap counter for observability/tests.
    pub fn trap_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.trap_count)
    }

    /// Returns the sandbox configuration.
    pub fn config(&self) -> &WasmSandboxConfig {
        &self.config
    }

    /// Snapshots any newly published plugin once at frame entry for frame-atomic hot-swap.
    fn sync_active_plugin(&mut self) {
        let target_gen = self.slot.generation();
        if self.active_generation != target_gen {
            let (loaded_gen, plugin) = self.slot.load_plugin();
            self.active_generation = loaded_gen;
            self.active_plugin = plugin;
            self.instance = None;
        }
    }

    fn ensure_instance(&mut self) -> Result<&mut WasmInstanceHandle, WasmError> {
        if self.instance.is_none() {
            let handle = self
                .active_plugin
                .instantiate(self.config.max_memory_bytes, ABI_PROBE_FUEL)?;
            self.instance = Some(handle);
        }
        self.instance
            .as_mut()
            .ok_or_else(|| WasmError::GuestTrap("wasm instance unavailable".to_string()))
    }

    fn run_tile(
        &mut self,
        tile_start: usize,
        tile_rows: usize,
        input: &Float64Array,
        batch: &DeltaBatch,
        out_vals: &mut Vec<Option<f64>>,
        dlq: &mut LazyDlqBuilder,
    ) -> Result<(), WasmError> {
        self.ensure_instance()?;
        let handle = self
            .instance
            .as_mut()
            .ok_or_else(|| WasmError::GuestTrap("wasm instance unavailable".to_string()))?;
        execute_tile_in_guest(
            handle,
            &self.config,
            &mut self.staging,
            input,
            batch,
            tile_start,
            tile_rows,
            out_vals,
            dlq,
        )
    }

    fn isolate_trapped_tile(
        &mut self,
        batch: &DeltaBatch,
        tile_start: usize,
        tile_end: usize,
        out_vals: &mut Vec<Option<f64>>,
        dlq: &mut LazyDlqBuilder,
    ) {
        self.instance = None;
        self.trap_count.fetch_add(1, Ordering::AcqRel);
        if self.config.trap_policy == TrapPolicy::BypassToDlq {
            for r in tile_start..tile_end {
                if batch.is_row_valid(r) {
                    dlq.mark_dirty(r, DlqErrorCode::WasmTrap);
                }
            }
        }
        out_vals.extend(std::iter::repeat_n(None, tile_end - tile_start));
    }
}

fn merge_batch_dlq(batch: &mut DeltaBatch, dlq: LazyDlqBuilder) -> Result<(), CoreError> {
    let (added_mask, mut entries) = dlq.finish();
    if let Some(ref mask) = added_mask {
        if mask.count_set_bits() > 0 {
            batch.dlq_mask = merge_dlq_masks(batch.dlq_mask.as_ref(), Some(mask))?;
            batch.dlq_entries.append(&mut entries);
            batch.envelope.flags |= frame_flags::HAS_DLQ_MASK;
        }
    }
    Ok(())
}

impl OperatorCartridge for HotSwappableWasmCartridge {
    fn contract(&self) -> CartridgeContract {
        CartridgeContract {
            name: "wasm_sandbox",
            read_columns: &[],
            write_columns: &[],
            is_associative: false,
            is_deterministic: true,
        }
    }

    fn resolved_columns(&self) -> (Vec<String>, Vec<String>) {
        (
            vec![self.config.input_column.clone()],
            vec![self.config.output_column.clone()],
        )
    }

    fn process(
        &mut self,
        _ctx: &mut EvalContext,
        mut batch: DeltaBatch,
        _state: &mut VNodeState,
    ) -> Result<DeltaBatch, CoreError> {
        let input = batch.col_f64_or_dlq(&self.config.input_column)?;
        let rows = batch.num_rows();
        if rows == 0 {
            let empty = Float64Array::from(Vec::<Option<f64>>::new());
            return batch.with_column_nullable(&self.config.output_column, Arc::new(empty), true);
        }

        self.sync_active_plugin();
        let mut out_vals = Vec::with_capacity(rows);
        let mut dlq = LazyDlqBuilder::new(rows);

        for tile_start in (0..rows).step_by(CANONICAL_WASM_TILE_ROWS) {
            let tile_end = (tile_start + CANONICAL_WASM_TILE_ROWS).min(rows);
            let tile_rows = tile_end - tile_start;
            if self
                .run_tile(tile_start, tile_rows, &input, &batch, &mut out_vals, &mut dlq)
                .is_err()
            {
                self.isolate_trapped_tile(&batch, tile_start, tile_end, &mut out_vals, &mut dlq);
            }
        }

        merge_batch_dlq(&mut batch, dlq)?;
        let out_arr: Float64Array = out_vals.into_iter().collect();
        batch.with_column_nullable(&self.config.output_column, Arc::new(out_arr), true)
    }
}
