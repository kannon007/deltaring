//! `HotSwappableWasmCartridge`: synchronous `OperatorCartridge` with sub-5ms atomic hot-swap,
//! canonical 64-row L1-tiled fuel metering, contiguous guest slab zero-fill, and trap isolation.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, and zero system wall-clock reads.

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use arrow_array::{ArrayRef, Float64Array};
use deltaring_core::dlq::merge_dlq_masks;
use deltaring_core::{
    frame_flags, CartridgeContract, CoreError, DeltaBatch, DlqErrorCode, LazyDlqBuilder,
};
use deltaring_ring::{EvalContext, OperatorCartridge};
use deltaring_state::VNodeState;

use crate::abi::{
    TrapPolicy, WasmError, WasmSandboxConfig, ABI_PROBE_FUEL, CANONICAL_WASM_TILE_ROWS,
    DELTARING_WASM_ABI_VERSION,
};
use crate::abi_v2::{WasmArrowType, DELTARING_WASM_ABI_VERSION_V2};
use crate::engine::{PreparedWasmPlugin, WasmInstanceHandle};
use crate::tile_exec::{execute_tile_in_guest, CANONICAL_SLAB_BYTES};
use crate::tile_exec_v2::{execute_tile_v2, TileScratchV2};
use crate::tile_readback_v2::OutColAccum;

struct SwapSlotInner {
    expected_abi_version: i32,
    published_gen: AtomicU64,
    plugin: RwLock<Arc<PreparedWasmPlugin>>,
}

/// Thread-safe, lock-free-on-fast-path handle for atomically hot-swapping a cartridge's Wasm plugin.
#[derive(Clone)]
pub struct WasmHotSwapHandle {
    inner: Arc<SwapSlotInner>,
}

impl WasmHotSwapHandle {
    fn new(expected_abi_version: i32, initial: Arc<PreparedWasmPlugin>) -> Self {
        Self {
            inner: Arc::new(SwapSlotInner {
                expected_abi_version,
                published_gen: AtomicU64::new(1),
                plugin: RwLock::new(initial),
            }),
        }
    }

    /// Atomically publishes a new pre-compiled plugin after verifying ABI version compatibility.
    pub fn try_hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> Result<u64, WasmError> {
        if plugin.abi_version() != self.inner.expected_abi_version {
            return Err(WasmError::AbiViolation(format!(
                "cannot hot-swap ABI v{} plugin into ABI v{} cartridge",
                plugin.abi_version(),
                self.inner.expected_abi_version
            )));
        }
        let mut guard = self
            .inner
            .plugin
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = plugin;
        let next_gen = self.inner.published_gen.fetch_add(1, Ordering::Release) + 1;
        drop(guard);
        Ok(next_gen)
    }

    /// Atomically publishes a new pre-compiled plugin and returns the incremented generation.
    /// Silently keeps the active plugin untouched if `plugin.abi_version()` mismatches.
    pub fn hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> u64 {
        self.try_hot_swap(plugin).unwrap_or_else(|_| self.generation())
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
    scratch_v2: TileScratchV2,
    trap_count: Arc<AtomicU64>,
}

impl HotSwappableWasmCartridge {
    /// Creates a new hot-swappable Wasm cartridge and eagerly validates `config` & ABI match.
    pub fn new(
        config: WasmSandboxConfig,
        initial_plugin: Arc<PreparedWasmPlugin>,
    ) -> Result<Self, WasmError> {
        config.validate()?;
        let expected_abi = if config.is_v2() {
            DELTARING_WASM_ABI_VERSION_V2
        } else {
            DELTARING_WASM_ABI_VERSION
        };
        if initial_plugin.abi_version() != expected_abi {
            return Err(WasmError::AbiViolation(format!(
                "cartridge config expects ABI v{expected_abi}, got ABI v{}",
                initial_plugin.abi_version()
            )));
        }
        let initial_inst =
            initial_plugin.instantiate(config.max_memory_bytes, ABI_PROBE_FUEL)?;
        let active_plugin = Arc::clone(&initial_plugin);
        let slot = WasmHotSwapHandle::new(expected_abi, initial_plugin);
        Ok(Self {
            config,
            slot,
            active_generation: 1,
            active_plugin,
            instance: Some(initial_inst),
            staging: Vec::with_capacity(CANONICAL_SLAB_BYTES),
            scratch_v2: TileScratchV2::default(),
            trap_count: Arc::new(AtomicU64::new(0)),
        })
    }

    /// Atomically swaps in a new `PreparedWasmPlugin`, rejecting ABI v1<->v2 mismatches.
    pub fn try_hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> Result<u64, WasmError> {
        self.slot.try_hot_swap(plugin)
    }

    /// Atomically swaps in a new `PreparedWasmPlugin`, returning the new published generation.
    pub fn hot_swap(&self, plugin: Arc<PreparedWasmPlugin>) -> u64 {
        self.slot.hot_swap(plugin)
    }

    /// Returns a cloneable handle allowing host reload loops (e.g. `SIGHUP`) to trigger live hot-swaps.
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

    fn process_v2(&mut self, mut batch: DeltaBatch) -> Result<DeltaBatch, CoreError> {
        let mut in_cols: Vec<(ArrayRef, WasmArrowType)> = Vec::with_capacity(self.config.input_columns.len());
        for name in &self.config.input_columns {
            let col = batch.payload.column_by_name(name).ok_or_else(|| CoreError::ColumnNotFound(name.clone()))?;
            let ty = WasmArrowType::from_arrow_type(col.data_type()).map_err(|_| CoreError::TypeMismatch {
                column: name.clone(),
                expected: "Wasm ABI v2 supported Arrow type",
                actual: format!("{:?}", col.data_type()),
            })?;
            in_cols.push((Arc::clone(col), ty));
        }
        for spec in &self.config.output_columns {
            if let WasmArrowType::Decimal128 { precision, scale } = spec.data_type {
                if !(1..=38).contains(&precision) || scale > precision as i8 || scale < -38 {
                    return Err(CoreError::TypeMismatch {
                        column: spec.name.clone(),
                        expected: "Decimal128(1..=38, -38..=precision)",
                        actual: format!("Decimal128({precision}, {scale})"),
                    });
                }
            }
        }

        let rows = batch.num_rows();
        let mut accums: Vec<OutColAccum> = self
            .config
            .output_columns
            .iter()
            .map(|spec| OutColAccum::new(spec.data_type, rows))
            .collect();

        if rows > 0 {
            self.sync_active_plugin();
            self.scratch_v2.reset_batch_readback();
            let mut dlq = LazyDlqBuilder::new(rows);
            for tile_start in (0..rows).step_by(CANONICAL_WASM_TILE_ROWS) {
                let tile_end = (tile_start + CANONICAL_WASM_TILE_ROWS).min(rows);
                let tile_rows = tile_end - tile_start;
                let res = self.ensure_instance().map(|_| ()).and_then(|()| {
                    let handle = self.instance.as_mut()
                        .ok_or_else(|| WasmError::GuestTrap("wasm instance unavailable".into()))?;
                    execute_tile_v2(
                        handle, &self.config, &mut self.staging, &mut self.scratch_v2,
                        &in_cols, &self.config.output_columns, &batch, tile_start, tile_rows,
                        &mut accums, &mut dlq,
                    )
                });
                if res.is_err() {
                    self.instance = None;
                    self.trap_count.fetch_add(1, Ordering::AcqRel);
                    for acc in &mut accums {
                        acc.truncate_to(tile_start);
                        acc.push_nulls(tile_rows);
                    }
                    if self.config.trap_policy == TrapPolicy::BypassToDlq {
                        for r in tile_start..tile_end {
                            if batch.is_row_valid(r) { dlq.mark_dirty(r, DlqErrorCode::WasmTrap); }
                        }
                    }
                }
            }
            merge_batch_dlq(&mut batch, dlq)?;
        }

        for (spec, acc) in self.config.output_columns.iter().zip(accums) {
            let arr = acc.finish().map_err(|e| CoreError::SchemaConflict {
                reason: format!("Wasm ABI v2 readback error: {e}"),
            })?;
            batch = batch.with_column_nullable(&spec.name, arr, true)?;
        }
        Ok(batch)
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
        if self.config.is_v2() {
            return (
                self.config.input_columns.clone(),
                self.config
                    .output_columns
                    .iter()
                    .map(|c| c.name.clone())
                    .collect(),
            );
        }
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
        if self.config.is_v2() {
            return self.process_v2(batch);
        }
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
