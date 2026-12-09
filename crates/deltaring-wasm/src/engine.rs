//! Wasmtime engine, pre-compiled `PreparedWasmPlugin`, and instantiated sandbox handle.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, and zero system wall-clock reads.

#![forbid(unsafe_code)]

use std::sync::Arc;

#[cfg(feature = "jit")]
use wasmtime::{ExternType, Linker, Module, ValType};
use wasmtime::{Config, Engine, InstancePre, Memory, Store, TypedFunc};

use crate::abi::{
    WasmError, ABI_PROBE_FUEL, EXPORT_ABI_VERSION, EXPORT_ALLOC, EXPORT_MEMORY, EXPORT_PROCESS_F64,
    MIN_WASM_MEMORY_BYTES, DELTARING_WASM_ABI_VERSION,
};
use crate::ffi_guard::MemoryGrowLock;

/// Per-instance host state carrying the `MemoryGrowLock` `ResourceLimiter`.
#[derive(Debug)]
pub struct HostState {
    pub limiter: MemoryGrowLock,
}

impl HostState {
    pub fn new(max_memory_bytes: usize) -> Self {
        Self {
            limiter: MemoryGrowLock::new(max_memory_bytes),
        }
    }
}

/// Summary produced by `WasmRuntimeEngine::validate_plugin`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WasmAbiSummary {
    pub abi_version: i32,
    pub export_names: Vec<String>,
    pub initial_memory_bytes: usize,
}

/// Shared deterministic Wasmtime runtime engine (`consume_fuel(true)`, `wasm_threads(false)`).
#[derive(Clone)]
pub struct WasmRuntimeEngine {
    engine: Engine,
}

impl WasmRuntimeEngine {
    /// Creates a deterministic, fuel-metered Wasmtime engine.
    ///
    /// Note: `wasmtime` is workspace-locked with `default-features = false` (no `threads` feature),
    /// and `validate_module_exports` additionally rejects any shared or 64-bit linear memory.
    pub fn new() -> Result<Self, WasmError> {
        let mut config = Config::new();
        config.consume_fuel(true);
        config.wasm_memory64(false);
        config.wasm_multi_memory(false);
        config.wasm_relaxed_simd(false);
        #[cfg(feature = "jit")]
        config.cranelift_nan_canonicalization(true);
        let engine = Engine::new(&config).map_err(|e| WasmError::EngineInit(e.to_string()))?;
        Ok(Self { engine })
    }

    /// Returns a reference to the underlying `wasmtime::Engine`.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Compiles `.wasm` binary bytes or `.wat` text, validates DeltaRing Wasm ABI export signatures,
    /// and pre-links the module into a fast-instantiating `PreparedWasmPlugin`.
    #[cfg(feature = "jit")]
    pub fn prepare_module(&self, bytes: &[u8]) -> Result<Arc<PreparedWasmPlugin>, WasmError> {
        let module =
            Module::new(&self.engine, bytes).map_err(|e| WasmError::Compile(e.to_string()))?;
        let export_names = validate_module_exports(&module)?;
        let linker = Linker::<HostState>::new(&self.engine);
        let instance_pre = linker
            .instantiate_pre(&module)
            .map_err(|e| WasmError::AbiViolation(format!("pre-link failed: {e}")))?;

        Ok(Arc::new(PreparedWasmPlugin {
            engine: self.engine.clone(),
            instance_pre,
            export_names,
        }))
    }

    /// Fallback when `deltaring-wasm` is built without the `jit` feature.
    #[cfg(not(feature = "jit"))]
    pub fn prepare_module(&self, _bytes: &[u8]) -> Result<Arc<PreparedWasmPlugin>, WasmError> {
        Err(WasmError::Compile(
            "deltaring-wasm built without 'jit' feature; cannot compile .wasm/.wat bytes".to_string(),
        ))
    }

    /// Instantiates a prepared plugin under `max_memory_bytes` and `base_fuel` and verifies ABI v1.
    pub fn validate_plugin(
        &self,
        plugin: &PreparedWasmPlugin,
        max_memory_bytes: usize,
        base_fuel: u64,
    ) -> Result<WasmAbiSummary, WasmError> {
        let handle = plugin.instantiate(max_memory_bytes, base_fuel)?;
        let initial_memory_bytes = handle.memory.data_size(&handle.store);
        Ok(WasmAbiSummary {
            abi_version: DELTARING_WASM_ABI_VERSION,
            export_names: plugin.export_names().to_vec(),
            initial_memory_bytes,
        })
    }
}

/// Pre-compiled and pre-linked Wasm plugin ready for sub-5ms instantiation during hot-swap.
pub struct PreparedWasmPlugin {
    engine: Engine,
    instance_pre: InstancePre<HostState>,
    export_names: Vec<String>,
}

impl PreparedWasmPlugin {
    /// Returns the sorted export names validated at preparation time.
    pub fn export_names(&self) -> &[String] {
        &self.export_names
    }

    /// Instantiates the plugin with `MemoryGrowLock` registered BEFORE instantiation and
    /// verifies `deltaring_abi_version() == DELTARING_WASM_ABI_VERSION`.
    pub fn instantiate(
        &self,
        max_memory_bytes: usize,
        fuel: u64,
    ) -> Result<WasmInstanceHandle, WasmError> {
        if max_memory_bytes < MIN_WASM_MEMORY_BYTES {
            return Err(WasmError::InvalidConfig(format!(
                "max_memory_bytes must be at least {MIN_WASM_MEMORY_BYTES} (1 Wasm page)"
            )));
        }
        let mut store = Store::new(&self.engine, HostState::new(max_memory_bytes));
        store.limiter(|state| &mut state.limiter);
        store
            .set_fuel(ABI_PROBE_FUEL)
            .map_err(|e| WasmError::EngineInit(format!("set_fuel failed: {e}")))?;

        let instance = self
            .instance_pre
            .instantiate(&mut store)
            .map_err(|e| WasmError::GuestTrap(format!("instantiation failed: {e}")))?;

        let memory = instance
            .get_memory(&mut store, EXPORT_MEMORY)
            .ok_or_else(|| WasmError::AbiViolation(format!("missing export '{EXPORT_MEMORY}'")))?;

        let abi_version_fn = instance
            .get_typed_func::<(), i32>(&mut store, EXPORT_ABI_VERSION)
            .map_err(|e| {
                WasmError::AbiViolation(format!("bad '{EXPORT_ABI_VERSION}' signature: {e}"))
            })?;
        let alloc_fn = instance
            .get_typed_func::<i32, i32>(&mut store, EXPORT_ALLOC)
            .map_err(|e| WasmError::AbiViolation(format!("bad '{EXPORT_ALLOC}' signature: {e}")))?;
        let process_f64_fn = instance
            .get_typed_func::<(i32, i32, i32, i32, i32, i32), i32>(
                &mut store,
                EXPORT_PROCESS_F64,
            )
            .map_err(|e| {
                WasmError::AbiViolation(format!("bad '{EXPORT_PROCESS_F64}' signature: {e}"))
            })?;

        let reported_ver = abi_version_fn
            .call(&mut store, ())
            .map_err(|e| WasmError::GuestTrap(format!("deltaring_abi_version trapped: {e}")))?;
        if reported_ver != DELTARING_WASM_ABI_VERSION {
            return Err(WasmError::AbiViolation(format!(
                "unsupported ABI version {reported_ver}, expected {DELTARING_WASM_ABI_VERSION}"
            )));
        }

        store
            .set_fuel(fuel)
            .map_err(|e| WasmError::EngineInit(format!("set_fuel failed: {e}")))?;

        let lock = store.data().limiter.clone();
        Ok(WasmInstanceHandle {
            store,
            memory,
            lock,
            alloc_fn,
            process_f64_fn,
            slab: None,
        })
    }
}

/// Reusable contiguous guest batch slab allocated once per capacity high-water mark.
#[derive(Clone, Copy, Debug)]
pub struct GuestBatchSlab {
    pub base_ptr: u32,
    pub capacity: usize,
}

/// Live Wasm instance handle owned by `HotSwappableWasmCartridge`.
pub struct WasmInstanceHandle {
    pub store: Store<HostState>,
    pub memory: Memory,
    pub lock: MemoryGrowLock,
    pub alloc_fn: TypedFunc<i32, i32>,
    pub process_f64_fn: TypedFunc<(i32, i32, i32, i32, i32, i32), i32>,
    pub slab: Option<GuestBatchSlab>,
}

#[cfg(feature = "jit")]
fn validate_module_exports(module: &Module) -> Result<Vec<String>, WasmError> {
    if module.imports().next().is_some() {
        return Err(WasmError::AbiViolation(
            "guest module must have zero host imports for deterministic isolation".to_string(),
        ));
    }

    let mut has_memory = false;
    let mut has_abi_ver = false;
    let mut has_alloc = false;
    let mut has_process = false;
    let mut names = Vec::new();

    for export in module.exports() {
        let name = export.name();
        names.push(name.to_string());
        match (name, export.ty()) {
            (EXPORT_MEMORY, ExternType::Memory(mem_ty)) => {
                if mem_ty.is_64() || mem_ty.is_shared() {
                    return Err(WasmError::AbiViolation(
                        "guest linear memory must be 32-bit and non-shared".to_string(),
                    ));
                }
                has_memory = true;
            }
            (other, ExternType::Memory(_)) => {
                return Err(WasmError::AbiViolation(format!(
                    "unexpected linear memory export '{other}'; only '{EXPORT_MEMORY}' is permitted"
                )));
            }
            (EXPORT_ABI_VERSION, ExternType::Func(fty))
                if fty.params().len() == 0 && matches_i32_result(&fty) =>
            {
                has_abi_ver = true;
            }
            (EXPORT_ALLOC, ExternType::Func(fty))
                if matches_i32_params(&fty, 1) && matches_i32_result(&fty) =>
            {
                has_alloc = true;
            }
            (EXPORT_PROCESS_F64, ExternType::Func(fty))
                if matches_i32_params(&fty, 6) && matches_i32_result(&fty) =>
            {
                has_process = true;
            }
            _ => {}
        }
    }

    if !has_memory {
        return Err(WasmError::AbiViolation(format!(
            "missing exported linear memory '{EXPORT_MEMORY}'"
        )));
    }
    if !has_abi_ver {
        return Err(WasmError::AbiViolation(format!(
            "missing export '{EXPORT_ABI_VERSION}: () -> i32'"
        )));
    }
    if !has_alloc {
        return Err(WasmError::AbiViolation(format!(
            "missing export '{EXPORT_ALLOC}: (i32) -> i32'"
        )));
    }
    if !has_process {
        return Err(WasmError::AbiViolation(format!(
            "missing export '{EXPORT_PROCESS_F64}: (i32, i32, i32, i32, i32, i32) -> i32'"
        )));
    }

    names.sort();
    Ok(names)
}

#[cfg(feature = "jit")]
fn matches_i32_params(fty: &wasmtime::FuncType, count: usize) -> bool {
    let params: Vec<ValType> = fty.params().collect();
    params.len() == count && params.iter().all(|t| matches!(t, ValType::I32))
}

#[cfg(feature = "jit")]
fn matches_i32_result(fty: &wasmtime::FuncType) -> bool {
    let results: Vec<ValType> = fty.results().collect();
    results.len() == 1 && matches!(results[0], ValType::I32)
}
