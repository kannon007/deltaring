//! Isolated FFI & Wasm32 linear-memory guard (`<= 150` total lines, sole `unsafe` module in `deltaring-wasm`).

#![allow(unsafe_code)]

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow_array::ffi::{from_ffi, to_ffi, FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::{make_array, Array, ArrayRef};
use arrow_schema::ArrowError;
use wasmtime::{Memory, ResourceLimiter, Store};

use crate::abi::WasmError;

const DEFAULT_MAX_TABLE_ELEMENTS: usize = 10_000;

/// Opaque, type-matched Arrow C Data Interface pair constructed solely by `export_array_to_c_abi`.
pub struct ExportedArrowCArray {
    array: FFI_ArrowArray,
    schema: FFI_ArrowSchema,
}

/// Zero-copy exports an Arrow `Array` into the Arrow C Data Interface.
pub fn export_array_to_c_abi(array: &dyn Array) -> Result<ExportedArrowCArray, ArrowError> {
    let (array, schema) = to_ffi(&array.to_data())?;
    Ok(ExportedArrowCArray { array, schema })
}

/// Zero-copy imports an `ExportedArrowCArray` back into an Arrow `ArrayRef` by value.
pub fn import_array_from_c_abi(exported: ExportedArrowCArray) -> Result<ArrayRef, ArrowError> {
    // SAFETY: `ExportedArrowCArray` has private fields and can only be constructed by
    // `export_array_to_c_abi` via `arrow_array::ffi::to_ffi`. Consuming `exported` by value
    // guarantees `array` and `schema` are initialized, type-matched, and never double-imported.
    let data = unsafe { from_ffi(exported.array, &exported.schema)? };
    Ok(make_array(data))
}

/// RAII guard blocking guest `memory.grow` while host code holds a linear-memory view.
#[derive(Debug)]
pub struct GuestBorrowGuard {
    borrow_depth: Arc<AtomicUsize>,
}

impl Drop for GuestBorrowGuard {
    fn drop(&mut self) {
        self.borrow_depth.fetch_sub(1, Ordering::SeqCst);
    }
}

/// `wasmtime::ResourceLimiter` enforcing memory quota and forbidding `memory.grow` during borrows.
#[derive(Clone, Debug)]
pub struct MemoryGrowLock {
    max_memory_bytes: usize,
    max_table_elements: usize,
    borrow_depth: Arc<AtomicUsize>,
}

impl MemoryGrowLock {
    pub fn new(max_memory_bytes: usize) -> Self {
        Self {
            max_memory_bytes,
            max_table_elements: DEFAULT_MAX_TABLE_ELEMENTS,
            borrow_depth: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn lock_growth(&self) -> GuestBorrowGuard {
        self.borrow_depth.fetch_add(1, Ordering::SeqCst);
        GuestBorrowGuard { borrow_depth: Arc::clone(&self.borrow_depth) }
    }

    pub fn borrow_depth(&self) -> usize { self.borrow_depth.load(Ordering::SeqCst) }
    pub fn is_locked(&self) -> bool { self.borrow_depth() > 0 }
    pub fn max_memory_bytes(&self) -> usize { self.max_memory_bytes }
}

impl ResourceLimiter for MemoryGrowLock {
    fn memory_growing(&mut self, _cur: usize, desired: usize, max: Option<usize>) -> wasmtime::Result<bool> {
        Ok(self.borrow_depth.load(Ordering::SeqCst) == 0
            && desired <= self.max_memory_bytes
            && !max.is_some_and(|m| desired > m))
    }

    fn table_growing(&mut self, _cur: usize, desired: usize, max: Option<usize>) -> wasmtime::Result<bool> {
        Ok(desired <= self.max_table_elements && !max.is_some_and(|m| desired > m))
    }

    fn memories(&self) -> usize { 1 }
    fn instances(&self) -> usize { 1 }
}

fn check_range(offset: u32, len: usize, align: usize, mem_size: usize) -> Result<Range<usize>, WasmError> {
    if align == 0 || !align.is_power_of_two() || !(offset as usize).is_multiple_of(align) {
        return Err(WasmError::MemoryAlignment { offset, align });
    }
    let start = offset as usize;
    let end = start.checked_add(len).ok_or(WasmError::MemoryBounds { offset, len, memory_size: mem_size })?;
    if end > mem_size {
        return Err(WasmError::MemoryBounds { offset, len, memory_size: mem_size });
    }
    Ok(start..end)
}

/// Reads a validated, alignment-checked slice of Wasm32 linear memory while `memory.grow` is locked.
pub fn with_locked_guest_bytes<T, F: FnOnce(&[u8]) -> R, R>(
    store: &Store<T>,
    memory: &Memory,
    lock: &MemoryGrowLock,
    offset: u32,
    len: usize,
    align: usize,
    f: F,
) -> Result<R, WasmError> {
    let _guard = lock.lock_growth();
    let range = check_range(offset, len, align, memory.data_size(store))?;
    Ok(f(&memory.data(store)[range]))
}

/// Writes `src` into validated, alignment-checked Wasm32 linear memory while `memory.grow` is locked.
pub fn write_locked_guest_bytes<T>(
    store: &mut Store<T>,
    memory: &Memory,
    lock: &MemoryGrowLock,
    offset: u32,
    align: usize,
    src: &[u8],
) -> Result<(), WasmError> {
    let _guard = lock.lock_growth();
    let range = check_range(offset, src.len(), align, memory.data_size(&*store))?;
    memory.data_mut(store)[range].copy_from_slice(src);
    Ok(())
}
