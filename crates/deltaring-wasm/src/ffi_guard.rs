//! Safe Wasm32 linear-memory guard (`#![forbid(unsafe_code)]`, `<= 150` total lines).

#![forbid(unsafe_code)]

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use wasmtime::{Memory, ResourceLimiter, Store};

use crate::abi::WasmError;

const DEFAULT_MAX_TABLE_ELEMENTS: usize = 10_000;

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
