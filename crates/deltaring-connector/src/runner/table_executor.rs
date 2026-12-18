//! Pluggable Table-Level Parallel Work Executor Seam (`deltaring-connector::runner::table_executor`).
//!
//! - [`InlineTableExecutor`]: zero-overhead single-thread execution (`max_workers == 1`).
//! - [`ScopedThreadPoolExecutor`]: work-stealing OS-thread pool via `std::thread::scope` (zero `tokio`).
//! - [`SeededOrderTableExecutor`]: deterministic seeded single-thread permutation for S1 order-invariance
//!   tests and S3 deterministic simulation (DST).

#![forbid(unsafe_code)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use deltaring_core::deterministic_hash64;

/// Pluggable executor seam for per-round independent table prepare tasks.
pub trait TableWorkExecutor: Send + Sync {
    fn max_workers(&self) -> usize;

    /// Runs `f` over every item in `tasks`, returning results aligned 1:1 with input indices.
    fn run_tasks<T, R, F>(&self, tasks: Vec<T>, f: F) -> Vec<R>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> R + Sync;
}

/// Zero-overhead sequential executor (used for `table_parallelism <= 1` and single-table rounds).
#[derive(Copy, Clone, Debug, Default)]
pub struct InlineTableExecutor;

impl TableWorkExecutor for InlineTableExecutor {
    #[inline]
    fn max_workers(&self) -> usize {
        1
    }

    fn run_tasks<T, R, F>(&self, tasks: Vec<T>, f: F) -> Vec<R>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> R + Sync,
    {
        tasks.into_iter().map(f).collect()
    }
}

/// Scoped OS-thread work-stealing executor (`std::thread::scope`, zero `tokio`, zero `unsafe`).
#[derive(Copy, Clone, Debug)]
pub struct ScopedThreadPoolExecutor {
    max_workers: usize,
}

impl ScopedThreadPoolExecutor {
    pub fn new(max_workers: usize) -> Self {
        Self { max_workers: max_workers.clamp(1, 64) }
    }
}

impl TableWorkExecutor for ScopedThreadPoolExecutor {
    #[inline]
    fn max_workers(&self) -> usize {
        self.max_workers
    }

    fn run_tasks<T, R, F>(&self, tasks: Vec<T>, f: F) -> Vec<R>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> R + Sync,
    {
        let n = tasks.len();
        if n <= 1 || self.max_workers <= 1 {
            return tasks.into_iter().map(f).collect();
        }
        let workers = n.min(self.max_workers);
        let input_slots: Mutex<Vec<Option<T>>> = Mutex::new(tasks.into_iter().map(Some).collect());
        let output_slots: Mutex<Vec<Option<R>>> = Mutex::new((0..n).map(|_| None).collect());
        let next_idx = AtomicUsize::new(0);
        let f_ref = &f;

        std::thread::scope(|scope| {
            for _ in 0..workers {
                scope.spawn(|| loop {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    if idx >= n {
                        break;
                    }
                    let task = {
                        let mut guard = input_slots.lock().unwrap_or_else(|e| e.into_inner());
                        guard[idx].take()
                    };
                    if let Some(item) = task {
                        let res = f_ref(item);
                        let mut out_guard = output_slots.lock().unwrap_or_else(|e| e.into_inner());
                        out_guard[idx] = Some(res);
                    }
                });
            }
        });

        output_slots
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
            .into_iter()
            .map(|slot| slot.expect("every parallel task slot populated"))
            .collect()
    }
}

/// Deterministic seeded single-thread permutation executor (S1 order-invariance tests & S3 DST).
#[derive(Copy, Clone, Debug)]
pub struct SeededOrderTableExecutor {
    seed: u64,
    simulated_workers: usize,
}

impl SeededOrderTableExecutor {
    pub fn new(seed: u64, simulated_workers: usize) -> Self {
        Self { seed, simulated_workers: simulated_workers.max(2) }
    }
}

impl TableWorkExecutor for SeededOrderTableExecutor {
    #[inline]
    fn max_workers(&self) -> usize {
        self.simulated_workers
    }

    fn run_tasks<T, R, F>(&self, tasks: Vec<T>, f: F) -> Vec<R>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> R + Sync,
    {
        let n = tasks.len();
        let mut slots: Vec<Option<T>> = tasks.into_iter().map(Some).collect();
        let mut order: Vec<usize> = (0..n).collect();
        let mut state = self.seed ^ (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        for i in (1..n).rev() {
            state = deterministic_hash64(&state.to_le_bytes());
            let j = (state as usize) % (i + 1);
            order.swap(i, j);
        }
        let mut out: Vec<Option<R>> = (0..n).map(|_| None).collect();
        for idx in order {
            if let Some(item) = slots[idx].take() {
                out[idx] = Some(f(item));
            }
        }
        out.into_iter()
            .map(|s| s.expect("every seeded task slot populated"))
            .collect()
    }
}

/// Concrete executor wrapper preserving zero-overhead generic dispatch for [`TableWorkExecutor`].
#[derive(Copy, Clone, Debug)]
pub enum TableExecutorKind {
    Inline(InlineTableExecutor),
    ScopedPool(ScopedThreadPoolExecutor),
    SeededOrder(SeededOrderTableExecutor),
}

impl Default for TableExecutorKind {
    fn default() -> Self {
        Self::Inline(InlineTableExecutor)
    }
}

impl TableExecutorKind {
    #[inline]
    pub fn max_workers(&self) -> usize {
        match self {
            Self::Inline(e) => e.max_workers(),
            Self::ScopedPool(e) => e.max_workers(),
            Self::SeededOrder(e) => e.max_workers(),
        }
    }

    pub fn run_tasks<T, R, F>(&self, tasks: Vec<T>, f: F) -> Vec<R>
    where
        T: Send,
        R: Send,
        F: Fn(T) -> R + Sync,
    {
        match self {
            Self::Inline(e) => e.run_tasks(tasks, f),
            Self::ScopedPool(e) => e.run_tasks(tasks, f),
            Self::SeededOrder(e) => e.run_tasks(tasks, f),
        }
    }
}

/// Resolves `limits.table_parallelism` (`0` = auto `min(16, max(1, cores - 2))`, `1..=64` = explicit).
pub fn resolve_table_parallelism(configured: usize) -> usize {
    if configured > 0 {
        return configured.clamp(1, 64);
    }
    std::thread::available_parallelism()
        .map_or(1, |n| n.get().saturating_sub(2).max(1))
        .min(16)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn scoped_and_seeded_executors_preserve_slot_alignment_and_seeded_order() {
        let items: Vec<usize> = (0..16).collect();
        let scoped = ScopedThreadPoolExecutor::new(4).run_tasks(items.clone(), |x| x * x);
        let expected: Vec<usize> = (0..16).map(|x| x * x).collect();
        assert_eq!(scoped, expected);

        let seen = Mutex::new(Vec::new());
        let seeded = SeededOrderTableExecutor::new(42, 4).run_tasks(items, |x| {
            seen.lock().unwrap().push(x);
            x * x
        });
        assert_eq!(seeded, expected);
        let exec_order = seen.into_inner().unwrap();
        assert_eq!(exec_order.len(), 16);
        assert_ne!(exec_order, (0..16).collect::<Vec<_>>(), "seeded order should permute execution");
    }
}
