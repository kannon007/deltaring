//! Linux-only default `tikv-jemallocator` global allocator wiring (safe fallback on non-Linux OS).

#![forbid(unsafe_code)]

#[cfg(all(target_os = "linux", feature = "jemalloc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
