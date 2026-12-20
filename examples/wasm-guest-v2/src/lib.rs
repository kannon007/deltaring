//! Minimal zero-dependency Rust `cdylib` guest template for DeltaRing Wasm ABI v2.
//!
//! Build for Wasm32:
//!   `rustup target add wasm32-unknown-unknown`
//!   `cargo build --manifest-path examples/wasm-guest-v2/Cargo.toml --target wasm32-unknown-unknown --release`
//!
//! ABI v2 contract:
//! - Zero host imports (100% deterministic sandbox isolation).
//! - Required exports: `memory`, `deltaring_abi_version() -> 2`, `deltaring_alloc(len) -> ptr`,
//!   `deltaring_reset_arena()`, `deltaring_process_batch_v2(in_desc_ptr, out_desc_ptr) -> i32`.

#![no_std]

use core::cell::UnsafeCell;
use core::panic::PanicInfo;

const ARENA_BYTES: usize = 512 * 1024;
const ARENA_BASE_OFFSET: usize = 64;

#[repr(align(16))]
struct ArenaBuf(UnsafeCell<[u8; ARENA_BYTES]>);
// SAFETY: Wasm32 linear-memory guests execute single-threaded per sandbox instance.
unsafe impl Sync for ArenaBuf {}

static ARENA: ArenaBuf = ArenaBuf(UnsafeCell::new([0u8; ARENA_BYTES]));
static mut BUMP: usize = ARENA_BASE_OFFSET;

#[panic_handler]
fn panic(_: &PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}

#[no_mangle]
pub extern "C" fn deltaring_abi_version() -> i32 {
    2
}

#[no_mangle]
pub extern "C" fn deltaring_reset_arena() {
    // SAFETY: Single-threaded Wasm guest resets bump cursor between host-driven tile calls.
    unsafe { BUMP = ARENA_BASE_OFFSET; }
}

#[no_mangle]
pub extern "C" fn deltaring_alloc(len: i32) -> i32 {
    if len <= 0 {
        return 0;
    }
    let req = ((len as usize) + 7) & !7;
    // SAFETY: Single-threaded bump allocator bounds-checked against `ARENA_BYTES`.
    unsafe {
        let cur = (BUMP + 7) & !7;
        let next = cur.saturating_add(req);
        if next > ARENA_BYTES {
            return 0;
        }
        BUMP = next;
        ARENA.0.get().cast::<u8>().add(cur) as usize as i32
    }
}

#[repr(C)]
struct BatchDescV2 {
    num_rows: u32,
    num_cols: u32,
    cols_ptr: u32,
    z_weights_ptr: u32,
    in_valid_bitmap_ptr: u32,
    out_dlq_bitmap_ptr: u32,
    out_dlq_codes_ptr: u32,
    flags: u32,
}

#[repr(C)]
struct ColDescV2 {
    type_tag: u8,
    param0: u8,
    param1: u8,
    _pad: u8,
    null_bitmap_ptr: u32,
    values_ptr: u32,
    values_len: u32,
    data_buf_ptr: u32,
    data_buf_len: u32,
    data_buf_cap: u32,
    _reserved: u32,
}

/// Example multi-column transform:
/// - Input col 0: `Int64` (`amount`), Output col 0: `Int64` (`amount * 2`; marks row DLQ if `< 0`).
/// - Input col 1: `Float64` (`rate`), Output col 1: `Float64` (`rate + 1.0`).
#[no_mangle]
pub extern "C" fn deltaring_process_batch_v2(in_ptr: i32, out_ptr: i32) -> i32 {
    if in_ptr <= 0 || out_ptr <= 0 {
        return 1;
    }
    // SAFETY: Host ABI v2 guarantees valid 8B-aligned descriptors and non-overlapping tile buffers
    // allocated via `deltaring_alloc` for `in_desc.num_rows` elements across `num_cols >= 2`.
    unsafe {
        let in_desc = &*(in_ptr as usize as *const BatchDescV2);
        let out_desc = &mut *(out_ptr as usize as *mut BatchDescV2);
        let n = in_desc.num_rows as usize;
        if in_desc.num_cols < 2 || out_desc.num_cols < 2 {
            return 2;
        }
        let in_cols = core::slice::from_raw_parts(in_desc.cols_ptr as usize as *const ColDescV2, in_desc.num_cols as usize);
        let out_cols = core::slice::from_raw_parts_mut(out_desc.cols_ptr as usize as *mut ColDescV2, out_desc.num_cols as usize);
        let in_i64 = core::slice::from_raw_parts(in_cols[0].values_ptr as usize as *const i64, n);
        let out_i64 = core::slice::from_raw_parts_mut(out_cols[0].values_ptr as usize as *mut i64, n);
        let in_f64 = core::slice::from_raw_parts(in_cols[1].values_ptr as usize as *const f64, n);
        let out_f64 = core::slice::from_raw_parts_mut(out_cols[1].values_ptr as usize as *mut f64, n);
        let dlq_bm = core::slice::from_raw_parts_mut(out_desc.out_dlq_bitmap_ptr as usize as *mut u8, n.div_ceil(8));
        for r in 0..n {
            if in_i64[r] < 0 {
                dlq_bm[r >> 3] |= 1u8 << (r & 7);
                out_i64[r] = 0;
            } else {
                out_i64[r] = in_i64[r].saturating_mul(2);
            }
            out_f64[r] = in_f64[r] + 1.0;
        }
    }
    0
}
