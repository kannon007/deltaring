//! Controlled CPU cache-line prefetch isolation module (`<= 150` LoC).
//!
//! Implements the hardware prefetch primitive required by Relaxed Operator Fusion (ROF)
//! two-stage look-ahead state probing, with safe no-op fallback on non-x86_64 targets.

#![allow(unsafe_code)]

use std::sync::Arc;

/// Default ROF look-ahead distance (in rows) between Stage-1 key resolution and Stage-2 SIMD state update.
pub const ROF_PREFETCH_DISTANCE: usize = 32;

/// Issues a non-faulting L1 temporal cache prefetch hint (`T0`) for `&slice[idx]` if in bounds.
#[inline(always)]
pub fn prefetch_slice_slot<T>(slice: &[T], idx: usize) {
    if let Some(elem_ref) = slice.get(idx) {
        prefetch_ptr_t0(core::ptr::from_ref(elem_ref));
    }
}

/// Issues a non-faulting L1 cache prefetch hint (`T0`) for `entity_id` inside `4096`-element CoW pages.
#[inline(always)]
pub fn prefetch_paged_slot<T, const N: usize>(pages: &[Arc<[T; N]>], page_idx: usize, slot_idx: usize) {
    if let Some(page) = pages.get(page_idx) {
        if let Some(slot_ref) = page.get(slot_idx) {
            prefetch_ptr_t0(core::ptr::from_ref(slot_ref));
        }
    }
}

#[inline(always)]
fn prefetch_ptr_t0<T>(ptr: *const T) {
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: `ptr` is derived from a live shared reference (`&T`) checked in bounds above,
        // and `x86_64::_mm_prefetch` is a pure architectural cache hint instruction (Intel SDM
        // Vol. 2B) that never dereferences memory in Rust's abstract machine, never mutates
        // state, and cannot fault even on unmapped addresses.
        unsafe {
            core::arch::x86_64::_mm_prefetch(ptr.cast::<i8>(), core::arch::x86_64::_MM_HINT_T0);
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = ptr;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rof_prefetch_helpers_handle_in_bounds_and_out_of_bounds_safely() {
        let data = vec![1.0_f64; 128];
        prefetch_slice_slot(&data, 0);
        prefetch_slice_slot(&data, 63);
        prefetch_slice_slot(&data, 999); // Out-of-bounds safely ignored

        let arc_slice: Arc<[f64]> = vec![0.0_f64; 16].into();
        let page: Arc<[f64; 16]> = arc_slice.try_into().expect("16");
        let pages = vec![page];
        prefetch_paged_slot(&pages, 0, 7);
        prefetch_paged_slot(&pages, 4, 0);
    }
}
