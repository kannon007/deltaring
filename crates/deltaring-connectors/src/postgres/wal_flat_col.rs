//! Zero-Double-Copy Flat Columnar Primitive & Boolean Builders (`postgres::wal_flat_col`).
//!
//! Uses flat `Vec<T>` + lazy `Option<BooleanBufferBuilder>` (zero null-bitmap allocation when no
//! NULLs occur, zero double-copy into Arrow `ScalarBuffer` on `finish()`).

#![forbid(unsafe_code)]

use arrow_array::types::ArrowPrimitiveType;
use arrow_array::{BooleanArray, PrimitiveArray};
use arrow_buffer::{ArrowNativeType, BooleanBufferBuilder, NullBuffer, ScalarBuffer};

pub(crate) struct FlatPrimCol<T: Copy + Default> {
    vals: Vec<T>,
    nulls: Option<BooleanBufferBuilder>,
}

impl<T: Copy + Default> FlatPrimCol<T> {
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self { vals: Vec::with_capacity(cap), nulls: None }
    }

    #[inline]
    pub(crate) fn push_value(&mut self, v: T) {
        self.vals.push(v);
        if let Some(nb) = &mut self.nulls { nb.append(true); }
    }

    #[inline]
    pub(crate) fn push_null(&mut self) {
        let len = self.vals.len();
        let nb = self.nulls.get_or_insert_with(|| {
            let mut b = BooleanBufferBuilder::new(self.vals.capacity().max(len + 1));
            b.append_n(len, true);
            b
        });
        self.vals.push(T::default());
        nb.append(false);
    }

    pub(crate) fn append(&mut self, other: &mut Self) {
        let other_len = other.vals.len();
        if other_len == 0 { return; }
        let self_len = self.vals.len();
        self.vals.extend_from_slice(&other.vals);
        other.vals.clear();
        match (&mut self.nulls, other.nulls.take()) {
            (None, None) => {}
            (Some(a), None) => a.append_n(other_len, true),
            (None, Some(mut b)) => {
                let mut a = BooleanBufferBuilder::new(self_len + other_len);
                a.append_n(self_len, true);
                a.append_buffer(&b.finish());
                self.nulls = Some(a);
            }
            (Some(a), Some(mut b)) => a.append_buffer(&b.finish()),
        }
    }

    pub(crate) fn finish_prim<P>(self) -> PrimitiveArray<P>
    where
        T: ArrowNativeType,
        P: ArrowPrimitiveType<Native = T>,
    {
        let nulls = self.nulls.map(|mut nb| NullBuffer::new(nb.finish()));
        PrimitiveArray::<P>::new(ScalarBuffer::from(self.vals), nulls)
    }
}

pub(crate) struct FlatBoolCol {
    vals: BooleanBufferBuilder,
    nulls: Option<BooleanBufferBuilder>,
    len: usize,
}

impl FlatBoolCol {
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self { vals: BooleanBufferBuilder::new(cap), nulls: None, len: 0 }
    }

    #[inline]
    pub(crate) fn push_value(&mut self, v: bool) {
        self.vals.append(v);
        if let Some(nb) = &mut self.nulls { nb.append(true); }
        self.len += 1;
    }

    #[inline]
    pub(crate) fn push_null(&mut self) {
        let len = self.len;
        let nb = self.nulls.get_or_insert_with(|| {
            let mut b = BooleanBufferBuilder::new(len + 16);
            b.append_n(len, true);
            b
        });
        self.vals.append(false);
        nb.append(false);
        self.len += 1;
    }

    pub(crate) fn append(&mut self, other: &mut Self) {
        let other_len = other.len;
        if other_len == 0 { return; }
        let self_len = self.len;
        self.vals.append_buffer(&other.vals.finish());
        other.len = 0;
        self.len += other_len;
        match (&mut self.nulls, other.nulls.take()) {
            (None, None) => {}
            (Some(a), None) => a.append_n(other_len, true),
            (None, Some(mut b)) => {
                let mut a = BooleanBufferBuilder::new(self_len + other_len);
                a.append_n(self_len, true);
                a.append_buffer(&b.finish());
                self.nulls = Some(a);
            }
            (Some(a), Some(mut b)) => a.append_buffer(&b.finish()),
        }
    }

    pub(crate) fn finish(mut self) -> BooleanArray {
        let nulls = self.nulls.map(|mut nb| NullBuffer::new(nb.finish()));
        BooleanArray::new(self.vals.finish(), nulls)
    }
}
