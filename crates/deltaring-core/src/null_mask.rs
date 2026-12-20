//! Zero-allocation-fast-path logical NULL mask for Arrow arrays.
//!
//! In Arrow 60.2, [`Array::is_null`] / [`Array::is_valid`] only inspect the top-level physical
//! [`NullBuffer`], which is always `None` for [`DataType::Null`], [`DataType::RunEndEncoded`],
//! and [`DataType::Union`], and omits value-level nulls inside [`DataType::Dictionary`].
//! [`LogicalNullMask`] provides an accurate, uniform per-row null check:
//! - [`DataType::Null`]: zero-alloc constant `true` (`AlwaysNull`).
//! - [`DataType::RunEndEncoded`], [`DataType::Union`], [`DataType::Dictionary`]: precomputes
//!   [`Array::logical_nulls`] once per array outside row loops (`Owned`).
//! - All other Arrow types: zero-alloc borrow of [`Array::nulls`] (`Borrowed`).

use arrow_array::Array;
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;

/// Row-level logical NULL mask with zero-allocation fast paths for standard & `Null` arrays.
#[derive(Clone, Debug)]
pub enum LogicalNullMask<'a> {
    /// Every row is logically NULL (`DataType::Null`).
    AlwaysNull,
    /// Borrowed physical validity bitmap for standard Arrow arrays (`None` => no nulls).
    Borrowed(Option<&'a NullBuffer>),
    /// Precomputed logical validity bitmap for `RunEndEncoded`, `Union`, and `Dictionary`
    /// (`None` => no logical nulls).
    Owned(Option<NullBuffer>),
}

impl<'a> LogicalNullMask<'a> {
    /// Constructs a logical NULL mask for `arr` once outside per-row loops.
    #[inline]
    pub fn from_array(arr: &'a dyn Array) -> Self {
        match arr.data_type() {
            DataType::Null => Self::AlwaysNull,
            DataType::RunEndEncoded(_, _) | DataType::Union(_, _) | DataType::Dictionary(_, _) => {
                Self::Owned(arr.logical_nulls())
            }
            _ => Self::Borrowed(arr.nulls()),
        }
    }

    /// Returns `true` iff element `idx` is logically NULL.
    #[inline]
    pub fn is_null(&self, idx: usize) -> bool {
        match self {
            Self::AlwaysNull => true,
            Self::Borrowed(buf) => buf.is_some_and(|n| n.is_null(idx)),
            Self::Owned(buf) => buf.as_ref().is_some_and(|n| n.is_null(idx)),
        }
    }

    /// Returns `true` iff element `idx` is logically valid (non-NULL).
    #[inline]
    pub fn is_valid(&self, idx: usize) -> bool {
        !self.is_null(idx)
    }

    /// Returns `true` iff the array contains at least one logical NULL (for `len > 0`).
    #[inline]
    pub fn has_nulls(&self, len: usize) -> bool {
        match self {
            Self::AlwaysNull => len > 0,
            Self::Borrowed(buf) => buf.is_some_and(|n| n.null_count() > 0),
            Self::Owned(buf) => buf.as_ref().is_some_and(|n| n.null_count() > 0),
        }
    }

    /// Single-index convenience check (prefer [`Self::from_array`] before row loops).
    #[inline]
    pub fn is_null_at(arr: &dyn Array, idx: usize) -> bool {
        match arr.data_type() {
            DataType::Null => true,
            DataType::RunEndEncoded(_, _) | DataType::Union(_, _) | DataType::Dictionary(_, _) => {
                arr.logical_nulls().is_some_and(|n| n.is_null(idx))
            }
            _ => arr.is_null(idx),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Int32Type;
    use arrow_array::{
        Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, NullArray, RunArray,
        StringViewArray, UnionArray,
    };
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, UnionFields};

    use super::LogicalNullMask;

    #[test]
    fn null_array_is_always_null_without_alloc() {
        let arr = NullArray::new(3);
        let mask = LogicalNullMask::from_array(&arr);
        assert!(matches!(mask, LogicalNullMask::AlwaysNull));
        assert!(mask.has_nulls(3));
        assert!(!mask.has_nulls(0));
        for r in 0..3 {
            assert!(mask.is_null(r));
            assert!(!mask.is_valid(r));
            assert!(LogicalNullMask::is_null_at(&arr, r));
        }
    }

    #[test]
    fn standard_arrays_borrow_physical_nulls() {
        let non_null = Int64Array::from(vec![10, 20]);
        let m1 = LogicalNullMask::from_array(&non_null);
        assert!(matches!(m1, LogicalNullMask::Borrowed(None)));
        assert!(!m1.has_nulls(2));
        assert!(m1.is_valid(0) && m1.is_valid(1));

        let with_null = StringViewArray::from(vec![Some("a"), None, Some("c")]);
        let m2 = LogicalNullMask::from_array(&with_null);
        assert!(matches!(m2, LogicalNullMask::Borrowed(Some(_))));
        assert!(m2.has_nulls(3));
        assert!(m2.is_valid(0) && m2.is_null(1) && m2.is_valid(2));
    }

    #[test]
    fn ree_union_and_value_null_dictionary_report_exact_logical_nulls() {
        // RunEndEncoded: [Some(10), Some(10), None, Some(30)]
        let run_ends = Int32Array::from(vec![2, 3, 4]);
        let run_vals = Int64Array::from(vec![Some(10), None, Some(30)]);
        let ree = RunArray::<Int32Type>::try_new(&run_ends, &run_vals).unwrap();
        let m_ree = LogicalNullMask::from_array(&ree);
        assert_eq!(
            (0..4).map(|r| m_ree.is_null(r)).collect::<Vec<_>>(),
            vec![false, false, true, false]
        );
        let ree_slice = ree.slice(1, 3);
        let m_ree_s = LogicalNullMask::from_array(&ree_slice);
        assert_eq!(
            (0..3).map(|r| m_ree_s.is_null(r)).collect::<Vec<_>>(),
            vec![false, true, false]
        );

        // Sparse Union with variant 0 nullable Int32 and variant 1 Null
        let ufields: UnionFields = [
            (0_i8, Arc::new(Field::new("i", DataType::Int32, true))),
            (1_i8, Arc::new(Field::new("n", DataType::Null, true))),
        ]
        .into_iter()
        .collect();
        let u_sparse = UnionArray::try_new(
            ufields.clone(),
            ScalarBuffer::from(vec![0_i8, 1, 0, 0]),
            None,
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(2), None, Some(4)])) as ArrayRef,
                Arc::new(NullArray::new(4)) as ArrayRef,
            ],
        )
        .unwrap();
        let m_us = LogicalNullMask::from_array(&u_sparse);
        assert_eq!(
            (0..4).map(|r| m_us.is_null(r)).collect::<Vec<_>>(),
            vec![false, true, true, false]
        );

        // Dense Union
        let u_dense = UnionArray::try_new(
            ufields,
            ScalarBuffer::from(vec![0_i8, 1, 0, 0]),
            Some(ScalarBuffer::from(vec![0_i32, 0, 1, 2])),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), None, Some(4)])) as ArrayRef,
                Arc::new(NullArray::new(1)) as ArrayRef,
            ],
        )
        .unwrap();
        let m_ud = LogicalNullMask::from_array(&u_dense);
        assert_eq!(
            (0..4).map(|r| m_ud.is_null(r)).collect::<Vec<_>>(),
            vec![false, true, true, false]
        );

        // DictionaryArray with BOTH key-null (row 1) AND value-null (row 2 -> dict idx 1 = None)
        let keys = Int32Array::from(vec![Some(0), None, Some(1), Some(2)]);
        let dict_vals = Arc::new(StringViewArray::from(vec![Some("ok"), None, Some("end")]));
        let dict = DictionaryArray::<Int32Type>::try_new(keys, dict_vals).unwrap();
        assert!(!dict.is_null(2), "Arrow physical is_null misses value-null");
        let m_dict = LogicalNullMask::from_array(&dict);
        assert_eq!(
            (0..4).map(|r| m_dict.is_null(r)).collect::<Vec<_>>(),
            vec![false, true, true, false]
        );
    }
}
