use arrow_array::{BooleanArray, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, ScalarBuffer};
use arrow_select::filter::filter_record_batch;

use crate::error::CoreError;

/// Compact error code classified when routing a dirty row to the `Aux DLQ` bus.
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DlqErrorCode {
    CastOrNumericOverflow = 1,
    NonFiniteFloat = 2,
    MalformedPayload = 3,
    ConstraintViolation = 4,
    ParseError = 5,
    /// Wasm cartridge trap, fuel exhaustion, or invalid Arrow C ABI output.
    WasmTrap = 6,
    /// External async batch callout timed out, exceeded budget, or degraded.
    ExternalCalloutDegraded = 7,
}

/// Per-row diagnostic entry recorded alongside a set bit in `dlq_mask`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct DlqEntry {
    pub row_offset: u32,
    pub code: DlqErrorCode,
}

/// Lazy 1-bit DLQ bitmap builder.
///
/// Allocates `0` heap bytes when a micro-batch contains no dirty rows.
#[derive(Debug)]
pub struct LazyDlqBuilder {
    num_rows: usize,
    bits: Option<BooleanBufferBuilder>,
    entries: Vec<DlqEntry>,
}

impl LazyDlqBuilder {
    #[inline]
    pub const fn new(num_rows: usize) -> Self {
        Self {
            num_rows,
            bits: None,
            entries: Vec::new(),
        }
    }

    /// Marks `row` as dirty (`true` in `dlq_mask`), lazily initializing the 1-bit buffer on first hit.
    #[inline]
    pub fn mark_dirty(&mut self, row: usize, code: DlqErrorCode) {
        assert!(
            row < self.num_rows,
            "dlq row {row} >= num_rows {}",
            self.num_rows
        );
        let row_offset = u32::try_from(row).expect("dlq row fits in u32");
        let builder = self.bits.get_or_insert_with(|| {
            let mut b = BooleanBufferBuilder::new(self.num_rows);
            b.append_n(self.num_rows, false);
            b
        });
        if !builder.get_bit(row) {
            builder.set_bit(row, true);
            self.entries.push(DlqEntry { row_offset, code });
        }
    }

    #[inline]
    pub fn finish(self) -> (Option<BooleanBuffer>, Vec<DlqEntry>) {
        let mask = self.bits.map(|mut b| b.finish());
        (mask, self.entries)
    }
}

/// Merges two optional 1-bit `dlq_mask` buffers via bitwise OR (`0` alloc if both are `None`).
pub fn merge_dlq_masks(
    existing: Option<&BooleanBuffer>,
    added: Option<&BooleanBuffer>,
) -> Result<Option<BooleanBuffer>, CoreError> {
    match (existing, added) {
        (None, None) => Ok(None),
        (Some(a), None) => Ok(Some(a.clone())),
        (None, Some(b)) => Ok(Some(b.clone())),
        (Some(a), Some(b)) => {
            if a.len() != b.len() {
                return Err(CoreError::MaskLengthMismatch {
                    expected: a.len(),
                    actual: b.len(),
                });
            }
            Ok(Some(a | b))
        }
    }
}

/// Output of splitting a batch into valid payload, aligned valid `z_weights`, and optional `Aux DLQ` payload.
pub type EgressSplitWithWeights = (RecordBatch, Option<ScalarBuffer<i32>>, Option<RecordBatch>);

/// Splits a `RecordBatch` (and optional DBSP `z_weights`) into
/// `(valid_rows_batch, valid_z_weights, optional_dlq_rows_batch)` using Arrow's vectorized
/// `filter_record_batch` (preserving `StringView` zero-copy buffers).
pub fn split_valid_and_dlq_with_weights(
    payload: &RecordBatch,
    dlq_mask: Option<&BooleanBuffer>,
    z_weights: Option<&ScalarBuffer<i32>>,
) -> Result<EgressSplitWithWeights, CoreError> {
    let rows = payload.num_rows();
    if let Some(w) = z_weights {
        if w.len() != rows {
            return Err(CoreError::MaskLengthMismatch {
                expected: rows,
                actual: w.len(),
            });
        }
    }
    let Some(mask) = dlq_mask else {
        return Ok((payload.clone(), z_weights.cloned(), None));
    };
    if mask.len() != rows {
        return Err(CoreError::MaskLengthMismatch {
            expected: rows,
            actual: mask.len(),
        });
    }
    let dlq_count = mask.count_set_bits();
    if dlq_count == 0 {
        return Ok((payload.clone(), z_weights.cloned(), None));
    }
    let valid_bits = !mask;
    let valid_pred = BooleanArray::new(valid_bits, None);
    let dlq_pred = BooleanArray::new(mask.clone(), None);

    let valid_batch = filter_record_batch(payload, &valid_pred)?;
    let dlq_batch = filter_record_batch(payload, &dlq_pred)?;

    let valid_weights = z_weights.map(|w| {
        let mut kept = Vec::with_capacity(rows - dlq_count);
        for row in 0..rows {
            if !mask.value(row) {
                kept.push(w[row]);
            }
        }
        ScalarBuffer::from(kept)
    });

    Ok((valid_batch, valid_weights, Some(dlq_batch)))
}

/// Remaps `DlqEntry` row offsets through `old_to_new`, dropping entries mapped to `None`.
pub fn remap_dlq_entries(entries: &[DlqEntry], old_to_new: &[Option<u32>]) -> Vec<DlqEntry> {
    entries
        .iter()
        .filter_map(|e| {
            old_to_new
                .get(e.row_offset as usize)
                .and_then(|opt| *opt)
                .map(|row_offset| DlqEntry { row_offset, code: e.code })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dlq_error_code_layout_and_discriminants() {
        assert_eq!(core::mem::size_of::<DlqErrorCode>(), 1);
        assert_eq!(DlqErrorCode::CastOrNumericOverflow as u8, 1);
        assert_eq!(DlqErrorCode::NonFiniteFloat as u8, 2);
        assert_eq!(DlqErrorCode::MalformedPayload as u8, 3);
        assert_eq!(DlqErrorCode::ConstraintViolation as u8, 4);
        assert_eq!(DlqErrorCode::ParseError as u8, 5);
        assert_eq!(DlqErrorCode::WasmTrap as u8, 6);
        assert_eq!(DlqErrorCode::ExternalCalloutDegraded as u8, 7);
    }

    #[test]
    fn lazy_dlq_builder_records_phase3_codes_idempotently() {
        let mut builder = LazyDlqBuilder::new(4);
        builder.mark_dirty(1, DlqErrorCode::WasmTrap);
        builder.mark_dirty(1, DlqErrorCode::ExternalCalloutDegraded);
        builder.mark_dirty(3, DlqErrorCode::ExternalCalloutDegraded);
        builder.mark_dirty(3, DlqErrorCode::WasmTrap);

        let (mask, entries) = builder.finish();
        let mask = mask.expect("dirty rows must materialize dlq_mask");
        assert_eq!(mask.len(), 4);
        assert!(!mask.value(0));
        assert!(mask.value(1));
        assert!(!mask.value(2));
        assert!(mask.value(3));
        assert_eq!(
            entries,
            vec![
                DlqEntry {
                    row_offset: 1,
                    code: DlqErrorCode::WasmTrap,
                },
                DlqEntry {
                    row_offset: 3,
                    code: DlqErrorCode::ExternalCalloutDegraded,
                },
            ]
        );
    }
}
