//! L0 Microkernel Core Primitives (`deltaring-core`).
//!
//! Strictly pure in-memory data contracts and DBSP invariants:
//! - Zero I/O, zero async runtime (`tokio` forbidden), zero system wall-clock reads.
//! - Explicit 64-byte cache-line-aligned `FrameEnvelope` with zero implicit compiler padding.
//! - Mandatory `StringViewArray` / `BinaryViewArray` columnar representation.
//! - On-demand 1-bit `dlq_mask` row-level dirty isolation & DBSP `z_weights` algebraic cancellation.

#![forbid(unsafe_code)]

pub mod batch;
pub mod dlq;
pub mod envelope;
pub mod error;
pub mod fast_hash;
pub mod fmt_util;
pub mod ledger;
pub mod null_mask;
pub mod view_norm;
pub mod zset;
mod zset_col;

pub use batch::DeltaBatch;
pub use dlq::{
    remap_dlq_entries, split_valid_and_dlq_with_weights, DlqEntry, DlqErrorCode,
    EgressSplitWithWeights, LazyDlqBuilder,
};
pub use envelope::{frame_flags, FrameEnvelope, FrameKind};
pub use error::CoreError;
pub use fast_hash::{fast_hash64, fast_hash_u128};
pub use fmt_util::{civil_from_days, days_from_civil, format_decimal128, is_leap_year};
pub use ledger::EpochIronLedger;
pub use null_mask::LogicalNullMask;
pub use view_norm::{assert_view_invariant, normalize_schema_to_views, normalize_to_views};
pub use zset::{consolidate_z_batch, deterministic_hash64, splitmix64, DeterministicHasher64};

/// Grey-box static operator contract exposed to the optimizer and skew combiner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CartridgeContract {
    pub name: &'static str,
    pub read_columns: &'static [&'static str],
    pub write_columns: &'static [&'static str],
    pub is_associative: bool,
    pub is_deterministic: bool,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, BooleanArray, Float64Array, RecordBatch, StringArray, StringViewArray};
    use arrow_buffer::ScalarBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use arrow_select::filter::filter_record_batch;

    use super::*;

    #[test]
    fn gate01_frame_envelope_is_exact_64b_and_roundtrips_cleanly() {
        let env = FrameEnvelope::new_data(7, 42, 1023, 99, 1_733_000_000_000, 3, 2048);
        assert_eq!(core::mem::size_of::<FrameEnvelope>(), 64);
        assert_eq!(core::mem::align_of::<FrameEnvelope>(), 64);

        let wire = env.to_le_bytes();
        let decoded = FrameEnvelope::try_from_le_bytes(&wire).expect("valid envelope");
        assert_eq!(env, decoded);
    }

    #[test]
    fn gate01_string_view_upgrade_and_zero_copy_buffer_sharing_on_filter() {
        let schema = Arc::new(Schema::new(vec![Field::new("payload", DataType::Utf8, false)]));
        // Strings > 12 bytes live in out-of-line `data_buffers()[0]` of `StringViewArray`
        let long_a = "order_event_payload_alpha_000001_zero_copy";
        let long_b = "order_event_payload_bravo_000002_zero_copy";
        let long_c = "order_event_payload_charlie_0003_zero_copy";
        let raw_batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![long_a, long_b, long_c]))],
        )
        .expect("raw batch");

        let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3);
        let qbatch = DeltaBatch::try_new(env, raw_batch, None, None).expect("upgraded to view");
        assert_view_invariant(&qbatch.payload).expect("view invariant holds");

        let in_view = qbatch.col_str_view("payload").expect("Utf8View column");
        assert_eq!(in_view.data_buffers().len(), 1);
        let orig_ptr = in_view.data_buffers()[0].as_ptr();

        let pred = BooleanArray::from(vec![true, false, true]);
        let filtered = filter_record_batch(&qbatch.payload, &pred).expect("filtered");
        let out_view = filtered
            .column(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .expect("still Utf8View");

        assert_eq!(out_view.len(), 2);
        assert_eq!(out_view.value(0), long_a);
        assert_eq!(out_view.value(1), long_c);
        assert_eq!(
            out_view.data_buffers()[0].as_ptr(),
            orig_ptr,
            "filtered StringViewArray must share underlying string buffer with zero heap reallocation"
        );
    }

    #[test]
    fn gate01_dirty_rows_route_to_1bit_dlq_without_aborting_batch() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("symbol", DataType::Utf8View, false),
            Field::new("raw_price", DataType::Utf8View, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["AAPL", "AAPL", "MSFT"])),
                Arc::new(StringViewArray::from(vec!["185.5", "DIRTY_OVERFLOW", "410.25"])),
            ],
        )
        .expect("batch");

        let env = FrameEnvelope::new_data(1, 1, 0, 1, 200, 1, 3);
        let mut qbatch = DeltaBatch::try_new(env, batch, None, None).expect("qbatch");
        assert!(qbatch.dlq_mask.is_none(), "clean ingress allocates 0 bytes");

        let prices = qbatch.col_f64_or_dlq("raw_price").expect("never aborts");
        assert_eq!(qbatch.dlq_count(), 1);
        assert!(qbatch.is_row_valid(0));
        assert!(!qbatch.is_row_valid(1));
        assert!(qbatch.is_row_valid(2));

        let doubled: Float64Array = qbatch.map_valid_rows_f64(|row, w| prices.value(row) * 2.0 * w as f64);
        let qbatch = qbatch
            .with_column("doubled", Arc::new(doubled))
            .expect("with_column");

        let (valid_out, dlq_out) = qbatch.split_for_egress().expect("egress split");
        assert_eq!(valid_out.num_rows(), 2);
        assert_eq!(dlq_out.expect("has 1 dlq row").num_rows(), 1);
    }

    #[test]
    fn gate01_zset_intra_batch_cancellation_eliminates_retraction_storm() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Utf8View, false),
            Field::new("amount", DataType::Float64, false),
        ]));
        // 5 rows: k1 (+1, -1) cancels completely; k2 (+1, -1, +1) collapses to single +1!
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["k1", "k1", "k2", "k2", "k2"])),
                Arc::new(Float64Array::from(vec![10.0, 10.0, 20.0, 20.0, 35.0])),
            ],
        )
        .expect("batch");

        let weights = ScalarBuffer::from(vec![1i32, -1, 1, -1, 1]);
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 300, 1, 5);
        let qbatch = DeltaBatch::try_new(env, batch, None, Some(weights)).expect("qbatch");

        let (consolidated, eliminated) = consolidate_z_batch(&qbatch).expect("consolidated");
        assert_eq!(eliminated, 4, "4 of 5 transient rows cancelled");
        assert_eq!(consolidated.num_rows(), 1);
        assert_eq!(consolidated.z_weight(0), 1);
        let pks = consolidated.col_str_view("pk").expect("pk");
        assert_eq!(pks.value(0), "k2");
    }

    #[test]
    fn zset_full_tuple_never_cancels_distinct_update_and_remaps_dlq_offsets() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("pk", DataType::Utf8View, false),
            Field::new("raw_amount", DataType::Utf8View, false),
        ]));
        // Row 0 & 1: exact (+1, -1) pair -> cancels
        // Row 2: dirty row -> must survive at new offset 0 with remapped DlqEntry
        // Row 3 & 4: PK update (-1 old value 10, +1 new value 35) -> MUST NOT cancel!
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec!["k0", "k0", "k_bad", "k1", "k1"])),
                Arc::new(StringViewArray::from(vec![
                    "10.0", "10.0", "NOT_A_NUM", "10.0", "35.0",
                ])),
            ],
        )
        .expect("batch");
        let weights = ScalarBuffer::from(vec![1i32, -1, 1, -1, 1]);
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 300, 1, 5);
        let mut qbatch = DeltaBatch::try_new(env, batch, None, Some(weights)).expect("qbatch");
        let _ = qbatch.col_f64_or_dlq("raw_amount").expect("dlq mark");
        // Calling a second time must NOT duplicate DlqEntry for already-dirty row 2:
        let _ = qbatch.col_f64_or_dlq("raw_amount").expect("idempotent dlq");
        assert_eq!(qbatch.dlq_entries.len(), 1);
        assert_eq!(qbatch.dlq_entries[0].row_offset, 2);

        let (consolidated, eliminated) = consolidate_z_batch(&qbatch).expect("consolidated");
        assert_eq!(eliminated, 2);
        assert_eq!(consolidated.num_rows(), 3);
        assert_eq!(consolidated.dlq_count(), 1);
        assert!(!consolidated.is_row_valid(0), "dirty row shifted to offset 0");
        assert_eq!(consolidated.dlq_entries.len(), 1);
        assert_eq!(consolidated.dlq_entries[0].row_offset, 0);
        assert_eq!(consolidated.z_weight(1), -1);
        assert_eq!(consolidated.z_weight(2), 1);

        let (valid_out, valid_w, dlq_out) =
            consolidated.split_for_egress_with_weights().expect("egress");
        assert_eq!(valid_out.num_rows(), 2);
        assert_eq!(valid_w.expect("weights").as_ref(), &[-1, 1]);
        assert_eq!(dlq_out.expect("dlq").num_rows(), 1);
    }

    #[test]
    fn partial_slice_flag_is_preserved_through_try_new() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![1.0, 2.0]))],
        )
        .expect("batch");

        let mut env = FrameEnvelope::new_data(1, 1, 0, 1, 500, 1, 2);
        env.flags = frame_flags::PARTIAL_SLICE | frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS;

        // Without dlq_mask or z_weights: payload flags must be cleared while PARTIAL_SLICE survives.
        let qb = DeltaBatch::try_new(env, batch.clone(), None, None).expect("qbatch");
        assert_eq!(qb.envelope.flags, frame_flags::PARTIAL_SLICE);

        // With z_weights: both PARTIAL_SLICE and HAS_Z_WEIGHTS must be set.
        let weights = ScalarBuffer::from(vec![1i32, -1]);
        let qb_w = DeltaBatch::try_new(qb.envelope, batch, None, Some(weights)).expect("qbatch w");
        assert_eq!(
            qb_w.envelope.flags,
            frame_flags::PARTIAL_SLICE | frame_flags::HAS_Z_WEIGHTS
        );
    }

    #[test]
    fn broadcast_vnode_flag_is_preserved_across_try_new_and_new_control() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Float64Array::from(vec![1.0, 2.0]))],
        )
        .expect("batch");

        // 1. FrameEnvelope LE roundtrip preserves BROADCAST_VNODE and 64-byte size.
        let mut ctrl_env = FrameEnvelope::new_control(FrameKind::WatermarkHeartbeat, 1, 2, 0, 5, 900, 1);
        ctrl_env.flags = frame_flags::BROADCAST_VNODE;
        let roundtripped = FrameEnvelope::try_from_le_bytes(&ctrl_env.to_le_bytes()).expect("roundtrip");
        assert_eq!(roundtripped.flags, frame_flags::BROADCAST_VNODE);

        // 2. DeltaBatch::new_control preserves BROADCAST_VNODE.
        let ctrl_batch = DeltaBatch::new_control(ctrl_env, Arc::clone(&schema));
        assert_eq!(ctrl_batch.envelope.flags, frame_flags::BROADCAST_VNODE);

        // 3. DeltaBatch::try_new preserves BROADCAST_VNODE with and without z_weights/dlq_mask.
        let mut data_env = FrameEnvelope::new_data(1, 2, 0, 5, 900, 1, 2);
        data_env.flags = frame_flags::BROADCAST_VNODE | frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS;
        let qb_plain = DeltaBatch::try_new(data_env, batch.clone(), None, None).expect("plain");
        assert_eq!(qb_plain.envelope.flags, frame_flags::BROADCAST_VNODE);

        let weights = ScalarBuffer::from(vec![1i32, 1]);
        let dlq = arrow_buffer::BooleanBuffer::from(vec![false, true]);
        let qb_both = DeltaBatch::try_new(data_env, batch, Some(dlq), Some(weights)).expect("both");
        assert_eq!(
            qb_both.envelope.flags,
            frame_flags::BROADCAST_VNODE | frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS
        );
    }

    #[test]
    fn consolidate_z_batch_chunks_i32_overflow_weights_losslessly() {
        let schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Utf8View, false)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringViewArray::from(vec!["hot", "hot", "hot"]))],
        )
        .expect("batch");
        // i32::MAX + i32::MAX + 5 = 4_294_967_299 -> chunks: [i32::MAX, i32::MAX, 5]
        let weights = ScalarBuffer::from(vec![i32::MAX, i32::MAX, 5]);
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3);
        let qbatch = DeltaBatch::try_new(env, batch, None, Some(weights)).expect("qbatch");

        let (out, eliminated) = consolidate_z_batch(&qbatch).expect("chunked");
        assert_eq!(eliminated, 0);
        assert_eq!(out.num_rows(), 3);
        let total: i64 = (0..out.num_rows()).map(|r| i64::from(out.z_weight(r))).sum();
        assert_eq!(total, i64::from(i32::MAX) * 2 + 5);
        assert_eq!(out.z_weight(0), i32::MAX);
        assert_eq!(out.z_weight(1), i32::MAX);
        assert_eq!(out.z_weight(2), 5);
    }

    #[test]
    fn new_control_sanitizes_envelope_and_upgrades_utf8_schema_to_views() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8, false),
            Field::new("raw", DataType::Binary, true),
        ]));
        let mut env = FrameEnvelope::new_data(1, 2, 0, 3, 500, 1, 99);
        env.flags = frame_flags::BROADCAST_VNODE | frame_flags::HAS_DLQ_MASK | frame_flags::HAS_Z_WEIGHTS;

        let ctrl = DeltaBatch::new_control(env, schema);
        assert_eq!(ctrl.envelope.row_count, 0);
        assert_eq!(ctrl.envelope.flags, frame_flags::BROADCAST_VNODE);
        assert_eq!(ctrl.num_rows(), 0);
        assert_view_invariant(&ctrl.payload).expect("control payload upgraded to views");
        assert_eq!(ctrl.payload.schema().field(0).data_type(), &DataType::Utf8View);
        assert_eq!(ctrl.payload.schema().field(1).data_type(), &DataType::BinaryView);
    }
}
