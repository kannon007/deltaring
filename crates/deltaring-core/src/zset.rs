use arrow_array::UInt32Array;
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_row::{RowConverter, SortField};
use arrow_select::take::take_record_batch;
use hashbrown::HashTable;

use crate::batch::DeltaBatch;
use crate::dlq::DlqEntry;
use crate::error::CoreError;
pub use crate::fast_hash::{fast_hash64, fast_hash_u128};
use crate::zset_col::{fast_rows_equal, hash_fast_row, try_build_fast_cols};

/// Streaming deterministic 64-bit FNV-1a + SplitMix64 hasher (bit-identical to [`deterministic_hash64`]).
#[derive(Clone, Debug)]
pub struct DeterministicHasher64 {
    state: u64,
}

impl Default for DeterministicHasher64 {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl DeterministicHasher64 {
    #[inline]
    pub const fn new() -> Self {
        Self { state: 0xcbf2_9ce4_8422_2325 }
    }

    #[inline]
    pub fn update(&mut self, bytes: &[u8]) {
        let mut h = self.state;
        for &b in bytes {
            h ^= b as u64;
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
        self.state = h;
    }

    #[inline]
    pub const fn finish(self) -> u64 {
        let mut h = self.state;
        h ^= h >> 30;
        h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        h ^= h >> 27;
        h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
        h ^ (h >> 31)
    }
}

impl std::io::Write for DeterministicHasher64 {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.update(buf);
        Ok(buf.len())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Fast deterministic 64-bit FNV-1a + SplitMix64 finalizer (zero random seed drift across replays).
#[inline]
pub fn deterministic_hash64(bytes: &[u8]) -> u64 {
    let mut hasher = DeterministicHasher64::new();
    hasher.update(bytes);
    hasher.finish()
}

struct GroupAcc {
    rep_row: u32,
    hash: u64,
    net_weight: i64,
}

fn collect_groups<FH, FE>(
    batch: &DeltaBatch,
    weights: &[i32],
    mut hash_row: FH,
    mut rows_eq: FE,
) -> (Vec<GroupAcc>, Vec<u32>, bool)
where
    FH: FnMut(usize) -> u64,
    FE: FnMut(usize, usize) -> bool,
{
    let init_cap = batch.num_rows().min(256);
    let mut groups: Vec<GroupAcc> = Vec::with_capacity(init_cap);
    let mut table: HashTable<usize> = HashTable::with_capacity(init_cap);
    let mut dirty_rows: Vec<u32> = Vec::new();
    let mut any_change = false;
    let dlq_mask = batch.dlq_mask.as_ref();

    for (row, &raw_w) in weights.iter().enumerate() {
        if dlq_mask.is_some_and(|m| m.value(row)) {
            dirty_rows.push(row as u32);
            continue;
        }
        let w = i64::from(raw_w);
        if w == 0 {
            any_change = true;
        }
        let h = hash_row(row);
        if let Some(&g_idx) = table.find(h, |&idx| rows_eq(groups[idx].rep_row as usize, row)) {
            groups[g_idx].net_weight += w;
            any_change = true;
        } else {
            let g_idx = groups.len();
            groups.push(GroupAcc {
                rep_row: row as u32,
                hash: h,
                net_weight: w,
            });
            table.insert_unique(h, g_idx, |&idx| groups[idx].hash);
        }
    }
    (groups, dirty_rows, any_change)
}

#[inline]
fn emit_group_chunks(
    rep_row: u32,
    mut rem: i64,
    take_indices: &mut Vec<u32>,
    next_weights: &mut Vec<i32>,
    dlq_builder: &mut Option<BooleanBufferBuilder>,
) {
    while rem != 0 {
        let chunk = rem.clamp(i64::from(i32::MIN), i64::from(i32::MAX));
        take_indices.push(rep_row);
        next_weights.push(chunk as i32);
        if let Some(ref mut b) = *dlq_builder {
            b.append(false);
        }
        rem -= chunk;
    }
}

/// Consolidates DBSP `z_weights` within a single `DeltaBatch` over **full relational tuples**
/// (all columns of `batch.payload`).
///
/// Algebraic invariants:
/// - Only rows whose ENTIRE column tuple is bit-for-bit identical may sum their `z_weights`
///   (`w1 * t + w2 * t = (w1 + w2) * t`), preventing false cancellation of distinct update payloads
///   (e.g. `(pk=k1, amount=10, -1)` + `(pk=k1, amount=35, +1)` MUST NOT cancel).
/// - Dirty rows (`dlq_mask == true`) are preserved untouched and their `dlq_entries` row offsets
///   are accurately remapped to the compacted output batch.
/// - Returns `(consolidated_batch, eliminated_source_rows)`.
pub fn consolidate_z_batch(batch: &DeltaBatch) -> Result<(DeltaBatch, u64), CoreError> {
    let Some(ref weights) = batch.z_weights else {
        return Ok((batch.clone(), 0));
    };
    let num_rows = batch.num_rows();
    if num_rows == 0 {
        return Ok((batch.clone(), 0));
    }
    if num_rows == 1 {
        if batch.is_row_valid(0) && weights[0] == 0 {
            let empty = take_record_batch(&batch.payload, &UInt32Array::from(Vec::<u32>::new()))?;
            let out = DeltaBatch::try_new(
                batch.envelope,
                empty,
                None,
                Some(ScalarBuffer::from(Vec::<i32>::new())),
            )?;
            return Ok((out, 1));
        }
        return Ok((batch.clone(), 0));
    }

    let key_arrays = batch.payload.columns();
    let weights_slice = weights.as_ref();
    let (groups, dirty_rows, any_change) = if let Some(fast_cols) = try_build_fast_cols(key_arrays)
    {
        collect_groups(
            batch,
            weights_slice,
            |row| hash_fast_row(&fast_cols, row),
            |r1, r2| fast_rows_equal(&fast_cols, r1, r2),
        )
    } else {
        let sort_fields: Vec<SortField> = key_arrays
            .iter()
            .map(|col| SortField::new(col.data_type().clone()))
            .collect();
        let converter = RowConverter::new(sort_fields)?;
        let encoded_rows = converter.convert_columns(key_arrays)?;
        collect_groups(
            batch,
            weights_slice,
            |row| fast_hash64(encoded_rows.row(row).as_ref()),
            |r1, r2| encoded_rows.row(r1).as_ref() == encoded_rows.row(r2).as_ref(),
        )
    };

    // Fast exit: no two valid rows merged and no valid row had zero weight.
    if !any_change {
        return Ok((batch.clone(), 0));
    }

    // O(N) two-pointer merge of already arrival-ordered `groups` and `dirty_rows`:
    let est_cap = groups.len() + dirty_rows.len();
    let mut take_indices: Vec<u32> = Vec::with_capacity(est_cap);
    let mut next_weights: Vec<i32> = Vec::with_capacity(est_cap);
    let has_dirty = !dirty_rows.is_empty();
    let mut dlq_builder = has_dirty.then(|| BooleanBufferBuilder::new(est_cap));
    let track_remap = has_dirty && !batch.dlq_entries.is_empty();
    let mut old_to_new: Vec<Option<u32>> = if track_remap {
        vec![None; num_rows]
    } else {
        Vec::new()
    };

    let mut gi = 0usize;
    let mut di = 0usize;
    while gi < groups.len() && di < dirty_rows.len() {
        let g = &groups[gi];
        if g.net_weight == 0 {
            gi += 1;
            continue;
        }
        let d_row = dirty_rows[di];
        if g.rep_row < d_row {
            emit_group_chunks(
                g.rep_row,
                g.net_weight,
                &mut take_indices,
                &mut next_weights,
                &mut dlq_builder,
            );
            gi += 1;
        } else {
            if track_remap {
                old_to_new[d_row as usize] = Some(take_indices.len() as u32);
            }
            take_indices.push(d_row);
            next_weights.push(weights_slice[d_row as usize]);
            if let Some(ref mut b) = dlq_builder {
                b.append(true);
            }
            di += 1;
        }
    }
    while gi < groups.len() {
        let g = &groups[gi];
        if g.net_weight != 0 {
            emit_group_chunks(
                g.rep_row,
                g.net_weight,
                &mut take_indices,
                &mut next_weights,
                &mut dlq_builder,
            );
        }
        gi += 1;
    }
    while di < dirty_rows.len() {
        let d_row = dirty_rows[di];
        if track_remap {
            old_to_new[d_row as usize] = Some(take_indices.len() as u32);
        }
        take_indices.push(d_row);
        next_weights.push(weights_slice[d_row as usize]);
        if let Some(ref mut b) = dlq_builder {
            b.append(true);
        }
        di += 1;
    }

    let survivor_len = take_indices.len();
    let take_arr = UInt32Array::from(take_indices);
    let next_payload = take_record_batch(&batch.payload, &take_arr)?;
    let next_weights = ScalarBuffer::from(next_weights);
    let next_dlq = dlq_builder.map(|mut b| b.finish());

    let remapped_entries = if !track_remap {
        Vec::new()
    } else {
        batch
            .dlq_entries
            .iter()
            .filter_map(|e| {
                old_to_new
                    .get(e.row_offset as usize)
                    .and_then(|opt| *opt)
                    .map(|new_offset| DlqEntry {
                        row_offset: new_offset,
                        code: e.code,
                    })
            })
            .collect()
    };

    let eliminated = (num_rows - survivor_len) as u64;
    let mut out = DeltaBatch::try_new(batch.envelope, next_payload, next_dlq, Some(next_weights))?;
    out.dlq_entries = remapped_entries;
    Ok((out, eliminated))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        Array, BinaryViewArray, BooleanArray, Decimal128Array, Float64Array, Int64Array,
        RecordBatch, StringViewArray, StructArray, TimestampMicrosecondArray,
    };
    use arrow_buffer::BooleanBuffer;
    use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};

    use super::*;
    use crate::dlq::DlqErrorCode;
    use crate::envelope::FrameEnvelope;

    #[test]
    fn fast_path_preserves_interleaved_dlq_order_zero_weights_and_float_bit_exactness() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, true),
            Field::new("bin", DataType::BinaryView, true),
            Field::new("val", DataType::Float64, true),
            Field::new("flag", DataType::Boolean, true),
            Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
            Field::new("dec", DataType::Decimal128(10, 2), true),
        ]));
        // Row 0: dirty
        // Row 1 & 3: exact duplicate long string + NULL bin -> sum weights (+2 + 3 = +5)
        // Row 2: dirty
        // Row 4: valid zero-weight row (must be eliminated!)
        // Row 5 & 6: -0.0 vs +0.0 (MUST NOT cancel — distinct IEEE-754 bit patterns!)
        // Row 7 & 8: exact SQL NULL tuple (+1, -1) -> cancels completely!
        // Row 9: dirty trailing
        let long_s = "long_out_of_line_string_view_key_alpha_0001";
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringViewArray::from(vec![
                    Some("dirty0"), Some(long_s), Some("dirty2"), Some(long_s),
                    Some("zero_w"), Some("neg0"), Some("neg0"), None, None, Some("dirty9"),
                ])),
                Arc::new(BinaryViewArray::from(vec![
                    Some(b"d0".as_slice()), None, Some(b"d2"), None,
                    Some(b"zw"), Some(b"z"), Some(b"z"), None, None, Some(b"d9"),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.0), Some(42.5), Some(2.0), Some(42.5),
                    Some(9.0), Some(-0.0), Some(0.0), None, None, Some(3.0),
                ])),
                Arc::new(BooleanArray::from(vec![
                    Some(true), Some(true), Some(false), Some(true),
                    Some(false), Some(true), Some(true), None, None, Some(false),
                ])),
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(10), Some(100), Some(20), Some(100),
                    Some(30), Some(40), Some(40), None, None, Some(50),
                ])),
                Arc::new(Decimal128Array::from(vec![
                    Some(100), Some(500), Some(200), Some(500),
                    Some(300), Some(400), Some(400), None, None, Some(600),
                ]).with_precision_and_scale(10, 2).unwrap()),
            ],
        )
        .unwrap();

        let dlq_mask = BooleanBuffer::from(vec![
            true, false, true, false, false, false, false, false, false, true,
        ]);
        let weights = ScalarBuffer::from(vec![1i32, 2, -1, 3, 0, 1, -1, 1, -1, 7]);
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 10);
        let mut batch = DeltaBatch::try_new(env, rb, Some(dlq_mask), Some(weights)).unwrap();
        batch.dlq_entries = vec![
            DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError },
            DlqEntry { row_offset: 2, code: DlqErrorCode::NonFiniteFloat },
            DlqEntry { row_offset: 9, code: DlqErrorCode::ConstraintViolation },
        ];

        let (out, eliminated) = consolidate_z_batch(&batch).unwrap();
        // Survivors in exact arrival order: row 0 (dirty), row 1 (merged w=5), row 2 (dirty),
        // row 5 (-0.0, w=1), row 6 (+0.0, w=-1), row 9 (dirty, w=7) => 6 survivors, 4 eliminated.
        assert_eq!(eliminated, 4);
        assert_eq!(out.num_rows(), 6);
        let syms = out.col_str_view("sym").unwrap();
        assert_eq!(
            (0..6).map(|i| syms.value(i)).collect::<Vec<_>>(),
            vec!["dirty0", long_s, "dirty2", "neg0", "neg0", "dirty9"]
        );
        assert_eq!(out.z_weights.as_ref().unwrap().as_ref(), &[1, 5, -1, 1, -1, 7]);
        assert!(!out.is_row_valid(0));
        assert!(out.is_row_valid(1));
        assert!(!out.is_row_valid(2));
        assert!(out.is_row_valid(3));
        assert!(out.is_row_valid(4));
        assert!(!out.is_row_valid(5));
        assert_eq!(
            out.dlq_entries,
            vec![
                DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError },
                DlqEntry { row_offset: 1 + 1, code: DlqErrorCode::NonFiniteFloat },
                DlqEntry { row_offset: 5, code: DlqErrorCode::ConstraintViolation },
            ]
        );
        let vals = out.payload.column(2).as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(vals.value(3).to_bits(), (-0.0_f64).to_bits());
        assert_eq!(vals.value(4).to_bits(), (0.0_f64).to_bits());
    }

    #[test]
    fn unique_batch_hits_no_change_fast_exit_and_nested_struct_uses_row_converter_fallback() {
        // 1. Unique rows with non-zero weights hit fast exit without reallocation:
        let s1 = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb1 = RecordBatch::try_new(s1, vec![Arc::new(Int64Array::from(vec![10, 20, 30]))]).unwrap();
        let orig_ptr = rb1.column(0).to_data().buffers()[0].as_ptr();
        let b1 = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3),
            rb1,
            None,
            Some(ScalarBuffer::from(vec![1i32, -1, 2])),
        ).unwrap();
        let (out1, elim1) = consolidate_z_batch(&b1).unwrap();
        assert_eq!(elim1, 0);
        assert_eq!(out1.payload.column(0).to_data().buffers()[0].as_ptr(), orig_ptr);

        // 2. Nested Struct column triggers RowConverter fallback cleanly:
        let sub_fields = Fields::from(vec![Field::new("a", DataType::Int64, false)]);
        let struct_arr = StructArray::new(
            sub_fields.clone(),
            vec![Arc::new(Int64Array::from(vec![7, 7, 9]))],
            None,
        );
        let s2 = Arc::new(Schema::new(vec![Field::new("st", DataType::Struct(sub_fields), false)]));
        let rb2 = RecordBatch::try_new(s2, vec![Arc::new(struct_arr)]).unwrap();
        let b2 = DeltaBatch::try_new(
            FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 3),
            rb2,
            None,
            Some(ScalarBuffer::from(vec![1i32, -1, 4])),
        ).unwrap();
        let (out2, elim2) = consolidate_z_batch(&b2).unwrap();
        assert_eq!(elim2, 2);
        assert_eq!(out2.num_rows(), 1);
        assert_eq!(out2.z_weight(0), 4);
    }
}
