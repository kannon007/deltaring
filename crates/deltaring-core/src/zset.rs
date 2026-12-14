use arrow_array::UInt32Array;
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_row::{RowConverter, SortField};
use arrow_select::take::take_record_batch;
use hashbrown::HashTable;

use crate::batch::DeltaBatch;
use crate::dlq::DlqEntry;
use crate::error::CoreError;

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
    let sort_fields: Vec<SortField> = key_arrays
        .iter()
        .map(|col| SortField::new(col.data_type().clone()))
        .collect();
    let converter = RowConverter::new(sort_fields)?;
    let encoded_rows = converter.convert_columns(key_arrays)?;

    struct GroupAcc {
        rep_row: u32,
        hash: u64,
        net_weight: i64,
    }

    let mut groups: Vec<GroupAcc> = Vec::with_capacity(num_rows);
    let mut table: HashTable<usize> = HashTable::with_capacity(num_rows);
    let mut dirty_rows: Vec<u32> = Vec::new();

    for row in 0..num_rows {
        if !batch.is_row_valid(row) {
            dirty_rows.push(row as u32);
            continue;
        }
        let w = i64::from(weights[row]);
        let row_bytes = encoded_rows.row(row);
        let h = deterministic_hash64(row_bytes.as_ref());

        if let Some(&g_idx) = table.find(h, |&idx| {
            encoded_rows.row(groups[idx].rep_row as usize).as_ref() == row_bytes.as_ref()
        }) {
            groups[g_idx].net_weight += w;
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

    // Fast exit if nothing merged, cancelled to zero, or overflowed i32 weight bounds:
    let needed_valid_rows: usize = groups
        .iter()
        .map(|g| {
            let mut count = 0usize;
            let mut rem = g.net_weight;
            while rem != 0 {
                let chunk = rem.clamp(i64::from(i32::MIN), i64::from(i32::MAX));
                rem -= chunk;
                count += 1;
            }
            count
        })
        .sum();
    if needed_valid_rows + dirty_rows.len() == num_rows
        && groups.iter().all(|g| {
            g.net_weight != 0
                && (i64::from(i32::MIN)..=i64::from(i32::MAX)).contains(&g.net_weight)
        })
    {
        return Ok((batch.clone(), 0));
    }

    // Reconstruct surviving valid rows + preserved dirty rows in deterministic arrival order:
    let mut survivors: Vec<(u32, i32, bool)> =
        Vec::with_capacity(needed_valid_rows + dirty_rows.len());
    for g in &groups {
        let mut rem = g.net_weight;
        while rem != 0 {
            let chunk = rem.clamp(i64::from(i32::MIN), i64::from(i32::MAX));
            survivors.push((g.rep_row, chunk as i32, false));
            rem -= chunk;
        }
    }
    for &d_row in &dirty_rows {
        survivors.push((d_row, weights[d_row as usize], true));
    }
    survivors.sort_by_key(|&(row_idx, _, _)| row_idx);

    let take_indices = UInt32Array::from(
        survivors
            .iter()
            .map(|&(idx, _, _)| idx)
            .collect::<Vec<u32>>(),
    );
    let next_payload = take_record_batch(&batch.payload, &take_indices)?;
    let next_weights = ScalarBuffer::from(
        survivors
            .iter()
            .map(|&(_, w, _)| w)
            .collect::<Vec<i32>>(),
    );

    let next_dlq = if dirty_rows.is_empty() {
        None
    } else {
        let mut b = BooleanBufferBuilder::new(survivors.len());
        for &(_, _, is_dirty) in &survivors {
            b.append(is_dirty);
        }
        Some(b.finish())
    };

    let remapped_entries = if batch.dlq_entries.is_empty() || dirty_rows.is_empty() {
        Vec::new()
    } else {
        let mut old_to_new: Vec<Option<u32>> = vec![None; num_rows];
        for (new_idx, &(orig_row, _, is_dirty)) in survivors.iter().enumerate() {
            if is_dirty {
                old_to_new[orig_row as usize] = Some(new_idx as u32);
            }
        }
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

    let eliminated = (num_rows - survivors.len()) as u64;
    let mut out = DeltaBatch::try_new(batch.envelope, next_payload, next_dlq, Some(next_weights))?;
    out.dlq_entries = remapped_entries;
    Ok((out, eliminated))
}
