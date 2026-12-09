//! Vectorized chunk snapshot reconciliation and `DeltaBatch` emission helpers.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;
use deltaring_core::{DlqErrorCode, FrameEnvelope, LazyDlqBuilder, DeltaBatch};

use crate::dblog::chunk_planner::ChunkPlanner;
use crate::dblog::types::{DbLogConfig, DbLogError};

/// Per-commit emission accumulator preserving causal order around transactional watermarks.
#[derive(Default)]
pub(crate) struct EmitAccum {
    rows: Vec<RecordBatch>,
    weights: Vec<i32>,
    dlq_flags: Vec<bool>,
    has_neg: bool,
    key_only_deletes: bool,
}

impl EmitAccum {
    pub(crate) fn set_delete_mode(
        &mut self,
        table_schema: &SchemaRef,
        config: &DbLogConfig,
        logical_ts: i64,
        is_key_only: bool,
        out: &mut Vec<DeltaBatch>,
    ) -> Result<(), DbLogError> {
        if self.has_neg && self.key_only_deletes != is_key_only {
            self.flush_into(table_schema, config, logical_ts, out)?;
        }
        self.key_only_deletes = is_key_only;
        Ok(())
    }

    #[inline]
    pub(crate) fn push_valid(&mut self, row: RecordBatch, weight: i32) {
        if weight < 0 {
            self.has_neg = true;
        }
        self.rows.push(row);
        self.weights.push(weight);
        self.dlq_flags.push(false);
    }

    #[inline]
    pub(crate) fn push_dlq(&mut self, row: RecordBatch, weight: i32) {
        if weight < 0 {
            self.has_neg = true;
        }
        self.rows.push(row);
        self.weights.push(weight);
        self.dlq_flags.push(true);
    }

    pub(crate) fn flush_into(
        &mut self,
        table_schema: &SchemaRef,
        config: &DbLogConfig,
        logical_ts: i64,
        out: &mut Vec<DeltaBatch>,
    ) -> Result<(), DbLogError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.rows);
        let weights = std::mem::take(&mut self.weights);
        let dlq_flags = std::mem::take(&mut self.dlq_flags);
        let mark_key_only = self.has_neg && self.key_only_deletes;
        self.has_neg = false;
        if let Some(mut b) = build_deltaring_batch(table_schema, config, logical_ts, rows, weights, dlq_flags)? {
            if mark_key_only {
                b.envelope.flags |= deltaring_core::frame_flags::KEY_ONLY_DELETES;
            }
            out.push(b);
        }
        Ok(())
    }
}

/// Concatenates one or more batches with nullable-safe schema promotion, populating
/// `dlq_mask`, `dlq_entries`, and `z_weights` (`None` on pure `+1` streams).
pub(crate) fn build_deltaring_batch(
    table_schema: &SchemaRef,
    config: &DbLogConfig,
    logical_ts: i64,
    rows: Vec<RecordBatch>,
    weights: Vec<i32>,
    dlq_flags: Vec<bool>,
) -> Result<Option<DeltaBatch>, DbLogError> {
    if rows.is_empty() {
        return Ok(None);
    }

    let needs_align = rows.iter().any(|b| b.schema().fields() != table_schema.fields());
    let payload = if rows.len() == 1 && !needs_align {
        rows.into_iter().next().expect("checked non-empty")
    } else if !needs_align {
        concat_batches(table_schema, &rows)?
    } else {
        let fields: Vec<Arc<Field>> = table_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, tf)| {
                let nullable = tf.is_nullable()
                    || rows.iter().any(|b| {
                        b.schema().field(i).is_nullable() || b.column(i).null_count() > 0
                    });
                if nullable == tf.is_nullable() {
                    Arc::clone(tf)
                } else {
                    Arc::new(
                        Field::new(tf.name(), tf.data_type().clone(), true)
                            .with_metadata(tf.metadata().clone()),
                    )
                }
            })
            .collect();
        let concat_schema =
            Arc::new(Schema::new_with_metadata(fields, table_schema.metadata().clone()));
        let mut aligned = Vec::with_capacity(rows.len());
        for b in &rows {
            let opts = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
            aligned.push(RecordBatch::try_new_with_options(
                Arc::clone(&concat_schema),
                b.columns().to_vec(),
                &opts,
            )?);
        }
        concat_batches(&concat_schema, &aligned)?
    };

    let n = payload.num_rows();
    let mut dlq = LazyDlqBuilder::new(n);
    for (row_idx, &is_dlq) in dlq_flags.iter().enumerate() {
        if is_dlq {
            dlq.mark_dirty(row_idx, DlqErrorCode::ConstraintViolation);
        }
    }
    let (dlq_mask, dlq_entries) = dlq.finish();
    let z_weights = if weights.iter().all(|&w| w == 1) {
        None
    } else {
        Some(ScalarBuffer::from(weights))
    };

    let env = FrameEnvelope::new_data(
        config.pipeline_id,
        config.table_id,
        config.vnode_id,
        config.epoch_id,
        logical_ts,
        config.schema_ver,
        n as u32,
    );
    let mut qb = DeltaBatch::try_new(env, payload, dlq_mask, z_weights)?;
    qb.dlq_entries = dlq_entries;
    Ok(Some(qb))
}

/// Result of reconciling a chunk snapshot against intra-window `[LW_i, HW_i]` overrides.
pub(crate) struct ReconcileOutcome {
    pub batch: Option<DeltaBatch>,
    pub next_upper_pk: Option<Vec<u8>>,
    pub valid_rows: u64,
    pub dlq_rows: u64,
    pub suppressed_future: u64,
}

enum ReconciledEntry<'a> {
    SnapshotRow(u32),
    OverrideRow(&'a RecordBatch),
}

/// Reconciles `snapshot` against `window_overrides` on `HW_i` without taking ownership,
/// gathering all surviving non-overridden snapshot rows in ONE vectorized `take_record_batch` call.
///
/// Enforces strict snapshot key-range bounds and fixes `effective_upper_pk` strictly BEFORE
/// applying `window_overrides` so a future-PK override can never silently jump the cursor.
#[allow(clippy::too_many_arguments)]
pub(crate) fn reconcile_chunk_snapshot(
    planner: &ChunkPlanner,
    table_schema: &SchemaRef,
    config: &DbLogConfig,
    logical_ts: i64,
    completed_upper_pk: Option<&[u8]>,
    explicit_upper_pk: Option<&[u8]>,
    is_final_chunk: bool,
    snapshot: &RecordBatch,
    window_overrides: &BTreeMap<Vec<u8>, Option<RecordBatch>>,
) -> Result<ReconcileOutcome, DbLogError> {
    let encoded_pks = planner.encode_batch_pks(snapshot)?;
    let mut reconciled: BTreeMap<Vec<u8>, ReconciledEntry<'_>> = BTreeMap::new();
    let mut dlq_indices: Vec<u32> = Vec::new();
    let mut max_snapshot_pk: Option<Vec<u8>> = None;

    for (r, pk_opt) in encoded_pks.into_iter().enumerate() {
        let Some(pk) = pk_opt else {
            dlq_indices.push(r as u32);
            continue;
        };
        if completed_upper_pk.is_some_and(|prev| pk.as_slice() <= prev) {
            return Err(DbLogError::ChunkState("snapshot contains PK <= completed_upper_pk".into()));
        }
        if !is_final_chunk && explicit_upper_pk.is_some_and(|u| pk.as_slice() > u) {
            return Err(DbLogError::ChunkState("snapshot contains PK > upper_pk_inclusive".into()));
        }
        if max_snapshot_pk.as_deref().is_none_or(|cur| pk.as_slice() > cur) {
            max_snapshot_pk = Some(pk.clone());
        }
        reconciled.insert(pk, ReconciledEntry::SnapshotRow(r as u32));
    }

    let (effective_upper_pk, next_upper_pk) = if !is_final_chunk {
        let upper = explicit_upper_pk
            .map(ToOwned::to_owned)
            .or(max_snapshot_pk)
            .ok_or_else(|| {
                DbLogError::ChunkState(
                    "non-final chunk has neither upper_pk_inclusive nor valid snapshot rows".into(),
                )
            })?;
        if completed_upper_pk.is_some_and(|prev| upper.as_slice() <= prev) {
            return Err(DbLogError::ChunkState(
                "effective upper_pk_inclusive must be strictly > completed_upper_pk".into(),
            ));
        }
        (Some(upper.clone()), Some(upper))
    } else {
        let next = explicit_upper_pk
            .map(ToOwned::to_owned)
            .or(max_snapshot_pk)
            .or_else(|| completed_upper_pk.map(ToOwned::to_owned));
        (None, next)
    };

    let mut suppressed_future = 0u64;
    for (pk, override_opt) in window_overrides {
        if effective_upper_pk.as_deref().is_some_and(|u| pk.as_slice() > u) {
            suppressed_future += 1;
            continue;
        }
        match override_opt {
            Some(row) => {
                reconciled.insert(pk.clone(), ReconciledEntry::OverrideRow(row));
            }
            None => {
                reconciled.remove(pk);
            }
        }
    }

    let mut surviving_snap_indices: Vec<u32> = Vec::with_capacity(reconciled.len());
    let mut override_batches: Vec<RecordBatch> = Vec::new();
    for entry in reconciled.into_values() {
        match entry {
            ReconciledEntry::SnapshotRow(idx) => surviving_snap_indices.push(idx),
            ReconciledEntry::OverrideRow(row) => override_batches.push(row.clone()),
        }
    }

    let valid_rows = (surviving_snap_indices.len() + override_batches.len()) as u64;
    let dlq_count = dlq_indices.len() as u64;
    let total = (valid_rows + dlq_count) as usize;

    let mut batches: Vec<RecordBatch> = Vec::with_capacity(2 + override_batches.len());
    if !surviving_snap_indices.is_empty() {
        let idx_arr = UInt32Array::from(surviving_snap_indices);
        batches.push(take_record_batch(snapshot, &idx_arr)?);
    }
    batches.extend(override_batches);
    if !dlq_indices.is_empty() {
        let idx_arr = UInt32Array::from(dlq_indices);
        batches.push(take_record_batch(snapshot, &idx_arr)?);
    }

    let mut dlq_flags = vec![false; valid_rows as usize];
    dlq_flags.resize(total, true);
    let batch =
        build_deltaring_batch(table_schema, config, logical_ts, batches, vec![1i32; total], dlq_flags)?;

    Ok(ReconcileOutcome {
        batch,
        next_upper_pk,
        valid_rows,
        dlq_rows: dlq_count,
        suppressed_future,
    })
}
