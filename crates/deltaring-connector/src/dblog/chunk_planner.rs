use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use deltaring_core::CoreError;

use crate::dblog::types::{ChunkSpec, DbLogConfig, DbLogCursor, DbLogError};

/// Deterministic composite primary-key encoder and adaptive chunk-size planner.
///
/// Uses `arrow-row` lexicographic byte encoding for composite PK comparison and pure
/// `u128` logical arithmetic (zero physical wall-clock) for adaptive chunk sizing.
pub struct ChunkPlanner {
    pk_indices: Vec<usize>,
    row_converter: RowConverter,
    min_chunk_rows: usize,
    max_chunk_rows: usize,
    target_chunk_bytes: usize,
    target_chunk_delta_ts: i64,
}

impl ChunkPlanner {
    /// Builds a planner from a view-normalized `table_schema` and validated `DbLogConfig`.
    pub fn new(table_schema: &SchemaRef, config: &DbLogConfig) -> Result<Self, DbLogError> {
        config.validate()?;

        let mut pk_indices = Vec::with_capacity(config.pk_columns.len());
        let mut sort_fields = Vec::with_capacity(config.pk_columns.len());
        for col_name in &config.pk_columns {
            let idx = table_schema
                .index_of(col_name)
                .map_err(|_| DbLogError::Core(CoreError::ColumnNotFound(col_name.clone())))?;
            if pk_indices.contains(&idx) {
                return Err(DbLogError::InvalidConfig(format!(
                    "duplicate primary key column '{col_name}'"
                )));
            }
            pk_indices.push(idx);
            let dt = table_schema.field(idx).data_type().clone();
            sort_fields.push(SortField::new(dt));
        }

        let row_converter = RowConverter::new(sort_fields)?;
        Ok(Self {
            pk_indices,
            row_converter,
            min_chunk_rows: config.min_chunk_rows,
            max_chunk_rows: config.max_chunk_rows,
            target_chunk_bytes: config.target_chunk_bytes,
            target_chunk_delta_ts: config.target_chunk_delta_ts,
        })
    }

    /// Returns the column indices of the composite primary key in schema order.
    #[inline]
    pub fn pk_indices(&self) -> &[usize] {
        &self.pk_indices
    }

    /// Encodes every row's composite PK into lexicographically comparable bytes.
    ///
    /// Rows with a `NULL` in any PK column produce `None` so callers can isolate them
    /// via the 1-bit `dlq_mask` (`DlqErrorCode::ConstraintViolation`) without aborting.
    pub fn encode_batch_pks(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<Option<Vec<u8>>>, DbLogError> {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            return Ok(Vec::new());
        }

        let mut pk_cols: Vec<ArrayRef> = Vec::with_capacity(self.pk_indices.len());
        for &idx in &self.pk_indices {
            if idx >= batch.num_columns() {
                return Err(DbLogError::Core(CoreError::SchemaConflict {
                    reason: format!(
                        "PK column index {idx} out of bounds for batch with {} columns",
                        batch.num_columns()
                    ),
                }));
            }
            pk_cols.push(batch.column(idx).clone());
        }

        let rows = self.row_converter.convert_columns(&pk_cols)?;
        let mut encoded = Vec::with_capacity(num_rows);
        for r in 0..num_rows {
            let has_null_pk = pk_cols.iter().any(|col| col.is_null(r));
            if has_null_pk {
                encoded.push(None);
            } else {
                encoded.push(Some(rows.row(r).as_ref().to_vec()));
            }
        }
        Ok(encoded)
    }

    /// Plans the next key-range chunk from the persistent `DbLogCursor`.
    pub fn plan_next_chunk(
        &self,
        cursor: &DbLogCursor,
        upper_pk_inclusive: Option<Vec<u8>>,
        is_final_chunk: bool,
    ) -> ChunkSpec {
        let target_rows = cursor
            .adaptive_chunk_rows
            .clamp(self.min_chunk_rows, self.max_chunk_rows);
        ChunkSpec {
            chunk_id: cursor.next_chunk_id,
            lower_pk_exclusive: cursor.completed_upper_pk.clone(),
            upper_pk_inclusive,
            is_final_chunk,
            target_rows,
        }
    }

    /// Deterministically adapts the next chunk's row target from logical bytes and logical
    /// watermark timestamp delta using pure `u128` integer arithmetic (zero wall-clock).
    pub fn adapt_chunk_rows(
        &self,
        current_rows: usize,
        chunk_rows_read: usize,
        chunk_bytes: usize,
        logical_delta_ts: i64,
    ) -> usize {
        let current = current_rows.clamp(self.min_chunk_rows, self.max_chunk_rows);
        if chunk_rows_read == 0 {
            return current;
        }

        let rows_u128 = chunk_rows_read as u128;
        let min_u128 = self.min_chunk_rows as u128;
        let max_u128 = self.max_chunk_rows as u128;

        let byte_target = if chunk_bytes > 0 {
            let scaled = rows_u128
                .saturating_mul(self.target_chunk_bytes as u128)
                / (chunk_bytes as u128);
            scaled.clamp(min_u128, max_u128) as usize
        } else {
            self.max_chunk_rows
        };

        let time_target = if logical_delta_ts > 0 {
            let scaled = rows_u128
                .saturating_mul(self.target_chunk_delta_ts as u128)
                / (logical_delta_ts as u128);
            scaled.clamp(min_u128, max_u128) as usize
        } else {
            self.max_chunk_rows
        };

        let raw = byte_target.min(time_target);
        let damp_lo = (current / 2).max(1);
        let damp_hi = current.saturating_mul(2).max(1);
        raw.clamp(damp_lo, damp_hi)
            .clamp(self.min_chunk_rows, self.max_chunk_rows)
    }

    /// Estimates the logical in-memory byte footprint of `batch` across all Arrow columns.
    #[inline]
    pub fn estimate_batch_bytes(batch: &RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|col| col.get_array_memory_size())
            .sum()
    }
}
