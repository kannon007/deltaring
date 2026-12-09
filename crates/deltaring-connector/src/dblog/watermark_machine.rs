use std::collections::BTreeMap;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use deltaring_core::{normalize_to_views, DeltaBatch};

use crate::dblog::chunk_planner::ChunkPlanner;
use crate::dblog::chunk_window::{
    apply_high_watermark, apply_low_watermark, register_active_chunk, supply_active_snapshot,
};
use crate::dblog::reconcile::EmitAccum;
use crate::dblog::routing::{
    route_delete_batch, route_insert_batch, route_update_batch, ActiveChunkState, StagedOp,
};
use crate::dblog::schema_align::{
    align_staged_schema, normalize_schema_to_views, validate_batch_columns,
    verify_pk_types_unchanged,
};
use crate::dblog::types::{
    ChunkSpec, DbLogConfig, DbLogCursor, DbLogError, DbLogMetrics, WalMutation, WatermarkBound,
    DEFAULT_MAX_STAGED_OPS_PER_TXN,
};

/// Side-effect-free prepared commit plan for [`DbLogWatermarkMachine`].
pub enum PreparedDbLogCommit {
    Replayed { xid: u64 },
    Apply(Box<PreparedDbLogApply>),
}

pub struct PreparedDbLogApply {
    xid: u64,
    next_ts: i64,
    next_seen_lsn: u64,
    active_chunk: Option<ActiveChunkState>,
    cursor: DbLogCursor,
    metrics: DbLogMetrics,
    emitted: Vec<DeltaBatch>,
}

/// Pure-algorithm Netflix DBLog lock-free High/Low watermark state machine.
pub struct DbLogWatermarkMachine {
    config: DbLogConfig,
    table_schema: SchemaRef,
    planner: ChunkPlanner,
    cursor: DbLogCursor,
    metrics: DbLogMetrics,
    last_watermark_ts: i64,
    latest_seen_lsn: u64,
    max_staged_ops_per_txn: usize,
    txn_buffer: BTreeMap<u64, Vec<StagedOp>>,
    active_chunk: Option<ActiveChunkState>,
}

impl DbLogWatermarkMachine {
    pub fn new(config: DbLogConfig, table_schema: SchemaRef) -> Result<Self, DbLogError> {
        let cursor = DbLogCursor::initial(config.table_id, config.initial_chunk_rows);
        Self::from_cursor(config, table_schema, cursor)
    }

    pub fn from_cursor(
        config: DbLogConfig,
        table_schema: SchemaRef,
        cursor: DbLogCursor,
    ) -> Result<Self, DbLogError> {
        config.validate()?;
        if cursor.table_id != config.table_id {
            return Err(DbLogError::CursorTableMismatch {
                expected: config.table_id,
                actual: cursor.table_id,
            });
        }
        let norm_schema = normalize_schema_to_views(&table_schema);
        let planner = ChunkPlanner::new(&norm_schema, &config)?;
        let latest_seen_lsn = cursor.confirmed_lsn;
        Ok(Self {
            config,
            table_schema: norm_schema,
            planner,
            cursor,
            metrics: DbLogMetrics::default(),
            last_watermark_ts: 0,
            latest_seen_lsn,
            max_staged_ops_per_txn: DEFAULT_MAX_STAGED_OPS_PER_TXN,
            txn_buffer: BTreeMap::new(),
            active_chunk: None,
        })
    }

    /// Configures the per-transaction staged operation limit (minimum `1`).
    pub fn with_max_staged_ops_per_txn(mut self, max_ops: usize) -> Self {
        self.max_staged_ops_per_txn = max_ops.max(1);
        self
    }

    #[inline] pub fn config(&self) -> &DbLogConfig { &self.config }
    #[inline] pub fn set_epoch_id(&mut self, epoch_id: u64) { self.config.epoch_id = epoch_id; }
    #[inline] pub fn cursor(&self) -> &DbLogCursor { &self.cursor }
    #[inline] pub fn metrics(&self) -> &DbLogMetrics { &self.metrics }
    #[inline] pub fn planner(&self) -> &ChunkPlanner { &self.planner }
    #[inline] pub fn table_schema(&self) -> &SchemaRef { &self.table_schema }
    #[inline] pub fn max_staged_ops_per_txn(&self) -> usize { self.max_staged_ops_per_txn }
    #[inline] pub fn staged_op_count(&self, xid: u64) -> usize { self.txn_buffer.get(&xid).map_or(0, Vec::len) }

    /// Applies an online DDL schema evolution across planner, `txn_buffer`, and `active_chunk`.
    pub fn evolve_schema(&mut self, new_schema: SchemaRef, new_schema_ver: u32) -> Result<(), DbLogError> {
        let norm = normalize_schema_to_views(&new_schema);
        verify_pk_types_unchanged(&self.table_schema, &norm, &self.config.pk_columns)?;
        let new_planner = ChunkPlanner::new(&norm, &self.config)?;
        let (new_buf, new_chunk) = align_staged_schema(&self.txn_buffer, self.active_chunk.as_ref(), &norm)?;
        self.txn_buffer = new_buf;
        self.active_chunk = new_chunk;
        self.planner = new_planner;
        self.table_schema = norm;
        self.config.schema_ver = new_schema_ver;
        Ok(())
    }

    /// Returns a crash-safe persistent cursor, rejecting mid-chunk checkpoints.
    pub fn checkpoint_cursor(&self) -> Result<DbLogCursor, DbLogError> {
        if self.active_chunk.is_some() {
            return Err(DbLogError::ChunkState(
                "cannot checkpoint cursor while an active [LW, HW] chunk window is open".into(),
            ));
        }
        Ok(self.cursor.clone())
    }

    pub fn plan_next_chunk(
        &self,
        upper_pk_inclusive: Option<Vec<u8>>,
        is_final_chunk: bool,
    ) -> ChunkSpec {
        self.planner
            .plan_next_chunk(&self.cursor, upper_pk_inclusive, is_final_chunk)
    }

    pub fn register_chunk(&mut self, spec: ChunkSpec) -> Result<(), DbLogError> {
        register_active_chunk(&self.cursor, &mut self.active_chunk, self.last_watermark_ts, spec)
    }

    pub fn supply_chunk_snapshot(
        &mut self,
        chunk_id: u64,
        snapshot: RecordBatch,
        upper_pk_inclusive: Option<Vec<u8>>,
        is_final_chunk: bool,
    ) -> Result<(), DbLogError> {
        supply_active_snapshot(
            &self.cursor,
            &self.table_schema,
            &mut self.active_chunk,
            self.last_watermark_ts,
            chunk_id,
            snapshot,
            upper_pk_inclusive,
            is_final_chunk,
        )
    }

    pub fn on_wal_mutation(
        &mut self,
        mutation: WalMutation,
    ) -> Result<Vec<DeltaBatch>, DbLogError> {
        match mutation {
            WalMutation::Begin { xid, lsn: _, ts } => {
                self.last_watermark_ts = self.last_watermark_ts.max(ts);
                self.txn_buffer.entry(xid).or_default();
                Ok(Vec::new())
            }
            WalMutation::Insert { xid, row } => {
                let norm = normalize_to_views(row)?;
                validate_batch_columns(&self.table_schema, &norm)?;
                self.stage_op(xid, StagedOp::Insert(norm))?;
                Ok(Vec::new())
            }
            WalMutation::Upsert { xid, row } => {
                let norm = normalize_to_views(row)?;
                validate_batch_columns(&self.table_schema, &norm)?;
                self.stage_op(xid, StagedOp::Upsert(norm))?;
                Ok(Vec::new())
            }
            WalMutation::Update { xid, old_row, new_row } => {
                if old_row.num_rows() != new_row.num_rows() {
                    return Err(DbLogError::RowCountMismatch {
                        old_rows: old_row.num_rows(),
                        new_rows: new_row.num_rows(),
                    });
                }
                let norm_old = normalize_to_views(old_row)?;
                let norm_new = normalize_to_views(new_row)?;
                validate_batch_columns(&self.table_schema, &norm_old)?;
                validate_batch_columns(&self.table_schema, &norm_new)?;
                self.stage_op(xid, StagedOp::Update { old_row: norm_old, new_row: norm_new })?;
                Ok(Vec::new())
            }
            WalMutation::Delete { xid, old_row } => {
                let norm = normalize_to_views(old_row)?;
                validate_batch_columns(&self.table_schema, &norm)?;
                self.stage_op(xid, StagedOp::Delete(norm))?;
                Ok(Vec::new())
            }
            WalMutation::DeleteByKey { xid, key_row } => {
                let norm = normalize_to_views(key_row)?;
                validate_batch_columns(&self.table_schema, &norm)?;
                self.stage_op(xid, StagedOp::DeleteByKey(norm))?;
                Ok(Vec::new())
            }
            WalMutation::Watermark { xid: Some(wxid), lsn: _, chunk_id, bound } => {
                self.stage_op(wxid, StagedOp::Watermark { chunk_id, bound })?;
                Ok(Vec::new())
            }
            WalMutation::Watermark { xid: None, lsn, chunk_id, bound } => {
                let is_replayed = lsn > 0
                    && (lsn < self.cursor.confirmed_lsn
                        || (lsn == self.cursor.confirmed_lsn
                            && chunk_id < self.cursor.next_chunk_id));
                if is_replayed {
                    self.metrics.replayed_lsn_commits_skipped += 1;
                    return Ok(Vec::new());
                }
                let next_seen_lsn = self.latest_seen_lsn.max(lsn);
                let mut emitted = Vec::new();
                Self::apply_watermark_on(
                    &self.planner,
                    &self.table_schema,
                    &self.config,
                    &mut self.cursor,
                    &mut self.metrics,
                    &mut self.active_chunk,
                    chunk_id,
                    bound,
                    self.last_watermark_ts,
                    next_seen_lsn,
                    &mut emitted,
                )?;
                self.latest_seen_lsn = next_seen_lsn;
                Ok(emitted)
            }
            WalMutation::Abort { xid } => {
                self.txn_buffer.remove(&xid);
                self.metrics.aborted_txns += 1;
                Ok(Vec::new())
            }
            WalMutation::Commit { xid, lsn, ts } => self.on_commit(xid, lsn, ts),
        }
    }

    fn stage_op(&mut self, xid: u64, op: StagedOp) -> Result<(), DbLogError> {
        let ops = self.txn_buffer.entry(xid).or_default();
        if ops.len() >= self.max_staged_ops_per_txn {
            return Err(DbLogError::TxnBufferLimitExceeded {
                xid,
                limit: self.max_staged_ops_per_txn,
            });
        }
        ops.push(op);
        Ok(())
    }

    pub fn prepare_commit(&self, xid: u64, lsn: u64, ts: i64) -> Result<PreparedDbLogCommit, DbLogError> {
        if lsn > 0 && lsn <= self.cursor.confirmed_lsn {
            return Ok(PreparedDbLogCommit::Replayed { xid });
        }
        let next_ts = self.last_watermark_ts.max(ts);
        let next_seen_lsn = self.latest_seen_lsn.max(lsn);
        let (mut work_chunk, mut work_cursor, mut work_metrics) =
            (self.active_chunk.clone(), self.cursor.clone(), self.metrics.clone());
        let (mut emitted, mut accum) = (Vec::new(), EmitAccum::default());
        if let Some(ops) = self.txn_buffer.get(&xid) {
            for op in ops {
                match op {
                    StagedOp::Watermark { chunk_id, bound } => {
                        accum.flush_into(&self.table_schema, &self.config, next_ts, &mut emitted)?;
                        Self::apply_watermark_on(
                            &self.planner, &self.table_schema, &self.config,
                            &mut work_cursor, &mut work_metrics, &mut work_chunk,
                            *chunk_id, *bound, next_ts, next_seen_lsn, &mut emitted,
                        )?;
                    }
                    StagedOp::Insert(batch) | StagedOp::Upsert(batch) => route_insert_batch(
                        &self.planner, &work_cursor, &mut work_chunk, &mut work_metrics, batch.clone(), &mut accum,
                    )?,
                    StagedOp::Delete(batch) => {
                        accum.set_delete_mode(&self.table_schema, &self.config, next_ts, false, &mut emitted)?;
                        route_delete_batch(
                            &self.planner, &work_cursor, &mut work_chunk, &mut work_metrics, batch.clone(), &mut accum,
                        )?;
                    }
                    StagedOp::DeleteByKey(batch) => {
                        accum.set_delete_mode(&self.table_schema, &self.config, next_ts, true, &mut emitted)?;
                        route_delete_batch(
                            &self.planner, &work_cursor, &mut work_chunk, &mut work_metrics, batch.clone(), &mut accum,
                        )?;
                    }
                    StagedOp::Update { old_row, new_row } => {
                        accum.set_delete_mode(&self.table_schema, &self.config, next_ts, false, &mut emitted)?;
                        route_update_batch(
                            &self.planner, &work_cursor, &mut work_chunk, &mut work_metrics, old_row.clone(), new_row.clone(), &mut accum,
                        )?;
                    }
                }
            }
        }
        accum.flush_into(&self.table_schema, &self.config, next_ts, &mut emitted)?;
        work_metrics.committed_txns += 1;
        if work_chunk.is_none() {
            work_cursor.confirmed_lsn = work_cursor.confirmed_lsn.max(lsn);
        }
        Ok(PreparedDbLogCommit::Apply(Box::new(PreparedDbLogApply {
            xid, next_ts, next_seen_lsn,
            active_chunk: work_chunk, cursor: work_cursor, metrics: work_metrics, emitted,
        })))
    }

    pub fn apply_prepared_commit(&mut self, plan: PreparedDbLogCommit) -> Vec<DeltaBatch> {
        match plan {
            PreparedDbLogCommit::Replayed { xid } => {
                self.txn_buffer.remove(&xid);
                self.metrics.replayed_lsn_commits_skipped += 1;
                Vec::new()
            }
            PreparedDbLogCommit::Apply(a) => {
                self.txn_buffer.remove(&a.xid);
                self.active_chunk = a.active_chunk;
                self.cursor = a.cursor;
                self.metrics = a.metrics;
                self.last_watermark_ts = a.next_ts;
                self.latest_seen_lsn = a.next_seen_lsn;
                a.emitted
            }
        }
    }

    fn on_commit(&mut self, xid: u64, lsn: u64, ts: i64) -> Result<Vec<DeltaBatch>, DbLogError> {
        let plan = self.prepare_commit(xid, lsn, ts)?;
        Ok(self.apply_prepared_commit(plan))
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_watermark_on(
        planner: &ChunkPlanner,
        table_schema: &SchemaRef,
        config: &DbLogConfig,
        cursor: &mut DbLogCursor,
        metrics: &mut DbLogMetrics,
        active_chunk: &mut Option<ActiveChunkState>,
        chunk_id: u64,
        bound: WatermarkBound,
        logical_ts: i64,
        seen_lsn: u64,
        emitted: &mut Vec<DeltaBatch>,
    ) -> Result<(), DbLogError> {
        match bound {
            WatermarkBound::Low => apply_low_watermark(cursor, active_chunk, logical_ts, chunk_id),
            WatermarkBound::High => {
                if let Some(batch) = apply_high_watermark(
                    planner,
                    table_schema,
                    config,
                    cursor,
                    metrics,
                    active_chunk,
                    logical_ts,
                    seen_lsn,
                    chunk_id,
                )? {
                    emitted.push(batch);
                }
                Ok(())
            }
        }
    }
}
