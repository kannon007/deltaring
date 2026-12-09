use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{new_null_array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use deltaring_core::{
    frame_flags, normalize_to_views, CoreError, FrameEnvelope, FrameKind, DeltaBatch,
};

/// Default idle-source lease timeout (`200ms`) before emitting a zero-row `WatermarkHeartbeat`.
pub const IDLE_SOURCE_LEASE_MS: u64 = 200;

#[derive(Clone, Debug)]
struct PartitionLease {
    pipeline_id: u32,
    table_id: u32,
    vnode_id: u16,
    schema_ver: u32,
    empty_schema: SchemaRef,
    last_activity_mono_ms: u64,
    last_watermark_ts: i64,
}

/// Registration parameters for a monitored source ingestion partition.
#[derive(Clone, Debug)]
pub struct PartitionLeaseConfig {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub vnode_id: u16,
    pub schema_ver: u32,
    pub empty_schema: SchemaRef,
    pub now_mono_ms: u64,
    pub initial_watermark_ts: i64,
}

/// Tracks active/idle ingestion partitions and emits `WatermarkHeartbeat` frames whenever
/// a cold table remains silent beyond `lease_timeout_ms` (`200ms`), preventing window stalls.
pub struct IdleSourceLeaseTracker {
    lease_timeout_ms: u64,
    partitions: BTreeMap<(u32, u32, u16), PartitionLease>,
}

impl IdleSourceLeaseTracker {
    pub const fn new(lease_timeout_ms: u64) -> Self {
        Self {
            lease_timeout_ms,
            partitions: BTreeMap::new(),
        }
    }

    pub fn register_partition(&mut self, cfg: PartitionLeaseConfig) {
        self.partitions.insert(
            (cfg.pipeline_id, cfg.table_id, cfg.vnode_id),
            PartitionLease {
                pipeline_id: cfg.pipeline_id,
                table_id: cfg.table_id,
                vnode_id: cfg.vnode_id,
                schema_ver: cfg.schema_ver,
                empty_schema: cfg.empty_schema,
                last_activity_mono_ms: cfg.now_mono_ms,
                last_watermark_ts: cfg.initial_watermark_ts,
            },
        );
    }

    pub fn record_pipeline_data_arrival(
        &mut self,
        pipeline_id: u32,
        table_id: u32,
        vnode_id: u16,
        now_mono_ms: u64,
        watermark_ts: i64,
    ) {
        if let Some(p) = self.partitions.get_mut(&(pipeline_id, table_id, vnode_id)) {
            p.last_activity_mono_ms = now_mono_ms;
            p.last_watermark_ts = p.last_watermark_ts.max(watermark_ts);
        }
    }

    pub fn record_data_arrival(
        &mut self,
        table_id: u32,
        vnode_id: u16,
        now_mono_ms: u64,
        watermark_ts: i64,
    ) {
        for (&(_, tid, vid), p) in &mut self.partitions {
            if tid == table_id && vid == vnode_id {
                p.last_activity_mono_ms = now_mono_ms;
                p.last_watermark_ts = p.last_watermark_ts.max(watermark_ts);
            }
        }
    }

    fn emit_due_heartbeats_with_flags(
        &mut self,
        now_mono_ms: u64,
        upstream_logical_ts: i64,
        epoch_id: u64,
        flags: u8,
    ) -> Vec<DeltaBatch> {
        let mut heartbeats = Vec::new();
        for p in self.partitions.values_mut() {
            if now_mono_ms.saturating_sub(p.last_activity_mono_ms) >= self.lease_timeout_ms {
                p.last_activity_mono_ms = now_mono_ms;
                p.last_watermark_ts = p.last_watermark_ts.max(upstream_logical_ts);
                let mut env = FrameEnvelope::new_control(
                    FrameKind::WatermarkHeartbeat,
                    p.pipeline_id,
                    p.table_id,
                    p.vnode_id,
                    epoch_id,
                    p.last_watermark_ts,
                    p.schema_ver,
                );
                env.flags |= flags;
                heartbeats.push(DeltaBatch::new_control(env, Arc::clone(&p.empty_schema)));
            }
        }
        heartbeats
    }

    /// Scans registered partitions at `now_mono_ms` and emits `WatermarkHeartbeat` frames
    /// advancing idle partitions up to `upstream_logical_ts` (`epoch_id`).
    pub fn emit_due_heartbeats(
        &mut self,
        now_mono_ms: u64,
        upstream_logical_ts: i64,
        epoch_id: u64,
    ) -> Vec<DeltaBatch> {
        self.emit_due_heartbeats_with_flags(now_mono_ms, upstream_logical_ts, epoch_id, 0)
    }

    /// Scans registered partitions at `now_mono_ms` and emits `BROADCAST_VNODE`
    /// `WatermarkHeartbeat` frames that fan out deterministically across all active `VNode`s.
    pub fn emit_due_broadcast_heartbeats(
        &mut self,
        now_mono_ms: u64,
        upstream_logical_ts: i64,
        epoch_id: u64,
    ) -> Vec<DeltaBatch> {
        self.emit_due_heartbeats_with_flags(
            now_mono_ms,
            upstream_logical_ts,
            epoch_id,
            frame_flags::BROADCAST_VNODE,
        )
    }
}

/// Zero-downtime inline DDL (`ALTER TABLE`) schema projection cache.
///
/// When a `FrameKind::SchemaEvolution` barrier arrives on the ring, updates the active
/// target schema in-place without restarting operators; frames missing newly added nullable
/// columns are aligned zero-copy using Arrow `new_null_array`.
#[derive(Clone, Debug)]
pub struct SchemaEvolutionAligner {
    active_schema: SchemaRef,
    active_schema_ver: u32,
}

impl SchemaEvolutionAligner {
    pub fn new(initial_schema: SchemaRef, schema_ver: u32) -> Result<Self, CoreError> {
        let normalized = normalize_to_views(RecordBatch::new_empty(initial_schema))?.schema();
        Ok(Self {
            active_schema: normalized,
            active_schema_ver: schema_ver,
        })
    }

    #[inline]
    pub fn active_schema(&self) -> &SchemaRef {
        &self.active_schema
    }

    #[inline]
    pub fn active_schema_ver(&self) -> u32 {
        self.active_schema_ver
    }

    /// Applies an inline `SchemaEvolution` barrier in `0` downtime.
    pub fn apply_evolution(&mut self, evolved_schema: SchemaRef, new_ver: u32) -> Result<(), CoreError> {
        let normalized = normalize_to_views(RecordBatch::new_empty(evolved_schema))?.schema();
        self.active_schema = normalized;
        self.active_schema_ver = new_ver;
        Ok(())
    }

    /// Aligns `batch` to `active_schema` by name, reusing existing column buffers zero-copy
    /// and synthesizing null arrays for any newly added nullable DDL columns.
    pub fn align_batch(&self, mut batch: DeltaBatch) -> Result<DeltaBatch, CoreError> {
        let incoming = batch.payload.schema();
        if incoming.fields() == self.active_schema.fields() {
            batch.envelope.schema_ver = self.active_schema_ver;
            return Ok(batch);
        }

        let rows = batch.num_rows();
        let mut aligned_cols: Vec<ArrayRef> = Vec::with_capacity(self.active_schema.fields().len());
        for target_field in self.active_schema.fields() {
            if let Ok(src_idx) = incoming.index_of(target_field.name()) {
                aligned_cols.push(Arc::clone(batch.payload.column(src_idx)));
            } else if target_field.is_nullable() {
                aligned_cols.push(new_null_array(target_field.data_type(), rows));
            } else {
                return Err(CoreError::ColumnNotFound(target_field.name().clone()));
            }
        }

        let opts = RecordBatchOptions::new().with_row_count(Some(rows));
        batch.payload =
            RecordBatch::try_new_with_options(Arc::clone(&self.active_schema), aligned_cols, &opts)?;
        batch.envelope.schema_ver = self.active_schema_ver;
        Ok(batch)
    }
}
