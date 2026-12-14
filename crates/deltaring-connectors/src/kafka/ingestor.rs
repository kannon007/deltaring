//! Pure Safe-Rust Kafka partition record-batch ingress port (zero C++ `librdkafka-sys`).
//!
//! Converts partition record batches into Arrow `Utf8View`/`BinaryView` `DeltaBatch` frames,
//! strictly skips replayed `offset <= confirmed_offset` for exactly-once crash recovery, isolates
//! NULL keys via 1-bit `dlq_mask`, and stages sealed per-epoch offsets in FIFO order.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use deltaring_connector::{ConnectorError, OpaqueCursor};
use deltaring_core::{
    deterministic_hash64, frame_flags, CoreError, DeltaBatch, DlqErrorCode, FrameEnvelope,
    FrameKind, LazyDlqBuilder,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
}

mod partition_offsets_serde {
    use std::collections::BTreeMap;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    struct Entry { topic: String, partition: i32, offset: i64 }

    pub fn serialize<S: Serializer>(map: &BTreeMap<(String, i32), i64>, s: S) -> Result<S::Ok, S::Error> {
        let list: Vec<Entry> = map.iter().map(|((t, p), &o)| Entry { topic: t.clone(), partition: *p, offset: o }).collect();
        list.serialize(s)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<BTreeMap<(String, i32), i64>, D::Error> {
        Ok(Vec::<Entry>::deserialize(d)?.into_iter().map(|e| ((e.topic, e.partition), e.offset)).collect())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaPartitionCursor {
    #[serde(with = "partition_offsets_serde")]
    pub confirmed_offsets: BTreeMap<(String, i32), i64>,
}

impl KafkaPartitionCursor {
    pub fn confirmed_offset(&self, topic: &str, partition: i32) -> Option<i64> {
        self.confirmed_offsets.get(&(topic.to_string(), partition)).copied()
    }

    pub fn to_opaque(&self) -> Result<OpaqueCursor, ConnectorError> {
        let bytes = serde_json::to_vec(self).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(OpaqueCursor::opaque_token(bytes))
    }

    pub fn from_opaque(cur: &OpaqueCursor) -> Result<Self, ConnectorError> {
        let raw = if !cur.meta_bytes().is_empty() { cur.meta_bytes() } else { cur.raw_bytes() };
        if raw.is_empty() {
            return Ok(Self::default());
        }
        serde_json::from_slice(raw).map_err(|e| {
            ConnectorError::InvalidInput(format!("invalid KafkaPartitionCursor payload: {e}"))
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaPortConfig {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub schema_ver: u32,
    pub vnode_count: u16,
    pub require_non_null_key: bool,
    pub initial_epoch_id: u64,
}

#[derive(Debug)]
pub enum KafkaPortError {
    InvalidConfig(String),
    InvalidOffset { topic: String, partition: i32, offset: i64 },
    OutOfOrderOffset { topic: String, partition: i32, offset: i64, highest_seen: i64 },
    Core(CoreError),
    Arrow(ArrowError),
}

impl fmt::Display for KafkaPortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(m) => write!(f, "invalid Kafka port config: {m}"),
            Self::InvalidOffset { topic, partition, offset } => write!(f, "negative Kafka offset {offset} for {topic}[{partition}]"),
            Self::OutOfOrderOffset { topic, partition, offset, highest_seen } => {
                write!(f, "out-of-order Kafka offset {offset} <= {highest_seen} for {topic}[{partition}]")
            }
            Self::Core(e) => write!(f, "Kafka port core error: {e}"),
            Self::Arrow(e) => write!(f, "Kafka port Arrow error: {e}"),
        }
    }
}

impl std::error::Error for KafkaPortError {}
impl From<CoreError> for KafkaPortError { fn from(e: CoreError) -> Self { Self::Core(e) } }
impl From<ArrowError> for KafkaPortError { fn from(e: ArrowError) -> Self { Self::Arrow(e) } }

/// Canonical view-native Arrow schema for Kafka partition micro-batches.
pub fn kafka_record_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("topic", DataType::Utf8View, false),
        Field::new("partition", DataType::Int32, false),
        Field::new("offset", DataType::Int64, false),
        Field::new("timestamp_ms", DataType::Int64, false),
        Field::new("key", DataType::BinaryView, true),
        Field::new("value", DataType::BinaryView, true),
    ]))
}

#[inline]
fn hash_to_vnode(hash: u64, vnode_count: u16) -> u16 { (hash % u64::from(vnode_count)) as u16 }

type PartitionOffsetMap = BTreeMap<(String, i32), i64>;

#[inline]
fn merge_offsets(dst: &mut PartitionOffsetMap, src: PartitionOffsetMap) {
    for (k, v) in src { dst.entry(k).and_modify(|cur| *cur = (*cur).max(v)).or_insert(v); }
}

#[derive(Debug)]
pub struct KafkaPartitionIngestor {
    config: KafkaPortConfig,
    schema: SchemaRef,
    cursor: KafkaPartitionCursor,
    highest_seen: PartitionOffsetMap,
    active_pending: PartitionOffsetMap,
    sealed_epochs: VecDeque<(u64, PartitionOffsetMap)>,
    epoch_id: u64,
    max_watermark_ts: Option<i64>,
    ingested_records: u64,
    skipped_replay_records: u64,
    dlq_records: u64,
}

impl KafkaPartitionIngestor {
    pub fn new(config: KafkaPortConfig, cursor: KafkaPartitionCursor) -> Result<Self, KafkaPortError> {
        if config.vnode_count == 0 {
            return Err(KafkaPortError::InvalidConfig("vnode_count must be >= 1".into()));
        }
        let epoch_id = config.initial_epoch_id.max(1);
        let highest_seen = cursor.confirmed_offsets.clone();
        Ok(Self {
            config,
            schema: kafka_record_schema(),
            cursor,
            highest_seen,
            active_pending: BTreeMap::new(),
            sealed_epochs: VecDeque::new(),
            epoch_id,
            max_watermark_ts: None,
            ingested_records: 0,
            skipped_replay_records: 0,
            dlq_records: 0,
        })
    }

    pub fn schema(&self) -> SchemaRef { Arc::clone(&self.schema) }
    pub fn cursor(&self) -> &KafkaPartitionCursor { &self.cursor }
    pub fn current_epoch_id(&self) -> u64 { self.epoch_id }
    pub fn ingested_records(&self) -> u64 { self.ingested_records }
    pub fn skipped_replay_records(&self) -> u64 { self.skipped_replay_records }
    pub fn dlq_records(&self) -> u64 { self.dlq_records }
    pub fn max_watermark_ts(&self) -> Option<i64> { self.max_watermark_ts }

    pub fn ingest_records(&mut self, records: &[KafkaRecord]) -> Result<Vec<DeltaBatch>, KafkaPortError> {
        let mut tentative_high: PartitionOffsetMap = BTreeMap::new();
        for rec in records {
            if rec.offset < 0 {
                return Err(KafkaPortError::InvalidOffset { topic: rec.topic.clone(), partition: rec.partition, offset: rec.offset });
            }
            let pk = (rec.topic.clone(), rec.partition);
            if self.cursor.confirmed_offsets.get(&pk).is_some_and(|&c| rec.offset <= c) {
                continue;
            }
            let cur_high = tentative_high.get(&pk).copied().or_else(|| self.highest_seen.get(&pk).copied());
            if let Some(h) = cur_high {
                if rec.offset <= h {
                    return Err(KafkaPortError::OutOfOrderOffset {
                        topic: rec.topic.clone(),
                        partition: rec.partition,
                        offset: rec.offset,
                        highest_seen: h,
                    });
                }
            }
            tentative_high.insert(pk, rec.offset);
        }
        if records.is_empty() { return Ok(Vec::new()); }

        let fallback = hash_to_vnode(deterministic_hash64(&self.config.table_id.to_le_bytes()), self.config.vnode_count);
        let mut buckets: BTreeMap<u16, Vec<&KafkaRecord>> = BTreeMap::new();
        for rec in records {
            let pk = (rec.topic.clone(), rec.partition);
            if self.cursor.confirmed_offsets.get(&pk).is_some_and(|&c| rec.offset <= c) {
                self.skipped_replay_records = self.skipped_replay_records.saturating_add(1);
                continue;
            }
            self.highest_seen.entry(pk.clone()).and_modify(|h| *h = (*h).max(rec.offset)).or_insert(rec.offset);
            self.active_pending.entry(pk).and_modify(|h| *h = (*h).max(rec.offset)).or_insert(rec.offset);
            self.max_watermark_ts = Some(self.max_watermark_ts.map_or(rec.timestamp_ms, |m| m.max(rec.timestamp_ms)));
            let vnode = rec.key.as_deref().map_or(fallback, |k| hash_to_vnode(deterministic_hash64(k), self.config.vnode_count));
            buckets.entry(vnode).or_default().push(rec);
        }

        let wm = self.max_watermark_ts.unwrap_or(0);
        let mut out = Vec::with_capacity(buckets.len());
        for (vnode, recs) in buckets {
            let rows = recs.len();
            let (mut topic_b, mut key_b, mut val_b) = (
                StringViewBuilder::with_capacity(rows),
                BinaryViewBuilder::with_capacity(rows),
                BinaryViewBuilder::with_capacity(rows),
            );
            let (mut parts, mut offsets, mut ts) = (Vec::with_capacity(rows), Vec::with_capacity(rows), Vec::with_capacity(rows));
            let mut dlq = LazyDlqBuilder::new(rows);
            for (idx, rec) in recs.iter().enumerate() {
                topic_b.append_value(&rec.topic);
                parts.push(rec.partition);
                offsets.push(rec.offset);
                ts.push(rec.timestamp_ms);
                match rec.key.as_deref() {
                    Some(k) => key_b.append_value(k),
                    None => {
                        key_b.append_null();
                        if self.config.require_non_null_key { dlq.mark_dirty(idx, DlqErrorCode::ConstraintViolation); }
                    }
                }
                match rec.value.as_deref() { Some(v) => val_b.append_value(v), None => val_b.append_null() }
            }
            let batch = RecordBatch::try_new(
                Arc::clone(&self.schema),
                vec![
                    Arc::new(topic_b.finish()),
                    Arc::new(Int32Array::from(parts)),
                    Arc::new(Int64Array::from(offsets)),
                    Arc::new(Int64Array::from(ts)),
                    Arc::new(key_b.finish()),
                    Arc::new(val_b.finish()),
                ],
            )?;
            let (dlq_mask, dlq_entries) = dlq.finish();
            self.ingested_records = self.ingested_records.saturating_add(rows as u64);
            self.dlq_records = self.dlq_records.saturating_add(dlq_mask.as_ref().map_or(0, |m| m.count_set_bits()) as u64);
            let env = FrameEnvelope::new_data(self.config.pipeline_id, self.config.table_id, vnode, self.epoch_id, wm, self.config.schema_ver, rows as u32);
            let mut qb = DeltaBatch::try_new(env, batch, dlq_mask, None)?;
            qb.dlq_entries = dlq_entries;
            out.push(qb);
        }
        Ok(out)
    }

    pub fn emit_watermark_heartbeat(&mut self, watermark_ts: i64) -> DeltaBatch {
        let wm = self.max_watermark_ts.map_or(watermark_ts, |cur| cur.max(watermark_ts));
        self.max_watermark_ts = Some(wm);
        let mut env = FrameEnvelope::new_control(
            FrameKind::WatermarkHeartbeat, self.config.pipeline_id, self.config.table_id, 0, self.epoch_id, wm, self.config.schema_ver,
        );
        env.flags = frame_flags::BROADCAST_VNODE;
        DeltaBatch::new_control(env, Arc::clone(&self.schema))
    }

    pub fn emit_epoch_barrier(&mut self, watermark_ts: Option<i64>) -> DeltaBatch {
        let wm = match (self.max_watermark_ts, watermark_ts) {
            (Some(cur), Some(ts)) => cur.max(ts),
            (Some(cur), None) => cur,
            (None, Some(ts)) => ts,
            (None, None) => 0,
        };
        self.max_watermark_ts = Some(wm);
        let sealed_epoch = self.epoch_id;
        self.sealed_epochs.push_back((sealed_epoch, std::mem::take(&mut self.active_pending)));
        self.epoch_id = self.epoch_id.saturating_add(1);
        let mut env = FrameEnvelope::new_control(
            FrameKind::EpochBarrier, self.config.pipeline_id, self.config.table_id, 0, sealed_epoch, wm, self.config.schema_ver,
        );
        env.flags = frame_flags::BROADCAST_VNODE;
        DeltaBatch::new_control(env, Arc::clone(&self.schema))
    }

    /// Promotes the oldest sealed epoch's offsets into the durable cursor (FIFO safe for pipelined epochs).
    pub fn confirm_epoch_durable(&mut self) -> Option<u64> {
        let (ep, offsets) = self.sealed_epochs.pop_front()?;
        merge_offsets(&mut self.cursor.confirmed_offsets, offsets);
        Some(ep)
    }
}
