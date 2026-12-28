//! Pure Safe-Rust Kafka Bounded/Snapshot Batch Source (`kafka::batch_source`).
//!
//! Implements `SourceMetadata + SplitEnumerator + SplitReader` (`ManagedBatchSource` via blanket impl).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_EMPTY_FETCH_RETRIES: usize = 8;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    ConnectorError, NamespaceFilter, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::formats::StreamFormatCodec;

use super::cluster::KafkaClusterClient;
use super::source::KafkaSourceRuntimeConfig;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct KafkaBatchSplitPayload {
    topic: String,
    partition: i32,
    start_offset: i64,
    end_offset_excl: i64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct KafkaBatchEnumCursor {
    next_partition_idx: usize,
    next_offset: Option<i64>,
    end_offsets: BTreeMap<i32, i64>,
    next_split_id: u64,
}

/// Pure Safe-Rust Kafka bounded/snapshot batch source (`ManagedBatchSource` via blanket impl).
pub struct KafkaBatchSource {
    cfg: KafkaSourceRuntimeConfig,
    cluster: KafkaClusterClient,
    codec: Arc<dyn StreamFormatCodec>,
    schema: SchemaRef,
    epoch_counter: u64,
}

impl KafkaBatchSource {
    pub fn connect(
        cfg: KafkaSourceRuntimeConfig,
        codec: Arc<dyn StreamFormatCodec>,
        schema: SchemaRef,
    ) -> Result<Self, ConnectorError> {
        let _ = i32::try_from(cfg.fetch_max_bytes)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_bytes exceeds i32::MAX".into()))?;
        let _ = i32::try_from(cfg.fetch_max_wait_ms)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_wait_ms exceeds i32::MAX".into()))?;
        let mut cluster = KafkaClusterClient::new(cfg.cluster.clone());
        let _ = cluster.refresh_metadata(Some(&cfg.topics))?;
        Ok(Self { cfg, cluster, codec, schema, epoch_counter: 1 })
    }
}

fn compute_chunk_end(start_off: i64, end_off: i64, target_rows: usize) -> i64 {
    start_off
        .saturating_add(i64::try_from(target_rows.max(1)).unwrap_or(i64::MAX))
        .min(end_off)
}

impl SourceMetadata for KafkaBatchSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: false,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let meta = self.cluster.refresh_metadata(Some(&self.cfg.topics))?;
        let mut out = Vec::new();
        for t in meta.topics {
            if t.error_code != 0 || t.is_internal {
                continue;
            }
            if !self.cfg.topics.iter().any(|cfg_t| cfg_t == &t.name) {
                continue;
            }
            let tid = TableId::new("kafka", t.name);
            if let Some(ref nss) = filter.namespaces {
                if !nss.iter().any(|n| n == &tid.namespace) {
                    continue;
                }
            }
            out.push(tid);
        }
        Ok(out)
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(table.clone(), Arc::clone(&self.schema), self.cfg.pk_columns.clone()))
    }
}

impl SplitEnumerator for KafkaBatchSource {
    fn next_split(
        &mut self,
        table: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let topic = &table.id.name;
        let parts = self.cluster.topic_partitions(topic);
        if parts.is_empty() {
            return Ok(None);
        }
        let mut state: KafkaBatchEnumCursor = match cursor {
            Some(c) if !c.0.is_empty() => serde_json::from_slice(&c.0)
                .map_err(|e| ConnectorError::InvalidInput(format!("bad Kafka split cursor: {e}")))?,
            _ => {
                let end_offsets = self.cluster.list_offsets_all(topic, &parts, -1, self.cfg.read_committed)?;
                KafkaBatchEnumCursor { next_partition_idx: 0, next_offset: None, end_offsets, next_split_id: 1 }
            }
        };
        while state.next_partition_idx < parts.len() {
            let p = parts[state.next_partition_idx];
            let end_off = state.end_offsets.get(&p).copied().unwrap_or(0);
            let start_off = match state.next_offset {
                Some(o) => o,
                None => self.cluster.list_offsets_all(topic, &[p], -2, self.cfg.read_committed)?.get(&p).copied().unwrap_or(0),
            };
            if start_off >= end_off {
                state.next_partition_idx += 1;
                state.next_offset = None;
                continue;
            }
            let chunk_end = compute_chunk_end(start_off, end_off, target_rows);
            let split_payload = serde_json::to_vec(&KafkaBatchSplitPayload {
                topic: topic.clone(),
                partition: p,
                start_offset: start_off,
                end_offset_excl: chunk_end,
            })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            if chunk_end >= end_off {
                state.next_partition_idx += 1;
                state.next_offset = None;
            } else {
                state.next_offset = Some(chunk_end);
            }
            let split_id = state.next_split_id.max(1);
            state.next_split_id = split_id.saturating_add(1);
            let next_cur = SplitCursor(
                serde_json::to_vec(&state).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
            );
            return Ok(Some((SplitDesc { split_id, payload: split_payload }, next_cur)));
        }
        Ok(None)
    }
}

impl SplitReader for KafkaBatchSource {
    fn read_split(
        &mut self,
        table: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let info: KafkaBatchSplitPayload = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::InvalidInput(format!("bad Kafka split payload: {e}")))?;
        let mut records = Vec::new();
        let mut next_off = info.start_offset;
        let mut empty_retries = 0usize;
        let fetch_max_bytes = i32::try_from(self.cfg.fetch_max_bytes)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_bytes exceeds i32::MAX".into()))?;
        let fetch_max_wait_ms = i32::try_from(self.cfg.fetch_max_wait_ms)
            .map_err(|_| ConnectorError::InvalidInput("Kafka fetch_max_wait_ms exceeds i32::MAX".into()))?;
        while next_off < info.end_offset_excl {
            let (resp, dec) = self.cluster.fetch_partition_decoded(
                &info.topic,
                info.partition,
                next_off,
                fetch_max_bytes,
                fetch_max_wait_ms,
                self.cfg.read_committed,
            )?;
            let eff_wm = resp.effective_watermark(self.cfg.read_committed);
            let target_end = if eff_wm >= 0 {
                eff_wm.min(info.end_offset_excl)
            } else {
                info.end_offset_excl
            };
            match dec.next_fetch_offset {
                Some(adv) if adv > next_off => {
                    empty_retries = 0;
                    for r in dec.records {
                        if r.offset >= info.start_offset && r.offset < info.end_offset_excl {
                            records.push(r);
                        }
                    }
                    next_off = adv;
                }
                _ => {
                    if next_off >= target_end {
                        break;
                    }
                    empty_retries += 1;
                    if empty_retries > MAX_EMPTY_FETCH_RETRIES {
                        return Err(ConnectorError::Transport(format!(
                            "Kafka read_split {}[{}] stuck on empty Fetch at offset {next_off} (target_end={target_end}, split_end={}) after {MAX_EMPTY_FETCH_RETRIES} retries",
                            info.topic, info.partition, info.end_offset_excl
                        )));
                    }
                    std::thread::sleep(Duration::from_millis(20 * (empty_retries as u64).min(4)));
                }
            }
        }
        if records.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        let slices: Vec<(&[u8], i64)> = records
            .iter()
            .filter_map(|r| r.value.as_deref().map(|v| (v, r.timestamp_ms)))
            .collect();
        let ep = self.epoch_counter;
        self.epoch_counter = self.epoch_counter.saturating_add(1);
        let cb = self.codec.decode_batch(&slices, &table.schema, self.cfg.pipeline_id, 1, ep)?;
        Ok(Box::new(std::iter::once(Ok(cb.batch))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formats::JsonlCodec;
    use crate::kafka::cluster::KafkaClusterConfig;
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::KafkaStartOffset;

    #[test]
    fn chunk_end_saturates_for_huge_target_rows_and_connect_rejects_u32_overflow() {
        assert_eq!(compute_chunk_end(10, 50, usize::MAX), 50);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let base_cfg = KafkaSourceRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec!["127.0.0.1:1".into()], client_id: "t".into(), sasl: None,
                connect_timeout: Duration::from_millis(50), io_timeout: Duration::from_millis(50), tls: None,
            },
            topics: vec!["orders".into()], start_offset: KafkaStartOffset::Earliest,
            read_committed: false, pk_columns: vec!["id".into()], fetch_max_bytes: u32::MAX,
            fetch_max_wait_ms: 10, metadata_refresh_interval: Duration::from_secs(60), pipeline_id: 1,
        };
        assert!(matches!(
            KafkaBatchSource::connect(base_cfg.clone(), Arc::new(JsonlCodec), Arc::clone(&schema)),
            Err(ConnectorError::InvalidInput(_))
        ));
        let mut bad_wait = base_cfg;
        bad_wait.fetch_max_bytes = 4096;
        bad_wait.fetch_max_wait_ms = u32::MAX;
        assert!(matches!(
            KafkaBatchSource::connect(bad_wait, Arc::new(JsonlCodec), schema),
            Err(ConnectorError::InvalidInput(_))
        ));
    }
}
