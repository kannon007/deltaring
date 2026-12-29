//! Pure Safe-Rust Kafka Bounded/Snapshot Batch Source (`kafka::batch_source`).
//!
//! Implements `SourceMetadata + SplitEnumerator + SplitReader` (`ManagedBatchSource` via blanket impl).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_EMPTY_FETCH_RETRIES: usize = 8;

use arrow_schema::SchemaRef;
use deltaring_connector::{
    ChangelogBatch, ConnectorError, NamespaceFilter, SourceCapabilities, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::formats::StreamFormatCodec;

use super::cluster::KafkaClusterClient;
use super::fetch_multi::decode_tombstone_run;
use super::ingestor::KafkaRecord;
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

/// Splits `recs` into contiguous tombstone vs non-tombstone runs and decodes each batch.
pub(super) fn decode_record_runs(
    recs: &[&KafkaRecord],
    codec: &dyn StreamFormatCodec,
    schema: &SchemaRef,
    pk_columns: &[String],
    pipeline_id: u32,
    next_epoch: &mut u64,
) -> Result<Vec<(i64, i64, ChangelogBatch)>, ConnectorError> {
    let mut out = Vec::new();
    let mut epoch = *next_epoch;
    let mut i = 0usize;
    while i < recs.len() {
        let is_tombstone = recs[i].value.is_none();
        let start = i;
        while i < recs.len() && recs[i].value.is_none() == is_tombstone {
            i += 1;
        }
        let run = &recs[start..i];
        let max_offset = run.iter().map(|r| r.offset).max().unwrap_or(0);
        let max_ts_ms = run.iter().map(|r| r.timestamp_ms).max().unwrap_or(0);
        let cb = if is_tombstone {
            decode_tombstone_run(run, schema, pk_columns, pipeline_id, 1, epoch)?
        } else {
            let slices: Vec<(&[u8], i64)> = run
                .iter()
                .filter_map(|r| r.value.as_deref().map(|v| (v, r.timestamp_ms)))
                .collect();
            codec.decode_batch(&slices, schema, pipeline_id, 1, epoch)?
        };
        epoch = epoch.saturating_add(1);
        out.push((max_offset, max_ts_ms, cb));
    }
    *next_epoch = epoch;
    Ok(out)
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
        let refs: Vec<&KafkaRecord> = records.iter().collect();
        let runs = decode_record_runs(
            &refs,
            self.codec.as_ref(),
            &table.schema,
            &self.cfg.pk_columns,
            self.cfg.pipeline_id,
            &mut self.epoch_counter,
        )?;
        let batches: Vec<Result<DeltaBatch, ConnectorError>> =
            runs.into_iter().map(|(_, _, cb)| Ok(cb.batch)).collect();
        Ok(Box::new(batches.into_iter()))
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::{self, JoinHandle};

    use arrow_array::{Array, Int64Array, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        lower_epoch_batches_with_kinds, ChangelogBatch, CommitGuarantee, KafkaStartOffset,
        LoweringPath, SinkCapabilities, WriteMode,
    };
    use deltaring_core::{frame_flags, DlqErrorCode};

    use super::*;
    use crate::formats::{EncodedMessage, JsonlCodec};
    use crate::kafka::cluster::KafkaClusterConfig;
    use crate::kafka::record_batch::{encode_record_batch_v2, KafkaCompression, RecordBatchEncodeMeta};
    use crate::kafka::wire_proto::{push_kbytes, push_kstr};

    fn write_kafka_resp(stream: &mut std::net::TcpStream, corr_id: i32, body: &[u8]) {
        let mut frame = Vec::with_capacity(8 + body.len());
        frame.extend_from_slice(&((4 + body.len()) as i32).to_be_bytes());
        frame.extend_from_slice(&corr_id.to_be_bytes());
        frame.extend_from_slice(body);
        stream.write_all(&frame).unwrap();
        stream.flush().unwrap();
    }

    fn spawn_loopback_kafka(
        raw_batch: Vec<u8>,
        hwm: i64,
    ) -> (SocketAddr, Arc<AtomicBool>, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let port = addr.port() as i32;
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            listener.set_nonblocking(true).unwrap();
            while !stop_bg.load(Ordering::Relaxed) {
                let Ok((mut s, _)) = listener.accept() else {
                    thread::sleep(Duration::from_millis(5));
                    continue;
                };
                s.set_nonblocking(false).unwrap();
                s.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
                loop {
                    let mut len_buf = [0u8; 4];
                    if s.read_exact(&mut len_buf).is_err() {
                        break;
                    }
                    let rlen = i32::from_be_bytes(len_buf) as usize;
                    let mut req = vec![0u8; rlen];
                    if s.read_exact(&mut req).is_err() {
                        break;
                    }
                    let api_key = i16::from_be_bytes([req[0], req[1]]);
                    let corr_id = i32::from_be_bytes([req[4], req[5], req[6], req[7]]);
                    let mut body = Vec::new();
                    match api_key {
                        3 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "127.0.0.1");
                            body.extend_from_slice(&port.to_be_bytes());
                            body.extend_from_slice(&(-1i16).to_be_bytes());
                            body.extend_from_slice(&(-1i16).to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.push(0);
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                        }
                        2 => {
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&(-1i64).to_be_bytes());
                            let ts = i64::from_be_bytes(
                                req[req.len() - 8..].try_into().unwrap(),
                            );
                            let off = if ts == -2 { 0i64 } else { hwm };
                            body.extend_from_slice(&off.to_be_bytes());
                        }
                        1 => {
                            let cid_len = i16::from_be_bytes([req[8], req[9]]) as usize;
                            let mut off = 10 + cid_len + 29;
                            let tlen = i16::from_be_bytes([req[off], req[off + 1]]) as usize;
                            off += 2 + tlen + 12;
                            let req_fetch_off =
                                i64::from_be_bytes(req[off..off + 8].try_into().unwrap());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&1i32.to_be_bytes());
                            push_kstr(&mut body, "orders");
                            body.extend_from_slice(&1i32.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            body.extend_from_slice(&0i16.to_be_bytes());
                            body.extend_from_slice(&hwm.to_be_bytes());
                            body.extend_from_slice(&hwm.to_be_bytes());
                            body.extend_from_slice(&0i64.to_be_bytes());
                            body.extend_from_slice(&0i32.to_be_bytes());
                            if req_fetch_off == 0 {
                                push_kbytes(&mut body, &raw_batch);
                            } else {
                                push_kbytes(&mut body, &[]);
                            }
                        }
                        _ => break,
                    }
                    write_kafka_resp(&mut s, corr_id, &body);
                }
            }
        });
        (addr, stop, handle)
    }

    fn test_cfg(addr: SocketAddr, pk_columns: Vec<String>) -> KafkaSourceRuntimeConfig {
        KafkaSourceRuntimeConfig {
            cluster: KafkaClusterConfig {
                brokers: vec![addr.to_string()],
                client_id: "test-batch".into(),
                sasl: None,
                connect_timeout: Duration::from_secs(2),
                io_timeout: Duration::from_secs(2),
                tls: None,
            },
            topics: vec!["orders".into()],
            start_offset: KafkaStartOffset::Earliest,
            read_committed: false,
            pk_columns,
            fetch_max_bytes: 1_048_576,
            fetch_max_wait_ms: 20,
            metadata_refresh_interval: Duration::from_secs(60),
            pipeline_id: 7,
        }
    }

    type RawKafkaItem<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, i64);

    fn encode_batch_v2(items: &[RawKafkaItem<'_>]) -> Vec<u8> {
        encode_record_batch_v2(
            1000,
            items,
            &RecordBatchEncodeMeta {
                producer_id: -1,
                producer_epoch: -1,
                base_sequence: -1,
                is_transactional: false,
                compression: KafkaCompression::None,
            },
        )
        .unwrap()
    }

    struct AlwaysFailCodec;

    impl StreamFormatCodec for AlwaysFailCodec {
        fn name(&self) -> &'static str {
            "always_fail"
        }
        fn decode_batch(
            &self,
            _records: &[(&[u8], i64)],
            _target_schema: &SchemaRef,
            _pid: u32,
            _tid: u32,
            _eid: u64,
        ) -> Result<ChangelogBatch, ConnectorError> {
            Err(ConnectorError::Transport("injected decode failure".into()))
        }
        fn encode_batch(
            &self,
            _batch: &ChangelogBatch,
            _pks: &[String],
        ) -> Result<Vec<EncodedMessage>, ConnectorError> {
            Err(ConnectorError::InvalidInput("encode unsupported".into()))
        }
    }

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

    #[test]
    fn r9_sn_1_read_split_routes_tombstones_and_lowers_upsert_vs_append() {
        let items: Vec<RawKafkaItem<'_>> = vec![
            (Some(b"1"), Some(br#"{"id":1,"name":"alice"}"#), 1000),
            (Some(b"1"), None, 1001),
            (None, None, 1002),
            (Some(b"bad-int"), None, 1003),
            (Some(b"2"), Some(br#"{"id":2,"name":"bob"}"#), 1004),
        ];
        let (addr, stop, srv) = spawn_loopback_kafka(encode_batch_v2(&items), 5);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let mut bsrc = KafkaBatchSource::connect(
            test_cfg(addr, vec!["id".into()]),
            Arc::new(JsonlCodec),
            schema,
        )
        .unwrap();
        let table = bsrc.table_spec(&TableId::new("kafka", "orders")).unwrap();
        let (split, _) = bsrc.next_split(&table, None, 100).unwrap().unwrap();
        let batches: Vec<DeltaBatch> = bsrc
            .read_split(&table, &split)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(bsrc);
        srv.join().unwrap();

        assert_eq!(batches.len(), 3);

        // Batch 0: (1, "alice")
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
        assert_eq!(batches[0].dlq_count(), 0);
        assert_eq!(batches[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);
        assert_eq!(batches[0].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "alice");

        // Batch 1: valid keyed delete (id=1), unkeyed tombstone (DLQ), bad-int tombstone (DLQ)
        assert_eq!(batches[1].num_rows(), 3);
        assert_ne!(batches[1].envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
        assert_eq!(batches[1].dlq_count(), 2);
        assert!(batches[1].is_row_valid(0));
        assert_eq!(batches[1].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);
        assert_eq!(batches[1].z_weight(0), -1);
        assert!(!batches[1].is_row_valid(1));
        assert!(!batches[1].is_row_valid(2));
        let dlq_codes: Vec<(u32, DlqErrorCode)> = batches[1]
            .dlq_entries
            .iter()
            .map(|e| (e.row_offset, e.code))
            .collect();
        assert_eq!(
            dlq_codes,
            vec![(1, DlqErrorCode::MalformedPayload), (2, DlqErrorCode::MalformedPayload)]
        );

        // Batch 2: (2, "bob")
        assert_eq!(batches[2].num_rows(), 1);
        assert_eq!(batches[2].envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
        assert_eq!(batches[2].dlq_count(), 0);
        assert_eq!(batches[2].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2);
        assert_eq!(batches[2].payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "bob");

        // Pipe through ChangelogBatch::from_deltaring -> lower_epoch_batches_with_kinds
        let cbs: Vec<ChangelogBatch> = batches.into_iter().map(ChangelogBatch::from_deltaring).collect();
        let pairs: Vec<(&DeltaBatch, Option<&[u8]>)> = cbs
            .iter()
            .map(|cb| (&cb.batch, cb.row_kinds.as_ref().map(|rk| rk.as_ref())))
            .collect();
        let caps = SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: true,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: false,
            case_sensitive_identifiers: true,
        };
        let pks = vec!["id".to_string()];
        let lowered = lower_epoch_batches_with_kinds(&pairs, &pks, &WriteMode::Upsert, caps).unwrap();
        assert_eq!(lowered.path, Some(LoweringPath::VNodeCompaction));
        assert_eq!(lowered.ledger.dlq_bypassed_rows, 2);
        assert!(lowered.ledger.is_balanced());
        let up = lowered.upsert_batch.unwrap();
        assert_eq!(up.num_rows(), 1);
        assert_eq!(up.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 2);
        let del = lowered.delete_key_batch.unwrap();
        assert_eq!(del.num_rows(), 1);
        assert_eq!(del.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 1);

        let append_res = lower_epoch_batches_with_kinds(&pairs, &pks, &WriteMode::Append, caps);
        assert!(matches!(append_res, Err(ConnectorError::PreflightRejected(_))));
    }

    #[test]
    fn r9_sn_1_empty_pk_columns_routes_tombstone_to_dlq() {
        let items: Vec<RawKafkaItem<'_>> = vec![(Some(b"1"), None, 1000)];
        let (addr, stop, srv) = spawn_loopback_kafka(encode_batch_v2(&items), 1);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut bsrc = KafkaBatchSource::connect(
            test_cfg(addr, vec![]),
            Arc::new(JsonlCodec),
            schema,
        )
        .unwrap();
        let table = bsrc.table_spec(&TableId::new("kafka", "orders")).unwrap();
        let (split, _) = bsrc.next_split(&table, None, 100).unwrap().unwrap();
        let batches: Vec<DeltaBatch> = bsrc
            .read_split(&table, &split)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        stop.store(true, Ordering::Relaxed);
        drop(bsrc);
        srv.join().unwrap();

        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].envelope.flags & frame_flags::KEY_ONLY_DELETES, 0);
        assert_eq!(batches[0].dlq_count(), 1);
        assert!(!batches[0].is_row_valid(0));
        assert_eq!(batches[0].dlq_entries.len(), 1);
        assert_eq!(batches[0].dlq_entries[0].row_offset, 0);
        assert_eq!(batches[0].dlq_entries[0].code, DlqErrorCode::MalformedPayload);
    }

    #[test]
    fn r9_sn_1_epoch_counter_does_not_advance_on_mid_split_decode_error() {
        let items: Vec<RawKafkaItem<'_>> = vec![
            (Some(b"1"), None, 1000),
            (Some(b"2"), Some(br#"{"id":2}"#), 1001),
        ];
        let (addr, stop, srv) = spawn_loopback_kafka(encode_batch_v2(&items), 2);
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let mut bsrc = KafkaBatchSource::connect(
            test_cfg(addr, vec!["id".into()]),
            Arc::new(AlwaysFailCodec),
            schema,
        )
        .unwrap();
        let initial_epoch = bsrc.epoch_counter;
        let table = bsrc.table_spec(&TableId::new("kafka", "orders")).unwrap();
        let (split, _) = bsrc.next_split(&table, None, 100).unwrap().unwrap();
        assert!(matches!(
            bsrc.read_split(&table, &split),
            Err(ConnectorError::Transport(_))
        ));
        assert_eq!(bsrc.epoch_counter, initial_epoch);
        stop.store(true, Ordering::Relaxed);
        drop(bsrc);
        srv.join().unwrap();
    }
}
