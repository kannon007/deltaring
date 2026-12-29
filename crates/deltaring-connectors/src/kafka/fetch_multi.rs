//! Leader-Grouped Multi-Partition Kafka `Fetch v10` & Tombstone Decoding (`kafka::fetch_multi`).
//!
//! Batches all partitions led by the same broker into a single `Fetch v10` RPC per round
//! (eliminating $O(N \cdot \text{max\_wait})$ serial polling) and translates Kafka tombstones
//! (`value == None`) into `KEY_ONLY_DELETES` (`z_weight = -1, RowKind::Delete`) or 1-bit DLQ
//! (`DlqErrorCode::MalformedPayload`) without silently dropping records.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::thread;
use std::time::Duration;

use arrow_schema::SchemaRef;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use deltaring_core::{frame_flags, DlqErrorCode};

use crate::formats::columnar::{ColumnBuilder, RowBatchBuilder};
use crate::formats::json_scan::{scan_flat_object, JsonToken};

use super::cluster::KafkaClusterClient;
use super::ingestor::KafkaRecord;
use super::record_batch::{decode_record_batches_v2, AbortedTxnRange, DecodedFetchPayload};
use super::wire_proto::{
    bounded_wire_count, read_i16, read_i32, read_i64, read_kbytes, read_kstr, try_push_kstr,
    KafkaBrokerConn, PartitionFetchResponse,
};
use super::wire_txn::is_retriable_kafka_error;

const MAX_MULTI_FETCH_BYTES: i32 = 64 * 1024 * 1024;

type TopicFetchParts<'a> = (&'a str, Vec<(i32, i64, i32)>);
pub(crate) type MultiFetchDecoded = (String, i32, PartitionFetchResponse, DecodedFetchPayload);

/// Sends a single multi-topic, multi-partition `Fetch v10` RPC to one Kafka broker connection,
/// preserving the caller's rotated partition ordering to prevent starvation under `max_bytes`.
pub(crate) fn fetch_v10_multi(
    conn: &mut KafkaBrokerConn,
    requests: &[(String, i32, i64, i32)],
    max_wait_ms: i32,
    total_max_bytes: i32,
    read_committed: bool,
) -> Result<Vec<(String, i32, PartitionFetchResponse)>, ConnectorError> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    // Preserve caller order across topics & partitions (rotated by rr_cursor for fairness).
    let mut topic_groups: Vec<TopicFetchParts<'_>> = Vec::new();
    let mut topic_idx: HashMap<&str, usize> = HashMap::new();
    for (topic, part, fetch_off, part_max_bytes) in requests {
        if let Some(&ti) = topic_idx.get(topic.as_str()) {
            topic_groups[ti].1.push((*part, *fetch_off, *part_max_bytes));
        } else {
            let ti = topic_groups.len();
            topic_idx.insert(topic.as_str(), ti);
            topic_groups.push((topic.as_str(), vec![(*part, *fetch_off, *part_max_bytes)]));
        }
    }

    let mut req = Vec::with_capacity(64 + requests.len() * 40);
    req.extend_from_slice(&(-1i32).to_be_bytes()); // replica_id
    req.extend_from_slice(&max_wait_ms.to_be_bytes());
    req.extend_from_slice(&1i32.to_be_bytes()); // min_bytes
    req.extend_from_slice(&total_max_bytes.max(1024).to_be_bytes());
    req.push(u8::from(read_committed)); // isolation_level
    req.extend_from_slice(&0i32.to_be_bytes()); // session_id = 0
    req.extend_from_slice(&(-1i32).to_be_bytes()); // session_epoch = -1
    req.extend_from_slice(&(topic_groups.len() as i32).to_be_bytes());
    for (topic, parts) in &topic_groups {
        try_push_kstr(&mut req, topic)?;
        req.extend_from_slice(&(parts.len() as i32).to_be_bytes());
        for &(pid, fetch_off, part_max_bytes) in parts {
            req.extend_from_slice(&pid.to_be_bytes());
            req.extend_from_slice(&(-1i32).to_be_bytes()); // current_leader_epoch = -1
            req.extend_from_slice(&fetch_off.to_be_bytes());
            req.extend_from_slice(&(-1i64).to_be_bytes()); // log_start_offset = -1
            req.extend_from_slice(&part_max_bytes.max(1024).to_be_bytes());
        }
    }
    req.extend_from_slice(&0i32.to_be_bytes()); // forgotten_topics_data = []

    let resp = conn.send_and_recv(1, 10, &req)?;
    let mut off = 0usize;
    let _throttle = read_i32(&resp, &mut off)?;
    let top_err = read_i16(&resp, &mut off)?;
    let _session_id = read_i32(&resp, &mut off)?;
    if top_err != 0 {
        return Err(ConnectorError::Protocol(format!(
            "Kafka Fetch v10 top-level error_code={top_err}"
        )));
    }
    let tcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 6)?;
    let mut out = Vec::with_capacity(requests.len());
    for _ in 0..tcnt {
        let tname = read_kstr(&resp, &mut off)?;
        let pcnt = bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 38)?;
        for _ in 0..pcnt {
            let pid = read_i32(&resp, &mut off)?;
            let error_code = read_i16(&resp, &mut off)?;
            let high_watermark = read_i64(&resp, &mut off)?;
            let last_stable_offset = read_i64(&resp, &mut off)?;
            let _log_start_offset = read_i64(&resp, &mut off)?;
            let aborted_cnt =
                bounded_wire_count(read_i32(&resp, &mut off)?, resp.len().saturating_sub(off), 16)?;
            let mut aborted_txns = Vec::with_capacity(aborted_cnt.min(4096));
            for _ in 0..aborted_cnt {
                let producer_id = read_i64(&resp, &mut off)?;
                let first_offset = read_i64(&resp, &mut off)?;
                aborted_txns.push(AbortedTxnRange { producer_id, first_offset });
            }
            let record_bytes = read_kbytes(&resp, &mut off)?;
            out.push((
                tname.clone(),
                pid,
                PartitionFetchResponse {
                    error_code,
                    high_watermark,
                    last_stable_offset,
                    aborted_txns,
                    record_bytes,
                },
            ));
        }
    }
    Ok(out)
}

/// Groups `(topic, partition, fetch_offset)` targets by leader broker so each broker receives
/// at most ONE `Fetch v10` RPC per round, with automatic leader-move / I/O retry and adaptive
/// per-partition `max_bytes` fallback for oversized batches.
pub(crate) fn fetch_partitions_multi_decoded(
    cluster: &mut KafkaClusterClient,
    targets: &[(String, i32, i64)],
    per_part_max_bytes: i32,
    max_wait_ms: i32,
    read_committed: bool,
) -> Result<Vec<MultiFetchDecoded>, ConnectorError> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    let part_cap = per_part_max_bytes.max(1024);
    let mut results = Vec::with_capacity(targets.len());
    let mut pending: Vec<(String, i32, i64, i32)> = targets
        .iter()
        .map(|(t, p, o)| (t.clone(), *p, *o, part_cap))
        .collect();

    for attempt in 0..4 {
        let mut by_leader: BTreeMap<i32, Vec<(String, i32, i64, i32)>> = BTreeMap::new();
        for (topic, part, fetch_off, max_b) in &pending {
            let lid = cluster.leader_id_for(topic, *part)?;
            by_leader
                .entry(lid)
                .or_default()
                .push((topic.clone(), *part, *fetch_off, *max_b));
        }

        let mut retry_targets: Vec<(String, i32, i64, i32)> = Vec::new();
        let mut refresh_topics: Vec<String> = Vec::new();

        for (lid, items) in by_leader {
            let total_bytes = items
                .iter()
                .fold(0i64, |acc, &(_, _, _, b)| acc.saturating_add(i64::from(b)))
                .min(i64::from(MAX_MULTI_FETCH_BYTES)) as i32;
            let res = match cluster.ensure_broker_conn(lid) {
                Ok(conn) => fetch_v10_multi(conn, &items, max_wait_ms, total_bytes, read_committed),
                Err(e) => Err(e),
            };
            match res {
                Ok(resps) => {
                    let req_meta: HashMap<(&str, i32), (i64, i32)> = items
                        .iter()
                        .map(|(t, p, o, b)| ((t.as_str(), *p), (*o, *b)))
                        .collect();
                    for (tname, pid, resp) in resps {
                        let (req_off, cur_cap) =
                            req_meta.get(&(tname.as_str(), pid)).copied().unwrap_or((0, part_cap));
                        if resp.error_code == 0 {
                            let dec = decode_record_batches_v2(
                                &tname,
                                pid,
                                &resp.record_bytes,
                                read_committed,
                                &resp.aborted_txns,
                            )?;
                            if let Some(needed) = dec.batch_too_large_bytes {
                                let bumped = (needed.saturating_add(64 * 1024) as i32)
                                    .max(cur_cap.saturating_mul(2))
                                    .min(MAX_MULTI_FETCH_BYTES);
                                if bumped > cur_cap && attempt < 3 {
                                    retry_targets.push((tname, pid, req_off, bumped));
                                    continue;
                                }
                                return Err(ConnectorError::Protocol(format!(
                                    "Kafka batch at {tname}[{pid}]@{req_off} ({needed} B) exceeds max fetch cap"
                                )));
                            }
                            results.push((tname, pid, resp, dec));
                        } else if is_retriable_kafka_error(resp.error_code) && attempt < 3 {
                            cluster.conns.remove(&lid);
                            if !refresh_topics.contains(&tname) {
                                refresh_topics.push(tname.clone());
                            }
                            retry_targets.push((tname, pid, req_off, cur_cap));
                        } else {
                            if is_retriable_kafka_error(resp.error_code) {
                                cluster.conns.remove(&lid);
                            }
                            return Err(ConnectorError::Protocol(format!(
                                "Kafka Fetch {tname}[{pid}]@{req_off} error_code={}",
                                resp.error_code
                            )));
                        }
                    }
                }
                Err(_) if attempt < 3 => {
                    cluster.conns.remove(&lid);
                    for (t, p, o, b) in items {
                        if !refresh_topics.contains(&t) {
                            refresh_topics.push(t.clone());
                        }
                        retry_targets.push((t, p, o, b));
                    }
                }
                Err(e) => {
                    cluster.conns.remove(&lid);
                    return Err(e);
                }
            }
        }

        if retry_targets.is_empty() {
            return Ok(results);
        }
        if !refresh_topics.is_empty() {
            let _ = cluster.refresh_metadata(Some(&refresh_topics));
            thread::sleep(Duration::from_millis(100 * (attempt as u64 + 1)));
        }
        pending = retry_targets;
    }

    Err(ConnectorError::Transport("Kafka multi-partition Fetch retries exhausted".into()))
}

/// Converts a contiguous run of Kafka tombstone records (`value == None`) into a `ChangelogBatch`:
/// - Valid key matching `pk_columns` -> `KEY_ONLY_DELETES`, `z_weight = -1`, `RowKind::Delete`
/// - Missing/unparseable key or missing PK definition -> 1-bit `dlq_mask` (`MalformedPayload`).
pub(crate) fn decode_tombstone_run(
    recs: &[&KafkaRecord],
    target_schema: &SchemaRef,
    pk_columns: &[String],
    pid: u32,
    tid: u32,
    eid: u64,
) -> Result<ChangelogBatch, ConnectorError> {
    let pk_indices: Option<Vec<(usize, &str)>> = if pk_columns.is_empty() {
        None
    } else {
        pk_columns
            .iter()
            .map(|pk| target_schema.index_of(pk).ok().map(|ci| (ci, pk.as_str())))
            .collect()
    };

    let mut builder = RowBatchBuilder::new(target_schema, recs.len())?;
    let mut z_weights = Vec::with_capacity(recs.len());
    let mut row_kinds = Vec::with_capacity(recs.len());
    let mut max_ts = 0i64;
    let mut any_valid_delete = false;

    for rec in recs {
        max_ts = max_ts.max(rec.timestamp_ms);
        let (Some(pks), Some(key_bytes)) = (&pk_indices, rec.key.as_deref()) else {
            builder.push_null_row(Some(DlqErrorCode::MalformedPayload));
            z_weights.push(1);
            row_kinds.push(RowKind::Insert as u8);
            continue;
        };
        let row_idx = builder.rows;
        let expected = row_idx + 1;
        let ok = decode_key_into_pk_cols(key_bytes, pks, &mut builder, expected);
        for c in &mut builder.cols {
            while c.len() < expected {
                c.append_null();
            }
        }
        builder.rows = expected;
        if ok {
            z_weights.push(-1);
            row_kinds.push(RowKind::Delete as u8);
            any_valid_delete = true;
        } else {
            builder.dlq_indices.push((row_idx, DlqErrorCode::MalformedPayload));
            z_weights.push(1);
            row_kinds.push(RowKind::Insert as u8);
        }
    }

    let mut cb = builder.finish(pid, tid, eid, max_ts, Some(z_weights), Some(row_kinds))?;
    if any_valid_delete {
        cb.batch.envelope.flags |= frame_flags::KEY_ONLY_DELETES;
    }
    Ok(cb)
}

fn decode_key_into_pk_cols(
    key_bytes: &[u8],
    pks: &[(usize, &str)],
    builder: &mut RowBatchBuilder,
    expected: usize,
) -> bool {
    if pks.len() == 1 && matches!(builder.cols[pks[0].0], ColumnBuilder::BinaryView(_)) {
        return !key_bytes.is_empty() && builder.cols[pks[0].0].append_bytes(key_bytes);
    }
    let Ok(key_str) = std::str::from_utf8(key_bytes) else {
        return false;
    };
    let trimmed = key_str.trim();
    if trimmed.starts_with('{') {
        let mut parsed: Vec<Option<String>> = vec![None; pks.len()];
        let mut json_valid = true;
        let scan_ok = scan_flat_object(trimmed, &mut |k, tok| {
            if let Some(pos) = pks.iter().position(|&(_, name)| name == k) {
                match tok {
                    JsonToken::Null => json_valid = false,
                    JsonToken::Bool(v) => parsed[pos] = Some(if v { "true" } else { "false" }.into()),
                    JsonToken::Number(n) => parsed[pos] = Some(n.to_string()),
                    JsonToken::String(s) => parsed[pos] = Some(s.into_owned()),
                    JsonToken::RawJson(_) => json_valid = false,
                }
            }
        })
        .is_ok();
        if scan_ok && json_valid && parsed.iter().all(Option::is_some) {
            let mut ok = true;
            for ((ci, _), val) in pks.iter().zip(parsed) {
                if builder.cols[*ci].len() < expected
                    && !builder.cols[*ci].append_str(val.as_deref().unwrap_or(""))
                {
                    ok = false;
                }
            }
            return ok;
        }
    }
    let parts: Vec<&str> = key_str.split('\x1f').collect();
    if parts.len() != pks.len() {
        return false;
    }
    let mut ok = true;
    for ((ci, _), part) in pks.iter().zip(parts) {
        if part.is_empty() && !matches!(builder.cols[*ci], ColumnBuilder::Utf8View(_)) {
            ok = false;
            continue;
        }
        if builder.cols[*ci].len() < expected && !builder.cols[*ci].append_str(part) {
            ok = false;
        }
    }
    ok
}
