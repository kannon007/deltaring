//! Pure Safe-Rust Apache Kafka `RecordBatch v2` Encoder & Decoder (`kafka::record_batch`).
//!
//! Supports CRC32C verification, compression codecs (`None`, Xerial+raw `Snappy`, `LZ4`, `Zstd`),
//! control-batch skip, exact KIP-98 `READ_COMMITTED` aborted-transaction filtering, and adaptive
//! partial-tail / oversize-batch detection.

use std::collections::{HashSet, VecDeque};
use std::io::{Cursor, Read, Write};

use deltaring_connector::{ConnectorError, KafkaCompressionSpec};

use crate::auth_crypto::crc32c;

use super::ingestor::KafkaRecord;
use super::wire_codec::{read_i16, read_i32, read_i64};

const XERIAL_SNAPPY_MAGIC: &[u8; 8] = b"\x82SNAPPY\0";
const MAX_DECOMPRESSED_BATCH_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum KafkaCompression {
    #[default]
    None = 0,
    Snappy = 2,
    Lz4 = 3,
    Zstd = 4,
}

impl From<KafkaCompressionSpec> for KafkaCompression {
    fn from(s: KafkaCompressionSpec) -> Self {
        match s {
            KafkaCompressionSpec::None => Self::None,
            KafkaCompressionSpec::Snappy => Self::Snappy,
            KafkaCompressionSpec::Lz4 => Self::Lz4,
            KafkaCompressionSpec::Zstd => Self::Zstd,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RecordBatchEncodeMeta {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub is_transactional: bool,
    pub compression: KafkaCompression,
}

impl Default for RecordBatchEncodeMeta {
    fn default() -> Self {
        Self {
            producer_id: -1,
            producer_epoch: -1,
            base_sequence: -1,
            is_transactional: false,
            compression: KafkaCompression::None,
        }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AbortedTxnRange {
    pub producer_id: i64,
    pub first_offset: i64,
}

#[derive(Clone, Debug, Default)]
pub struct DecodedFetchPayload {
    pub records: Vec<KafkaRecord>,
    pub next_fetch_offset: Option<i64>,
    pub batch_too_large_bytes: Option<usize>,
}

pub type ProduceItem<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, i64);

pub fn encode_record_batch_v2(
    base_ts: i64,
    items: &[ProduceItem<'_>],
    meta: &RecordBatchEncodeMeta,
) -> Result<Vec<u8>, ConnectorError> {
    if items.is_empty() {
        return Err(ConnectorError::InvalidInput("cannot encode empty Kafka RecordBatch v2".into()));
    }
    let mut records_raw = Vec::with_capacity(items.len() * 32);
    let mut max_ts = base_ts;
    for (idx, (key, val, ts)) in items.iter().enumerate() {
        max_ts = max_ts.max(*ts);
        let mut rec = Vec::with_capacity(32);
        rec.push(0u8); // record attributes
        push_varint_signed(&mut rec, *ts - base_ts);
        push_varint_signed(&mut rec, idx as i64);
        match key {
            Some(k) => { push_varint_signed(&mut rec, k.len() as i64); rec.extend_from_slice(k); }
            None => push_varint_signed(&mut rec, -1),
        }
        match val {
            Some(v) => { push_varint_signed(&mut rec, v.len() as i64); rec.extend_from_slice(v); }
            None => push_varint_signed(&mut rec, -1),
        }
        push_varint_signed(&mut rec, 0); // headersCount
        push_varint_signed(&mut records_raw, rec.len() as i64);
        records_raw.extend_from_slice(&rec);
    }

    let compressed = compress_records(&records_raw, meta.compression)?;
    let attrs: i16 = ((meta.compression as i16) & 0x07) | if meta.is_transactional { 0x10 } else { 0 };

    let mut crc_body = Vec::with_capacity(40 + compressed.len());
    crc_body.extend_from_slice(&attrs.to_be_bytes());
    crc_body.extend_from_slice(&((items.len() - 1) as i32).to_be_bytes());
    crc_body.extend_from_slice(&base_ts.to_be_bytes());
    crc_body.extend_from_slice(&max_ts.to_be_bytes());
    crc_body.extend_from_slice(&meta.producer_id.to_be_bytes());
    crc_body.extend_from_slice(&meta.producer_epoch.to_be_bytes());
    crc_body.extend_from_slice(&meta.base_sequence.to_be_bytes());
    crc_body.extend_from_slice(&(items.len() as i32).to_be_bytes());
    crc_body.extend_from_slice(&compressed);

    let checksum = crc32c(&crc_body);
    let batch_len = i32::try_from(4 + 1 + 4 + crc_body.len())
        .map_err(|_| ConnectorError::InvalidInput("RecordBatch exceeds 2 GiB".into()))?;
    let mut out = Vec::with_capacity(12 + batch_len as usize);
    out.extend_from_slice(&0i64.to_be_bytes()); // baseOffset
    out.extend_from_slice(&batch_len.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes()); // partitionLeaderEpoch
    out.push(2u8); // magic = 2
    out.extend_from_slice(&checksum.to_be_bytes());
    out.extend_from_slice(&crc_body);
    Ok(out)
}

pub fn decode_record_batches_v2(
    topic: &str,
    partition: i32,
    raw: &[u8],
    read_committed: bool,
    aborted_txns: &[AbortedTxnRange],
) -> Result<DecodedFetchPayload, ConnectorError> {
    let mut out = DecodedFetchPayload::default();
    let mut pending_aborted: Vec<AbortedTxnRange> = aborted_txns.to_vec();
    pending_aborted.sort_by_key(|a| a.first_offset);
    let mut pending_aborted: VecDeque<AbortedTxnRange> = pending_aborted.into();
    let mut active_aborted: HashSet<i64> = HashSet::new();
    let mut off = 0usize;
    let mut completed_batches = 0usize;

    while off + 12 <= raw.len() {
        let base_offset = read_i64(raw, &mut off)?;
        let batch_len_i32 = read_i32(raw, &mut off)?;
        if batch_len_i32 < 49 {
            return Err(ConnectorError::Protocol(format!("invalid RecordBatch v2 length {batch_len_i32}")));
        }
        let batch_len = batch_len_i32 as usize;
        if off + batch_len > raw.len() {
            if completed_batches == 0 {
                out.batch_too_large_bytes = Some(12 + batch_len);
            }
            break;
        }
        let batch_end = off + batch_len;
        let _leader_epoch = read_i32(raw, &mut off)?;
        let magic = raw[off];
        off += 1;
        if magic != 2 {
            return Err(ConnectorError::Protocol(format!("unsupported Kafka RecordBatch magic={magic} (expected 2)")));
        }
        let expected_crc = read_i32(raw, &mut off)? as u32;
        let crc_body = &raw[off..batch_end];
        let actual_crc = crc32c(crc_body);
        if actual_crc != expected_crc {
            return Err(ConnectorError::Protocol(format!(
                "Kafka RecordBatch CRC32C mismatch at {topic}[{partition}]@{base_offset}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }

        let attrs = read_i16(raw, &mut off)?;
        let last_offset_delta = read_i32(raw, &mut off)?;
        let base_ts = read_i64(raw, &mut off)?;
        let _max_ts = read_i64(raw, &mut off)?;
        let producer_id = read_i64(raw, &mut off)?;
        let _producer_epoch = read_i16(raw, &mut off)?;
        let _base_seq = read_i32(raw, &mut off)?;
        let rec_count = read_i32(raw, &mut off)?;
        if rec_count < 0 {
            return Err(ConnectorError::Protocol("negative RecordBatch record_count".into()));
        }
        let next_off = base_offset.saturating_add(i64::from(last_offset_delta)).saturating_add(1);
        out.next_fetch_offset = Some(out.next_fetch_offset.map_or(next_off, |cur| cur.max(next_off)));
        completed_batches += 1;

        let comp_code = (attrs & 0x07) as u8;
        let is_transactional = (attrs & 0x10) != 0;
        let is_control = (attrs & 0x20) != 0;

        if read_committed {
            while pending_aborted.front().is_some_and(|f| f.first_offset <= base_offset) {
                active_aborted.insert(pending_aborted.pop_front().expect("front").producer_id);
            }
        }

        let records_payload = decompress_records(&raw[off..batch_end], comp_code)?;
        off = batch_end;

        if is_control {
            if read_committed && is_abort_control_marker(&records_payload) { active_aborted.remove(&producer_id); }
            continue;
        }
        if read_committed && is_transactional && active_aborted.contains(&producer_id) { continue; }

        let mut roff = 0usize;
        for _ in 0..rec_count {
            let rec_len = read_varint_signed(&records_payload, &mut roff)?;
            if rec_len < 0 { return Err(ConnectorError::Protocol("negative Kafka record length".into())); }
            let rec_end = roff.checked_add(rec_len as usize).filter(|&e| e <= records_payload.len())
                .ok_or_else(|| ConnectorError::Protocol("truncated Kafka record".into()))?;
            if roff >= rec_end { return Err(ConnectorError::Protocol("empty Kafka record body".into())); }
            roff += 1; // record attributes
            let ts_delta = read_varint_signed(&records_payload, &mut roff)?;
            let off_delta = read_varint_signed(&records_payload, &mut roff)?;
            let key_len = read_varint_signed(&records_payload, &mut roff)?;
            let key = if key_len < 0 { None } else {
                let kend = roff.checked_add(key_len as usize).filter(|&e| e <= rec_end)
                    .ok_or_else(|| ConnectorError::Protocol("truncated Kafka record key".into()))?;
                let k = records_payload[roff..kend].to_vec();
                roff = kend;
                Some(k)
            };
            let val_len = read_varint_signed(&records_payload, &mut roff)?;
            let value = if val_len < 0 { None } else {
                let vend = roff.checked_add(val_len as usize).filter(|&e| e <= rec_end)
                    .ok_or_else(|| ConnectorError::Protocol("truncated Kafka record value".into()))?;
                Some(records_payload[roff..vend].to_vec())
            };
            roff = rec_end;
            out.records.push(KafkaRecord {
                topic: topic.to_string(), partition, offset: base_offset + off_delta,
                timestamp_ms: base_ts + ts_delta, key, value,
            });
        }
    }
    Ok(out)
}

fn is_abort_control_marker(records_payload: &[u8]) -> bool {
    let mut roff = 0usize;
    let Ok(rec_len) = read_varint_signed(records_payload, &mut roff) else { return false };
    if rec_len <= 0 || roff + (rec_len as usize) > records_payload.len() {
        return false;
    }
    roff += 1; // attrs
    if read_varint_signed(records_payload, &mut roff).is_err() { return false; }
    if read_varint_signed(records_payload, &mut roff).is_err() { return false; }
    let Ok(klen) = read_varint_signed(records_payload, &mut roff) else { return false };
    if klen < 4 || roff + 4 > records_payload.len() {
        return false;
    }
    let marker_type = i16::from_be_bytes([records_payload[roff + 2], records_payload[roff + 3]]);
    marker_type == 0 // 0 = ABORT, 1 = COMMIT
}

fn compress_records(raw: &[u8], codec: KafkaCompression) -> Result<Vec<u8>, ConnectorError> {
    match codec {
        KafkaCompression::None => Ok(raw.to_vec()),
        KafkaCompression::Snappy => {
            // Kafka Xerial Snappy framing: 8B magic + v1(i32) + compat1(i32) + [chunk_len(u32) + raw snappy]
            let mut out = Vec::with_capacity(16 + raw.len());
            out.extend_from_slice(XERIAL_SNAPPY_MAGIC);
            out.extend_from_slice(&1i32.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            let mut enc = snap::raw::Encoder::new();
            for chunk in raw.chunks(32 * 1024) {
                let comp = enc.compress_vec(chunk)
                    .map_err(|e| ConnectorError::Protocol(format!("Snappy compress failed: {e}")))?;
                out.extend_from_slice(&(comp.len() as u32).to_be_bytes());
                out.extend_from_slice(&comp);
            }
            Ok(out)
        }
        KafkaCompression::Lz4 => {
            let mut enc = lz4_flex::frame::FrameEncoder::new(Vec::new());
            enc.write_all(raw).map_err(|e| ConnectorError::Protocol(format!("LZ4 compress failed: {e}")))?;
            enc.finish().map_err(|e| ConnectorError::Protocol(format!("LZ4 finish failed: {e}")))
        }
        KafkaCompression::Zstd => zstd::stream::encode_all(Cursor::new(raw), 3)
            .map_err(|e| ConnectorError::Protocol(format!("Zstd compress failed: {e}"))),
    }
}

fn decompress_records(raw: &[u8], comp_code: u8) -> Result<Vec<u8>, ConnectorError> {
    match comp_code {
        0 => Ok(raw.to_vec()),
        1 => Err(ConnectorError::Protocol(
            "Kafka GZIP (codec=1) is disabled in zero-zlib build; configure Snappy/LZ4/Zstd/None".into(),
        )),
        2 => decompress_snappy(raw),
        3 => {
            let mut dec = lz4_flex::frame::FrameDecoder::new(Cursor::new(raw)).take(MAX_DECOMPRESSED_BATCH_BYTES + 1);
            let mut out = Vec::new();
            dec.read_to_end(&mut out).map_err(|e| ConnectorError::Protocol(format!("LZ4 decompress failed: {e}")))?;
            if (out.len() as u64) > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(ConnectorError::Protocol("LZ4 RecordBatch exceeds 64 MiB safety limit".into()));
            }
            Ok(out)
        }
        4 => {
            let dec = zstd::stream::read::Decoder::new(Cursor::new(raw))
                .map_err(|e| ConnectorError::Protocol(format!("Zstd init failed: {e}")))?;
            let mut out = Vec::new();
            dec.take(MAX_DECOMPRESSED_BATCH_BYTES + 1)
                .read_to_end(&mut out)
                .map_err(|e| ConnectorError::Protocol(format!("Zstd decompress failed: {e}")))?;
            if (out.len() as u64) > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(ConnectorError::Protocol("Zstd RecordBatch exceeds 64 MiB safety limit".into()));
            }
            Ok(out)
        }
        other => Err(ConnectorError::Protocol(format!("unknown Kafka compression codec {other}"))),
    }
}

fn decompress_snappy(raw: &[u8]) -> Result<Vec<u8>, ConnectorError> {
    let mut dec = snap::raw::Decoder::new();
    if raw.len() >= 16 && &raw[..8] == XERIAL_SNAPPY_MAGIC {
        let mut pos = 16usize;
        let mut out = Vec::new();
        while pos < raw.len() {
            if pos + 4 > raw.len() {
                return Err(ConnectorError::Protocol("truncated Xerial Snappy chunk length".into()));
            }
            let clen = u32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
            pos += 4;
            if pos + clen > raw.len() {
                return Err(ConnectorError::Protocol("truncated Xerial Snappy chunk payload".into()));
            }
            let chunk = dec.decompress_vec(&raw[pos..pos + clen])
                .map_err(|e| ConnectorError::Protocol(format!("Xerial Snappy chunk failed: {e}")))?;
            pos += clen;
            if (out.len() + chunk.len()) as u64 > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(ConnectorError::Protocol("Snappy RecordBatch exceeds 64 MiB safety limit".into()));
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    } else {
        dec.decompress_vec(raw).map_err(|e| ConnectorError::Protocol(format!("raw Snappy decompress failed: {e}")))
    }
}

fn push_varint_signed(out: &mut Vec<u8>, v: i64) {
    let mut zz = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let b = (zz & 0x7F) as u8;
        zz >>= 7;
        if zz != 0 {
            out.push(b | 0x80);
        } else {
            out.push(b);
            break;
        }
    }
}

fn read_varint_signed(buf: &[u8], off: &mut usize) -> Result<i64, ConnectorError> {
    let mut zz = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*off).ok_or_else(|| ConnectorError::Protocol("truncated varint".into()))?;
        *off += 1;
        zz |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            return Err(ConnectorError::Protocol("varint overflow".into()));
        }
    }
    Ok(((zz >> 1) as i64) ^ -((zz & 1) as i64))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_batch_v2_roundtrips_all_compression_codecs_and_detects_corruption() {
        let items = vec![
            (Some(b"k1".as_slice()), Some(b"hello kafka world hello kafka world".as_slice()), 1000),
            (None, Some(b"second payload 1234567890".as_slice()), 1005),
        ];
        for codec in [
            KafkaCompression::None,
            KafkaCompression::Snappy,
            KafkaCompression::Lz4,
            KafkaCompression::Zstd,
        ] {
            let meta = RecordBatchEncodeMeta { compression: codec, ..Default::default() };
            let mut raw = encode_record_batch_v2(1000, &items, &meta).expect("encode");
            let dec = decode_record_batches_v2("orders", 2, &raw, true, &[]).expect("decode");
            assert_eq!(dec.records.len(), 2);
            assert_eq!(dec.next_fetch_offset, Some(2));
            assert_eq!(dec.records[0].key.as_deref(), Some(b"k1".as_slice()));
            assert_eq!(dec.records[1].value.as_deref(), Some(b"second payload 1234567890".as_slice()));
            // Flip 1 bit -> CRC32C rejection
            let last = raw.len() - 1;
            raw[last] ^= 0x01;
            assert!(decode_record_batches_v2("orders", 2, &raw, true, &[]).is_err());
        }
    }
}
