//! Pure Safe-Rust Apache Kafka `RecordBatch v2` Encoder & Decoder (`kafka::record_batch`).
//!
//! Uses hardware SSE4.2 CRC32C (`auth_crypto::crc32c`), scratch buffer reuse across records and
//! batches, zero-copy uncompressed decode, compression codecs (`None`, Xerial+raw `Snappy`, `LZ4`,
//! `Zstd`), control-batch skip, and exact KIP-98 `READ_COMMITTED` aborted-transaction filtering.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::io::{Cursor, Read, Write};

use deltaring_connector::{ConnectorError, KafkaCompressionSpec};

use crate::auth_crypto::crc32c;

use super::ingestor::KafkaRecord;
use super::wire_codec::{read_i16, read_i32, read_i64};

const XERIAL_SNAPPY_MAGIC: &[u8; 8] = b"\x82SNAPPY\0";
const MAX_DECOMPRESSED_BATCH_BYTES: u64 = 64 * 1024 * 1024;
const RECORD_BATCH_HEADER_BYTES: usize = 61;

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
        Self { producer_id: -1, producer_epoch: -1, base_sequence: -1, is_transactional: false, compression: KafkaCompression::None }
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct AbortedTxnRange { pub producer_id: i64, pub first_offset: i64 }

#[derive(Clone, Debug, Default)]
pub struct DecodedFetchPayload {
    pub records: Vec<KafkaRecord>,
    pub next_fetch_offset: Option<i64>,
    pub batch_too_large_bytes: Option<usize>,
}

pub type ProduceItem<'a> = (Option<&'a [u8]>, Option<&'a [u8]>, i64);

fn encode_records_into(
    base_ts: i64, items: &[ProduceItem<'_>], dst: &mut Vec<u8>, rec_scratch: &mut Vec<u8>,
) -> Result<i64, ConnectorError> {
    let mut max_ts = base_ts;
    for (idx, (key, val, ts)) in items.iter().enumerate() {
        max_ts = max_ts.max(*ts);
        let ts_delta = ts.checked_sub(base_ts)
            .ok_or_else(|| ConnectorError::InvalidInput("Kafka record timestamp delta overflows i64".into()))?;
        rec_scratch.clear();
        rec_scratch.push(0u8); // record attributes
        push_varint_signed(rec_scratch, ts_delta);
        push_varint_signed(rec_scratch, idx as i64);
        match key {
            Some(k) => { push_varint_signed(rec_scratch, k.len() as i64); rec_scratch.extend_from_slice(k); }
            None => push_varint_signed(rec_scratch, -1),
        }
        match val {
            Some(v) => { push_varint_signed(rec_scratch, v.len() as i64); rec_scratch.extend_from_slice(v); }
            None => push_varint_signed(rec_scratch, -1),
        }
        push_varint_signed(rec_scratch, 0); // headersCount
        push_varint_signed(dst, rec_scratch.len() as i64);
        dst.extend_from_slice(rec_scratch);
    }
    Ok(max_ts)
}

pub fn encode_record_batch_v2(
    base_ts: i64, items: &[ProduceItem<'_>], meta: &RecordBatchEncodeMeta,
) -> Result<Vec<u8>, ConnectorError> {
    if items.is_empty() {
        return Err(ConnectorError::InvalidInput("cannot encode empty Kafka RecordBatch v2".into()));
    }
    let est_payload: usize = items.iter()
        .map(|(k, v, _)| 16 + k.map_or(0, <[u8]>::len) + v.map_or(0, <[u8]>::len)).sum();
    let mut rec_scratch = Vec::with_capacity(128);
    let attrs: i16 = ((meta.compression as i16) & 0x07) | if meta.is_transactional { 0x10 } else { 0 };
    let mut out = Vec::with_capacity(RECORD_BATCH_HEADER_BYTES + est_payload);
    out.resize(RECORD_BATCH_HEADER_BYTES, 0);
    let max_ts = if meta.compression == KafkaCompression::None {
        encode_records_into(base_ts, items, &mut out, &mut rec_scratch)?
    } else {
        let mut records_raw = Vec::with_capacity(est_payload);
        let mt = encode_records_into(base_ts, items, &mut records_raw, &mut rec_scratch)?;
        compress_records_into(&records_raw, meta.compression, &mut out)?;
        mt
    };

    let batch_len = i32::try_from(out.len() - 12)
        .map_err(|_| ConnectorError::InvalidInput("RecordBatch exceeds 2 GiB".into()))?;
    out[0..8].copy_from_slice(&0i64.to_be_bytes()); // baseOffset
    out[8..12].copy_from_slice(&batch_len.to_be_bytes());
    out[12..16].copy_from_slice(&0i32.to_be_bytes()); // partitionLeaderEpoch
    out[16] = 2u8; // magic = 2
    out[21..23].copy_from_slice(&attrs.to_be_bytes());
    out[23..27].copy_from_slice(&((items.len() - 1) as i32).to_be_bytes());
    out[27..35].copy_from_slice(&base_ts.to_be_bytes());
    out[35..43].copy_from_slice(&max_ts.to_be_bytes());
    out[43..51].copy_from_slice(&meta.producer_id.to_be_bytes());
    out[51..53].copy_from_slice(&meta.producer_epoch.to_be_bytes());
    out[53..57].copy_from_slice(&meta.base_sequence.to_be_bytes());
    out[57..61].copy_from_slice(&(items.len() as i32).to_be_bytes());

    let checksum = crc32c(&out[21..]);
    out[17..21].copy_from_slice(&checksum.to_be_bytes());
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
    let mut decomp_scratch = Vec::new();
    let mut off = 0usize;
    let mut completed_batches = 0usize;

    while off + 12 <= raw.len() {
        let base_offset = read_i64(raw, &mut off)?;
        let batch_len_i32 = read_i32(raw, &mut off)?;
        if batch_len_i32 < 49 {
            return Err(ConnectorError::Protocol(format!("invalid RecordBatch v2 length {batch_len_i32}")));
        }
        let batch_len = batch_len_i32 as usize;
        if off.checked_add(batch_len).is_none_or(|e| e > raw.len()) {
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
        let actual_crc = crc32c(&raw[off..batch_end]);
        if actual_crc != expected_crc {
            return Err(ConnectorError::Protocol(format!(
                "Kafka RecordBatch CRC32C mismatch at {topic}[{partition}]@{base_offset}: expected {expected_crc:#010x}, got {actual_crc:#010x}"
            )));
        }

        let attrs = read_i16(raw, &mut off)?;
        let last_offset_delta = read_i32(raw, &mut off)?;
        if last_offset_delta < 0 {
            return Err(ConnectorError::Protocol("negative RecordBatch last_offset_delta".into()));
        }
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

        let slice = &raw[off..batch_end];
        off = batch_end;
        let records_payload: Cow<'_, [u8]> = if comp_code == 0 {
            Cow::Borrowed(slice)
        } else {
            decomp_scratch.clear();
            decompress_records_into(slice, comp_code, &mut decomp_scratch)?;
            Cow::Borrowed(&decomp_scratch)
        };

        if is_control {
            if read_committed && is_abort_control_marker(&records_payload) { active_aborted.remove(&producer_id); }
            continue;
        }
        if read_committed && is_transactional && active_aborted.contains(&producer_id) { continue; }

        let max_possible = records_payload.len() / 6;
        if (rec_count as usize) > max_possible {
            return Err(ConnectorError::Protocol(format!("Kafka RecordBatch claims {rec_count} records in {} bytes", records_payload.len())));
        }
        out.records.reserve(max_possible.min(rec_count as usize));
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
            let offset = base_offset.checked_add(off_delta)
                .ok_or_else(|| ConnectorError::Protocol(format!("Kafka record offset overflow at {topic}[{partition}]@{base_offset}")))?;
            let timestamp_ms = base_ts.checked_add(ts_delta)
                .ok_or_else(|| ConnectorError::Protocol(format!("Kafka record timestamp overflow at {topic}[{partition}]@{base_offset}")))?;
            out.records.push(KafkaRecord { topic: topic.to_string(), partition, offset, timestamp_ms, key, value });
        }
    }
    Ok(out)
}

fn is_abort_control_marker(records_payload: &[u8]) -> bool {
    let mut roff = 0usize;
    let Ok(rec_len) = read_varint_signed(records_payload, &mut roff) else { return false };
    if rec_len <= 0 || roff.checked_add(rec_len as usize).is_none_or(|e| e > records_payload.len()) { return false; }
    roff += 1;
    if read_varint_signed(records_payload, &mut roff).is_err() { return false; }
    if read_varint_signed(records_payload, &mut roff).is_err() { return false; }
    let Ok(klen) = read_varint_signed(records_payload, &mut roff) else { return false };
    if klen < 4 || roff.checked_add(4).is_none_or(|e| e > records_payload.len()) { return false; }
    i16::from_be_bytes([records_payload[roff + 2], records_payload[roff + 3]]) == 0
}

fn compress_records_into(raw: &[u8], codec: KafkaCompression, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    match codec {
        KafkaCompression::None => { out.extend_from_slice(raw); Ok(()) }
        KafkaCompression::Snappy => {
            out.extend_from_slice(XERIAL_SNAPPY_MAGIC);
            out.extend_from_slice(&1i32.to_be_bytes());
            out.extend_from_slice(&1i32.to_be_bytes());
            let mut enc = snap::raw::Encoder::new();
            let mut chunk_buf = Vec::new();
            for chunk in raw.chunks(32 * 1024) {
                let max_len = snap::raw::max_compress_len(chunk.len());
                chunk_buf.resize(max_len, 0);
                let n = enc.compress(chunk, &mut chunk_buf)
                    .map_err(|e| ConnectorError::Protocol(format!("Snappy compress failed: {e}")))?;
                out.extend_from_slice(&(n as u32).to_be_bytes());
                out.extend_from_slice(&chunk_buf[..n]);
            }
            Ok(())
        }
        KafkaCompression::Lz4 => {
            let mut enc = lz4_flex::frame::FrameEncoder::new(out);
            enc.write_all(raw).map_err(|e| ConnectorError::Protocol(format!("LZ4 compress failed: {e}")))?;
            enc.finish().map_err(|e| ConnectorError::Protocol(format!("LZ4 finish failed: {e}")))?;
            Ok(())
        }
        KafkaCompression::Zstd => {
            let comp = zstd::stream::encode_all(Cursor::new(raw), 3)
                .map_err(|e| ConnectorError::Protocol(format!("Zstd compress failed: {e}")))?;
            out.extend_from_slice(&comp);
            Ok(())
        }
    }
}

fn decompress_records_into(raw: &[u8], comp_code: u8, out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    match comp_code {
        0 => { out.extend_from_slice(raw); Ok(()) }
        1 => Err(ConnectorError::Protocol("Kafka GZIP (codec=1) is disabled in zero-zlib build; configure Snappy/LZ4/Zstd/None".into())),
        2 => decompress_snappy_into(raw, out),
        3 => {
            lz4_flex::frame::FrameDecoder::new(Cursor::new(raw))
                .take(MAX_DECOMPRESSED_BATCH_BYTES + 1)
                .read_to_end(out)
                .map_err(|e| ConnectorError::Protocol(format!("LZ4 decompress failed: {e}")))?;
            if (out.len() as u64) > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(ConnectorError::Protocol("LZ4 RecordBatch exceeds 64 MiB safety limit".into()));
            }
            Ok(())
        }
        4 => {
            zstd::stream::read::Decoder::new(Cursor::new(raw))
                .map_err(|e| ConnectorError::Protocol(format!("Zstd init failed: {e}")))?
                .take(MAX_DECOMPRESSED_BATCH_BYTES + 1)
                .read_to_end(out)
                .map_err(|e| ConnectorError::Protocol(format!("Zstd decompress failed: {e}")))?;
            if (out.len() as u64) > MAX_DECOMPRESSED_BATCH_BYTES {
                return Err(ConnectorError::Protocol("Zstd RecordBatch exceeds 64 MiB safety limit".into()));
            }
            Ok(())
        }
        other => Err(ConnectorError::Protocol(format!("unknown Kafka compression codec {other}"))),
    }
}

fn decompress_snappy_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), ConnectorError> {
    let mut dec = snap::raw::Decoder::new();
    let decode_chunk = |dec: &mut snap::raw::Decoder, chunk: &[u8], out: &mut Vec<u8>| -> Result<(), ConnectorError> {
        let dlen = snap::raw::decompress_len(chunk).map_err(|e| ConnectorError::Protocol(format!("Snappy len failed: {e}")))?;
        let total = out.len().checked_add(dlen)
            .filter(|&t| (t as u64) <= MAX_DECOMPRESSED_BATCH_BYTES)
            .ok_or_else(|| ConnectorError::Protocol("Snappy RecordBatch exceeds 64 MiB safety limit".into()))?;
        let start = out.len();
        out.resize(total, 0);
        let n = dec.decompress(chunk, &mut out[start..]).map_err(|e| ConnectorError::Protocol(format!("Snappy decompress failed: {e}")))?;
        out.truncate(start + n);
        Ok(())
    };
    if raw.len() >= 16 && &raw[..8] == XERIAL_SNAPPY_MAGIC {
        let mut pos = 16usize;
        while pos < raw.len() {
            if pos + 4 > raw.len() { return Err(ConnectorError::Protocol("truncated Xerial Snappy chunk length".into())); }
            let clen = u32::from_be_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]) as usize;
            pos += 4;
            if pos.checked_add(clen).is_none_or(|e| e > raw.len()) { return Err(ConnectorError::Protocol("truncated Xerial Snappy chunk payload".into())); }
            decode_chunk(&mut dec, &raw[pos..pos + clen], out)?;
            pos += clen;
        }
        Ok(())
    } else {
        decode_chunk(&mut dec, raw, out)
    }
}

#[inline]
fn push_varint_signed(out: &mut Vec<u8>, v: i64) {
    let mut zz = ((v << 1) ^ (v >> 63)) as u64;
    loop {
        let b = (zz & 0x7F) as u8;
        zz >>= 7;
        if zz != 0 { out.push(b | 0x80); } else { out.push(b); break; }
    }
}

#[inline]
fn read_varint_signed(buf: &[u8], off: &mut usize) -> Result<i64, ConnectorError> {
    let mut zz = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*off).ok_or_else(|| ConnectorError::Protocol("truncated varint".into()))?;
        *off += 1;
        if shift == 63 && b > 1 { return Err(ConnectorError::Protocol("varint overflow".into())); }
        zz |= u64::from(b & 0x7F) << shift;
        if (b & 0x80) == 0 { break; }
        shift += 7;
        if shift > 63 { return Err(ConnectorError::Protocol("varint overflow".into())); }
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
            let last = raw.len() - 1;
            raw[last] ^= 0x01;
            assert!(decode_record_batches_v2("orders", 2, &raw, true, &[]).is_err());
        }
    }

    #[test]
    fn crafted_huge_rec_count_returns_protocol_error_without_oom_reserve() {
        let items = vec![(Some(b"k".as_slice()), Some(b"v".as_slice()), 1000)];
        let mut raw = encode_record_batch_v2(1000, &items, &RecordBatchEncodeMeta::default()).unwrap();
        // Forge rec_count = i32::MAX at bytes 57..61 and recompute valid CRC32C at 17..21
        raw[57..61].copy_from_slice(&i32::MAX.to_be_bytes());
        let crc = crc32c(&raw[21..]);
        raw[17..21].copy_from_slice(&crc.to_be_bytes());
        let err = decode_record_batches_v2("orders", 0, &raw, false, &[]).expect_err("forged rec_count rejected");
        assert!(matches!(err, ConnectorError::Protocol(_)));
    }

    #[test]
    fn negative_last_offset_delta_and_10th_byte_varint_overflow_rejected() {
        let items = vec![(Some(b"k".as_slice()), Some(b"v".as_slice()), 1000)];
        let mut raw = encode_record_batch_v2(1000, &items, &RecordBatchEncodeMeta::default()).unwrap();
        raw[23..27].copy_from_slice(&(-5i32).to_be_bytes());
        let crc = crc32c(&raw[21..]);
        raw[17..21].copy_from_slice(&crc.to_be_bytes());
        let err = decode_record_batches_v2("orders", 0, &raw, false, &[]).expect_err("negative last_offset_delta");
        assert!(matches!(err, ConnectorError::Protocol(_)));

        let mut bad_10th = [0x80u8; 10];
        bad_10th[9] = 0x02;
        let mut off = 0usize;
        assert!(matches!(read_varint_signed(&bad_10th, &mut off), Err(ConnectorError::Protocol(_))));

        let mut cont_10th = [0x80u8; 10];
        cont_10th[9] = 0x80;
        let mut off2 = 0usize;
        assert!(matches!(read_varint_signed(&cont_10th, &mut off2), Err(ConnectorError::Protocol(_))));

        let mut encoded = Vec::new();
        push_varint_signed(&mut encoded, i64::MIN);
        let mut off3 = 0usize;
        assert_eq!(read_varint_signed(&encoded, &mut off3).unwrap(), i64::MIN);
    }
}
