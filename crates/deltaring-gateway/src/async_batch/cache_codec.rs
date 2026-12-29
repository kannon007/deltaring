//! Deterministic, checksum-first, OOM-safe binary snapshot codec for [`L0DeterministicCache`].

use bytes::Buf;
use deltaring_core::{deterministic_hash64, CoreError};

use crate::async_batch::cache::{CachedResponse, InputHash128};

const CACHE_WIRE_MAGIC: &[u8; 4] = b"DAL0";
const CACHE_WIRE_VERSION: u32 = 1;
const CACHE_HEADER_BYTES: usize = 32; // magic(4) + ver(4) + max_entries(8) + max_bytes(8) + count(8)
const CACHE_TRAILER_BYTES: usize = 8; // deterministic_hash64 checksum(8)
const MIN_ENTRY_WIRE_BYTES: usize = 17; // key(16) + tag(1)

const TAG_NULL: u8 = 0;
const TAG_FLOAT64: u8 = 1;
const TAG_INT64: u8 = 2;
const TAG_UTF8: u8 = 3;
const TAG_BINARY: u8 = 4;

pub(crate) struct DecodedCacheSnapshot {
    pub max_entries: usize,
    pub max_bytes: usize,
    pub items: Vec<(InputHash128, CachedResponse)>,
}

/// Serializes live entries (already ordered in FIFO sequence) with a trailing `deterministic_hash64`.
pub(crate) fn encode_snapshot<'a>(
    max_entries: usize,
    max_bytes: usize,
    used_bytes_hint: usize,
    live_count: usize,
    entries: impl Iterator<Item = (InputHash128, &'a CachedResponse)>,
) -> Vec<u8> {
    let cap = CACHE_HEADER_BYTES
        .saturating_add(used_bytes_hint)
        .saturating_add(CACHE_TRAILER_BYTES);
    let mut buf = Vec::with_capacity(cap);
    buf.extend_from_slice(CACHE_WIRE_MAGIC);
    buf.extend_from_slice(&CACHE_WIRE_VERSION.to_le_bytes());
    buf.extend_from_slice(&(max_entries as u64).to_le_bytes());
    buf.extend_from_slice(&(max_bytes as u64).to_le_bytes());
    buf.extend_from_slice(&(live_count as u64).to_le_bytes());

    for (key, value) in entries {
        buf.extend_from_slice(&key.to_le_bytes());
        match value {
            CachedResponse::Null => buf.push(TAG_NULL),
            CachedResponse::Float64(v) => {
                buf.push(TAG_FLOAT64);
                buf.extend_from_slice(&v.to_bits().to_le_bytes());
            }
            CachedResponse::Int64(v) => {
                buf.push(TAG_INT64);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            CachedResponse::Utf8(s) => {
                let len = u32::try_from(s.len())
                    .expect("L0 cache enforces Utf8 payload len <= u32::MAX");
                buf.push(TAG_UTF8);
                buf.extend_from_slice(&len.to_le_bytes());
                buf.extend_from_slice(s.as_bytes());
            }
            CachedResponse::Binary(b) => {
                let len = u32::try_from(b.len())
                    .expect("L0 cache enforces Binary payload len <= u32::MAX");
                buf.push(TAG_BINARY);
                buf.extend_from_slice(&len.to_le_bytes());
                buf.extend_from_slice(b);
            }
        }
    }

    let checksum = deterministic_hash64(&buf);
    buf.extend_from_slice(&checksum.to_le_bytes());
    buf
}

/// Checksum-first, OOM-safe decoder for [`encode_snapshot`].
pub(crate) fn decode_snapshot(bytes: &[u8]) -> Result<DecodedCacheSnapshot, CoreError> {
    let min_len = CACHE_HEADER_BYTES + CACHE_TRAILER_BYTES;
    if bytes.len() < min_len {
        return Err(corrupt("L0 cache snapshot truncated below header+checksum"));
    }
    if &bytes[..4] != CACHE_WIRE_MAGIC {
        return Err(corrupt("L0 cache snapshot has invalid magic header"));
    }
    let mut ver_bytes = &bytes[4..8];
    let version = ver_bytes.get_u32_le();
    if version != CACHE_WIRE_VERSION {
        return Err(corrupt(&format!(
            "L0 cache snapshot unsupported version {version}"
        )));
    }

    let payload_end = bytes.len() - CACHE_TRAILER_BYTES;
    let mut trailer = &bytes[payload_end..];
    let expected_checksum = trailer.get_u64_le();
    let actual_checksum = deterministic_hash64(&bytes[..payload_end]);
    if actual_checksum != expected_checksum {
        return Err(corrupt("L0 cache snapshot checksum mismatch"));
    }

    let mut hdr = &bytes[8..CACHE_HEADER_BYTES];
    let max_entries = usize::try_from(hdr.get_u64_le())
        .map_err(|_| corrupt("L0 cache max_entries overflows usize"))?;
    let max_bytes = usize::try_from(hdr.get_u64_le())
        .map_err(|_| corrupt("L0 cache max_bytes overflows usize"))?;
    let live_count = usize::try_from(hdr.get_u64_le())
        .map_err(|_| corrupt("L0 cache live_count overflows usize"))?;

    let mut cur = &bytes[CACHE_HEADER_BYTES..payload_end];
    let payload_len = cur.remaining();
    if live_count > max_entries || live_count > payload_len / MIN_ENTRY_WIRE_BYTES {
        return Err(corrupt("L0 cache live_count exceeds bounds"));
    }

    let mut items = Vec::with_capacity(live_count);
    for _ in 0..live_count {
        let entry_hdr = take_bytes(&mut cur, MIN_ENTRY_WIRE_BYTES)?;
        let key = InputHash128::from_le_bytes(
            entry_hdr[..16].try_into().expect("16-byte key slice"),
        );
        let tag = entry_hdr[16];
        let value = decode_response(tag, &mut cur)?;
        items.push((key, value));
    }

    if cur.has_remaining() {
        return Err(corrupt("L0 cache snapshot has trailing unconsumed bytes"));
    }

    Ok(DecodedCacheSnapshot {
        max_entries,
        max_bytes,
        items,
    })
}

pub(crate) fn corrupt(msg: &str) -> CoreError {
    CoreError::StateStore(msg.to_string())
}

fn take_bytes<'a>(cur: &mut &'a [u8], len: usize) -> Result<&'a [u8], CoreError> {
    if cur.remaining() < len {
        return Err(corrupt("L0 cache snapshot payload truncated"));
    }
    let (head, tail) = cur.split_at(len);
    *cur = tail;
    Ok(head)
}

fn decode_response(tag: u8, cur: &mut &[u8]) -> Result<CachedResponse, CoreError> {
    match tag {
        TAG_NULL => Ok(CachedResponse::Null),
        TAG_FLOAT64 => {
            let mut raw = take_bytes(cur, 8)?;
            Ok(CachedResponse::Float64(f64::from_bits(raw.get_u64_le())))
        }
        TAG_INT64 => {
            let mut raw = take_bytes(cur, 8)?;
            Ok(CachedResponse::Int64(raw.get_i64_le()))
        }
        TAG_UTF8 => {
            let mut len_raw = take_bytes(cur, 4)?;
            let len = len_raw.get_u32_le() as usize;
            let payload = take_bytes(cur, len)?;
            let s = std::str::from_utf8(payload)
                .map_err(|_| corrupt("L0 cache Utf8 payload is invalid UTF-8"))?
                .to_string();
            Ok(CachedResponse::Utf8(s))
        }
        TAG_BINARY => {
            let mut len_raw = take_bytes(cur, 4)?;
            let len = len_raw.get_u32_le() as usize;
            let payload = take_bytes(cur, len)?;
            Ok(CachedResponse::Binary(payload.to_vec()))
        }
        other => Err(corrupt(&format!(
            "L0 cache unknown CachedResponse tag {other}"
        ))),
    }
}
