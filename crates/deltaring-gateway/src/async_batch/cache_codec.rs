//! Deterministic, checksum-first, OOM-safe binary snapshot codec for [`L0DeterministicCache`].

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
    let version = read_u32_le(bytes, 4)?;
    if version != CACHE_WIRE_VERSION {
        return Err(corrupt(&format!(
            "L0 cache snapshot unsupported version {version}"
        )));
    }

    let payload_end = bytes.len() - CACHE_TRAILER_BYTES;
    let expected_checksum = read_u64_le(bytes, payload_end)?;
    let actual_checksum = deterministic_hash64(&bytes[..payload_end]);
    if actual_checksum != expected_checksum {
        return Err(corrupt("L0 cache snapshot checksum mismatch"));
    }

    let max_entries = usize::try_from(read_u64_le(bytes, 8)?)
        .map_err(|_| corrupt("L0 cache max_entries overflows usize"))?;
    let max_bytes = usize::try_from(read_u64_le(bytes, 16)?)
        .map_err(|_| corrupt("L0 cache max_bytes overflows usize"))?;
    let live_count = usize::try_from(read_u64_le(bytes, 24)?)
        .map_err(|_| corrupt("L0 cache live_count overflows usize"))?;

    let payload_len = payload_end - CACHE_HEADER_BYTES;
    if live_count > max_entries || live_count > payload_len / MIN_ENTRY_WIRE_BYTES {
        return Err(corrupt("L0 cache live_count exceeds bounds"));
    }

    let mut items = Vec::with_capacity(live_count);
    let mut cursor = CACHE_HEADER_BYTES;
    for _ in 0..live_count {
        let hdr = take_slice(bytes, &mut cursor, MIN_ENTRY_WIRE_BYTES, payload_end)?;
        let mut key_bytes = [0u8; 16];
        key_bytes.copy_from_slice(&hdr[..16]);
        let key = InputHash128::from_le_bytes(key_bytes);
        let tag = hdr[16];
        let value = decode_response(tag, bytes, &mut cursor, payload_end)?;
        items.push((key, value));
    }

    if cursor != payload_end {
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

fn take_slice<'a>(
    bytes: &'a [u8],
    cursor: &mut usize,
    len: usize,
    payload_end: usize,
) -> Result<&'a [u8], CoreError> {
    let end = cursor
        .checked_add(len)
        .ok_or_else(|| corrupt("L0 cache snapshot cursor overflow"))?;
    if end > payload_end {
        return Err(corrupt("L0 cache snapshot payload truncated"));
    }
    let slice = &bytes[*cursor..end];
    *cursor = end;
    Ok(slice)
}

fn read_u32_le(bytes: &[u8], offset: usize) -> Result<u32, CoreError> {
    let end = offset
        .checked_add(4)
        .ok_or_else(|| corrupt("offset overflow reading u32"))?;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("unexpected EOF reading u32"))?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64_le(bytes: &[u8], offset: usize) -> Result<u64, CoreError> {
    let end = offset
        .checked_add(8)
        .ok_or_else(|| corrupt("offset overflow reading u64"))?;
    let slice = bytes
        .get(offset..end)
        .ok_or_else(|| corrupt("unexpected EOF reading u64"))?;
    Ok(u64::from_le_bytes([
        slice[0], slice[1], slice[2], slice[3], slice[4], slice[5], slice[6], slice[7],
    ]))
}

fn decode_response(
    tag: u8,
    bytes: &[u8],
    cursor: &mut usize,
    payload_end: usize,
) -> Result<CachedResponse, CoreError> {
    match tag {
        TAG_NULL => Ok(CachedResponse::Null),
        TAG_FLOAT64 => {
            let raw = take_slice(bytes, cursor, 8, payload_end)?;
            let bits = u64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ]);
            Ok(CachedResponse::Float64(f64::from_bits(bits)))
        }
        TAG_INT64 => {
            let raw = take_slice(bytes, cursor, 8, payload_end)?;
            Ok(CachedResponse::Int64(i64::from_le_bytes([
                raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
            ])))
        }
        TAG_UTF8 => {
            let len_raw = take_slice(bytes, cursor, 4, payload_end)?;
            let len =
                u32::from_le_bytes([len_raw[0], len_raw[1], len_raw[2], len_raw[3]]) as usize;
            let payload = take_slice(bytes, cursor, len, payload_end)?;
            let s = std::str::from_utf8(payload)
                .map_err(|_| corrupt("L0 cache Utf8 payload is invalid UTF-8"))?
                .to_string();
            Ok(CachedResponse::Utf8(s))
        }
        TAG_BINARY => {
            let len_raw = take_slice(bytes, cursor, 4, payload_end)?;
            let len =
                u32::from_le_bytes([len_raw[0], len_raw[1], len_raw[2], len_raw[3]]) as usize;
            let payload = take_slice(bytes, cursor, len, payload_end)?;
            Ok(CachedResponse::Binary(payload.to_vec()))
        }
        other => Err(corrupt(&format!(
            "L0 cache unknown CachedResponse tag {other}"
        ))),
    }
}
