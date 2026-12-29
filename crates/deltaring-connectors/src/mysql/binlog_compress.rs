//! Streaming Zstd Decompressor for MySQL 8.0 `Transaction_payload_event` (`type = 40`).
//!
//! Decodes one inner binlog v4 event at a time from a lazy `zstd::stream::read::Decoder` with
//! bounded RAM (`64 MiB` per inner event, `512 MiB` cumulative bomb cap), never buffering a
//! multi-GB decompressed transaction in memory.

use std::io::{BufReader, Cursor, ErrorKind, Read};

use super::auth_codec::read_lenenc_int;
use super::wire::MysqlError;

const OTW_HEADER_END_MARK: u64 = 0;
const OTW_PAYLOAD_SIZE_FIELD: u64 = 1;
const OTW_COMPRESSION_TYPE_FIELD: u64 = 2;
const OTW_UNCOMPRESSED_SIZE_FIELD: u64 = 3;

const COMP_TYPE_ZSTD: u64 = 0;
const COMP_TYPE_NONE: u64 = 255;

const MAX_SINGLE_INNER_EVENT_BYTES: usize = 64 * 1024 * 1024;
const MAX_CUMULATIVE_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

enum InnerReader {
    Zstd(Box<zstd::stream::read::Decoder<'static, BufReader<Cursor<Vec<u8>>>>>),
    Plain(Cursor<Vec<u8>>),
}

impl InnerReader {
    fn read_exact_or_eof(&mut self, buf: &mut [u8]) -> Result<bool, MysqlError> {
        let mut filled = 0usize;
        while filled < buf.len() {
            let n = match self {
                Self::Zstd(d) => d.read(&mut buf[filled..]),
                Self::Plain(c) => c.read(&mut buf[filled..]),
            }
            .map_err(|e| MysqlError::Protocol(format!("Zstd Transaction_payload read error: {e}")))?;
            if n == 0 {
                if filled == 0 {
                    return Ok(false);
                }
                return Err(MysqlError::Protocol(format!(
                    "truncated inner event inside Transaction_payload_event ({filled}/{} bytes)",
                    buf.len()
                )));
            }
            filled += n;
        }
        Ok(true)
    }

    fn read_exact_bytes(&mut self, buf: &mut [u8]) -> Result<(), MysqlError> {
        match self {
            Self::Zstd(d) => d.read_exact(buf),
            Self::Plain(c) => c.read_exact(buf),
        }
        .map_err(|e| {
            if e.kind() == ErrorKind::UnexpectedEof {
                MysqlError::Protocol("truncated inner event body in Transaction_payload_event".into())
            } else {
                MysqlError::Protocol(format!("Zstd inner event read error: {e}"))
            }
        })
    }
}

/// Lazy 1-event-at-a-time reader over a MySQL 8.0 `Transaction_payload_event (type = 40)`.
pub struct StreamingPayloadEventReader {
    reader: InnerReader,
    decompressed_so_far: u64,
    outer_next_pos: u32,
}

impl StreamingPayloadEventReader {
    /// Parses the `Transaction_payload_event` TLV header and opens a lazy Zstd / raw stream.
    pub fn open(body: &[u8], outer_next_pos: u32) -> Result<Self, MysqlError> {
        let mut off = 0usize;
        let mut payload_size: Option<usize> = None;
        let mut comp_type: u64 = COMP_TYPE_ZSTD;
        let mut uncompressed_size: Option<u64> = None;

        while off < body.len() {
            let field_type = read_lenenc_int(body, &mut off)?.ok_or_else(|| {
                MysqlError::Protocol("NULL field_type in Transaction_payload_event header".into())
            })?;
            if field_type == OTW_HEADER_END_MARK {
                break;
            }
            let field_len_u64 = read_lenenc_int(body, &mut off)?.ok_or_else(|| {
                MysqlError::Protocol("NULL field_len in Transaction_payload_event header".into())
            })?;
            let field_len = usize::try_from(field_len_u64)
                .map_err(|_| MysqlError::Protocol("Transaction_payload_event field_len overflow".into()))?;
            let field_end = off.checked_add(field_len).filter(|&e| e <= body.len()).ok_or_else(|| {
                MysqlError::Protocol("truncated Transaction_payload_event TLV field".into())
            })?;
            let mut val_off = off;
            let field_slice = &body[..field_end];
            match field_type {
                OTW_PAYLOAD_SIZE_FIELD => {
                    payload_size = match read_lenenc_int(field_slice, &mut val_off)? {
                        Some(v) => Some(usize::try_from(v).map_err(|_| MysqlError::Protocol("payload_size overflow".into()))?),
                        None => None,
                    };
                }
                OTW_COMPRESSION_TYPE_FIELD => {
                    comp_type = read_lenenc_int(field_slice, &mut val_off)?.unwrap_or(COMP_TYPE_ZSTD);
                }
                OTW_UNCOMPRESSED_SIZE_FIELD => {
                    uncompressed_size = read_lenenc_int(field_slice, &mut val_off)?;
                }
                _ => {} // Forward-compatible skip of unknown TLV fields
            }
            off = field_end;
        }
        if let Some(u) = uncompressed_size {
            if u > MAX_CUMULATIVE_DECOMPRESSED_BYTES {
                return Err(MysqlError::Protocol(format!(
                    "Transaction_payload_event declared uncompressed size {u}B exceeds 512 MiB cap"
                )));
            }
        }
        let end = match payload_size {
            Some(sz) => off.checked_add(sz).filter(|&e| e <= body.len()).ok_or_else(|| {
                MysqlError::Protocol("Transaction_payload_event payload_size out of bounds".into())
            })?,
            None => body.len(),
        };
        let compressed = body[off..end].to_vec();
        let reader = match comp_type {
            COMP_TYPE_ZSTD => {
                let dec = zstd::stream::read::Decoder::new(Cursor::new(compressed))
                    .map_err(|e| MysqlError::Protocol(format!("Zstd decoder init failed: {e}")))?;
                InnerReader::Zstd(Box::new(dec))
            }
            COMP_TYPE_NONE => InnerReader::Plain(Cursor::new(compressed)),
            other => {
                return Err(MysqlError::Protocol(format!(
                    "unsupported Transaction_payload_event compression type {other}"
                )));
            }
        };
        Ok(Self { reader, decompressed_so_far: 0, outer_next_pos })
    }

    pub fn outer_next_pos(&self) -> u32 {
        self.outer_next_pos
    }

    /// Reads and returns the next single raw binlog v4 event (without inner CRC32 checksum).
    pub fn next_event(&mut self) -> Result<Option<Vec<u8>>, MysqlError> {
        let mut hdr = [0u8; 19];
        if !self.reader.read_exact_or_eof(&mut hdr)? {
            return Ok(None);
        }
        let event_len = u32::from_le_bytes([hdr[9], hdr[10], hdr[11], hdr[12]]) as usize;
        if !(19..=MAX_SINGLE_INNER_EVENT_BYTES).contains(&event_len) {
            return Err(MysqlError::Protocol(format!(
                "invalid inner binlog event_len {event_len} inside Transaction_payload_event"
            )));
        }
        self.decompressed_so_far = self.decompressed_so_far.saturating_add(event_len as u64);
        if self.decompressed_so_far > MAX_CUMULATIVE_DECOMPRESSED_BYTES {
            return Err(MysqlError::Protocol(
                "Transaction_payload_event decompressed stream exceeds 512 MiB bomb cap".into(),
            ));
        }
        let mut out = vec![0u8; event_len];
        out[..19].copy_from_slice(&hdr);
        if event_len > 19 {
            self.reader.read_exact_bytes(&mut out[19..])?;
        }
        Ok(Some(out))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to build a valid MySQL 8.0 `Transaction_payload_event (40)` body for tests.
    fn encode_test_zstd_payload(inner_events: &[u8]) -> Vec<u8> {
        let comp = zstd::stream::encode_all(Cursor::new(inner_events), 3).unwrap();
        let push_tlv = |out: &mut Vec<u8>, tag: u8, val: u64| {
            let mut vbuf = Vec::new();
            if val < 251 {
                vbuf.push(val as u8);
            } else if val < 65536 {
                vbuf.push(0xFC);
                vbuf.extend_from_slice(&(val as u16).to_le_bytes());
            } else {
                vbuf.push(0xFD);
                vbuf.extend_from_slice(&(val as u32).to_le_bytes()[..3]);
            }
            out.push(tag);
            out.push(vbuf.len() as u8);
            out.extend_from_slice(&vbuf);
        };
        let mut body = Vec::new();
        push_tlv(&mut body, 1, comp.len() as u64);
        push_tlv(&mut body, 2, COMP_TYPE_ZSTD);
        push_tlv(&mut body, 3, inner_events.len() as u64);
        body.push(0); // OTW_HEADER_END_MARK
        body.extend_from_slice(&comp);
        body
    }

    #[test]
    fn streaming_zstd_payload_reads_one_inner_event_at_a_time() {
        let make_ev = |etype: u8, payload: &[u8]| -> Vec<u8> {
            let len = (19 + payload.len()) as u32;
            let mut ev = vec![0u8; 19];
            ev[4] = etype;
            ev[9..13].copy_from_slice(&len.to_le_bytes());
            ev.extend_from_slice(payload);
            ev
        };
        let mut raw = Vec::new();
        raw.extend_from_slice(&make_ev(2, b"BEGIN"));
        raw.extend_from_slice(&make_ev(16, &42u64.to_le_bytes()));
        let body = encode_test_zstd_payload(&raw);

        let mut reader = StreamingPayloadEventReader::open(&body, 777).unwrap();
        assert_eq!(reader.outer_next_pos(), 777);
        let e1 = reader.next_event().unwrap().unwrap();
        assert_eq!(e1[4], 2);
        assert_eq!(&e1[19..], b"BEGIN");
        let e2 = reader.next_event().unwrap().unwrap();
        assert_eq!(e2[4], 16);
        assert!(reader.next_event().unwrap().is_none());
    }

    #[test]
    fn tlv_header_rejects_huge_field_len_without_overflow_panic() {
        let mut bad = vec![1u8, 0xFE];
        bad.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(StreamingPayloadEventReader::open(&bad, 100).is_err());
    }
}
