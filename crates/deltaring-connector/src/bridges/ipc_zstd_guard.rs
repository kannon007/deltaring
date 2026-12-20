//! Stream-Bounded Pre-Validation for Compressed Arrow IPC Streams (`#106 P0 #8b`).
//!
//! Inspects Arrow IPC Flatbuffer message headers and bounds Zstd buffer decompression via
//! `Read::take(max + 1)` BEFORE `arrow_ipc::reader::StreamReader` allocates output buffers,
//! preventing OOM aborts from crafted compression bombs or lying uncompressed-length headers.

#![forbid(unsafe_code)]

use std::io::Read;

use arrow_ipc::{CompressionType, MessageHeader};

use crate::bridges::ipc_sidecar::SidecarError;

const CONTINUATION_MARKER: u32 = 0xFFFF_FFFF;

fn validate_record_batch_buffers(
    rb: arrow_ipc::RecordBatch<'_>,
    body: &[u8],
    total_uncompressed: &mut usize,
    max_uncompressed: usize,
) -> Result<(), SidecarError> {
    let compression = rb.compression();
    let Some(buffers) = rb.buffers() else {
        return Ok(());
    };
    let mut scratch = [0u8; 8192];
    for buf in buffers {
        let off = usize::try_from(buf.offset())
            .map_err(|_| SidecarError::MalformedSection("negative IPC buffer offset"))?;
        let len = usize::try_from(buf.length())
            .map_err(|_| SidecarError::MalformedSection("negative IPC buffer length"))?;
        let end = off
            .checked_add(len)
            .ok_or(SidecarError::MalformedSection("IPC buffer offset+length overflow"))?;
        if end > body.len() {
            return Err(SidecarError::MalformedSection("IPC buffer out of body bounds"));
        }
        if len == 0 {
            continue;
        }
        let slice = &body[off..end];
        if let Some(comp) = compression {
            if slice.len() < 8 {
                return Err(SidecarError::MalformedSection("truncated compressed IPC buffer header"));
            }
            let raw_len = i64::from_le_bytes(slice[..8].try_into().expect("8B"));
            let remaining = max_uncompressed.saturating_sub(*total_uncompressed);
            if raw_len == -1 {
                let raw_bytes = slice.len() - 8;
                if raw_bytes > remaining {
                    return Err(SidecarError::FrameTooLarge {
                        requested: total_uncompressed.saturating_add(raw_bytes),
                        limit: max_uncompressed,
                    });
                }
                *total_uncompressed = total_uncompressed.saturating_add(raw_bytes);
            } else if raw_len < -1 {
                return Err(SidecarError::MalformedSection("invalid compressed IPC uncompressed_length"));
            } else {
                let declared = usize::try_from(raw_len)
                    .map_err(|_| SidecarError::FrameTooLarge { requested: usize::MAX, limit: max_uncompressed })?;
                if declared > remaining {
                    return Err(SidecarError::FrameTooLarge {
                        requested: total_uncompressed.saturating_add(declared),
                        limit: max_uncompressed,
                    });
                }
                let actual = if comp.codec() == CompressionType::ZSTD {
                    let dec = zstd::stream::read::Decoder::new(&slice[8..])
                        .map_err(|_| SidecarError::MalformedSection("invalid Zstd IPC buffer header"))?;
                    let mut limited = dec.take((remaining as u64).saturating_add(1));
                    let mut decoded = 0usize;
                    loop {
                        let n = limited
                            .read(&mut scratch)
                            .map_err(|_| SidecarError::MalformedSection("corrupt Zstd IPC buffer"))?;
                        if n == 0 {
                            break;
                        }
                        decoded = decoded.saturating_add(n);
                        if decoded > remaining {
                            return Err(SidecarError::FrameTooLarge {
                                requested: total_uncompressed.saturating_add(decoded),
                                limit: max_uncompressed,
                            });
                        }
                    }
                    decoded.max(declared)
                } else {
                    declared
                };
                *total_uncompressed = total_uncompressed.saturating_add(actual);
            }
        } else {
            let remaining = max_uncompressed.saturating_sub(*total_uncompressed);
            if len > remaining {
                return Err(SidecarError::FrameTooLarge {
                    requested: total_uncompressed.saturating_add(len),
                    limit: max_uncompressed,
                });
            }
            *total_uncompressed = total_uncompressed.saturating_add(len);
        }
    }
    Ok(())
}

/// Stream-validates an Arrow IPC message sequence before `StreamReader` allocates any arrays.
pub(crate) fn prevalidate_ipc_stream_bounds(
    bytes: &[u8],
    max_frame_bytes: usize,
) -> Result<(), SidecarError> {
    if max_frame_bytes == usize::MAX || bytes.is_empty() {
        return Ok(());
    }
    let max_uncompressed = max_frame_bytes.saturating_mul(8);
    let mut pos = 0usize;
    let mut rb_count = 0usize;
    let mut total_uncompressed = 0usize;

    while pos + 4 <= bytes.len() {
        let prefix = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B"));
        pos += 4;
        let meta_len = if prefix == CONTINUATION_MARKER {
            if pos + 4 > bytes.len() {
                return Err(SidecarError::MalformedSection("truncated IPC metadata length"));
            }
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B")) as usize;
            pos += 4;
            len
        } else {
            prefix as usize
        };
        if meta_len == 0 {
            break;
        }
        let meta_end = pos
            .checked_add(meta_len)
            .ok_or(SidecarError::MalformedSection("IPC metadata length overflow"))?;
        if meta_end > bytes.len() {
            return Err(SidecarError::MalformedSection("truncated IPC metadata"));
        }
        let msg = arrow_ipc::root_as_message(&bytes[pos..meta_end])
            .map_err(|_| SidecarError::MalformedSection("invalid IPC message flatbuffer"))?;
        pos = meta_end;

        let body_len = usize::try_from(msg.bodyLength())
            .map_err(|_| SidecarError::MalformedSection("negative IPC body length"))?;
        let body_end = pos
            .checked_add(body_len)
            .ok_or(SidecarError::MalformedSection("IPC body length overflow"))?;
        if body_end > bytes.len() {
            return Err(SidecarError::MalformedSection("truncated IPC message body"));
        }
        let body = &bytes[pos..body_end];
        pos = body_end;

        match msg.header_type() {
            MessageHeader::RecordBatch => {
                rb_count += 1;
                if rb_count > 1 {
                    return Err(SidecarError::MalformedSection("IPC stream contains multiple batches"));
                }
                if let Some(rb) = msg.header_as_record_batch() {
                    validate_record_batch_buffers(rb, body, &mut total_uncompressed, max_uncompressed)?;
                }
            }
            MessageHeader::DictionaryBatch => {
                if let Some(dict) = msg.header_as_dictionary_batch() {
                    if let Some(rb) = dict.data() {
                        validate_record_batch_buffers(rb, body, &mut total_uncompressed, max_uncompressed)?;
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}
