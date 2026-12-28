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
            if comp.codec() != CompressionType::ZSTD {
                return Err(SidecarError::MalformedSection(
                    "unsupported compressed IPC codec (only ZSTD is stream-bounded)",
                ));
            }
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
                *total_uncompressed = total_uncompressed.saturating_add(decoded.max(declared));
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
    use arrow_ipc::MetadataVersion;
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn r6_pe_6_rejects_lz4_frame_compressed_ipc_batch() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1i64, 2, 3, 4]))],
        )
        .unwrap();
        let opts = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)
            .unwrap()
            .try_with_compression(Some(CompressionType::ZSTD))
            .unwrap();
        let mut buf = Vec::new();
        {
            let mut w = StreamWriter::try_new_with_options(&mut buf, &schema, opts).unwrap();
            w.write(&rb).unwrap();
            w.finish().unwrap();
        }
        // Baseline ZSTD stream passes validation.
        assert!(prevalidate_ipc_stream_bounds(&buf, 1024 * 1024).is_ok());

        // Patch RecordBatch BodyCompression.codec (ZSTD=1 -> LZ4_FRAME=0) and verify FlatBuffer parses it.
        let mut patched = false;
        let mut pos = 0usize;
        while pos + 8 <= buf.len() {
            let prefix = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
            pos += 4;
            let meta_len = if prefix == CONTINUATION_MARKER {
                let l = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize;
                pos += 4;
                l
            } else {
                prefix as usize
            };
            if meta_len == 0 {
                break;
            }
            let meta_start = pos;
            let msg = arrow_ipc::root_as_message(&buf[meta_start..meta_start + meta_len]).unwrap();
            let body_len = msg.bodyLength() as usize;
            if let Some(comp) = msg.header_as_record_batch().and_then(|r| r.compression()) {
                assert_eq!(comp.codec(), CompressionType::ZSTD);
                let comp_ptr = comp._tab.loc();
                let mut found = false;
                for off in comp_ptr..meta_len {
                    let mut cand = buf.clone();
                    cand[meta_start + off] = CompressionType::LZ4_FRAME.0 as u8;
                    if let Ok(m2) = arrow_ipc::root_as_message(&cand[meta_start..meta_start + meta_len]) {
                        if m2.header_as_record_batch().and_then(|r| r.compression()).is_some_and(|c| c.codec() == CompressionType::LZ4_FRAME) {
                            buf = cand;
                            found = true;
                            break;
                        }
                    }
                }
                assert!(found, "failed to patch codec byte in flatbuffer");
                patched = true;
                break;
            }
            pos = meta_start + meta_len + body_len;
        }
        assert!(patched, "no compressed RecordBatch found");
        let err = prevalidate_ipc_stream_bounds(&buf, 1024 * 1024).unwrap_err();
        assert!(matches!(
            err,
            SidecarError::MalformedSection(msg) if msg.contains("unsupported compressed IPC codec")
        ));
    }
}
