//! Multi-Batch Bounded Pre-Validation for Untrusted Arrow IPC Streams (`formats::arrow_ipc_guard`).
//!
//! Validates Arrow IPC Flatbuffer schema/batch headers, column counts, cumulative row counts,
//! buffer bounds, and bounded Zstd decompression (`Read::take`) BEFORE `arrow_ipc::StreamReader`
//! allocates output buffers, blocking Zstd compression bombs and forged-header OOM attacks.

#![forbid(unsafe_code)]

#[cfg(any(feature = "kafka", feature = "mysql"))]
use std::io::Read;

use arrow_ipc::{CompressionType, Field as IpcField, MessageHeader};
use deltaring_connector::ConnectorError;

pub const MAX_IPC_COLUMNS: usize = 4_096;
pub const MAX_IPC_SCHEMA_DEPTH: usize = 64;
pub const MAX_IPC_TOTAL_ROWS: usize = 4_000_000;
pub const MAX_IPC_BATCHES_PER_FRAME: usize = 4_096;
pub const MAX_IPC_UNCOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

const CONTINUATION_MARKER: u32 = 0xFFFF_FFFF;

fn proto(msg: impl Into<String>) -> ConnectorError {
    ConnectorError::Protocol(msg.into())
}

fn count_schema_fields(
    field: IpcField<'_>,
    depth: usize,
    total_fields: &mut usize,
) -> Result<(), ConnectorError> {
    if depth > MAX_IPC_SCHEMA_DEPTH {
        return Err(proto(format!("Arrow IPC schema nesting depth exceeds limit ({MAX_IPC_SCHEMA_DEPTH})")));
    }
    *total_fields = total_fields.saturating_add(1);
    if *total_fields > MAX_IPC_COLUMNS {
        return Err(proto(format!("Arrow IPC schema field count exceeds limit ({MAX_IPC_COLUMNS})")));
    }
    if let Some(children) = field.children() {
        for child in children {
            count_schema_fields(child, depth + 1, total_fields)?;
        }
    }
    Ok(())
}

fn validate_schema_message(schema: arrow_ipc::Schema<'_>) -> Result<(), ConnectorError> {
    let mut total_fields = 0usize;
    if let Some(fields) = schema.fields() {
        for f in fields {
            count_schema_fields(f, 1, &mut total_fields)?;
        }
    }
    Ok(())
}

fn validate_record_batch_nodes(rb: arrow_ipc::RecordBatch<'_>) -> Result<(), ConnectorError> {
    let Some(nodes) = rb.nodes() else { return Ok(()); };
    let max_nodes = MAX_IPC_COLUMNS.saturating_mul(4);
    if nodes.len() > max_nodes {
        return Err(proto(format!("Arrow IPC batch node count {} exceeds limit ({max_nodes})", nodes.len())));
    }
    for node in nodes {
        let len = node.length();
        let nulls = node.null_count();
        if len < 0 || nulls < 0 || nulls > len {
            return Err(proto("Arrow IPC FieldNode has invalid length/null_count"));
        }
    }
    Ok(())
}

fn validate_record_batch_buffers(
    rb: arrow_ipc::RecordBatch<'_>,
    body: &[u8],
    total_uncompressed: &mut usize,
    max_uncompressed: usize,
) -> Result<(), ConnectorError> {
    let compression = rb.compression();
    let Some(buffers) = rb.buffers() else { return Ok(()); };
    let max_bufs = MAX_IPC_COLUMNS.saturating_mul(8);
    if buffers.len() > max_bufs {
        return Err(proto(format!("Arrow IPC buffer count {} exceeds limit ({max_bufs})", buffers.len())));
    }
    #[cfg(any(feature = "kafka", feature = "mysql"))]
    let mut scratch = [0u8; 8192];
    for buf in buffers {
        let off = usize::try_from(buf.offset()).map_err(|_| proto("negative Arrow IPC buffer offset"))?;
        let len = usize::try_from(buf.length()).map_err(|_| proto("negative Arrow IPC buffer length"))?;
        let end = off.checked_add(len).ok_or_else(|| proto("Arrow IPC buffer offset+length overflow"))?;
        if end > body.len() {
            return Err(proto("Arrow IPC buffer out of message body bounds"));
        }
        if len == 0 { continue; }
        let slice = &body[off..end];
        let remaining = max_uncompressed.saturating_sub(*total_uncompressed);
        if let Some(comp) = compression {
            if slice.len() < 8 {
                return Err(proto("truncated compressed Arrow IPC buffer header"));
            }
            let raw_len = i64::from_le_bytes(slice[..8].try_into().expect("8B"));
            if raw_len == -1 {
                let raw_bytes = slice.len() - 8;
                if raw_bytes > remaining {
                    return Err(proto(format!(
                        "Arrow IPC uncompressed bytes exceed limit ({max_uncompressed})"
                    )));
                }
                *total_uncompressed = total_uncompressed.saturating_add(raw_bytes);
            } else if raw_len < -1 {
                return Err(proto("invalid compressed Arrow IPC uncompressed_length"));
            } else {
                let declared = usize::try_from(raw_len).map_err(|_| {
                    proto(format!("Arrow IPC declared uncompressed size exceeds limit ({max_uncompressed})"))
                })?;
                if declared > remaining {
                    return Err(proto(format!(
                        "Arrow IPC declared uncompressed bytes ({declared}) exceed remaining limit ({remaining})"
                    )));
                }
                if comp.codec() != CompressionType::ZSTD {
                    return Err(proto("unsupported Arrow IPC compression codec"));
                }
                let actual = validate_zstd_slice(&slice[8..], declared, remaining, {
                    #[cfg(any(feature = "kafka", feature = "mysql"))]
                    { &mut scratch }
                    #[cfg(not(any(feature = "kafka", feature = "mysql")))]
                    { &mut [] }
                })?;
                *total_uncompressed = total_uncompressed.saturating_add(actual);
            }
        } else {
            if len > remaining {
                return Err(proto(format!(
                    "Arrow IPC uncompressed bytes ({len}) exceed remaining limit ({remaining})"
                )));
            }
            *total_uncompressed = total_uncompressed.saturating_add(len);
        }
    }
    Ok(())
}

#[cfg(any(feature = "kafka", feature = "mysql"))]
fn validate_zstd_slice(
    compressed: &[u8],
    declared: usize,
    remaining: usize,
    scratch: &mut [u8],
) -> Result<usize, ConnectorError> {
    let cap = declared.min(remaining);
    let dec = zstd::stream::read::Decoder::new(compressed)
        .map_err(|_| proto("invalid Zstd Arrow IPC buffer header"))?;
    let mut limited = dec.take((cap as u64).saturating_add(1));
    let mut decoded = 0usize;
    loop {
        let n = limited.read(scratch).map_err(|_| proto("corrupt Zstd Arrow IPC buffer"))?;
        if n == 0 { break; }
        decoded = decoded.saturating_add(n);
        if decoded > cap {
            return Err(proto(format!(
                "Zstd Arrow IPC buffer expanded beyond bounded cap ({cap} B)"
            )));
        }
    }
    Ok(decoded.max(declared))
}

#[cfg(not(any(feature = "kafka", feature = "mysql")))]
fn validate_zstd_slice(
    _compressed: &[u8],
    _declared: usize,
    _remaining: usize,
    _scratch: &mut [u8],
) -> Result<usize, ConnectorError> {
    Err(proto("Zstd-compressed Arrow IPC stream requires feature 'zstd' for bounded validation"))
}

/// Pre-validates a multi-batch Arrow IPC stream BEFORE `StreamReader::try_new` allocates buffers.
pub fn prevalidate_ipc_stream_multi_bounds(
    bytes: &[u8],
    max_uncompressed_bytes: usize,
) -> Result<(), ConnectorError> {
    if bytes.is_empty() {
        return Err(proto("empty Arrow IPC stream"));
    }
    let mut pos = 0usize;
    let mut saw_schema = false;
    let mut batch_count = 0usize;
    let mut total_rows = 0usize;
    let mut total_uncompressed = 0usize;

    while pos + 4 <= bytes.len() {
        let prefix = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B"));
        pos += 4;
        let meta_len = if prefix == CONTINUATION_MARKER {
            if pos + 4 > bytes.len() {
                return Err(proto("truncated Arrow IPC metadata length"));
            }
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B")) as usize;
            pos += 4;
            len
        } else {
            prefix as usize
        };
        if meta_len == 0 { break; }
        let meta_end = pos.checked_add(meta_len).ok_or_else(|| proto("Arrow IPC metadata length overflow"))?;
        if meta_end > bytes.len() {
            return Err(proto("truncated Arrow IPC metadata"));
        }
        let msg = arrow_ipc::root_as_message(&bytes[pos..meta_end])
            .map_err(|_| proto("invalid Arrow IPC message flatbuffer"))?;
        pos = meta_end;

        let body_len = usize::try_from(msg.bodyLength()).map_err(|_| proto("negative Arrow IPC body length"))?;
        let body_end = pos.checked_add(body_len).ok_or_else(|| proto("Arrow IPC body length overflow"))?;
        if body_end > bytes.len() {
            return Err(proto("truncated Arrow IPC message body"));
        }
        let body = &bytes[pos..body_end];
        pos = body_end;

        match msg.header_type() {
            MessageHeader::Schema => {
                let schema = msg.header_as_schema().ok_or_else(|| proto("missing Arrow IPC Schema header"))?;
                validate_schema_message(schema)?;
                saw_schema = true;
            }
            MessageHeader::RecordBatch => {
                if !saw_schema { return Err(proto("Arrow IPC RecordBatch before Schema")); }
                batch_count = batch_count.saturating_add(1);
                if batch_count > MAX_IPC_BATCHES_PER_FRAME {
                    return Err(proto(format!("Arrow IPC batch count exceeds limit ({MAX_IPC_BATCHES_PER_FRAME})")));
                }
                let rb = msg.header_as_record_batch().ok_or_else(|| proto("missing Arrow IPC RecordBatch header"))?;
                let rows = usize::try_from(rb.length()).map_err(|_| proto("negative Arrow IPC batch length"))?;
                total_rows = total_rows.checked_add(rows).ok_or_else(|| proto("Arrow IPC row count overflow"))?;
                if total_rows > MAX_IPC_TOTAL_ROWS {
                    return Err(proto(format!("Arrow IPC cumulative rows ({total_rows}) exceed limit ({MAX_IPC_TOTAL_ROWS})")));
                }
                validate_record_batch_nodes(rb)?;
                validate_record_batch_buffers(rb, body, &mut total_uncompressed, max_uncompressed_bytes)?;
            }
            MessageHeader::DictionaryBatch => {
                if !saw_schema { return Err(proto("Arrow IPC DictionaryBatch before Schema")); }
                batch_count = batch_count.saturating_add(1);
                if batch_count > MAX_IPC_BATCHES_PER_FRAME {
                    return Err(proto(format!("Arrow IPC batch count exceeds limit ({MAX_IPC_BATCHES_PER_FRAME})")));
                }
                if let Some(rb) = msg.header_as_dictionary_batch().and_then(|d| d.data()) {
                    let rows = usize::try_from(rb.length()).map_err(|_| proto("negative Arrow IPC dict length"))?;
                    if rows > MAX_IPC_TOTAL_ROWS {
                        return Err(proto(format!("Arrow IPC dict rows ({rows}) exceed limit ({MAX_IPC_TOTAL_ROWS})")));
                    }
                    validate_record_batch_nodes(rb)?;
                    validate_record_batch_buffers(rb, body, &mut total_uncompressed, max_uncompressed_bytes)?;
                }
            }
            _ => return Err(proto("unexpected Arrow IPC message header type")),
        }
    }
    if !saw_schema {
        return Err(proto("Arrow IPC stream missing Schema message"));
    }
    Ok(())
}
