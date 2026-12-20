//! Out-of-process Arrow IPC Sidecar framing protocol (`arrow-ipc 60.2` + `64B FrameEnvelope`).
//!
//! Wire layout (86-byte header + variable payload + 8-byte checksum trailer):
//! `[magic "DIPC"(4) | kind_u8(1) | envelope(64 LE) | flags_u8(1) | z_len(4) | m_len(4) | e_len(4) | ipc_len(4) | body | hash64(8)]`

use std::fmt;
use std::io::{Cursor, Read, Write};

use arrow_array::RecordBatch;
use arrow_buffer::{BooleanBufferBuilder, ScalarBuffer};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{CompressionType, MetadataVersion};
use deltaring_core::{
    deterministic_hash64, frame_flags, CoreError, DlqEntry, DlqErrorCode, FrameEnvelope, FrameKind,
    DeltaBatch,
};

pub const SIDECAR_MAGIC: [u8; 4] = *b"DIPC";
pub const DEFAULT_MAX_SIDECAR_FRAME_BYTES: usize = 64 * 1024 * 1024;
const HEADER_LEN: usize = 86;
const TRAILER_LEN: usize = 8;
const FLAG_HAS_DLQ_ENTRIES: u8 = 1 << 4;

#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SidecarFrameKind { Batch = 0, Ack = 1, Control = 2 }

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SidecarAck { pub epoch_id: u64, pub cursor_bytes: Vec<u8> }

#[derive(Clone, Debug)]
pub enum SidecarFrame { Batch(DeltaBatch), Ack(SidecarAck), Control(Vec<u8>) }

#[derive(Debug)]
pub enum SidecarError {
    Io(std::io::Error),
    Core(CoreError),
    InvalidMagic([u8; 4]),
    InvalidFrameKind(u8),
    InvalidDlqCode(u8),
    FrameTooLarge { requested: usize, limit: usize },
    ChecksumMismatch { expected: u64, actual: u64 },
    MalformedSection(&'static str),
    UnexpectedEof,
    Timeout(std::time::Duration),
    MemoryLimitExceeded { rss_bytes: u64, limit_bytes: u64 },
}

impl fmt::Display for SidecarError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "sidecar I/O error: {e}"),
            Self::Core(e) => write!(f, "sidecar core error: {e}"),
            Self::InvalidMagic(m) => write!(f, "invalid sidecar magic: {m:?}"),
            Self::InvalidFrameKind(k) => write!(f, "invalid sidecar frame kind: {k}"),
            Self::InvalidDlqCode(c) => write!(f, "invalid DLQ error code: {c}"),
            Self::FrameTooLarge { requested, limit } => write!(f, "frame size {requested} exceeds limit {limit}"),
            Self::ChecksumMismatch { expected, actual } => write!(f, "checksum mismatch: expected {expected:#018x}, got {actual:#018x}"),
            Self::MalformedSection(msg) => write!(f, "malformed sidecar section: {msg}"),
            Self::UnexpectedEof => write!(f, "unexpected EOF while reading sidecar frame"),
            Self::Timeout(d) => write!(f, "sidecar RPC timed out after {}ms", d.as_millis()),
            Self::MemoryLimitExceeded { rss_bytes, limit_bytes } => {
                write!(f, "sidecar RSS {rss_bytes}B exceeded limit {limit_bytes}B")
            }
        }
    }
}

impl std::error::Error for SidecarError {}
impl From<std::io::Error> for SidecarError { fn from(e: std::io::Error) -> Self { Self::Io(e) } }
impl From<CoreError> for SidecarError { fn from(e: CoreError) -> Self { Self::Core(e) } }

fn decode_dlq_code(raw: u8) -> Result<DlqErrorCode, SidecarError> {
    match raw {
        1 => Ok(DlqErrorCode::CastOrNumericOverflow),
        2 => Ok(DlqErrorCode::NonFiniteFloat),
        3 => Ok(DlqErrorCode::MalformedPayload),
        4 => Ok(DlqErrorCode::ConstraintViolation),
        5 => Ok(DlqErrorCode::ParseError),
        6 => Ok(DlqErrorCode::WasmTrap),
        7 => Ok(DlqErrorCode::ExternalCalloutDegraded),
        other => Err(SidecarError::InvalidDlqCode(other)),
    }
}

fn encode_ipc_batch(batch: &RecordBatch) -> Result<Vec<u8>, SidecarError> {
    let opts = IpcWriteOptions::try_new(8, false, MetadataVersion::V5)
        .and_then(|o| o.try_with_compression(Some(CompressionType::ZSTD)))
        .map_err(CoreError::from)?;
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new_with_options(&mut buf, batch.schema().as_ref(), opts)
        .map_err(CoreError::from)?;
    if batch.num_rows() > 0 {
        writer.write(batch).map_err(CoreError::from)?;
    }
    writer.finish().map_err(CoreError::from)?;
    Ok(buf)
}

fn decode_ipc_batch(bytes: &[u8], max_frame_bytes: usize) -> Result<RecordBatch, SidecarError> {
    crate::bridges::ipc_zstd_guard::prevalidate_ipc_stream_bounds(bytes, max_frame_bytes)?;
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(CoreError::from)?;
    let schema = reader.schema();
    let Some(first) = reader.next() else { return Ok(RecordBatch::new_empty(schema)); };
    let batch = first.map_err(CoreError::from)?;
    if reader.next().is_some() {
        return Err(SidecarError::MalformedSection("IPC stream contains multiple batches"));
    }
    if max_frame_bytes < usize::MAX {
        let max_uncompressed = max_frame_bytes.saturating_mul(8);
        let actual_mem = batch.get_array_memory_size();
        if actual_mem > max_uncompressed {
            return Err(SidecarError::FrameTooLarge { requested: actual_mem, limit: max_uncompressed });
        }
    }
    Ok(batch)
}

fn checked_total_len(z: usize, m: usize, e: usize, i: usize, limit: usize) -> Result<usize, SidecarError> {
    let total = HEADER_LEN
        .checked_add(z)
        .and_then(|n| n.checked_add(m))
        .and_then(|n| n.checked_add(e))
        .and_then(|n| n.checked_add(i))
        .and_then(|n| n.checked_add(TRAILER_LEN))
        .ok_or(SidecarError::FrameTooLarge { requested: usize::MAX, limit })?;
    if total > limit {
        return Err(SidecarError::FrameTooLarge { requested: total, limit });
    }
    Ok(total)
}

pub struct EncodedBatchAux {
    pub flags_u8: u8,
    pub z_bytes: Vec<u8>,
    pub mask_bytes: Vec<u8>,
    pub entry_bytes: Vec<u8>,
}

pub fn encode_batch_aux(batch: &DeltaBatch) -> EncodedBatchAux {
    let rows = batch.num_rows();
    let mut z_bytes = Vec::new();
    if let Some(ref w) = batch.z_weights {
        z_bytes.reserve(w.len().saturating_mul(4));
        for &val in w.iter() {
            z_bytes.extend_from_slice(&val.to_le_bytes());
        }
    }
    let mut mask_bytes = Vec::new();
    if let Some(ref mask) = batch.dlq_mask {
        mask_bytes.resize(rows.div_ceil(8), 0u8);
        for row in 0..rows {
            if mask.value(row) {
                mask_bytes[row / 8] |= 1u8 << (row % 8);
            }
        }
    }
    let mut entry_bytes = Vec::with_capacity(batch.dlq_entries.len().saturating_mul(5));
    for e in &batch.dlq_entries {
        entry_bytes.extend_from_slice(&e.row_offset.to_le_bytes());
        entry_bytes.push(e.code as u8);
    }
    let flags_u8 = (batch.envelope.flags & 0x0F)
        | if !batch.dlq_entries.is_empty() { FLAG_HAS_DLQ_ENTRIES } else { 0 };
    EncodedBatchAux { flags_u8, z_bytes, mask_bytes, entry_bytes }
}

pub struct SidecarFrameWriter<W: Write> {
    writer: W,
    max_frame_bytes: usize,
}

impl<W: Write> SidecarFrameWriter<W> {
    pub fn new(writer: W) -> Self { Self::with_max_frame_bytes(writer, DEFAULT_MAX_SIDECAR_FRAME_BYTES) }
    pub fn with_max_frame_bytes(writer: W, max_frame_bytes: usize) -> Self { Self { writer, max_frame_bytes } }
    pub fn flush(&mut self) -> Result<(), SidecarError> { self.writer.flush()?; Ok(()) }
    pub fn into_inner(self) -> W { self.writer }

    pub fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        match frame {
            SidecarFrame::Batch(b) => self.write_batch(b),
            SidecarFrame::Ack(a) => self.write_ack(a),
            SidecarFrame::Control(c) => self.write_control(c),
        }
    }

    pub fn write_batch(&mut self, batch: &DeltaBatch) -> Result<(), SidecarError> {
        if batch.envelope.kind != FrameKind::Data
            && (batch.envelope.row_count != 0
                || batch.num_rows() != 0
                || batch.z_weights.is_some()
                || batch.dlq_mask.is_some()
                || !batch.dlq_entries.is_empty())
        {
            return Err(SidecarError::MalformedSection("control frame must carry zero rows/aux"));
        }
        let aux = encode_batch_aux(batch);
        let ipc_bytes = encode_ipc_batch(&batch.payload)?;
        self.write_raw(
            SidecarFrameKind::Batch,
            &batch.envelope,
            aux.flags_u8,
            [&aux.z_bytes, &aux.mask_bytes, &aux.entry_bytes, &ipc_bytes],
        )
    }

    pub fn write_ack(&mut self, ack: &SidecarAck) -> Result<(), SidecarError> {
        let env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 0, 0, 0, ack.epoch_id, 0, 0);
        self.write_raw(SidecarFrameKind::Ack, &env, 0, [&[][..], &[], &[], &ack.cursor_bytes])
    }

    pub fn write_control(&mut self, payload: &[u8]) -> Result<(), SidecarError> {
        let env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 0, 0, 0, 0, 0, 0);
        self.write_raw(SidecarFrameKind::Control, &env, 0, [&[][..], &[], &[], payload])
    }

    fn write_raw(&mut self, kind: SidecarFrameKind, env: &FrameEnvelope, flags_u8: u8, secs: [&[u8]; 4]) -> Result<(), SidecarError> {
        let limit = self.max_frame_bytes;
        let mut lens = [0u32; 4];
        for (dst, s) in lens.iter_mut().zip(secs.iter()) {
            *dst = u32::try_from(s.len()).map_err(|_| SidecarError::FrameTooLarge { requested: s.len(), limit })?;
        }
        let total = checked_total_len(secs[0].len(), secs[1].len(), secs[2].len(), secs[3].len(), limit)?;
        let mut frame = Vec::with_capacity(total);
        frame.extend_from_slice(&SIDECAR_MAGIC);
        frame.push(kind as u8);
        frame.extend_from_slice(&env.to_le_bytes());
        frame.push(flags_u8);
        for len in lens { frame.extend_from_slice(&len.to_le_bytes()); }
        for s in secs { frame.extend_from_slice(s); }
        frame.extend_from_slice(&deterministic_hash64(&frame).to_le_bytes());
        self.writer.write_all(&frame)?;
        Ok(())
    }
}

pub struct SidecarFrameReader<R: Read> {
    reader: R,
    max_frame_bytes: usize,
}

impl<R: Read> SidecarFrameReader<R> {
    pub fn new(reader: R) -> Self { Self::with_max_frame_bytes(reader, DEFAULT_MAX_SIDECAR_FRAME_BYTES) }
    pub fn with_max_frame_bytes(reader: R, max_frame_bytes: usize) -> Self { Self { reader, max_frame_bytes } }
    pub fn into_inner(self) -> R { self.reader }

    pub fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        let Some(hdr) = self.read_header_or_eof()? else { return Ok(None); };
        let magic: [u8; 4] = hdr[0..4].try_into().expect("4B");
        if magic != SIDECAR_MAGIC { return Err(SidecarError::InvalidMagic(magic)); }
        let kind = match hdr[4] {
            0 => SidecarFrameKind::Batch,
            1 => SidecarFrameKind::Ack,
            2 => SidecarFrameKind::Control,
            other => return Err(SidecarError::InvalidFrameKind(other)),
        };
        let env = FrameEnvelope::try_from_le_bytes(&hdr[5..69].try_into().expect("64B"))?;
        let flags_u8 = hdr[69];
        let z_len = u32::from_le_bytes(hdr[70..74].try_into().expect("4B")) as usize;
        let m_len = u32::from_le_bytes(hdr[74..78].try_into().expect("4B")) as usize;
        let e_len = u32::from_le_bytes(hdr[78..82].try_into().expect("4B")) as usize;
        let i_len = u32::from_le_bytes(hdr[82..86].try_into().expect("4B")) as usize;

        let total = checked_total_len(z_len, m_len, e_len, i_len, self.max_frame_bytes)?;
        let mut frame = vec![0u8; total - TRAILER_LEN];
        frame[..HEADER_LEN].copy_from_slice(&hdr);
        self.read_exact_eof(&mut frame[HEADER_LEN..])?;
        let mut csum = [0u8; TRAILER_LEN];
        self.read_exact_eof(&mut csum)?;
        let (expected, actual) = (u64::from_le_bytes(csum), deterministic_hash64(&frame));
        if expected != actual { return Err(SidecarError::ChecksumMismatch { expected, actual }); }
        if (flags_u8 & 0x0F) != (env.flags & 0x0F) {
            return Err(SidecarError::MalformedSection("flags_u8 mismatches envelope.flags"));
        }

        let (z_s, rest) = frame[HEADER_LEN..].split_at(z_len);
        let (m_s, rest) = rest.split_at(m_len);
        let (e_s, ipc_s) = rest.split_at(e_len);
        match kind {
            SidecarFrameKind::Ack => {
                if z_len != 0 || m_len != 0 || e_len != 0 {
                    return Err(SidecarError::MalformedSection("Ack must have empty batch sections"));
                }
                Ok(Some(SidecarFrame::Ack(SidecarAck { epoch_id: env.epoch_id, cursor_bytes: ipc_s.to_vec() })))
            }
            SidecarFrameKind::Control => {
                if z_len != 0 || m_len != 0 || e_len != 0 {
                    return Err(SidecarError::MalformedSection("Control must have empty batch sections"));
                }
                Ok(Some(SidecarFrame::Control(ipc_s.to_vec())))
            }
            SidecarFrameKind::Batch => decode_batch(env, flags_u8, z_s, m_s, e_s, ipc_s, self.max_frame_bytes).map(|b| Some(SidecarFrame::Batch(b))),
        }
    }

    fn read_header_or_eof(&mut self) -> Result<Option<[u8; HEADER_LEN]>, SidecarError> {
        let mut hdr = [0u8; HEADER_LEN];
        let mut first = [0u8; 1];
        loop {
            match self.reader.read(&mut first) {
                Ok(0) => return Ok(None),
                Ok(1) => break,
                Ok(_) => unreachable!(),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(SidecarError::Io(e)),
            }
        }
        hdr[0] = first[0];
        self.read_exact_eof(&mut hdr[1..])?;
        Ok(Some(hdr))
    }

    fn read_exact_eof(&mut self, buf: &mut [u8]) -> Result<(), SidecarError> {
        self.reader.read_exact(buf).map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof { SidecarError::UnexpectedEof } else { SidecarError::Io(e) }
        })
    }
}

fn decode_batch(env: FrameEnvelope, flags_u8: u8, z_s: &[u8], m_s: &[u8], e_s: &[u8], ipc_s: &[u8], max_frame_bytes: usize) -> Result<DeltaBatch, SidecarError> {
    let payload = decode_ipc_batch(ipc_s, max_frame_bytes)?;
    decode_batch_from_aux(env, flags_u8, z_s, m_s, e_s, payload)
}

pub fn decode_batch_from_aux(
    env: FrameEnvelope,
    flags_u8: u8,
    z_s: &[u8],
    m_s: &[u8],
    e_s: &[u8],
    payload: RecordBatch,
) -> Result<DeltaBatch, SidecarError> {
    if (flags_u8 & 0x0F) != (env.flags & 0x0F) {
        return Err(SidecarError::MalformedSection("flags_u8 mismatches envelope.flags"));
    }
    let rows = env.row_count as usize;
    let has_z = (env.flags & frame_flags::HAS_Z_WEIGHTS) != 0;
    let has_dlq = (env.flags & frame_flags::HAS_DLQ_MASK) != 0;
    if ((flags_u8 & FLAG_HAS_DLQ_ENTRIES) != 0) != !e_s.is_empty() {
        return Err(SidecarError::MalformedSection("FLAG_HAS_DLQ_ENTRIES mismatch"));
    }
    if env.kind != FrameKind::Data {
        if rows != 0 || has_z || has_dlq || !e_s.is_empty() {
            return Err(SidecarError::MalformedSection("control frame must carry zero rows/aux"));
        }
        if payload.num_rows() != 0 { return Err(SidecarError::MalformedSection("control frame IPC payload must be empty")); }
        return Ok(DeltaBatch::new_control(env, payload.schema()));
    }
    let z_weights = if has_z {
        let exp = rows.checked_mul(4).ok_or(SidecarError::MalformedSection("z_weights overflow"))?;
        if z_s.len() != exp { return Err(SidecarError::MalformedSection("z_weights length mismatch")); }
        Some(ScalarBuffer::from(z_s.as_chunks::<4>().0.iter().map(|c| i32::from_le_bytes(*c)).collect::<Vec<_>>()))
    } else if !z_s.is_empty() {
        return Err(SidecarError::MalformedSection("unexpected z_weights without flag"));
    } else { None };
    let dlq_mask = if has_dlq {
        if rows == 0 || m_s.len() != rows.div_ceil(8) { return Err(SidecarError::MalformedSection("dlq_mask length mismatch")); }
        let mut b = BooleanBufferBuilder::new(rows);
        for r in 0..rows { b.append((m_s[r / 8] & (1u8 << (r % 8))) != 0); }
        let mask = b.finish();
        if mask.count_set_bits() == 0 { return Err(SidecarError::MalformedSection("HAS_DLQ_MASK set with zero dirty bits")); }
        Some(mask)
    } else if !m_s.is_empty() {
        return Err(SidecarError::MalformedSection("unexpected dlq_mask without flag"));
    } else { None };
    if !e_s.len().is_multiple_of(5) { return Err(SidecarError::MalformedSection("dlq_entries byte length not multiple of 5")); }
    let mut dlq_entries = Vec::with_capacity(e_s.len() / 5);
    if !e_s.is_empty() {
        let mask = dlq_mask.as_ref().ok_or(SidecarError::MalformedSection("dlq_entries without dlq_mask"))?;
        let mut prev_offset: Option<u32> = None;
        for c in e_s.as_chunks::<5>().0 {
            let row_offset = u32::from_le_bytes([c[0], c[1], c[2], c[3]]);
            let code = decode_dlq_code(c[4])?;
            if prev_offset.is_some_and(|p| row_offset <= p) {
                return Err(SidecarError::MalformedSection("dlq_entry offsets must be strictly increasing"));
            }
            if (row_offset as usize) >= rows || !mask.value(row_offset as usize) {
                return Err(SidecarError::MalformedSection("dlq_entry offset invalid or clean"));
            }
            prev_offset = Some(row_offset);
            dlq_entries.push(DlqEntry { row_offset, code });
        }
    }
    if payload.num_rows() != rows { return Err(SidecarError::MalformedSection("IPC row_count mismatches envelope")); }
    let mut batch = DeltaBatch::try_new(env, payload, dlq_mask, z_weights)?;
    batch.dlq_entries = dlq_entries;
    Ok(batch)
}
