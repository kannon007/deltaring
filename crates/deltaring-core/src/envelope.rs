use crate::error::CoreError;

/// Control and data frame discriminant carried by every [`FrameEnvelope`].
#[repr(u8)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum FrameKind {
    /// Standard columnar micro-batch payload.
    Data = 0,
    /// Idle-source lease heartbeat (`200ms`) preventing cold tables from stalling watermarks.
    WatermarkHeartbeat = 1,
    /// Inline upstream `ALTER TABLE` schema evolution barrier.
    SchemaEvolution = 2,
    /// Fugue online `VNode` shard routing atomic switch barrier.
    VNodeMigration = 3,
    /// Staggered incremental snapshot and Four Iron Ledgers reconciliation boundary.
    EpochBarrier = 4,
}

impl FrameKind {
    #[inline]
    pub const fn try_from_u8(raw: u8) -> Result<Self, CoreError> {
        match raw {
            0 => Ok(Self::Data),
            1 => Ok(Self::WatermarkHeartbeat),
            2 => Ok(Self::SchemaEvolution),
            3 => Ok(Self::VNodeMigration),
            4 => Ok(Self::EpochBarrier),
            other => Err(CoreError::InvalidFrameKind(other)),
        }
    }
}

/// Envelope bitflags (`FrameEnvelope::flags`).
pub mod frame_flags {
    pub const HAS_DLQ_MASK: u8 = 1 << 0;
    pub const HAS_Z_WEIGHTS: u8 = 1 << 1;
    pub const PARTIAL_SLICE: u8 = 1 << 2;
    /// Control/watermark fan-out broadcast across all active `VNode`s.
    pub const BROADCAST_VNODE: u8 = 1 << 3;
    /// Negative Z-weight rows in this batch are explicit key-only delete tombstones (`DeleteByKey`).
    pub const KEY_ONLY_DELETES: u8 = 1 << 4;
}

/// 64-byte cache-line-aligned batch envelope decoupled from columnar row payloads.
///
/// Pre-mortem fix #1: All 64 bytes are explicitly accounted for (`36B` active header +
/// `28B` zeroed `_reserved`), eliminating uninitialized compiler tail padding.
#[repr(C, align(64))]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct FrameEnvelope {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub epoch_id: u64,
    pub watermark_ts: i64,
    pub schema_ver: u32,
    pub row_count: u32,
    pub vnode_id: u16,
    pub kind: FrameKind,
    pub flags: u8,
    pub _reserved: [u8; 28],
}

const _: () = {
    assert!(core::mem::size_of::<FrameEnvelope>() == 64);
    assert!(core::mem::align_of::<FrameEnvelope>() == 64);
};

impl FrameEnvelope {
    #[inline]
    pub const fn new_data(
        pipeline_id: u32,
        table_id: u32,
        vnode_id: u16,
        epoch_id: u64,
        watermark_ts: i64,
        schema_ver: u32,
        row_count: u32,
    ) -> Self {
        Self {
            pipeline_id,
            table_id,
            epoch_id,
            watermark_ts,
            schema_ver,
            row_count,
            vnode_id,
            kind: FrameKind::Data,
            flags: 0,
            _reserved: [0u8; 28],
        }
    }

    #[inline]
    pub const fn new_control(
        kind: FrameKind,
        pipeline_id: u32,
        table_id: u32,
        vnode_id: u16,
        epoch_id: u64,
        watermark_ts: i64,
        schema_ver: u32,
    ) -> Self {
        Self {
            pipeline_id,
            table_id,
            epoch_id,
            watermark_ts,
            schema_ver,
            row_count: 0,
            vnode_id,
            kind,
            flags: 0,
            _reserved: [0u8; 28],
        }
    }

    /// Pure Safe Rust zero-padding deterministic serialization into a 64-byte cache line.
    #[inline]
    pub fn to_le_bytes(&self) -> [u8; 64] {
        let mut buf = [0u8; 64];
        buf[0..4].copy_from_slice(&self.pipeline_id.to_le_bytes());
        buf[4..8].copy_from_slice(&self.table_id.to_le_bytes());
        buf[8..16].copy_from_slice(&self.epoch_id.to_le_bytes());
        buf[16..24].copy_from_slice(&self.watermark_ts.to_le_bytes());
        buf[24..28].copy_from_slice(&self.schema_ver.to_le_bytes());
        buf[28..32].copy_from_slice(&self.row_count.to_le_bytes());
        buf[32..34].copy_from_slice(&self.vnode_id.to_le_bytes());
        buf[34] = self.kind as u8;
        buf[35] = self.flags;
        buf[36..64].copy_from_slice(&self._reserved);
        buf
    }

    /// Restores a [`FrameEnvelope`] from an exact 64-byte little-endian frame header.
    #[inline]
    pub fn try_from_le_bytes(buf: &[u8; 64]) -> Result<Self, CoreError> {
        let mut reserved = [0u8; 28];
        reserved.copy_from_slice(&buf[36..64]);
        Ok(Self {
            pipeline_id: u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]),
            table_id: u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]),
            epoch_id: u64::from_le_bytes([
                buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
            ]),
            watermark_ts: i64::from_le_bytes([
                buf[16], buf[17], buf[18], buf[19], buf[20], buf[21], buf[22], buf[23],
            ]),
            schema_ver: u32::from_le_bytes([buf[24], buf[25], buf[26], buf[27]]),
            row_count: u32::from_le_bytes([buf[28], buf[29], buf[30], buf[31]]),
            vnode_id: u16::from_le_bytes([buf[32], buf[33]]),
            kind: FrameKind::try_from_u8(buf[34])?,
            flags: buf[35],
            _reserved: reserved,
        })
    }
}
