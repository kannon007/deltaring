//! Multi-Column Arrow C ABI v2 Wasm Guest Wire Descriptors (`deltaring-wasm`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.
//! Uses canonical `<= 64`-row 8-byte-aligned slabs with mandatory `deltaring_reset_arena` per tile.

#![forbid(unsafe_code)]

use arrow_schema::{DataType, TimeUnit};
use serde::{Deserialize, Serialize};

use crate::abi::WasmError;

/// Multi-column Arrow-native Wasm ABI version 2.
pub const DELTARING_WASM_ABI_VERSION_V2: i32 = 2;

/// Mandatory ABI v2 per-tile arena reset export: `() -> ()`.
pub const EXPORT_RESET_ARENA: &str = "deltaring_reset_arena";

/// Mandatory ABI v2 multi-column processor export: `(in_desc_ptr: i32, out_desc_ptr: i32) -> i32`.
pub const EXPORT_PROCESS_BATCH_V2: &str = "deltaring_process_batch_v2";

/// Size of serialized [`WasmBatchDescV2`] in Wasm32 linear memory (32 bytes, 8B-aligned).
pub const BATCH_DESC_V2_BYTES: usize = 32;

/// Size of serialized [`WasmColumnDescV2`] in Wasm32 linear memory (32 bytes, 8B-aligned).
pub const COL_DESC_V2_BYTES: usize = 32;

/// Pre-allocated output scratch `data_buf` capacity per `Utf8View`/`BinaryView` output column per tile.
pub const DEFAULT_OUT_VAR_BUF_CAP: usize = 4096;

pub const TAG_INT64: u8 = 1;
pub const TAG_FLOAT64: u8 = 2;
pub const TAG_DECIMAL128: u8 = 3;
pub const TAG_TIMESTAMP: u8 = 4;
pub const TAG_UTF8_VIEW: u8 = 5;
pub const TAG_BINARY_VIEW: u8 = 6;
pub const TAG_BOOLEAN: u8 = 7;

/// Supported Arrow column types in Wasm ABI v2.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WasmArrowType {
    Int64,
    Float64,
    Decimal128 { precision: u8, scale: i8 },
    TimestampMicros,
    Utf8View,
    BinaryView,
    Boolean,
}

impl WasmArrowType {
    pub fn to_arrow_type(self) -> DataType {
        match self {
            Self::Int64 => DataType::Int64,
            Self::Float64 => DataType::Float64,
            Self::Decimal128 { precision, scale } => DataType::Decimal128(precision, scale),
            Self::TimestampMicros => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Utf8View => DataType::Utf8View,
            Self::BinaryView => DataType::BinaryView,
            Self::Boolean => DataType::Boolean,
        }
    }

    pub fn from_arrow_type(dt: &DataType) -> Result<Self, WasmError> {
        match dt {
            DataType::Int64 => Ok(Self::Int64),
            DataType::Float64 => Ok(Self::Float64),
            DataType::Decimal128(precision, scale) => Ok(Self::Decimal128 {
                precision: *precision,
                scale: *scale,
            }),
            DataType::Timestamp(TimeUnit::Microsecond, _) => Ok(Self::TimestampMicros),
            DataType::Utf8View | DataType::Utf8 | DataType::LargeUtf8 => Ok(Self::Utf8View),
            DataType::BinaryView | DataType::Binary | DataType::LargeBinary => Ok(Self::BinaryView),
            DataType::Boolean => Ok(Self::Boolean),
            other => Err(WasmError::AbiViolation(format!(
                "unsupported Arrow type for Wasm ABI v2: {other:?}"
            ))),
        }
    }

    #[inline]
    pub fn wire_tag_params(self) -> (u8, u8, u8) {
        match self {
            Self::Int64 => (TAG_INT64, 0, 0),
            Self::Float64 => (TAG_FLOAT64, 0, 0),
            Self::Decimal128 { precision, scale } => (TAG_DECIMAL128, precision, scale as u8),
            Self::TimestampMicros => (TAG_TIMESTAMP, 2, 0),
            Self::Utf8View => (TAG_UTF8_VIEW, 0, 0),
            Self::BinaryView => (TAG_BINARY_VIEW, 0, 0),
            Self::Boolean => (TAG_BOOLEAN, 0, 0),
        }
    }

    #[inline]
    pub fn values_bytes_for_rows(self, rows: usize) -> usize {
        match self {
            Self::Int64 | Self::Float64 | Self::TimestampMicros => rows * 8,
            Self::Decimal128 { .. } | Self::Utf8View | Self::BinaryView => rows * 16,
            Self::Boolean => rows.div_ceil(8),
        }
    }

    #[inline]
    pub fn is_var_view(self) -> bool {
        matches!(self, Self::Utf8View | Self::BinaryView)
    }
}

/// Output column specification for ABI v2 multi-column Wasm cartridges.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WasmColumnSpec {
    pub name: String,
    pub data_type: WasmArrowType,
}

/// Wire descriptor (`32 B`) for an ABI v2 input or output batch in Wasm32 linear memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WasmBatchDescV2 {
    pub num_rows: u32,
    pub num_cols: u32,
    pub cols_ptr: u32,
    pub z_weights_ptr: u32,
    pub in_valid_bitmap_ptr: u32,
    pub out_dlq_bitmap_ptr: u32,
    pub out_dlq_codes_ptr: u32,
    pub flags: u32,
}

impl WasmBatchDescV2 {
    pub fn encode_le(&self, dst: &mut [u8]) {
        debug_assert!(dst.len() >= BATCH_DESC_V2_BYTES);
        let vals = [
            self.num_rows,
            self.num_cols,
            self.cols_ptr,
            self.z_weights_ptr,
            self.in_valid_bitmap_ptr,
            self.out_dlq_bitmap_ptr,
            self.out_dlq_codes_ptr,
            self.flags,
        ];
        for (i, v) in vals.iter().enumerate() {
            dst[i * 4..(i + 1) * 4].copy_from_slice(&v.to_le_bytes());
        }
    }

    pub fn decode_le(src: &[u8]) -> Result<Self, WasmError> {
        if src.len() < BATCH_DESC_V2_BYTES {
            return Err(WasmError::AbiViolation("WasmBatchDescV2 truncated".into()));
        }
        let u = |i: usize| u32::from_le_bytes(src[i * 4..(i + 1) * 4].try_into().expect("4B"));
        Ok(Self {
            num_rows: u(0),
            num_cols: u(1),
            cols_ptr: u(2),
            z_weights_ptr: u(3),
            in_valid_bitmap_ptr: u(4),
            out_dlq_bitmap_ptr: u(5),
            out_dlq_codes_ptr: u(6),
            flags: u(7),
        })
    }
}

/// Wire descriptor (`32 B`) for one Arrow column inside Wasm32 linear memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WasmColumnDescV2 {
    pub type_tag: u8,
    pub param0: u8,
    pub param1: u8,
    pub _pad: u8,
    pub null_bitmap_ptr: u32,
    pub values_ptr: u32,
    pub values_len: u32,
    pub data_buf_ptr: u32,
    pub data_buf_len: u32,
    pub data_buf_cap: u32,
    pub _reserved: u32,
}

impl WasmColumnDescV2 {
    pub fn encode_le(&self, dst: &mut [u8]) {
        debug_assert!(dst.len() >= COL_DESC_V2_BYTES);
        dst[0] = self.type_tag;
        dst[1] = self.param0;
        dst[2] = self.param1;
        dst[3] = self._pad;
        let vals = [
            self.null_bitmap_ptr,
            self.values_ptr,
            self.values_len,
            self.data_buf_ptr,
            self.data_buf_len,
            self.data_buf_cap,
            self._reserved,
        ];
        for (i, v) in vals.iter().enumerate() {
            let off = 4 + i * 4;
            dst[off..off + 4].copy_from_slice(&v.to_le_bytes());
        }
    }

    pub fn decode_le(src: &[u8]) -> Result<Self, WasmError> {
        if src.len() < COL_DESC_V2_BYTES {
            return Err(WasmError::AbiViolation("WasmColumnDescV2 truncated".into()));
        }
        let u = |i: usize| {
            let off = 4 + i * 4;
            u32::from_le_bytes(src[off..off + 4].try_into().expect("4B"))
        };
        Ok(Self {
            type_tag: src[0],
            param0: src[1],
            param1: src[2],
            _pad: src[3],
            null_bitmap_ptr: u(0),
            values_ptr: u(1),
            values_len: u(2),
            data_buf_ptr: u(3),
            data_buf_len: u(4),
            data_buf_cap: u(5),
            _reserved: u(6),
        })
    }
}
