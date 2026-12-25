//! Cached `RowConverter`, single-PK fast path, and `(meta_blob, Schema)` schema registration cache.
//!
//! Strictly `#![forbid(unsafe_code)]`, zero `.await`, zero wall-clock reads.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, LargeStringArray, RecordBatch, RecordBatchOptions,
    StringArray, StringViewArray, UInt32Array, UInt64Array,
};
use arrow_row::{RowConverter, Rows, SortField};
use arrow_schema::{DataType, SchemaRef};
use arrow_select::interleave::interleave;
use arrow_select::take::take_record_batch;
use deltaring_core::{CoreError, LogicalNullMask};
use deltaring_state::VNodeState;

use crate::stdlib_sync::common::{has_null_in_cols, prepare_null_masks};
use crate::stdlib_sync::row_codec::{
    decode_emitted_slice, register_schema, EmittedRowBuf, META_ROW_SCHEMAS,
};

/// Returns `true` if `dt` contains any `Dictionary` type (recursively).
pub(crate) fn has_dictionary_type(dt: &DataType) -> bool {
    match dt {
        DataType::Dictionary(_, _) => true,
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
            has_dictionary_type(f.data_type())
        }
        DataType::Struct(fs) => fs.iter().any(|f| has_dictionary_type(f.data_type())),
        DataType::Map(f, _) => has_dictionary_type(f.data_type()),
        _ => false,
    }
}

/// Reusable `RowConverter` cache for non-Dictionary column type lists (avoids per-batch rebuilds).
#[derive(Default)]
pub(crate) struct CachedRowConverter {
    types: Vec<DataType>,
    conv: Option<RowConverter>,
}

impl CachedRowConverter {
    pub(crate) fn encode_slice(&mut self, cols: &[ArrayRef]) -> Result<Rows, CoreError> {
        if cols.iter().any(|c| has_dictionary_type(c.data_type())) {
            let fields: Vec<SortField> =
                cols.iter().map(|c| SortField::new(c.data_type().clone())).collect();
            return Ok(RowConverter::new(fields)?.convert_columns(cols)?);
        }
        let matches = self.conv.is_some()
            && self.types.len() == cols.len()
            && self.types.iter().zip(cols.iter()).all(|(t, c)| t == c.data_type());
        if !matches {
            self.types.clear();
            self.types.extend(cols.iter().map(|c| c.data_type().clone()));
            let fields: Vec<SortField> = self.types.iter().cloned().map(SortField::new).collect();
            self.conv = Some(RowConverter::new(fields)?);
        }
        Ok(self.conv.as_ref().expect("cached conv").convert_columns(cols)?)
    }

    pub(crate) fn encode_cols(
        &mut self,
        batch: &RecordBatch,
        col_indices: &[usize],
    ) -> Result<Rows, CoreError> {
        let cols: Vec<ArrayRef> =
            col_indices.iter().map(|&i| Arc::clone(batch.column(i))).collect();
        self.encode_slice(&cols)
    }

    pub(crate) fn encode_all(&mut self, batch: &RecordBatch) -> Result<Rows, CoreError> {
        self.encode_slice(batch.columns())
    }

    pub(crate) fn encode_optional(
        &mut self,
        batch: &RecordBatch,
        col_indices: &[usize],
    ) -> Result<Option<Rows>, CoreError> {
        if col_indices.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.encode_cols(batch, col_indices)?))
    }
}

/// Generic type-family single-PK fast path (`Int32`, `Int64`, `UInt64`, `Utf8View`) with
/// automatic fallback to cached `RowConverter` for composite PKs or other Arrow types.
pub(crate) enum PkKeySource<'a> {
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt64(&'a UInt64Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Utf8View(&'a StringViewArray),
    Rows { rows: Rows, null_masks: Vec<LogicalNullMask<'a>> },
}

impl<'a> PkKeySource<'a> {
    pub(crate) fn build(
        batch: &'a RecordBatch,
        key_indices: &[usize],
        conv: &mut CachedRowConverter,
    ) -> Result<Self, CoreError> {
        if key_indices.len() == 1 {
            let col = batch.column(key_indices[0]);
            match col.data_type() {
                DataType::Int32 => {
                    if let Some(a) = col.as_any().downcast_ref::<Int32Array>() {
                        return Ok(Self::Int32(a));
                    }
                }
                DataType::Int64 => {
                    if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                        return Ok(Self::Int64(a));
                    }
                }
                DataType::UInt64 => {
                    if let Some(a) = col.as_any().downcast_ref::<UInt64Array>() {
                        return Ok(Self::UInt64(a));
                    }
                }
                DataType::Utf8 => {
                    if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                        return Ok(Self::Utf8(a));
                    }
                }
                DataType::LargeUtf8 => {
                    if let Some(a) = col.as_any().downcast_ref::<LargeStringArray>() {
                        return Ok(Self::LargeUtf8(a));
                    }
                }
                DataType::Utf8View => {
                    if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                        return Ok(Self::Utf8View(a));
                    }
                }
                _ => {}
            }
        }
        let rows = conv.encode_cols(batch, key_indices)?;
        let null_masks = prepare_null_masks(batch, key_indices);
        Ok(Self::Rows { rows, null_masks })
    }

    #[inline]
    pub(crate) fn is_null(&self, r: usize) -> bool {
        match self {
            Self::Int32(a) => a.null_count() > 0 && a.is_null(r),
            Self::Int64(a) => a.null_count() > 0 && a.is_null(r),
            Self::UInt64(a) => a.null_count() > 0 && a.is_null(r),
            Self::Utf8(a) => a.null_count() > 0 && a.is_null(r),
            Self::LargeUtf8(a) => a.null_count() > 0 && a.is_null(r),
            Self::Utf8View(a) => a.null_count() > 0 && a.is_null(r),
            Self::Rows { null_masks, .. } => has_null_in_cols(null_masks, r),
        }
    }

    #[inline]
    pub(crate) fn encode_into<'b>(
        &self,
        tag: u8,
        r: usize,
        stack: &'b mut [u8; 10],
        heap: &'b mut Vec<u8>,
    ) -> &'b [u8] {
        match self {
            Self::Int64(a) => {
                stack[0] = tag;
                stack[1] = 0x11;
                stack[2..10].copy_from_slice(&a.value(r).to_le_bytes());
                &stack[..10]
            }
            Self::Int32(a) => {
                stack[0] = tag;
                stack[1] = 0x12;
                stack[2..6].copy_from_slice(&a.value(r).to_le_bytes());
                &stack[..6]
            }
            Self::UInt64(a) => {
                stack[0] = tag;
                stack[1] = 0x13;
                stack[2..10].copy_from_slice(&a.value(r).to_le_bytes());
                &stack[..10]
            }
            Self::Utf8(a) => {
                heap.clear();
                heap.push(tag);
                heap.push(0x14);
                heap.extend_from_slice(a.value(r).as_bytes());
                heap.as_slice()
            }
            Self::LargeUtf8(a) => {
                heap.clear();
                heap.push(tag);
                heap.push(0x14);
                heap.extend_from_slice(a.value(r).as_bytes());
                heap.as_slice()
            }
            Self::Utf8View(a) => {
                heap.clear();
                heap.push(tag);
                heap.push(0x14);
                heap.extend_from_slice(a.value(r).as_bytes());
                heap.as_slice()
            }
            Self::Rows { rows, .. } => {
                heap.clear();
                heap.push(tag);
                heap.push(0x00);
                heap.extend_from_slice(rows.row(r).as_ref());
                heap.as_slice()
            }
        }
    }
}

struct SchemaRegEntry {
    blob: Arc<[u8]>,
    blob_len: usize,
    schema: SchemaRef,
    schema_id: u32,
}

const SCHEMA_REG_CACHE_CAP: usize = 8;

/// Bounded per-cartridge cache for [`register_schema`] keyed by `(meta_blob Arc, Schema Arc)`
/// plus cached non-Dictionary decode `RowConverter`. Strong `Arc` handles prevent pointer ABA;
/// any snapshot restore, rollback, or DDL schema change swaps the `meta_blobs` `Arc` and misses.
#[derive(Default)]
pub(crate) struct SchemaRegCache {
    entries: Vec<SchemaRegEntry>,
    decode_conv: Option<(SchemaRef, RowConverter)>,
}

impl SchemaRegCache {
    pub(crate) fn register_schema(
        &mut self,
        state: &mut VNodeState,
        schema: &SchemaRef,
    ) -> Result<u32, CoreError> {
        if let Some(cur_blob) = state.get_meta_blob_arc(META_ROW_SCHEMAS) {
            let cur_len = cur_blob.len();
            for entry in &mut self.entries {
                if entry.blob_len == cur_len && Arc::ptr_eq(&entry.blob, cur_blob) {
                    if Arc::ptr_eq(&entry.schema, schema) {
                        return Ok(entry.schema_id);
                    }
                    if entry.schema.fields() == schema.fields() {
                        entry.schema = Arc::clone(schema);
                        return Ok(entry.schema_id);
                    }
                }
            }
        }
        let id = register_schema(state, schema.as_ref())?;
        if let Some(new_blob) = state.get_meta_blob_arc(META_ROW_SCHEMAS) {
            let entry = SchemaRegEntry {
                blob: Arc::clone(new_blob),
                blob_len: new_blob.len(),
                schema: Arc::clone(schema),
                schema_id: id,
            };
            if self.entries.len() >= SCHEMA_REG_CACHE_CAP {
                self.entries.remove(0);
            }
            self.entries.push(entry);
        }
        Ok(id)
    }

    pub(crate) fn decode_emitted_rows(
        &mut self,
        state: &VNodeState,
        target_schema: &SchemaRef,
        emitted: &EmittedRowBuf,
    ) -> Result<RecordBatch, CoreError> {
        decode_emitted_slice(
            state,
            target_schema,
            emitted.all_cur(),
            emitted.bytes(),
            emitted.ranges(),
            Some(&mut self.decode_conv),
        )
    }

    pub(crate) fn decode_emitted_slice(
        &mut self,
        state: &VNodeState,
        target_schema: &SchemaRef,
        all_cur: bool,
        bytes: &[u8],
        ranges: &[(u32, usize, usize)],
    ) -> Result<RecordBatch, CoreError> {
        decode_emitted_slice(
            state,
            target_schema,
            all_cur,
            bytes,
            ranges,
            Some(&mut self.decode_conv),
        )
    }
}

/// Hybrid output emitter: zero-copy pass-through or `take_record_batch` for input-batch rows,
/// decoding `arrow-row` ONLY for actual `-1` retracted rows from state.
pub(crate) struct HybridEmitBuf {
    input_rows: usize,
    is_identity: bool,
    ops: Vec<(usize, usize)>,
    retracted: EmittedRowBuf,
}

impl HybridEmitBuf {
    pub(crate) fn with_capacity(cur_schema_id: u32, input_rows: usize) -> Self {
        Self {
            input_rows,
            is_identity: true,
            ops: Vec::with_capacity(input_rows),
            retracted: EmittedRowBuf::with_capacity(cur_schema_id, 0),
        }
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.ops.len()
    }

    #[inline]
    pub(crate) fn push_input(&mut self, r: usize) {
        if self.ops.len() != r {
            self.is_identity = false;
        }
        self.ops.push((0, r));
    }

    #[inline]
    pub(crate) fn push_retracted(&mut self, schema_id: u32, row_bytes: &[u8]) {
        self.is_identity = false;
        let idx = self.retracted.len();
        self.retracted.push(schema_id, row_bytes);
        self.ops.push((1, idx));
    }

    pub(crate) fn finish(
        self,
        state: &VNodeState,
        input_payload: RecordBatch,
        schema_cache: &mut SchemaRegCache,
    ) -> Result<RecordBatch, CoreError> {
        let src_schema = input_payload.schema();
        if self.ops.is_empty() {
            return Ok(RecordBatch::new_empty(src_schema));
        }
        if self.retracted.is_empty() {
            if self.is_identity && self.ops.len() == self.input_rows {
                return Ok(input_payload);
            }
            let take_idx: Vec<u32> = self.ops.into_iter().map(|(_, r)| r as u32).collect();
            return Ok(take_record_batch(&input_payload, &UInt32Array::from(take_idx))?);
        }
        let retracted_batch =
            schema_cache.decode_emitted_rows(state, &src_schema, &self.retracted)?;
        let mut cols = Vec::with_capacity(src_schema.fields().len());
        for c in 0..src_schema.fields().len() {
            cols.push(interleave(
                &[
                    input_payload.column(c).as_ref(),
                    retracted_batch.column(c).as_ref(),
                ],
                &self.ops,
            )?);
        }
        let opts = RecordBatchOptions::new().with_row_count(Some(self.ops.len()));
        Ok(RecordBatch::try_new_with_options(src_schema, cols, &opts)?)
    }
}
