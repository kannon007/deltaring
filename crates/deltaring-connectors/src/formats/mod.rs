//! Reusable Zero-DOM Columnar Stream Message Format Codecs (`deltaring-connectors::formats`).
//!
//! Pure Safe-Rust decoders/encoders converting raw message payload bytes `<->` `ChangelogBatch`
//! with strict 1-bit `dlq_mask` row isolation (never batch-killing on malformed rows):
//! - `CdcJsonCodec`: generic/Debezium CDC envelope (`op`/`before`/`after`/`ts_ms`) -> `+I/-U/+U/-D`
//! - `JsonlCodec`: flat JSON / JSONL -> typed Arrow (`Utf8View` / native primitives)
//! - `CsvCodec`: RFC 4180 CSV with configurable delimiter, quote, header mapping, null literal
//! - `ArrowIpcCodec`: native Apache Arrow IPC 60.2 stream with optional `__op` mapping
//! - `ProtobufCodec`: dynamic schema-driven Protobuf wire codec (`prost_types::FileDescriptorSet`)
//! - `RawBytesCodec`: zero-parse raw payload passthrough (`payload: BinaryView, ts_ms: Int64`)

pub mod arrow_ipc;
pub mod arrow_ipc_guard;
mod avro_encode;
mod avro_schema;
pub mod avro_wire;
pub(crate) mod columnar;
pub mod csv_codec;
pub(crate) mod json_scan;
pub mod jsonl;
pub mod proto_text;
pub mod protobuf;
mod protobuf_wire;
mod scalar_parse;
pub mod schema_registry;
mod sr_cache;
pub mod sr_codec;
mod sr_schema;
mod sr_scrub;

use std::sync::Arc;

use arrow_array::{
    builder::{BinaryViewBuilder, Int64Builder},
    Array, BinaryArray, BinaryViewArray, LargeBinaryArray, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::{
    columns_to_arrow_schema, ChangelogBatch, ConnectorError, RowKind, StreamFormatConfig,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::auth_crypto::base64_decode;

pub use arrow_ipc::ArrowIpcCodec;
pub use avro_wire::AvroWireCodec;
pub use csv_codec::CsvCodec;
pub use jsonl::{CdcJsonCodec, JsonlCodec};
pub use protobuf::ProtobufCodec;
pub use schema_registry::{RegisteredSchema, SchemaRegistryClient};
pub use sr_codec::SchemaRegistryCodec;

/// Single encoded stream record ready for Kafka / message-bus production.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedMessage {
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub timestamp_ms: Option<i64>,
}

/// Unified trait for columnar stream message format codecs.
pub trait StreamFormatCodec: Send + Sync {
    fn name(&self) -> &'static str;

    /// Returns `true` if this codec preserves changelog operations (`Insert`/`Upsert`/`Delete`)
    /// on the wire rather than flattening deletes into normal insert records.
    fn supports_cdc_ops(&self) -> bool {
        false
    }

    /// Decodes raw `(payload_bytes, record_timestamp_ms)` slices directly into a [`ChangelogBatch`],
    /// isolating malformed records via 1-bit `dlq_mask` instead of failing the batch.
    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError>;

    /// Encodes a [`ChangelogBatch`] into stream records with deterministic PK partitioning keys.
    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError>;
}

/// Raw opaque payload passthrough codec (`payload: BinaryView, ts_ms: Int64`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RawBytesCodec;

impl RawBytesCodec {
    pub fn default_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("payload", DataType::BinaryView, false),
            Field::new("ts_ms", DataType::Int64, false),
        ]))
    }
}

impl StreamFormatCodec for RawBytesCodec {
    fn name(&self) -> &'static str {
        "raw"
    }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        _target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let mut p_builder = BinaryViewBuilder::with_capacity(records.len());
        let mut t_builder = Int64Builder::with_capacity(records.len());
        let mut max_ts = 0i64;
        for &(raw, ts) in records {
            max_ts = max_ts.max(ts);
            p_builder.append_value(raw);
            t_builder.append_value(ts);
        }
        let rb = RecordBatch::try_new(
            Self::default_schema(),
            vec![Arc::new(p_builder.finish()), Arc::new(t_builder.finish())],
        )?;
        let env = FrameEnvelope::new_data(pipeline_id, table_id, 0, epoch_id, max_ts, 1, records.len() as u32);
        let db = DeltaBatch::try_new(env, rb, None, None)?;
        let kinds = vec![RowKind::Insert as u8; records.len()];
        Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(arrow_buffer::ScalarBuffer::from(kinds)))
    }

    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let rb = &batch.batch.payload;
        let schema = rb.schema();
        let pk_indices: Vec<usize> = pk_columns.iter().filter_map(|p| schema.index_of(p).ok()).collect();
        let payload_col = schema.index_of("payload").unwrap_or(0);
        let mut out = Vec::with_capacity(rb.num_rows());
        for row in 0..rb.num_rows() {
            if !batch.batch.is_row_valid(row) {
                continue;
            }
            let key = extract_pk_key_bytes(rb, &pk_indices, row)?;
            let col = rb.column(payload_col);
            let bytes = if col.is_null(row) {
                None
            } else if let Some(a) = col.as_any().downcast_ref::<BinaryViewArray>() {
                Some(a.value(row).to_vec())
            } else if let Some(a) = col.as_any().downcast_ref::<BinaryArray>() {
                Some(a.value(row).to_vec())
            } else if let Some(a) = col.as_any().downcast_ref::<LargeBinaryArray>() {
                Some(a.value(row).to_vec())
            } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                Some(a.value(row).as_bytes().to_vec())
            } else if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                Some(a.value(row).as_bytes().to_vec())
            } else {
                let mut tmp = String::new();
                columnar::write_arrow_cell_text(&mut tmp, col.as_ref(), row)?;
                Some(tmp.into_bytes())
            };
            out.push(EncodedMessage {
                key,
                value: bytes,
                timestamp_ms: Some(batch.batch.envelope.watermark_ts),
            });
        }
        Ok(out)
    }
}

/// Builds a concrete [`StreamFormatCodec`] and its resolved Arrow [`SchemaRef`] from [`StreamFormatConfig`].
pub fn build_stream_codec(
    cfg: &StreamFormatConfig,
) -> Result<(Arc<dyn StreamFormatCodec>, SchemaRef), ConnectorError> {
    match cfg {
        StreamFormatConfig::Raw => Ok((Arc::new(RawBytesCodec), RawBytesCodec::default_schema())),
        StreamFormatConfig::CdcJson {
            op_field,
            before_field,
            after_field,
            ts_field,
            columns,
        } => {
            let schema = columns_to_arrow_schema(columns)?;
            Ok((
                Arc::new(CdcJsonCodec {
                    op_field: op_field.clone(),
                    before_field: before_field.clone(),
                    after_field: after_field.clone(),
                    ts_field: ts_field.clone(),
                }),
                schema,
            ))
        }
        StreamFormatConfig::Jsonl { columns } => {
            let schema = columns_to_arrow_schema(columns)?;
            Ok((Arc::new(JsonlCodec), schema))
        }
        StreamFormatConfig::Csv {
            delimiter,
            has_header,
            quote,
            columns,
        } => {
            let codec = CsvCodec {
                delimiter: *delimiter,
                quote: *quote,
                escape: None,
                has_header: *has_header,
                null_literal: None,
            };
            codec.validate()?;
            let schema = columns_to_arrow_schema(columns)?;
            Ok((Arc::new(codec), schema))
        }
        StreamFormatConfig::ArrowIpc { columns } => {
            let schema = columns_to_arrow_schema(columns)?;
            Ok((Arc::new(ArrowIpcCodec), schema))
        }
        StreamFormatConfig::Protobuf {
            descriptor_path,
            descriptor_b64,
            message_name,
            columns,
        } => {
            let bytes = if let Some(ref p) = descriptor_path {
                std::fs::read(p).map_err(|e| {
                    ConnectorError::InvalidInput(format!("failed to read protobuf descriptor '{}': {e}", p.display()))
                })?
            } else if let Some(ref b64) = descriptor_b64 {
                base64_decode(b64).map_err(|e| {
                    ConnectorError::InvalidInput(format!("invalid base64 in protobuf 'descriptor_b64': {e}"))
                })?
            } else {
                return Err(ConnectorError::InvalidInput(
                    "protobuf format requires descriptor_path or descriptor_b64".into(),
                ));
            };
            let codec = ProtobufCodec::from_descriptor_set_bytes(&bytes, message_name)?;
            let schema = if columns.is_empty() {
                codec.default_schema()
            } else {
                columns_to_arrow_schema(columns)?
            };
            Ok((Arc::new(codec), schema))
        }
        StreamFormatConfig::SchemaRegistry { .. } => Err(ConnectorError::InvalidInput(
            "schema_registry format requires SchemaRegistryConfig (use SchemaRegistryCodec::from_config)".into(),
        )),
    }
}

/// Extracts deterministic composite key bytes for a row across `pk_indices` (delimited by `0x1F`).
pub(crate) fn extract_pk_key_bytes(
    rb: &RecordBatch,
    pk_indices: &[usize],
    row: usize,
) -> Result<Option<Vec<u8>>, ConnectorError> {
    if pk_indices.is_empty() {
        return Ok(None);
    }
    let mut out = String::new();
    for (pos, &ci) in pk_indices.iter().enumerate() {
        if pos > 0 {
            out.push('\x1f');
        }
        let _ = columnar::write_arrow_cell_text(&mut out, rb.column(ci).as_ref(), row)?;
    }
    Ok(Some(out.into_bytes()))
}
