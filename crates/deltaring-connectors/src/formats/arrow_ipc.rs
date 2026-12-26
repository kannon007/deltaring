//! Native Apache Arrow IPC Stream Codec (`arrow-ipc 60.2`, `formats::arrow_ipc`).
//!
//! Zero-copy columnar wire encoding/decoding with optional `__op` (`0=Upsert, 1=Delete`) mapping
//! to DBSP Z-set weights & `RowKind`, isolating corrupt IPC frames via 1-bit `dlq_mask`.

use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions, UInt8Array};
use arrow_buffer::ScalarBuffer;
use arrow_cast::{can_cast_types, cast_with_options, CastOptions};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind, ORDERED_OP_COLUMN};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use super::arrow_ipc_guard::{prevalidate_ipc_stream_multi_bounds, MAX_IPC_UNCOMPRESSED_BYTES};
use super::{EncodedMessage, StreamFormatCodec};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ArrowIpcCodec;

type AlignedIpcBatch = (RecordBatch, Option<Vec<u8>>, Vec<(usize, DlqErrorCode)>);

fn align_ipc_batch_to_schema(
    rb: &RecordBatch,
    target_schema: &SchemaRef,
) -> Result<AlignedIpcBatch, ConnectorError> {
    let op_col = rb
        .schema()
        .index_of(ORDERED_OP_COLUMN)
        .ok()
        .and_then(|idx| rb.column(idx).as_any().downcast_ref::<UInt8Array>())
        .map(|arr| (0..arr.len()).map(|i| if arr.is_null(i) { 0 } else { arr.value(i) }).collect::<Vec<u8>>());

    if target_schema.fields().is_empty() {
        return Err(ConnectorError::Protocol(
            "Arrow IPC target schema has no data columns".into(),
        ));
    }
    let strict_opts = CastOptions { safe: false, ..Default::default() };
    let safe_opts = CastOptions { safe: true, ..Default::default() };
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target_schema.fields().len());
    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(target_schema.fields().len());
    let mut cast_dlq_rows: Vec<(usize, DlqErrorCode)> = Vec::new();
    for tf in target_schema.fields() {
        let idx = rb.schema().index_of(tf.name()).map_err(|_| {
            ConnectorError::Protocol(format!("Arrow IPC batch missing expected column '{}'", tf.name()))
        })?;
        let col = rb.column(idx);
        let aligned = if col.data_type() == tf.data_type() {
            Arc::clone(col)
        } else {
            match cast_with_options(col.as_ref(), tf.data_type(), &strict_opts) {
                Ok(casted) => casted,
                Err(strict_err) => {
                    if !can_cast_types(col.data_type(), tf.data_type()) {
                        return Err(ConnectorError::Arrow(strict_err));
                    }
                    let safe_casted = cast_with_options(col.as_ref(), tf.data_type(), &safe_opts)?;
                    let mut any_row_failed = false;
                    for r in 0..col.len() {
                        if col.is_valid(r) && safe_casted.is_null(r) {
                            any_row_failed = true;
                            cast_dlq_rows.push((r, DlqErrorCode::CastOrNumericOverflow));
                        }
                    }
                    if !any_row_failed {
                        return Err(ConnectorError::Arrow(strict_err));
                    }
                    safe_casted
                }
            }
        };
        let nullable = tf.is_nullable() || aligned.null_count() > 0;
        fields.push(Arc::new(
            Field::new(tf.name(), aligned.data_type().clone(), nullable).with_metadata(tf.metadata().clone()),
        ));
        cols.push(aligned);
    }
    let out_schema = Arc::new(Schema::new_with_metadata(fields, target_schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(rb.num_rows()));
    Ok((RecordBatch::try_new_with_options(out_schema, cols, &opts)?, op_col, cast_dlq_rows))
}

fn make_single_null_row(schema: &SchemaRef) -> Result<RecordBatch, ConnectorError> {
    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|f| {
            Arc::new(
                Field::new(f.name(), f.data_type().clone(), true)
                    .with_metadata(f.metadata().clone()),
            )
        })
        .collect();
    let cols: Vec<ArrayRef> = fields
        .iter()
        .map(|f| arrow_array::new_null_array(f.data_type(), 1))
        .collect();
    let null_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let opts = RecordBatchOptions::new().with_row_count(Some(1));
    Ok(RecordBatch::try_new_with_options(null_schema, cols, &opts)?)
}

impl StreamFormatCodec for ArrowIpcCodec {
    fn name(&self) -> &'static str { "arrow_ipc" }
    fn supports_cdc_ops(&self) -> bool { true }

    fn decode_batch(
        &self,
        records: &[(&[u8], i64)],
        target_schema: &SchemaRef,
        pipeline_id: u32,
        table_id: u32,
        epoch_id: u64,
    ) -> Result<ChangelogBatch, ConnectorError> {
        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut weights: Vec<i32> = Vec::new();
        let mut kinds: Vec<u8> = Vec::new();
        let mut dlq_rows: Vec<(usize, DlqErrorCode)> = Vec::new();
        let mut total_rows = 0usize;
        let mut max_ts = 0i64;
        let mut effective_schema = Arc::clone(target_schema);
        let mut deferred_corrupt = 0usize;

        for &(raw, ts_ms) in records {
            max_ts = max_ts.max(ts_ms);
            let parsed = prevalidate_ipc_stream_multi_bounds(raw, MAX_IPC_UNCOMPRESSED_BYTES)
                .map_err(|e| arrow_schema::ArrowError::InvalidArgumentError(e.to_string()))
                .and_then(|()| {
                    StreamReader::try_new(Cursor::new(raw), None).and_then(|reader| {
                        let stream_schema = reader.schema();
                        let mut local = Vec::new();
                        for item in reader {
                            local.push(item?);
                        }
                        Ok((stream_schema, local))
                    })
                });
            match parsed {
                Ok((stream_schema, rbs)) => {
                    if effective_schema.fields().is_empty() {
                        let non_op: Vec<Arc<Field>> = stream_schema
                            .fields()
                            .iter()
                            .filter(|f| f.name() != ORDERED_OP_COLUMN)
                            .cloned()
                            .collect();
                        if non_op.is_empty() {
                            deferred_corrupt += 1;
                            continue;
                        }
                        effective_schema = Arc::new(Schema::new_with_metadata(
                            non_op,
                            stream_schema.metadata().clone(),
                        ));
                        for _ in 0..deferred_corrupt {
                            batches.push(make_single_null_row(&effective_schema)?);
                            dlq_rows.push((total_rows, DlqErrorCode::ParseError));
                            weights.push(1);
                            kinds.push(RowKind::Insert as u8);
                            total_rows += 1;
                        }
                        deferred_corrupt = 0;
                    }
                    if rbs.is_empty() {
                        continue;
                    }
                    let mut frame_ok = true;
                    let mut aligned_local = Vec::with_capacity(rbs.len());
                    for rb in rbs {
                        match align_ipc_batch_to_schema(&rb, &effective_schema) {
                            Ok(triple) => aligned_local.push(triple),
                            Err(_) => {
                                frame_ok = false;
                                break;
                            }
                        }
                    }
                    if frame_ok {
                        for (ab, ops_opt, local_dlq) in aligned_local {
                            let n = ab.num_rows();
                            for (local_r, code) in local_dlq {
                                dlq_rows.push((total_rows + local_r, code));
                            }
                            if let Some(ops) = ops_opt {
                                for op in ops {
                                    if op == 1 {
                                        weights.push(-1);
                                        kinds.push(RowKind::Delete as u8);
                                    } else {
                                        weights.push(1);
                                        kinds.push(RowKind::Insert as u8);
                                    }
                                }
                            } else {
                                weights.extend(std::iter::repeat_n(1i32, n));
                                kinds.extend(std::iter::repeat_n(RowKind::Insert as u8, n));
                            }
                            total_rows += n;
                            batches.push(ab);
                        }
                    } else if !effective_schema.fields().is_empty() {
                        batches.push(make_single_null_row(&effective_schema)?);
                        dlq_rows.push((total_rows, DlqErrorCode::ParseError));
                        weights.push(1);
                        kinds.push(RowKind::Insert as u8);
                        total_rows += 1;
                    } else {
                        deferred_corrupt += 1;
                    }
                }
                Err(_) => {
                    if !effective_schema.fields().is_empty() {
                        batches.push(make_single_null_row(&effective_schema)?);
                        dlq_rows.push((total_rows, DlqErrorCode::ParseError));
                        weights.push(1);
                        kinds.push(RowKind::Insert as u8);
                        total_rows += 1;
                    } else {
                        deferred_corrupt += 1;
                    }
                }
            }
        }
        if deferred_corrupt > 0 {
            return Err(ConnectorError::Protocol(format!(
                "Arrow IPC decode received {deferred_corrupt} corrupt frame(s) with no resolvable schema"
            )));
        }

        let nullable_fields: Vec<Arc<Field>> = effective_schema
            .fields()
            .iter()
            .map(|f| {
                let any_null = batches.iter().any(|b| {
                    b.schema()
                        .index_of(f.name())
                        .ok()
                        .is_some_and(|i| b.column(i).null_count() > 0)
                });
                Arc::new(
                    Field::new(f.name(), f.data_type().clone(), f.is_nullable() || any_null)
                        .with_metadata(f.metadata().clone()),
                )
            })
            .collect();
        let out_schema = Arc::new(Schema::new_with_metadata(
            nullable_fields,
            effective_schema.metadata().clone(),
        ));
        let payload = if batches.is_empty() {
            RecordBatch::new_empty(out_schema)
        } else {
            let rebound: Vec<RecordBatch> = batches
                .into_iter()
                .map(|b| {
                    let opts = RecordBatchOptions::new().with_row_count(Some(b.num_rows()));
                    RecordBatch::try_new_with_options(Arc::clone(&out_schema), b.columns().to_vec(), &opts)
                })
                .collect::<Result<_, _>>()?;
            concat_batches(&out_schema, &rebound)?
        };
        dlq_rows.sort_by_key(|&(r, _)| r);
        let mut dlq = LazyDlqBuilder::new(total_rows);
        for (r, code) in dlq_rows {
            dlq.mark_dirty(r, code);
        }
        let (dlq_mask, dlq_entries) = dlq.finish();
        let has_neg = weights.iter().any(|&w| w != 1);
        let z_opt = has_neg.then(|| ScalarBuffer::from(weights));
        let env = FrameEnvelope::new_data(pipeline_id, table_id, 0, epoch_id, max_ts, 1, total_rows as u32);
        let mut db = DeltaBatch::try_new(env, payload, dlq_mask, z_opt)?;
        db.dlq_entries = dlq_entries;
        Ok(ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(kinds)))
    }

    fn encode_batch(
        &self,
        batch: &ChangelogBatch,
        _pk_columns: &[String],
    ) -> Result<Vec<EncodedMessage>, ConnectorError> {
        let rb = &batch.batch.payload;
        if rb.num_rows() == 0 {
            return Ok(Vec::new());
        }
        let synthesized_ops: Option<Vec<u8>> = if rb.schema().index_of(ORDERED_OP_COLUMN).is_ok() {
            None
        } else if let Some(ref kinds) = batch.row_kinds {
            Some(
                kinds
                    .iter()
                    .map(|&k| u8::from(k == RowKind::Delete as u8 || k == RowKind::UpdateBefore as u8))
                    .collect(),
            )
        } else if let Some(ref weights) = batch.batch.z_weights {
            weights
                .iter()
                .any(|&w| w < 0)
                .then(|| weights.iter().map(|&w| u8::from(w < 0)).collect())
        } else {
            None
        };
        let with_op = if let Some(ops) = synthesized_ops {
            let mut fields: Vec<Arc<Field>> = rb.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new(ORDERED_OP_COLUMN, DataType::UInt8, false)));
            let mut cols = rb.columns().to_vec();
            cols.push(Arc::new(UInt8Array::from(ops)));
            let opts = RecordBatchOptions::new().with_row_count(Some(rb.num_rows()));
            RecordBatch::try_new_with_options(
                Arc::new(Schema::new_with_metadata(fields, rb.schema().metadata().clone())),
                cols,
                &opts,
            )?
        } else {
            rb.clone()
        };
        let to_write = if batch.batch.dlq_mask.is_some() {
            let valid_mask: BooleanArray = (0..with_op.num_rows())
                .map(|r| Some(batch.batch.is_row_valid(r)))
                .collect();
            let filtered = filter_record_batch(&with_op, &valid_mask)?;
            if filtered.num_rows() == 0 {
                return Ok(Vec::new());
            }
            filtered
        } else {
            with_op
        };
        let mut buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut buf, to_write.schema().as_ref())?;
            writer.write(&to_write)?;
            writer.finish()?;
        }
        Ok(vec![EncodedMessage {
            key: None,
            value: Some(buf),
            timestamp_ms: Some(batch.batch.envelope.watermark_ts),
        }])
    }
}
