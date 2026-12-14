//! Zero-Prod-Write In-Memory Shadow Comparison Sink (`ShadowDiffSink`, Commercial `C3`).
//!
//! Implements [`SinkSchemaAdmin`] + [`TransactionalTableSink`] so baseline & candidate pipelines
//! execute full alignment + 3-path lowering with **ZERO real sink DB writes** (`prod_sink_writes == 0`).

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int8Array, RecordBatch, UInt8Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Schema, SchemaRef};
use deltaring_core::{
    deterministic_hash64, normalize_schema_to_views, normalize_to_views, DeltaBatch, FrameEnvelope,
};

use crate::fingerprint::{FingerprintMode, VNodeFingerprintTracker, MAX_FINGERPRINT_BUCKETS};
use crate::fingerprint_canon::{canonical_fingerprint_type, canonicalize_hash_column};
use crate::lowering::ORDERED_OP_COLUMN;
use crate::model::{ConnectorError, SinkCapabilities, TableId, TableSpec, WriteMode};
use crate::runner::dlq_codec::record_batch_row_to_json;
use crate::runner::shadow_report::{observe_numeric_batch_into, NumericColumnStats};
use crate::schema_planner::TableSchemaPlan;
use crate::sink_api::{PreparedToken, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, TransactionalTableSink};

pub const DEFAULT_SHADOW_MAX_TRACKED_KEYS: usize = 200_000;

#[derive(Clone, Debug)]
pub struct TrackedKeyState {
    pub pk_display: String,
    pub all_cols_hash: u64,
    pub common_cols_hash: u64,
    pub net_weight: i64,
    pub sample_json: String,
}

/// Zero-DB-write in-memory sink capturing PK hashes, 65,536-bucket homomorphic multiset
/// fingerprints, row counts, and streaming numeric statistics for C3 `shadow-diff`.
pub struct ShadowDiffSink {
    spec: TableSpec,
    caps: SinkCapabilities,
    key_diff_mode: &'static str,
    max_tracked_keys: usize,
    common_columns: Vec<String>,
    common_indices: Vec<usize>,
    common_view_schema: SchemaRef,
    full_view_schema: SchemaRef,
    pk_indices: Vec<usize>,
    pk_converter: Option<RowConverter>,
    full_converter: RowConverter,
    common_converter: Option<RowConverter>,
    fingerprint: Option<VNodeFingerprintTracker>,
    tracked_keys: BTreeMap<Vec<u8>, TrackedKeyState>,
    keys_truncated: bool,
    row_count: u64,
    numeric_stats: BTreeMap<String, NumericColumnStats>,
}

impl ShadowDiffSink {
    pub fn try_new(
        spec: TableSpec,
        caps: SinkCapabilities,
        common_columns: Vec<String>,
        max_tracked_keys: usize,
    ) -> Result<Self, ConnectorError> {
        let full_view_schema = normalize_schema_to_views(&spec.schema);
        let full_fields: Vec<SortField> = full_view_schema
            .fields()
            .iter()
            .map(|f| SortField::new(canonical_fingerprint_type(f)))
            .collect();
        let full_converter = RowConverter::new(full_fields)?;

        let mut pk_indices = Vec::with_capacity(spec.pk_columns.len());
        let mut pk_fields = Vec::with_capacity(spec.pk_columns.len());
        for pk in &spec.pk_columns {
            if let Ok(idx) = full_view_schema.index_of(pk) {
                pk_indices.push(idx);
                pk_fields.push(SortField::new(canonical_fingerprint_type(full_view_schema.field(idx))));
            }
        }
        let pk_converter = (!pk_fields.is_empty()).then(|| RowConverter::new(pk_fields)).transpose()?;

        let mut common_indices = Vec::with_capacity(common_columns.len());
        let mut common_schema_fields = Vec::with_capacity(common_columns.len());
        let mut common_sort_fields = Vec::with_capacity(common_columns.len());
        for name in &common_columns {
            if let Ok(idx) = full_view_schema.index_of(name) {
                let f = full_view_schema.field(idx);
                common_indices.push(idx);
                common_schema_fields.push(Arc::new(f.clone()));
                common_sort_fields.push(SortField::new(canonical_fingerprint_type(f)));
            }
        }
        let common_view_schema = Arc::new(Schema::new(common_schema_fields));
        let common_converter = (!common_sort_fields.is_empty())
            .then(|| RowConverter::new(common_sort_fields))
            .transpose()?;

        let common_pks: Vec<String> = spec
            .pk_columns
            .iter()
            .filter(|pk| common_view_schema.index_of(pk).is_ok())
            .cloned()
            .collect();
        let fingerprint = if !common_view_schema.fields().is_empty() {
            Some(VNodeFingerprintTracker::with_bucket_count(
                &common_view_schema,
                &common_pks,
                MAX_FINGERPRINT_BUCKETS,
                FingerprintMode::StatelessFullImage,
            )?)
        } else {
            None
        };

        let mut numeric_stats = BTreeMap::new();
        for f in spec.schema.fields() {
            if let Some(st) = NumericColumnStats::from_field(f) {
                numeric_stats.insert(f.name().clone(), st);
            }
        }

        let key_diff_mode = if pk_indices.is_empty() { "multiset_hash" } else { "primary_key" };
        Ok(Self {
            spec,
            caps,
            key_diff_mode,
            max_tracked_keys: max_tracked_keys.max(1),
            common_columns,
            common_indices,
            common_view_schema,
            full_view_schema,
            pk_indices,
            pk_converter,
            full_converter,
            common_converter,
            fingerprint,
            tracked_keys: BTreeMap::new(),
            keys_truncated: false,
            row_count: 0,
            numeric_stats,
        })
    }

    pub fn key_diff_mode(&self) -> &'static str { self.key_diff_mode }
    pub fn row_count(&self) -> u64 { self.row_count }
    pub fn keys_truncated(&self) -> bool { self.keys_truncated }
    pub fn tracked_keys(&self) -> &BTreeMap<Vec<u8>, TrackedKeyState> { &self.tracked_keys }
    pub fn numeric_stats(&self) -> &BTreeMap<String, NumericColumnStats> { &self.numeric_stats }
    pub fn fingerprint(&self) -> Option<&VNodeFingerprintTracker> { self.fingerprint.as_ref() }
    pub fn spec(&self) -> &TableSpec { &self.spec }
    pub fn common_columns(&self) -> &[String] { &self.common_columns }

    fn observe_batch(&mut self, raw: &RecordBatch, is_upsert: bool, sign: i8) -> Result<(), ConnectorError> {
        let nr = raw.num_rows();
        if nr == 0 { return Ok(()); }
        let view_batch = normalize_to_views(strip_ordered_op_col(raw)?)?;
        if view_batch.num_columns() != self.full_view_schema.fields().len() {
            return Err(ConnectorError::Protocol(format!(
                "shadow sink column mismatch: got {}, expected {}",
                view_batch.num_columns(), self.full_view_schema.fields().len()
            )));
        }

        observe_numeric_batch_into(&mut self.numeric_stats, &view_batch, sign);
        let norm_cols: Vec<ArrayRef> = view_batch
            .columns()
            .iter()
            .enumerate()
            .map(|(i, c)| canonicalize_hash_column(c, self.full_view_schema.field(i)))
            .collect();
        let full_rows = self.full_converter.convert_columns(&norm_cols)?;
        let common_rows = match self.common_converter {
            Some(ref conv) => {
                let ccols: Vec<ArrayRef> = self.common_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
                Some(conv.convert_columns(&ccols)?)
            }
            None => None,
        };

        if let Some(ref mut fp) = self.fingerprint {
            let fp_cols: Vec<ArrayRef> = self.common_indices.iter().map(|&i| Arc::clone(view_batch.column(i))).collect();
            let fp_rb = RecordBatch::try_new(Arc::clone(&self.common_view_schema), fp_cols)?;
            let weights = (sign < 0).then(|| arrow_buffer::ScalarBuffer::from(vec![-1i32; nr]));
            let qb = DeltaBatch::try_new(
                FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, nr as u32),
                fp_rb, None, weights,
            )?;
            fp.observe_zset_batch(&qb)?;
        }

        if let Some(ref pk_conv) = self.pk_converter {
            let pk_cols: Vec<ArrayRef> = self.pk_indices.iter().map(|&i| Arc::clone(&norm_cols[i])).collect();
            let pk_rows = pk_conv.convert_columns(&pk_cols)?;
            for r in 0..nr {
                let pk_bytes = pk_rows.row(r).as_ref().to_vec();
                let all_h = deterministic_hash64(full_rows.row(r).as_ref());
                let common_h = common_rows.as_ref().map_or(all_h, |cr| deterministic_hash64(cr.row(r).as_ref()));
                if let Some(existing) = self.tracked_keys.get_mut(&pk_bytes) {
                    let prev_pos = existing.net_weight > 0;
                    let next_w = if is_upsert && sign > 0 { 1 } else { existing.net_weight + i64::from(sign) };
                    if next_w == 0 {
                        self.tracked_keys.remove(&pk_bytes);
                    } else {
                        existing.net_weight = next_w;
                        existing.all_cols_hash = if next_w > 0 { all_h } else { 0 };
                        existing.common_cols_hash = if next_w > 0 { common_h } else { 0 };
                        existing.sample_json = if next_w > 0 {
                            record_batch_row_to_json(&view_batch, r)
                        } else {
                            "{\"_op\":\"delete\"}".into()
                        };
                    }
                    if !prev_pos && next_w > 0 {
                        self.row_count = self.row_count.saturating_add(1);
                    } else if prev_pos && next_w <= 0 {
                        self.row_count = self.row_count.saturating_sub(1);
                    }
                } else if sign > 0 {
                    self.row_count = self.row_count.saturating_add(1);
                    if self.tracked_keys.len() < self.max_tracked_keys {
                        let pk_display = format_pk_display(&view_batch, &self.pk_indices, r);
                        self.tracked_keys.insert(pk_bytes, TrackedKeyState {
                            pk_display, all_cols_hash: all_h, common_cols_hash: common_h,
                            net_weight: 1, sample_json: record_batch_row_to_json(&view_batch, r),
                        });
                    } else {
                        self.keys_truncated = true;
                    }
                } else if self.tracked_keys.len() < self.max_tracked_keys {
                    let pk_display = format_pk_display(&view_batch, &self.pk_indices, r);
                    self.tracked_keys.insert(pk_bytes, TrackedKeyState {
                        pk_display, all_cols_hash: 0, common_cols_hash: 0,
                        net_weight: i64::from(sign), sample_json: "{\"_op\":\"delete\"}".into(),
                    });
                } else {
                    self.keys_truncated = true;
                }
            }
        } else if sign > 0 {
            self.row_count = self.row_count.saturating_add(nr as u64);
        } else {
            self.row_count = self.row_count.saturating_sub(nr as u64);
        }
        Ok(())
    }

    fn observe_delete_keys(&mut self, key_batch: &RecordBatch) -> Result<(), ConnectorError> {
        let nr = key_batch.num_rows();
        let Some(ref pk_conv) = self.pk_converter else { return Ok(()); };
        if nr == 0 { return Ok(()); }
        let view_keys = normalize_to_views(key_batch.clone())?;
        let schema = view_keys.schema();
        let mut pk_cols = Vec::with_capacity(self.spec.pk_columns.len());
        let mut del_pk_indices = Vec::with_capacity(self.spec.pk_columns.len());
        for (ki, pk) in self.spec.pk_columns.iter().enumerate() {
            let idx = schema.index_of(pk).map_err(|_| ConnectorError::Protocol(format!("delete missing pk '{pk}'")))?;
            del_pk_indices.push(idx);
            pk_cols.push(canonicalize_hash_column(view_keys.column(idx), self.full_view_schema.field(self.pk_indices[ki])));
        }
        let pk_rows = pk_conv.convert_columns(&pk_cols)?;
        for r in 0..nr {
            let pk_bytes = pk_rows.row(r).as_ref().to_vec();
            if let Some(existing) = self.tracked_keys.get_mut(&pk_bytes) {
                let prev_pos = existing.net_weight > 0;
                let next_w = existing.net_weight - 1;
                if next_w == 0 {
                    self.tracked_keys.remove(&pk_bytes);
                } else {
                    existing.net_weight = next_w;
                    if next_w < 0 {
                        existing.all_cols_hash = 0;
                        existing.common_cols_hash = 0;
                        existing.sample_json = "{\"_op\":\"delete\"}".into();
                    }
                }
                if prev_pos && next_w <= 0 {
                    self.row_count = self.row_count.saturating_sub(1);
                }
            } else if self.tracked_keys.len() < self.max_tracked_keys {
                let pk_display = format_pk_display(&view_keys, &del_pk_indices, r);
                self.tracked_keys.insert(pk_bytes, TrackedKeyState {
                    pk_display, all_cols_hash: 0, common_cols_hash: 0,
                    net_weight: -1, sample_json: "{\"_op\":\"delete\"}".into(),
                });
            } else {
                self.keys_truncated = true;
            }
        }
        Ok(())
    }
}

impl SinkSchemaAdmin for ShadowDiffSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _table: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(Some(self.spec.clone())) }
    fn apply_plan(&mut self, _table: &TableId, _plan: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for ShadowDiffSink {
    fn table_id(&self) -> &TableId { &self.spec.id }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _txn_label: &str, _epoch_id: u64, _mode: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(b) | SinkWriteOp::OverwritePartition { batch: b, .. } => {
                self.observe_batch(b, false, 1)?;
                Ok(b.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                self.observe_batch(batch, true, 1)?;
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
                self.observe_delete_keys(keys)?;
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::DeleteExactRows(b) => {
                self.observe_batch(b, false, -1)?;
                Ok(b.num_rows() as u64)
            }
            SinkWriteOp::OrderedChangelog(cb) => {
                let rb = &cb.batch.payload;
                if let Some(op_col) = rb.column_by_name(ORDERED_OP_COLUMN) {
                    let clean = strip_ordered_op_col(rb)?;
                    if let Some(u8c) = op_col.as_any().downcast_ref::<UInt8Array>() {
                        for r in 0..rb.num_rows() {
                            self.observe_batch(&clean.slice(r, 1), true, if u8c.value(r) == 1 { -1 } else { 1 })?;
                        }
                    } else if let Some(i8c) = op_col.as_any().downcast_ref::<Int8Array>() {
                        for r in 0..rb.num_rows() {
                            self.observe_batch(&clean.slice(r, 1), true, if i8c.value(r) == 1 { -1 } else { 1 })?;
                        }
                    } else {
                        self.observe_batch(&clean, true, 1)?;
                    }
                } else {
                    self.observe_batch(rb, true, 1)?;
                }
                Ok(rb.num_rows() as u64)
            }
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, _epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Ok(SinkReceipt {
            sink_kind: "shadow_diff",
            epoch_or_version: 0,
            physical_rows_written: self.row_count,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _txn_label: &str, _token: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

fn strip_ordered_op_col(rb: &RecordBatch) -> Result<RecordBatch, ConnectorError> {
    let schema = rb.schema();
    let Some(op_idx) = schema.fields().iter().position(|f| f.name() == ORDERED_OP_COLUMN) else {
        return Ok(rb.clone());
    };
    let keep: Vec<usize> = (0..rb.num_columns()).filter(|&i| i != op_idx).collect();
    Ok(rb.project(&keep)?)
}

fn format_pk_display(batch: &RecordBatch, pk_indices: &[usize], row: usize) -> String {
    let schema = batch.schema();
    pk_indices
        .iter()
        .map(|&idx| {
            let name = schema.field(idx).name();
            let val = crate::runner::dlq_codec::arrow_cell_to_json(batch.column(idx), row);
            format!("{name}={val}")
        })
        .collect::<Vec<_>>()
        .join(",")
}
