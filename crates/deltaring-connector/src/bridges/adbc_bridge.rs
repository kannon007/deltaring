//! Zero-copy ADBC / `RecordBatchReader` ingress & sink port (`adbc_core 0.25`).
//!
//! Normalizes incoming batches to Arrow `Utf8View`/`BinaryView`, routes NULL primary-key rows
//! into the 1-bit `dlq_mask` with attached `DlqEntry`, and scatters rows deterministically
//! across `VNode`s via `deterministic_hash64`.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchReader, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, Field, SchemaRef};
use arrow_select::take::take_record_batch;
use deltaring_core::{
    deterministic_hash64, frame_flags, normalize_to_views, CoreError, DlqErrorCode, FrameEnvelope,
    FrameKind, LazyDlqBuilder, DeltaBatch,
};

use crate::model::{ConnectorError, SplitDesc, TableSpec};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DmlKind {
    InsertAppend,
    UpsertByPk,
    DeleteByPk,
}

/// Lightweight SQL dialect contract (~150 lines per traditional RDBMS: SQL Server, Oracle, DB2, Greenplum)
/// mounted onto `AdbcBatchIngress` / `AdbcBatchSink`.
pub trait RdbmsDialect: Send + Sync {
    fn dialect_name(&self) -> &'static str;
    fn quote_ident(&self, ident: &str) -> Result<String, ConnectorError>;
    fn to_logical_field(&self, col_name: &str, raw_type: &str, precision: Option<i32>, scale: Option<i32>) -> Field;
    fn render_sql_type(&self, field: &Field) -> Result<String, ConnectorError>;
    fn build_next_split_query(&self, spec: &TableSpec, has_cursor: bool, target_rows: usize) -> Result<String, ConnectorError>;
    fn build_read_split_query(&self, spec: &TableSpec, split: &SplitDesc) -> Result<String, ConnectorError>;
    fn build_dml_sql(&self, spec: &TableSpec, kind: DmlKind) -> Result<String, ConnectorError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdbcPortConfig {
    pub pipeline_id: u32,
    pub table_id: u32,
    pub schema_ver: u32,
    pub vnode_count: u16,
    pub pk_columns: Vec<String>,
}

#[derive(Debug)]
pub enum AdbcPortError {
    InvalidConfig(String),
    Core(CoreError),
    Arrow(ArrowError),
    Adbc(String),
    Sink(String),
}

impl fmt::Display for AdbcPortError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(m) => write!(f, "invalid ADBC port config: {m}"),
            Self::Core(e) => write!(f, "ADBC port core error: {e}"),
            Self::Arrow(e) => write!(f, "ADBC port Arrow error: {e}"),
            Self::Adbc(e) => write!(f, "ADBC driver error: {e}"),
            Self::Sink(e) => write!(f, "ADBC sink error: {e}"),
        }
    }
}

impl std::error::Error for AdbcPortError {}
impl From<CoreError> for AdbcPortError { fn from(e: CoreError) -> Self { Self::Core(e) } }
impl From<ArrowError> for AdbcPortError { fn from(e: ArrowError) -> Self { Self::Arrow(e) } }
impl From<adbc_core::error::Error> for AdbcPortError { fn from(e: adbc_core::error::Error) -> Self { Self::Adbc(e.to_string()) } }

/// Sink trait for writing `DeltaBatch` frames into an ADBC-backed downstream target.
pub trait AdbcBatchSink {
    fn write_batch(&mut self, batch: &DeltaBatch) -> Result<u64, AdbcPortError>;
    fn commit_epoch(&mut self, epoch_id: u64) -> Result<(), AdbcPortError>;
    fn abort_epoch(&mut self, epoch_id: u64) -> Result<(), AdbcPortError>;
}

#[inline]
fn hash_to_vnode(hash: u64, vnode_count: u16) -> u16 { (hash % u64::from(vnode_count)) as u16 }

#[inline]
fn fallback_vnode(table_id: u32, vnode_count: u16) -> u16 {
    hash_to_vnode(deterministic_hash64(&table_id.to_le_bytes()), vnode_count)
}

/// Bridges `adbc_core::Statement` and `arrow_array::RecordBatchReader` sources into
/// VNode-scattered, view-normalized `DeltaBatch` frames.
#[derive(Debug)]
pub struct AdbcBatchIngress {
    config: AdbcPortConfig,
    expected_schema: Option<SchemaRef>,
    ingested_rows: u64,
    dlq_rows: u64,
}

impl AdbcBatchIngress {
    pub fn new(config: AdbcPortConfig) -> Result<Self, AdbcPortError> {
        if config.vnode_count == 0 {
            return Err(AdbcPortError::InvalidConfig("vnode_count must be >= 1".into()));
        }
        if config.pk_columns.is_empty() {
            return Err(AdbcPortError::InvalidConfig("pk_columns must be non-empty".into()));
        }
        let mut seen = HashSet::with_capacity(config.pk_columns.len());
        for col in &config.pk_columns {
            if col.trim().is_empty() {
                return Err(AdbcPortError::InvalidConfig("pk column name must be non-empty".into()));
            }
            if !seen.insert(col.as_str()) {
                return Err(AdbcPortError::InvalidConfig(format!("duplicate pk column '{col}'")));
            }
        }
        Ok(Self { config, expected_schema: None, ingested_rows: 0, dlq_rows: 0 })
    }

    pub fn new_keyless(config: AdbcPortConfig) -> Result<Self, AdbcPortError> {
        if config.vnode_count == 0 {
            return Err(AdbcPortError::InvalidConfig("vnode_count must be >= 1".into()));
        }
        Ok(Self { config, expected_schema: None, ingested_rows: 0, dlq_rows: 0 })
    }

    pub fn config(&self) -> &AdbcPortConfig { &self.config }
    pub fn ingested_rows(&self) -> u64 { self.ingested_rows }
    pub fn dlq_rows(&self) -> u64 { self.dlq_rows }

    pub fn reset_schema(&mut self, next_schema_ver: u32) {
        self.config.schema_ver = next_schema_ver;
        self.expected_schema = None;
    }

    pub fn ingest_batch(&mut self, raw: RecordBatch, epoch_id: u64, watermark_ts: i64) -> Result<Vec<DeltaBatch>, AdbcPortError> {
        let batch = normalize_to_views(raw)?;
        let rows = batch.num_rows();
        if rows == 0 { return Ok(Vec::new()); }

        let schema = batch.schema();
        if let Some(ref expected) = self.expected_schema {
            if expected.fields() != schema.fields() {
                return Err(AdbcPortError::InvalidConfig(
                    "ADBC batch schema drifted without schema_ver bump".into(),
                ));
            }
        }
        if self.config.pk_columns.is_empty() {
            let vnode = fallback_vnode(self.config.table_id, self.config.vnode_count);
            let env = FrameEnvelope::new_data(
                self.config.pipeline_id,
                self.config.table_id,
                vnode,
                epoch_id,
                watermark_ts,
                self.config.schema_ver,
                rows as u32,
            );
            let qb = DeltaBatch::try_new(env, batch, None, None)?;
            if self.expected_schema.is_none() {
                self.expected_schema = Some(schema);
            }
            self.ingested_rows = self.ingested_rows.saturating_add(rows as u64);
            return Ok(vec![qb]);
        }
        let mut pk_cols: Vec<ArrayRef> = Vec::with_capacity(self.config.pk_columns.len());
        let mut sort_fields: Vec<SortField> = Vec::with_capacity(self.config.pk_columns.len());
        for pk in &self.config.pk_columns {
            let idx = schema.index_of(pk).map_err(|_| CoreError::ColumnNotFound(pk.clone()))?;
            let col = Arc::clone(batch.column(idx));
            sort_fields.push(SortField::new(col.data_type().clone()));
            pk_cols.push(col);
        }

        let encoded_pks = RowConverter::new(sort_fields)?.convert_columns(&pk_cols)?;
        let fallback = fallback_vnode(self.config.table_id, self.config.vnode_count);
        let mut dlq = LazyDlqBuilder::new(rows);
        let mut row_vnodes: Vec<u16> = Vec::with_capacity(rows);
        let mut row_is_null_pk = vec![false; rows];
        let (mut single_vnode, mut multi_vnode) = (None, false);

        for (row, null_flag) in row_is_null_pk.iter_mut().enumerate() {
            let vnode = if pk_cols.iter().any(|c| c.is_null(row)) {
                *null_flag = true;
                dlq.mark_dirty(row, DlqErrorCode::ConstraintViolation);
                fallback
            } else {
                hash_to_vnode(deterministic_hash64(encoded_pks.row(row).as_ref()), self.config.vnode_count)
            };
            row_vnodes.push(vnode);
            match single_vnode {
                None => single_vnode = Some(vnode),
                Some(v) if v != vnode => multi_vnode = true,
                _ => {}
            }
        }

        let (dlq_mask, dlq_entries) = dlq.finish();
        let added_dlq = dlq_mask.as_ref().map_or(0, |m| m.count_set_bits()) as u64;

        let out = if !multi_vnode {
            let vnode = single_vnode.unwrap_or(fallback);
            let env = FrameEnvelope::new_data(self.config.pipeline_id, self.config.table_id, vnode, epoch_id, watermark_ts, self.config.schema_ver, rows as u32);
            let mut qb = DeltaBatch::try_new(env, batch, dlq_mask, None)?;
            qb.dlq_entries = dlq_entries;
            vec![qb]
        } else {
            let mut buckets: BTreeMap<u16, Vec<u32>> = BTreeMap::new();
            for (row, &vnode) in row_vnodes.iter().enumerate() {
                buckets.entry(vnode).or_default().push(row as u32);
            }
            let mut out = Vec::with_capacity(buckets.len());
            for (vnode, indices) in buckets {
                let local_rows = indices.len();
                let mut local_dlq = LazyDlqBuilder::new(local_rows);
                for (local_idx, &orig_row) in indices.iter().enumerate() {
                    if row_is_null_pk[orig_row as usize] {
                        local_dlq.mark_dirty(local_idx, DlqErrorCode::ConstraintViolation);
                    }
                }
                let sub_batch = take_record_batch(&batch, &UInt32Array::from(indices))?;
                let (local_mask, local_entries) = local_dlq.finish();
                let env = FrameEnvelope::new_data(self.config.pipeline_id, self.config.table_id, vnode, epoch_id, watermark_ts, self.config.schema_ver, local_rows as u32);
                let mut qb = DeltaBatch::try_new(env, sub_batch, local_mask, None)?;
                qb.dlq_entries = local_entries;
                out.push(qb);
            }
            out
        };

        if self.expected_schema.is_none() {
            self.expected_schema = Some(schema);
        }
        self.ingested_rows = self.ingested_rows.saturating_add(rows as u64);
        self.dlq_rows = self.dlq_rows.saturating_add(added_dlq);
        Ok(out)
    }

    pub fn ingest_reader<R: RecordBatchReader>(&mut self, reader: R, epoch_id: u64, watermark_ts: i64) -> Result<Vec<DeltaBatch>, AdbcPortError> {
        let mut frames = Vec::new();
        for batch_res in reader {
            frames.extend(self.ingest_batch(batch_res?, epoch_id, watermark_ts)?);
        }
        Ok(frames)
    }

    pub fn ingest_statement<S: adbc_core::Statement>(&mut self, stmt: &mut S, epoch_id: u64, watermark_ts: i64) -> Result<Vec<DeltaBatch>, AdbcPortError> {
        self.ingest_reader(stmt.execute()?, epoch_id, watermark_ts)
    }

    /// Emits a broadcast `EpochBarrier` frame spanning all active `VNode`s.
    pub fn emit_epoch_barrier(&self, schema: SchemaRef, epoch_id: u64, watermark_ts: i64) -> DeltaBatch {
        let mut env = FrameEnvelope::new_control(
            FrameKind::EpochBarrier, self.config.pipeline_id, self.config.table_id, 0, epoch_id, watermark_ts, self.config.schema_ver,
        );
        env.flags = frame_flags::BROADCAST_VNODE;
        DeltaBatch::new_control(env, schema)
    }
}

/// Generic host bridge binding an [`RdbmsDialect`] onto [`AdbcBatchIngress`] for split reads and DML generation.
#[derive(Debug)]
pub struct AdbcSqlBridge<D: RdbmsDialect> {
    pub dialect: D,
    pub ingress: AdbcBatchIngress,
}

impl<D: RdbmsDialect> AdbcSqlBridge<D> {
    pub fn new(dialect: D, ingress: AdbcBatchIngress) -> Self {
        Self { dialect, ingress }
    }

    pub fn execute_split<S: adbc_core::Statement>(
        &mut self,
        stmt: &mut S,
        spec: &TableSpec,
        split: &SplitDesc,
        epoch_id: u64,
        watermark_ts: i64,
    ) -> Result<Vec<DeltaBatch>, ConnectorError> {
        let sql = self.dialect.build_read_split_query(spec, split)?;
        stmt.set_sql_query(&sql)
            .map_err(|e| ConnectorError::Transport(format!("ADBC set_sql_query failed: {e}")))?;
        self.ingress
            .ingest_statement(stmt, epoch_id, watermark_ts)
            .map_err(|e| ConnectorError::Transport(e.to_string()))
    }

    pub fn render_dml(&self, spec: &TableSpec, kind: DmlKind) -> Result<String, ConnectorError> {
        self.dialect.build_dml_sql(spec, kind)
    }
}
