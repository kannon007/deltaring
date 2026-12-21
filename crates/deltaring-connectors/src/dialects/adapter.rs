//! Unified [`AdbcDialectSource`] Mounting [`EnterpriseRdbmsDialect`] Onto [`AdbcBatchIngress`].

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    AdbcBatchIngress, AdbcPortConfig, ConnectorError, NamespaceFilter, OpaqueCursor, RdbmsDialect,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use super::adbc_exec::guard_delta_batch_lobs;
use super::enterprise::EnterpriseRdbmsDialect;
use super::DialectSplitBounds;

/// Execution port for an ADBC-backed traditional RDBMS connection (`adbc_core::Statement` or mock).
pub trait AdbcDialectExecutor {
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError>;
    fn inspect_table(&mut self, dialect: &dyn RdbmsDialect, table: &TableId) -> Result<Option<TableSpec>, ConnectorError>;
    fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError>;
    fn execute_sql(&mut self, sql: &str) -> Result<(), ConnectorError>;
    fn bulk_load_stage(&mut self, stage_table: &str, batch: &RecordBatch) -> Result<u64, ConnectorError>;
    fn begin_tx(&mut self) -> Result<(), ConnectorError>;
    fn commit_tx(&mut self) -> Result<(), ConnectorError>;
    fn rollback_tx(&mut self) -> Result<(), ConnectorError>;
    fn max_lob_bytes(&self) -> Option<usize> { None }
}

impl<T: AdbcDialectExecutor + ?Sized> AdbcDialectExecutor for &mut T {
    fn list_tables(&mut self, f: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { (**self).list_tables(f) }
    fn inspect_table(&mut self, d: &dyn RdbmsDialect, t: &TableId) -> Result<Option<TableSpec>, ConnectorError> { (**self).inspect_table(d, t) }
    fn query_batches(&mut self, s: &str, p: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> { (**self).query_batches(s, p) }
    fn execute_sql(&mut self, s: &str) -> Result<(), ConnectorError> { (**self).execute_sql(s) }
    fn bulk_load_stage(&mut self, st: &str, b: &RecordBatch) -> Result<u64, ConnectorError> { (**self).bulk_load_stage(st, b) }
    fn begin_tx(&mut self) -> Result<(), ConnectorError> { (**self).begin_tx() }
    fn commit_tx(&mut self) -> Result<(), ConnectorError> { (**self).commit_tx() }
    fn rollback_tx(&mut self) -> Result<(), ConnectorError> { (**self).rollback_tx() }
    fn max_lob_bytes(&self) -> Option<usize> { (**self).max_lob_bytes() }
}

/// Scans `sql` outside quoted literals/identifiers for `@<name>` / `:<name>` placeholders and
/// expands `params` via zero-copy `Arc::clone` into a 1-to-1 positional column [`RecordBatch`] (`C-07`).
pub fn align_params_to_sql_placeholders(sql: &str, params: &RecordBatch) -> Result<RecordBatch, ConnectorError> {
    let bytes = sql.as_bytes();
    let (mut i, mut names) = (0, Vec::new());
    while i < bytes.len() {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b'\'' { i += 1; } else { break; }
                    } else { i += 1; }
                }
            }
            b'"' => { i += 1; while i < bytes.len() && bytes[i] != b'"' { i += 1; } i += usize::from(i < bytes.len()); }
            b'[' => {
                i += 1;
                while i < bytes.len() {
                    if bytes[i] == b']' {
                        i += 1;
                        if i < bytes.len() && bytes[i] == b']' { i += 1; } else { break; }
                    } else { i += 1; }
                }
            }
            b'@' | b':' => {
                if i + 1 < bytes.len() && bytes[i + 1] == bytes[i] { i += 2; continue; }
                let start = i + 1;
                let mut end = start;
                while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') { end += 1; }
                if end > start { names.push(&sql[start..end]); }
                i = end;
            }
            _ => i += 1,
        }
    }
    if names.is_empty() { return Ok(params.clone()); }
    let schema = params.schema();
    let mut seen: HashMap<&str, usize> = HashMap::with_capacity(schema.fields().len());
    let (mut fields, mut cols) = (Vec::with_capacity(names.len()), Vec::with_capacity(names.len()));
    for name in names {
        let idx = schema
            .index_of(name)
            .map_err(|_| ConnectorError::InvalidInput(format!("SQL placeholder '{name}' missing in bound params")))?;
        let f = schema.field(idx);
        let cnt = seen.entry(name).or_insert(0);
        let col_name = if *cnt == 0 { name.to_string() } else { format!("{name}__{cnt}") };
        *cnt += 1;
        fields.push(Field::new(col_name, f.data_type().clone(), f.is_nullable()));
        cols.push(Arc::clone(params.column(idx)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).map_err(|e| ConnectorError::Protocol(e.to_string()))
}

fn encode_single_row_ipc(batch: &RecordBatch) -> Result<Vec<u8>, ConnectorError> {
    let mut buf = Vec::new();
    let mut w = StreamWriter::try_new(&mut buf, batch.schema().as_ref()).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    w.write(batch).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    w.finish().map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    Ok(buf)
}

fn decode_single_row_ipc(bytes: &[u8]) -> Result<RecordBatch, ConnectorError> {
    let mut r = StreamReader::try_new(Cursor::new(bytes), None).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    r.next()
        .ok_or_else(|| ConnectorError::Protocol("empty split cursor IPC".into()))?
        .map_err(|e| ConnectorError::Protocol(e.to_string()))
}

fn append_rv_params(base: Option<RecordBatch>, rv_low: Option<u64>, rv_high: Option<u64>) -> Result<Option<RecordBatch>, ConnectorError> {
    let (Some(lo), Some(hi)) = (rv_low, rv_high) else { return Ok(base); };
    let (mut fields, mut cols) = match base {
        Some(b) => (
            b.schema().fields().iter().map(|f| (**f).clone()).collect::<Vec<_>>(),
            b.columns().to_vec(),
        ),
        None => (Vec::with_capacity(2), Vec::with_capacity(2)),
    };
    fields.push(Field::new("rv_low", DataType::Int64, false));
    cols.push(Arc::new(Int64Array::from(vec![lo as i64])));
    fields.push(Field::new("rv_high", DataType::Int64, false));
    cols.push(Arc::new(Int64Array::from(vec![hi as i64])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
        .map(Some)
        .map_err(|e| ConnectorError::Protocol(e.to_string()))
}

fn combine_bound_params(low: Option<&RecordBatch>, high: Option<&RecordBatch>) -> Result<Option<RecordBatch>, ConnectorError> {
    match (low, high) {
        (None, None) => Ok(None),
        (Some(b), None) | (None, Some(b)) => {
            let prefix = if low.is_some() { "low" } else { "high" };
            let fields: Vec<Field> = b.schema().fields().iter().enumerate()
                .map(|(i, f)| Field::new(format!("{prefix}{i}"), f.data_type().clone(), f.is_nullable()))
                .collect();
            RecordBatch::try_new(Arc::new(Schema::new(fields)), b.columns().to_vec())
                .map(Some)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))
        }
        (Some(lo), Some(hi)) => {
            let mut fields = Vec::with_capacity(lo.num_columns() + hi.num_columns());
            let mut cols: Vec<ArrayRef> = Vec::with_capacity(lo.num_columns() + hi.num_columns());
            for (i, f) in lo.schema().fields().iter().enumerate() {
                fields.push(Field::new(format!("low{i}"), f.data_type().clone(), f.is_nullable()));
                cols.push(Arc::clone(lo.column(i)));
            }
            for (i, f) in hi.schema().fields().iter().enumerate() {
                fields.push(Field::new(format!("high{i}"), f.data_type().clone(), f.is_nullable()));
                cols.push(Arc::clone(hi.column(i)));
            }
            RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)
                .map(Some)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))
        }
    }
}

#[derive(Serialize, Deserialize)]
struct AdbcSplitCursorWire {
    last_ipc: Option<Vec<u8>>,
    exhausted: bool,
    #[serde(default)]
    snapshot_scn: Option<u64>,
    #[serde(default)]
    last_rowversion: Option<u64>,
    #[serde(default)]
    rowid_range: bool,
}

#[derive(Serialize, Deserialize)]
struct AdbcSplitPayload {
    bounds: DialectSplitBounds,
    low_ipc: Option<Vec<u8>>,
    high_ipc: Option<Vec<u8>>,
}

pub struct AdbcDialectSource<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> {
    dialect: D,
    base_cfg: AdbcPortConfig,
    exec: E,
    next_split_id: u64,
    consistent_snapshot: bool,
    pinned_scn: Option<u64>,
    snapshot_tx_started: bool,
    rowversion_low: Option<u64>,
    rowversion_high: Option<u64>,
    rowid_splits: bool,
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> AdbcDialectSource<D, E> {
    pub fn new(dialect: D, exec: E, cfg: AdbcPortConfig) -> Result<Self, ConnectorError> {
        if cfg.vnode_count == 0 || !cfg.vnode_count.is_power_of_two() {
            return Err(ConnectorError::InvalidInput("AdbcPortConfig vnode_count must be power of two".into()));
        }
        Ok(Self {
            dialect, base_cfg: cfg, exec, next_split_id: 0, consistent_snapshot: false,
            pinned_scn: None, snapshot_tx_started: false, rowversion_low: None,
            rowversion_high: None, rowid_splits: false,
        })
    }

    pub fn with_consistent_snapshot(mut self, enabled: bool) -> Self { self.consistent_snapshot = enabled; self }
    pub fn with_snapshot_scn(mut self, scn: u64) -> Self { self.pinned_scn = Some(scn); self }
    pub fn with_rowversion_cursor(mut self, low_rv: u64) -> Self { self.rowversion_low = Some(low_rv); self }
    pub fn with_rowid_splits(mut self, enabled: bool) -> Self { self.rowid_splits = enabled; self }
    pub fn executor(&self) -> &E { &self.exec }
    pub fn executor_mut(&mut self) -> &mut E { &mut self.exec }
    pub fn pinned_snapshot_scn(&self) -> Option<u64> { self.pinned_scn }
    pub fn last_rowversion(&self) -> Option<u64> { self.rowversion_high }
    pub fn rowversion_opaque_cursor(&self) -> Option<OpaqueCursor> {
        self.rowversion_high.map(|rv| OpaqueCursor::opaque_token(format!("mssql_rv:{rv}").into_bytes()))
    }

    #[allow(clippy::type_complexity)]
    fn ensure_snapshot_context(&mut self, cursor_scn: Option<u64>, cursor_rv_high: Option<u64>) -> Result<(Option<u64>, Option<u64>, Option<u64>), ConnectorError> {
        if let Some(scn) = cursor_scn {
            self.pinned_scn = Some(scn);
        } else if self.consistent_snapshot && self.pinned_scn.is_none() {
            if let Some(scn) = self.dialect.resolve_snapshot_scn(&mut self.exec)? {
                self.pinned_scn = Some(scn);
            } else if !self.snapshot_tx_started {
                if let Some(sql) = self.dialect.begin_snapshot_isolation_sql() {
                    self.exec.execute_sql(sql)?;
                    self.snapshot_tx_started = true;
                }
            }
        }
        if let Some(hi) = cursor_rv_high {
            self.rowversion_high = Some(hi);
            self.rowversion_low.get_or_insert(0);
        } else if self.dialect.rowversion_column_name().is_some() && self.rowversion_high.is_none() {
            if let Some(hi) = self.dialect.resolve_rowversion_upper(&mut self.exec)? {
                self.rowversion_high = Some(hi);
                self.rowversion_low.get_or_insert(0);
            }
        }
        Ok((self.pinned_scn, self.rowversion_low, self.rowversion_high))
    }

    pub fn is_snapshot_tx_open(&self) -> bool { self.snapshot_tx_started }

    /// Explicitly closes any open read-only snapshot isolation transaction (e.g. MSSQL `SNAPSHOT`).
    /// Safe to invoke multiple times; also invoked automatically on [`Drop`].
    pub fn finish_snapshot(&mut self) -> Result<(), ConnectorError> {
        self.close_snapshot_tx_if_open()
    }

    fn close_snapshot_tx_if_open(&mut self) -> Result<(), ConnectorError> {
        if self.snapshot_tx_started {
            self.snapshot_tx_started = false;
            self.exec.execute_sql("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;")?;
        }
        Ok(())
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> Drop for AdbcDialectSource<D, E> {
    fn drop(&mut self) {
        let _ = self.close_snapshot_tx_if_open();
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> SourceMetadata for AdbcDialectSource<D, E> {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { self.exec.list_tables(filter) }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.exec.inspect_table(&self.dialect, table)?
            .ok_or_else(|| ConnectorError::InvalidInput(format!("ADBC table not found: {table}")))
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> SplitEnumerator for AdbcDialectSource<D, E> {
    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let prev = match cursor {
            Some(c) => serde_json::from_slice::<AdbcSplitCursorWire>(&c.0)
                .map_err(|e| ConnectorError::Protocol(format!("invalid AdbcSplitCursorWire: {e}")))?,
            None => AdbcSplitCursorWire {
                last_ipc: None, exhausted: false, snapshot_scn: self.pinned_scn,
                last_rowversion: None, rowid_range: false,
            },
        };
        if prev.exhausted {
            return Ok(None);
        }
        let (scn, rv_low, rv_high) = self.ensure_snapshot_context(prev.snapshot_scn, prev.last_rowversion)?;
        let rv_col = self.dialect.rowversion_column_name().map(str::to_string);
        let mk_bounds = |lo: bool, hi: bool, rowid: bool| DialectSplitBounds {
            has_lower_excl: lo, has_upper_incl: hi, snapshot_scn: scn, rowid_range: rowid,
            rowversion_column: rv_col.clone(), rowversion_low: rv_low, rowversion_high: rv_high,
        };

        if spec.pk_columns.is_empty() && !self.rowid_splits {
            self.next_split_id += 1;
            let p = AdbcSplitPayload { bounds: mk_bounds(false, false, false), low_ipc: None, high_ipc: None };
            let next_c = AdbcSplitCursorWire { last_ipc: None, exhausted: true, snapshot_scn: scn, last_rowversion: rv_high, rowid_range: false };
            return Ok(Some((
                SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&p).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
                SplitCursor(serde_json::to_vec(&next_c).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
            )));
        }

        let use_rowid = spec.pk_columns.is_empty() && self.rowid_splits;
        let low_rb = prev.last_ipc.as_deref().map(decode_single_row_ipc).transpose()?;
        let bound_low = low_rb.as_ref().map(|b| self.dialect.rename_next_split_params(b)).transpose()?;
        let lookahead_params = append_rv_params(bound_low, rv_low, rv_high)?;
        let sql = if use_rowid {
            self.dialect
                .build_rowid_lookahead_query(spec, prev.last_ipc.is_some(), target_rows, scn)?
                .ok_or_else(|| ConnectorError::InvalidInput("dialect does not support ROWID splits".into()))?
        } else {
            self.dialect.build_lookahead_split_query_with_ctx(
                spec, prev.last_ipc.is_some(), target_rows, scn, rv_col.as_deref(),
            )?
        };
        let batches = self.exec.query_batches(&sql, lookahead_params.as_ref())?;
        let total_lookahead: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let hi_rb = batches.into_iter().find(|b| b.num_rows() > 0).map(|b| b.slice(0, 1));

        self.next_split_id += 1;
        let low_ipc = prev.last_ipc;
        match hi_rb {
            Some(hi) => {
                let has_more = total_lookahead >= 2;
                let hi_ipc = encode_single_row_ipc(&hi)?;
                let p = AdbcSplitPayload {
                    bounds: mk_bounds(low_ipc.is_some(), has_more, use_rowid),
                    low_ipc,
                    high_ipc: has_more.then(|| hi_ipc.clone()),
                };
                let next_c = AdbcSplitCursorWire {
                    last_ipc: has_more.then_some(hi_ipc),
                    exhausted: !has_more,
                    snapshot_scn: scn,
                    last_rowversion: rv_high,
                    rowid_range: use_rowid,
                };
                Ok(Some((
                    SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&p).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
                    SplitCursor(serde_json::to_vec(&next_c).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
                )))
            }
            None => {
                let p = AdbcSplitPayload { bounds: mk_bounds(low_ipc.is_some(), false, use_rowid), low_ipc, high_ipc: None };
                let next_c = AdbcSplitCursorWire {
                    last_ipc: None, exhausted: true, snapshot_scn: scn, last_rowversion: rv_high, rowid_range: use_rowid,
                };
                Ok(Some((
                    SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&p).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
                    SplitCursor(serde_json::to_vec(&next_c).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
                )))
            }
        }
    }
}

impl<D: EnterpriseRdbmsDialect, E: AdbcDialectExecutor> SplitReader for AdbcDialectSource<D, E> {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: AdbcSplitPayload = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let raw_split = SplitDesc {
            split_id: split.split_id,
            payload: serde_json::to_vec(&p.bounds).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
        };
        let sql = self.dialect.build_read_split_query(spec, &raw_split)?;
        let lo = p.low_ipc.as_deref().map(decode_single_row_ipc).transpose()?;
        let hi = p.high_ipc.as_deref().map(decode_single_row_ipc).transpose()?;
        let pk_params = combine_bound_params(lo.as_ref(), hi.as_ref())?;
        let params = append_rv_params(pk_params, p.bounds.rowversion_low, p.bounds.rowversion_high)?;
        let raw_batches = self.exec.query_batches(&sql, params.as_ref())?;
        let lob_limit = self.exec.max_lob_bytes();
        let mut tbl_cfg = self.base_cfg.clone();
        tbl_cfg.pk_columns.clone_from(&spec.pk_columns);
        let mut ingress = if tbl_cfg.pk_columns.is_empty() {
            AdbcBatchIngress::new_keyless(tbl_cfg)
        } else {
            AdbcBatchIngress::new(tbl_cfg)
        }
        .map_err(|e| ConnectorError::InvalidInput(e.to_string()))?;
        let mut qbs = Vec::new();
        for rb in raw_batches {
            for qb in ingress.ingest_batch(rb, split.split_id.max(1), 0).map_err(|e| ConnectorError::Protocol(e.to_string()))? {
                let guarded = match lob_limit {
                    Some(lim) => guard_delta_batch_lobs(qb, lim)?,
                    None => qb,
                };
                qbs.push(guarded);
            }
        }
        Ok(Box::new(qbs.into_iter().map(Ok)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialects::SqlServerDialect;
    use std::sync::{Arc, Mutex};

    struct MockMsExec(Arc<Mutex<Vec<String>>>);
    impl AdbcDialectExecutor for MockMsExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, _: &str, _: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> { Ok(Vec::new()) }
        fn execute_sql(&mut self, sql: &str) -> Result<(), ConnectorError> {
            self.0.lock().unwrap().push(sql.to_string());
            Ok(())
        }
        fn bulk_load_stage(&mut self, _: &str, _: &RecordBatch) -> Result<u64, ConnectorError> { Ok(0) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn mssql_snapshot_tx_stays_open_across_enumeration_and_closes_on_finish_or_drop_with_trancount_guard() {
        let spec1 = TableSpec::new(
            TableId::new("dbo", "t1"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        let spec2 = TableSpec::new(
            TableId::new("dbo", "t2"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        let cfg = AdbcPortConfig { pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()] };

        // 1. Stays open past exhausted cursor & multi-table enumeration + read_split until finish_snapshot()
        let log1 = Arc::new(Mutex::new(Vec::new()));
        let mut src1 = AdbcDialectSource::new(
            SqlServerDialect::new().with_snapshot_isolation(true),
            MockMsExec(Arc::clone(&log1)),
            cfg.clone(),
        ).unwrap().with_consistent_snapshot(true);
        let (sp1, cur1) = src1.next_split(&spec1, None, 10).unwrap().unwrap();
        assert!(src1.next_split(&spec1, Some(&cur1), 10).unwrap().is_none());
        assert!(src1.is_snapshot_tx_open(), "exhausted next_split must NOT close SNAPSHOT tx before read_split/other tables");
        let (sp2, cur2) = src1.next_split(&spec2, None, 10).unwrap().unwrap();
        assert!(src1.next_split(&spec2, Some(&cur2), 10).unwrap().is_none());
        let _ = src1.read_split(&spec1, &sp1).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        let _ = src1.read_split(&spec2, &sp2).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(log1.lock().unwrap().iter().filter(|q| q.contains("BEGIN TRANSACTION")).count(), 1, "multi-table snapshot must share ONE tx");
        assert_eq!(log1.lock().unwrap().iter().filter(|q| q.contains("ROLLBACK TRANSACTION")).count(), 0);
        src1.finish_snapshot().unwrap();
        assert!(!src1.is_snapshot_tx_open());
        src1.finish_snapshot().unwrap(); // idempotent
        drop(src1);
        let s1 = log1.lock().unwrap().clone();
        assert_eq!(s1.iter().filter(|q| q.as_str() == "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;").count(), 1, "expected 1 guarded close: {s1:?}");

        // 2. Closes with IF @@TRANCOUNT > 0 guard on Drop if dropped without finish_snapshot()
        let log2 = Arc::new(Mutex::new(Vec::new()));
        {
            let mut src2 = AdbcDialectSource::new(
                SqlServerDialect::new().with_snapshot_isolation(true),
                MockMsExec(Arc::clone(&log2)),
                cfg,
            ).unwrap().with_consistent_snapshot(true);
            let _ = src2.next_split(&spec1, None, 10).unwrap().unwrap();
        }
        let s2 = log2.lock().unwrap().clone();
        assert_eq!(s2.iter().filter(|q| q.as_str() == "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;").count(), 1, "Drop must close snapshot tx with @@TRANCOUNT guard: {s2:?}");
    }
}
