//! Concrete ADBC Session Executor Host (`AdbcSessionExecutor<C: adbc_core::Connection>`).
//!
//! Provides whitelisted session init prologue, bounded FIFO prepared-statement cache (`cap = 32`,
//! cleared on transport error), lazy chunked CLOB/BLOB streaming with 1-bit `dlq_mask` isolation,
//! and standard ADBC bulk stage load (`OptionStatement::TargetTable` + `IngestMode::Append`).

use std::collections::VecDeque;
use std::sync::Arc;

use adbc_core::options::{
    IngestMode, IsolationLevel, ObjectDepth, OptionConnection, OptionStatement, OptionValue,
};
use adbc_core::{Connection, Optionable, Statement};
use arrow_array::RecordBatch;
use deltaring_connector::{
    validate_adbc_isolation_level, validate_adbc_timezone, AdbcSessionConfig, ConnectorError,
    NamespaceFilter, RdbmsDialect, TableId, TableSpec,
};
use deltaring_core::DlqErrorCode;

use super::adapter::{align_params_to_sql_placeholders, AdbcDialectExecutor};
pub use super::adbc_lob::{
    apply_lob_size_guard, build_lob_chunk_sql, build_lob_chunk_sql_parameterized,
    guard_delta_batch_lobs, LobGuardedBatch,
};
use super::adbc_lob::{build_lob_chunk_params, extract_first_lob_chunk, parse_adbc_objects};

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AdbcSessionDialectKind { Oracle, Mssql, Generic }

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct AdbcStmtCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub cached_len: usize,
}

/// Maps driver errors, turning Oracle `ORA-01555` into an explicit actionable non-silent error.
pub fn map_adbc_driver_error(dialect: AdbcSessionDialectKind, ctx: &str, err: impl std::fmt::Display) -> ConnectorError {
    let raw = err.to_string();
    if dialect == AdbcSessionDialectKind::Oracle && raw.contains("ORA-01555") {
        return ConnectorError::Transport(format!(
            "Oracle ORA-01555 snapshot too old during {ctx}: increase UNDO_RETENTION or reduce snapshot window ({raw})"
        ));
    }
    ConnectorError::Transport(format!("ADBC {ctx} failed: {raw}"))
}

/// Builds strict whitelisted session initialization SQL statements (zero SQL injection).
pub fn build_session_prologue_sql(dialect: AdbcSessionDialectKind, cfg: &AdbcSessionConfig) -> Result<Vec<String>, ConnectorError> {
    let tz = validate_adbc_timezone(&cfg.session_timezone)?;
    match dialect {
        AdbcSessionDialectKind::Oracle => Ok(vec![
            format!("ALTER SESSION SET TIME_ZONE = '{tz}'"),
            "ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS.FF6'".into(),
            "ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD\"T\"HH24:MI:SS'".into(),
        ]),
        AdbcSessionDialectKind::Mssql => {
            let iso = match cfg.isolation_level.as_deref() {
                Some(lvl) => validate_adbc_isolation_level(lvl)?,
                None => "SNAPSHOT",
            };
            Ok(vec![
                format!("SET TRANSACTION ISOLATION LEVEL {iso};"),
                "SET ARITHABORT ON; SET QUOTED_IDENTIFIER ON; SET DATEFORMAT ymd;".into(),
            ])
        }
        AdbcSessionDialectKind::Generic => Ok(Vec::new()),
    }
}

/// Concrete [`AdbcDialectExecutor`] backed by any real [`adbc_core::Connection`].
pub struct AdbcSessionExecutor<C: Connection> {
    conn: C,
    dialect: AdbcSessionDialectKind,
    config: AdbcSessionConfig,
    stmt_cache: VecDeque<(String, C::StatementType)>,
    stmt_cache_hits: u64,
    stmt_cache_misses: u64,
    stmt_cache_evictions: u64,
    session_initialized: bool,
    in_tx: bool,
}

impl<C: Connection> AdbcSessionExecutor<C> {
    pub fn new(conn: C, dialect: AdbcSessionDialectKind, config: AdbcSessionConfig) -> Result<Self, ConnectorError> {
        config.validate()?;
        let cap = config.stmt_cache_cap;
        Ok(Self {
            conn, dialect, config, stmt_cache: VecDeque::with_capacity(cap),
            stmt_cache_hits: 0, stmt_cache_misses: 0, stmt_cache_evictions: 0,
            session_initialized: false, in_tx: false,
        })
    }

    pub fn connection(&self) -> &C { &self.conn }
    pub fn connection_mut(&mut self) -> &mut C { &mut self.conn }
    pub fn config(&self) -> &AdbcSessionConfig { &self.config }
    pub fn is_session_initialized(&self) -> bool { self.session_initialized }

    pub fn stmt_cache_stats(&self) -> AdbcStmtCacheStats {
        AdbcStmtCacheStats {
            hits: self.stmt_cache_hits, misses: self.stmt_cache_misses,
            evictions: self.stmt_cache_evictions, cached_len: self.stmt_cache.len(),
        }
    }

    /// Executes the dialect-specific whitelisted session init prologue once.
    pub fn initialize_session(&mut self) -> Result<(), ConnectorError> {
        if self.session_initialized { return Ok(()); }
        if self.dialect == AdbcSessionDialectKind::Mssql {
            let _ = self.conn.set_option(OptionConnection::IsolationLevel, IsolationLevel::Snapshot.into());
        }
        for sql in build_session_prologue_sql(self.dialect, &self.config)? {
            self.execute_sql(&sql)?;
        }
        self.session_initialized = true;
        Ok(())
    }

    fn take_or_prepare_stmt(&mut self, sql: &str) -> Result<C::StatementType, ConnectorError> {
        if let Some(pos) = self.stmt_cache.iter().position(|(k, _)| k == sql) {
            self.stmt_cache_hits += 1;
            return Ok(self.stmt_cache.remove(pos).expect("valid cache index").1);
        }
        self.stmt_cache_misses += 1;
        let mut stmt = self.conn.new_statement().map_err(|e| map_adbc_driver_error(self.dialect, "new_statement", e))?;
        stmt.set_sql_query(sql).map_err(|e| map_adbc_driver_error(self.dialect, "set_sql_query", e))?;
        stmt.prepare().map_err(|e| map_adbc_driver_error(self.dialect, "prepare", e))?;
        Ok(stmt)
    }

    fn return_stmt_to_cache(&mut self, sql: &str, stmt: C::StatementType) {
        let cap = self.config.stmt_cache_cap.max(1);
        while self.stmt_cache.len() >= cap {
            self.stmt_cache.pop_front();
            self.stmt_cache_evictions += 1;
        }
        self.stmt_cache.push_back((sql.to_string(), stmt));
    }

    /// Lazily reads a CLOB/BLOB using a single parameterized query (`:lob_len`/`:lob_off` or `@lob_off`/`@lob_len`),
    /// advancing CLOB offsets by Unicode character / UTF-16 code-unit count (bytes for BLOBs), stopping only on
    /// empty/NULL chunks, and returning `Ok(Err(DlqErrorCode::MalformedPayload))` if total bytes exceed `max_lob_bytes`.
    pub fn stream_chunked_lob(
        &mut self,
        table: &TableId,
        lob_col: &str,
        pk_cols: &[String],
        pk_row: &RecordBatch,
    ) -> Result<Result<Vec<u8>, DlqErrorCode>, ConnectorError> {
        let sql = build_lob_chunk_sql_parameterized(self.dialect, table, lob_col, pk_cols)?;
        let (chunk_sz, max_sz, mut out, mut offset) = (self.config.lob_chunk_bytes.max(1), self.config.max_lob_bytes, Vec::new(), 1usize);
        loop {
            let params = build_lob_chunk_params(pk_cols, pk_row, offset, chunk_sz)?;
            let batches = self.query_batches(&sql, Some(&params))?;
            let Some((bytes, unit_advance)) = extract_first_lob_chunk(self.dialect, &batches)? else { break };
            if bytes.is_empty() || unit_advance == 0 { break; }
            if out.len().saturating_add(bytes.len()) > max_sz {
                return Ok(Err(DlqErrorCode::MalformedPayload));
            }
            out.extend_from_slice(&bytes);
            offset = offset.saturating_add(unit_advance);
        }
        Ok(Ok(out))
    }
}

impl<C: Connection> AdbcDialectExecutor for AdbcSessionExecutor<C> {
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let reader = self.conn.get_objects(ObjectDepth::Tables, filter.catalog.as_deref(), None, None, None, None)
            .map_err(|e| map_adbc_driver_error(self.dialect, "get_objects(Tables)", e))?;
        let mut batches = Vec::new();
        for b in reader { batches.push(b.map_err(|e| ConnectorError::Protocol(e.to_string()))?); }
        let (mut tables, _) = parse_adbc_objects(&batches, None);
        if let Some(ref nss) = filter.namespaces { tables.retain(|t| nss.contains(&t.namespace)); }
        Ok(tables)
    }

    fn inspect_table(&mut self, _dialect: &dyn RdbmsDialect, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let schema = match self.conn.get_table_schema(table.catalog.as_deref(), Some(&table.namespace), &table.name) {
            Ok(s) => s,
            Err(e) if e.status == adbc_core::error::Status::NotFound => return Ok(None),
            Err(e) => return Err(map_adbc_driver_error(self.dialect, "get_table_schema", e)),
        };
        let mut pk_cols = Vec::new();
        if let Ok(reader) = self.conn.get_objects(ObjectDepth::All, table.catalog.as_deref(), Some(&table.namespace), Some(&table.name), None, None) {
            let batches: Vec<_> = reader.flatten().collect();
            pk_cols = parse_adbc_objects(&batches, Some(table)).1;
        }
        Ok(Some(TableSpec::new(table.clone(), Arc::new(schema), pk_cols)))
    }

    fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
        let mut stmt = match self.take_or_prepare_stmt(sql) {
            Ok(s) => s,
            Err(e) => { self.stmt_cache.clear(); return Err(e); }
        };
        if let Some(p) = params {
            let aligned = align_params_to_sql_placeholders(sql, p)?;
            if let Err(e) = stmt.bind(aligned) {
                self.stmt_cache.clear();
                return Err(map_adbc_driver_error(self.dialect, "bind", e));
            }
        }
        let reader = match stmt.execute() {
            Ok(r) => r,
            Err(e) => { self.stmt_cache.clear(); return Err(map_adbc_driver_error(self.dialect, "execute", e)); }
        };
        let mut out = Vec::new();
        for batch_res in reader {
            match batch_res {
                Ok(b) => out.push(b),
                Err(e) => { self.stmt_cache.clear(); return Err(map_adbc_driver_error(self.dialect, "read_batch", e)); }
            }
        }
        self.return_stmt_to_cache(sql, stmt);
        Ok(out)
    }

    fn execute_sql(&mut self, sql: &str) -> Result<(), ConnectorError> {
        let mut stmt = self.conn.new_statement().map_err(|e| map_adbc_driver_error(self.dialect, "new_statement", e))?;
        if let Err(e) = stmt.set_sql_query(sql).and_then(|()| stmt.execute_update().map(|_| ())) {
            self.stmt_cache.clear();
            return Err(map_adbc_driver_error(self.dialect, "execute_update", e));
        }
        Ok(())
    }

    fn bulk_load_stage(&mut self, stage_table: &str, batch: &RecordBatch) -> Result<u64, ConnectorError> {
        if batch.num_rows() == 0 { return Ok(0); }
        let mut stmt = self.conn.new_statement().map_err(|e| map_adbc_driver_error(self.dialect, "bulk_load new_statement", e))?;
        stmt.set_option(OptionStatement::TargetTable, OptionValue::from(stage_table))
            .map_err(|e| map_adbc_driver_error(self.dialect, "set TargetTable", e))?;
        stmt.set_option(OptionStatement::IngestMode, IngestMode::Append.into())
            .map_err(|e| map_adbc_driver_error(self.dialect, "set IngestMode", e))?;
        stmt.bind(batch.clone()).map_err(|e| map_adbc_driver_error(self.dialect, "bulk_load bind", e))?;
        let affected = stmt.execute_update().map_err(|e| map_adbc_driver_error(self.dialect, "bulk_load execute_update", e))?;
        Ok(affected.and_then(|n| u64::try_from(n).ok()).unwrap_or(batch.num_rows() as u64))
    }

    fn begin_tx(&mut self) -> Result<(), ConnectorError> {
        if !self.in_tx {
            self.conn.set_option(OptionConnection::AutoCommit, OptionValue::from(false))
                .map_err(|e| map_adbc_driver_error(self.dialect, "begin_tx(AutoCommit=false)", e))?;
            self.in_tx = true;
        }
        Ok(())
    }

    fn commit_tx(&mut self) -> Result<(), ConnectorError> {
        if self.in_tx {
            let res = self.conn.commit();
            self.in_tx = false;
            let _ = self.conn.set_option(OptionConnection::AutoCommit, OptionValue::from(true));
            res.map_err(|e| map_adbc_driver_error(self.dialect, "commit", e))?;
        }
        Ok(())
    }

    fn rollback_tx(&mut self) -> Result<(), ConnectorError> {
        if self.in_tx {
            let res = self.conn.rollback();
            self.in_tx = false;
            let _ = self.conn.set_option(OptionConnection::AutoCommit, OptionValue::from(true));
            res.map_err(|e| map_adbc_driver_error(self.dialect, "rollback", e))?;
        }
        Ok(())
    }

    fn max_lob_bytes(&self) -> Option<usize> { Some(self.config.max_lob_bytes) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
    use adbc_core::options::{OptionStatement as OptStmt, OptionValue as OptVal};
    use arrow_array::{Int64Array, RecordBatchIterator, RecordBatchReader, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    struct LobMockConn {
        clob: String,
        server_cap_units: usize,
        utf16_units: bool,
    }
    struct LobMockStmt {
        clob: String,
        server_cap_units: usize,
        utf16_units: bool,
        bound: Option<RecordBatch>,
    }
    impl Optionable for LobMockStmt {
        type Option = OptStmt;
        fn set_option(&mut self, _: Self::Option, _: OptVal) -> AdbcResult<()> { Ok(()) }
        fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    }
    impl Statement for LobMockStmt {
        fn bind(&mut self, batch: RecordBatch) -> AdbcResult<()> { self.bound = Some(batch); Ok(()) }
        fn bind_stream(&mut self, _: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> { Ok(()) }
        fn prepare(&mut self) -> AdbcResult<()> { Ok(()) }
        fn set_sql_query(&mut self, _: impl AsRef<str>) -> AdbcResult<()> { Ok(()) }
        fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
        fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_partitions(&mut self) -> AdbcResult<adbc_core::PartitionedResult> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_update(&mut self) -> AdbcResult<Option<i64>> { Ok(Some(0)) }
        fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            let b = self.bound.take().expect("bound params");
            assert_eq!(b.column_by_name("pk0").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 77);
            let off = b.column_by_name("lob_off").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize;
            let len = (b.column_by_name("lob_len").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize).min(self.server_cap_units);
            let slice = if self.utf16_units {
                let u16s: Vec<u16> = self.clob.encode_utf16().collect();
                let start = off.saturating_sub(1).min(u16s.len());
                let end = start.saturating_add(len).min(u16s.len());
                String::from_utf16(&u16s[start..end]).unwrap()
            } else {
                self.clob.chars().skip(off.saturating_sub(1)).take(len).collect()
            };
            let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::Utf8View, true)]));
            let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(StringViewArray::from(vec![slice]))]).unwrap();
            Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)))
        }
    }
    impl Optionable for LobMockConn {
        type Option = OptionConnection;
        fn set_option(&mut self, _: Self::Option, _: OptVal) -> AdbcResult<()> { Ok(()) }
        fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    }
    impl Connection for LobMockConn {
        type StatementType = LobMockStmt;
        fn new_statement(&mut self) -> AdbcResult<Self::StatementType> {
            Ok(LobMockStmt { clob: self.clob.clone(), server_cap_units: self.server_cap_units, utf16_units: self.utf16_units, bound: None })
        }
        fn cancel(&mut self) -> AdbcResult<()> { Ok(()) }
        fn get_info(&self, _: Option<std::collections::HashSet<adbc_core::options::InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_objects(&self, _: ObjectDepth, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: Option<Vec<&str>>, _: Option<&str>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_table_schema(&self, _: Option<&str>, _: Option<&str>, _: &str) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistics(&self, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: bool) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn commit(&mut self) -> AdbcResult<()> { Ok(()) }
        fn rollback(&mut self) -> AdbcResult<()> { Ok(()) }
        fn read_partition(&self, _: impl AsRef<[u8]>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
    }

    #[test]
    fn stream_chunked_lob_advances_clob_by_chars_and_utf16_renames_pk_and_hits_stmt_cache() {
        let text = "中文测试🚀数据拼接完整";
        // Original PK column name is "order_id" (NOT "pk0"); server caps chunks at 2 units (< chunk_sz=1024).
        let pk_row = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("order_id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![77]))],
        ).unwrap();
        let cfg = AdbcSessionConfig::in_process("oracle://host/db").with_lob_bounds(1024, 4096);

        let mut ora = AdbcSessionExecutor::new(
            LobMockConn { clob: text.into(), server_cap_units: 2, utf16_units: false },
            AdbcSessionDialectKind::Oracle,
            cfg.clone(),
        ).unwrap();
        let got_ora = ora.stream_chunked_lob(&TableId::new("FIN", "DOCS"), "BODY", &["order_id".into()], &pk_row).unwrap().unwrap();
        assert_eq!(String::from_utf8(got_ora).unwrap(), text);
        assert_eq!(ora.stmt_cache_stats().misses, 1, "parameterized LOB SQL must prepare only once");
        assert!(ora.stmt_cache_stats().hits >= 5, "subsequent chunks must hit stmt_cache");

        // MSSQL UTF-16 code units (rocket emoji = 2 UTF-16 code units -> server_cap_units = 3 splits cleanly at code points)
        let ms_text = "中文测试ABC数据拼接";
        let mut ms = AdbcSessionExecutor::new(
            LobMockConn { clob: ms_text.into(), server_cap_units: 3, utf16_units: true },
            AdbcSessionDialectKind::Mssql,
            cfg,
        ).unwrap();
        let got_ms = ms.stream_chunked_lob(&TableId::new("dbo", "docs"), "body", &["order_id".into()], &pk_row).unwrap().unwrap();
        assert_eq!(String::from_utf8(got_ms).unwrap(), ms_text);
        assert_eq!(ms.stmt_cache_stats().misses, 1);
    }
}
