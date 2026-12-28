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
use arrow_schema::DataType;
use deltaring_connector::{
    validate_adbc_isolation_level, validate_adbc_timezone, AdbcSessionConfig, ConnectorError,
    NamespaceFilter, RdbmsDialect, TableId, TableSpec,
};
use deltaring_core::DlqErrorCode;

use super::adapter::{align_params_to_sql_placeholders, AdbcDialectExecutor};
pub use super::adbc_lob::{
    apply_lob_size_guard, build_lob_chunk_sql, build_lob_chunk_sql_for_kind,
    build_lob_chunk_sql_parameterized, decode_utf16le_bytes, guard_delta_batch_lobs, AdbcLobKind,
    LobGuardedBatch, ORACLE_SAFE_BLOB_CHUNK_BYTES, ORACLE_SAFE_CLOB_CHUNK_UNITS,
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
    /// enforcing safe Oracle SQL return bounds (`<= 1,000` UCS-2 units for CLOB, `<= 2,000` bytes for BLOB)
    /// and MSSQL raw byte-offset `VARBINARY(MAX)` chunking with post-reassembly decoding.
    /// Returns `Ok(Err(DlqErrorCode::MalformedPayload))` if total bytes exceed `max_lob_bytes`.
    pub fn stream_chunked_lob(
        &mut self,
        table: &TableId,
        lob_col: &str,
        pk_cols: &[String],
        pk_row: &RecordBatch,
    ) -> Result<Result<Vec<u8>, DlqErrorCode>, ConnectorError> {
        let kind = if self.dialect == AdbcSessionDialectKind::Mssql {
            let schema = self
                .conn
                .get_table_schema(table.catalog.as_deref(), Some(&table.namespace), &table.name)
                .map_err(|e| map_adbc_driver_error(self.dialect, "get_table_schema(lob_kind)", e))?;
            match schema.fields().iter().find(|f| f.name().eq_ignore_ascii_case(lob_col)).map(|f| f.data_type()) {
                Some(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View) => AdbcLobKind::MssqlTextUtf16Le,
                _ => AdbcLobKind::Binary,
            }
        } else {
            AdbcLobKind::Default
        };
        self.stream_chunked_lob_with_kind(table, lob_col, pk_cols, pk_row, kind)
    }

    /// Streams a CLOB/BLOB with an explicit [`AdbcLobKind`] strategy.
    pub fn stream_chunked_lob_with_kind(
        &mut self,
        table: &TableId,
        lob_col: &str,
        pk_cols: &[String],
        pk_row: &RecordBatch,
        kind: AdbcLobKind,
    ) -> Result<Result<Vec<u8>, DlqErrorCode>, ConnectorError> {
        let sql = build_lob_chunk_sql_for_kind(self.dialect, table, lob_col, pk_cols, kind)?;
        let is_mssql_utf16 = self.dialect == AdbcSessionDialectKind::Mssql && kind == AdbcLobKind::MssqlTextUtf16Le;
        let max_sz = self.config.max_lob_bytes;
        let raw_limit = if is_mssql_utf16 { max_sz.saturating_mul(2) } else { max_sz };
        let mut chunk_sz = match self.dialect {
            AdbcSessionDialectKind::Oracle if kind == AdbcLobKind::Binary => {
                self.config.lob_chunk_bytes.clamp(1, ORACLE_SAFE_BLOB_CHUNK_BYTES)
            }
            AdbcSessionDialectKind::Oracle => {
                self.config.lob_chunk_bytes.clamp(2, ORACLE_SAFE_CLOB_CHUNK_UNITS)
            }
            _ => self.config.lob_chunk_bytes.max(1),
        };
        let (mut out, mut offset) = (Vec::new(), 1usize);
        loop {
            let params = build_lob_chunk_params(pk_cols, pk_row, offset, chunk_sz)?;
            let batches = match self.query_batches(&sql, Some(&params)) {
                Ok(b) => b,
                Err(e) if self.dialect == AdbcSessionDialectKind::Oracle && chunk_sz > 1 && is_surrogate_split_err(&e) => {
                    let retry_p = build_lob_chunk_params(pk_cols, pk_row, offset, chunk_sz - 1)?;
                    self.query_batches(&sql, Some(&retry_p))?
                }
                Err(e) => return Err(e),
            };
            let Some((bytes, unit_advance, is_binary)) = extract_first_lob_chunk(self.dialect, &batches)? else { break };
            if bytes.is_empty() || unit_advance == 0 { break; }
            if out.len().saturating_add(bytes.len()) > raw_limit {
                return Ok(Err(DlqErrorCode::MalformedPayload));
            }
            out.extend_from_slice(&bytes);
            offset = offset.saturating_add(unit_advance);
            if self.dialect == AdbcSessionDialectKind::Oracle && is_binary && chunk_sz < ORACLE_SAFE_BLOB_CHUNK_BYTES {
                chunk_sz = self.config.lob_chunk_bytes.clamp(1, ORACLE_SAFE_BLOB_CHUNK_BYTES);
            }
        }
        if is_mssql_utf16 {
            let decoded = decode_utf16le_bytes(&out)?.into_bytes();
            if decoded.len() > max_sz {
                return Ok(Err(DlqErrorCode::MalformedPayload));
            }
            return Ok(Ok(decoded));
        }
        Ok(Ok(out))
    }
}

fn is_surrogate_split_err(err: &ConnectorError) -> bool {
    let low = err.to_string().to_ascii_lowercase();
    low.contains("ora-29275") || low.contains("partial multibyte") || low.contains("surrogate")
}

impl<C: Connection> Drop for AdbcSessionExecutor<C> {
    fn drop(&mut self) {
        let _ = self.rollback_tx();
    }
}

impl<C: Connection> AdbcDialectExecutor for AdbcSessionExecutor<C> {
    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let reader = self.conn.get_objects(ObjectDepth::Tables, filter.catalog.as_deref(), None, None, None, None)
            .map_err(|e| map_adbc_driver_error(self.dialect, "get_objects(Tables)", e))?;
        let mut batches = Vec::new();
        for b in reader { batches.push(b.map_err(|e| ConnectorError::Protocol(e.to_string()))?); }
        let case_sensitive = self.dialect != AdbcSessionDialectKind::Mssql;
        let (mut tables, _) = parse_adbc_objects(&batches, None, case_sensitive);
        if let Some(ref nss) = filter.namespaces {
            tables.retain(|t| {
                if case_sensitive { nss.contains(&t.namespace) } else { nss.iter().any(|n| n.eq_ignore_ascii_case(&t.namespace)) }
            });
        }
        Ok(tables)
    }

    fn inspect_table(&mut self, _dialect: &dyn RdbmsDialect, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let schema = match self.conn.get_table_schema(table.catalog.as_deref(), Some(&table.namespace), &table.name) {
            Ok(s) => s,
            Err(e) if e.status == adbc_core::error::Status::NotFound => return Ok(None),
            Err(e) => return Err(map_adbc_driver_error(self.dialect, "get_table_schema", e)),
        };
        let reader = self
            .conn
            .get_objects(ObjectDepth::All, table.catalog.as_deref(), Some(&table.namespace), Some(&table.name), None, None)
            .map_err(|e| map_adbc_driver_error(self.dialect, "get_objects(All)", e))?;
        let mut batches = Vec::new();
        for b in reader {
            batches.push(b.map_err(|e| ConnectorError::Protocol(e.to_string()))?);
        }
        let pk_cols = parse_adbc_objects(&batches, Some(table), self.dialect != AdbcSessionDialectKind::Mssql).1;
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
            if res.is_err() {
                let _ = self.conn.rollback();
            }
            let _ = self.conn.set_option(OptionConnection::AutoCommit, OptionValue::from(true));
            self.in_tx = false;
            res.map_err(|e| map_adbc_driver_error(self.dialect, "commit", e))?;
        }
        Ok(())
    }

    fn rollback_tx(&mut self) -> Result<(), ConnectorError> {
        if self.in_tx {
            let res = self.conn.rollback();
            let _ = self.conn.set_option(OptionConnection::AutoCommit, OptionValue::from(true));
            self.in_tx = false;
            res.map_err(|e| map_adbc_driver_error(self.dialect, "rollback", e))?;
        }
        Ok(())
    }

    fn max_lob_bytes(&self) -> Option<usize> { Some(self.config.max_lob_bytes) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
    use adbc_core::options::{OptionStatement as OptStmt, OptionValue as OptVal};
    use arrow_array::{BinaryViewArray, Int64Array, RecordBatchIterator, RecordBatchReader, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};

    #[derive(Clone)]
    enum MockLobData {
        OracleClob { text: String, server_cap: usize, lossy_surrogate: bool },
        OracleBlob { bytes: Vec<u8> },
        MssqlBytes { bytes: Vec<u8>, server_cap: usize, col_dt: DataType },
    }
    #[derive(Default)]
    struct MockTxState {
        commits: usize,
        rollbacks: usize,
        fail_commit: bool,
        autocommit_log: Vec<String>,
        seen_sql: Vec<String>,
        seen_lob_lens: Vec<usize>,
    }
    struct LobMockConn {
        data: MockLobData,
        tx: Arc<Mutex<MockTxState>>,
    }
    struct LobMockStmt {
        data: MockLobData,
        tx: Arc<Mutex<MockTxState>>,
        sql: String,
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
        fn set_sql_query(&mut self, q: impl AsRef<str>) -> AdbcResult<()> { self.sql = q.as_ref().to_string(); Ok(()) }
        fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
        fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_partitions(&mut self) -> AdbcResult<adbc_core::PartitionedResult> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }
        fn execute_update(&mut self) -> AdbcResult<Option<i64>> { Ok(Some(0)) }
        fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            let b = self.bound.take().expect("bound params");
            assert_eq!(b.column_by_name("pk0").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0), 77);
            let off = b.column_by_name("lob_off").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize;
            let raw_len = b.column_by_name("lob_len").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize;
            {
                let mut st = self.tx.lock().unwrap();
                st.seen_sql.push(self.sql.clone());
                st.seen_lob_lens.push(raw_len);
            }
            match &self.data {
                MockLobData::OracleClob { text, server_cap, lossy_surrogate } => {
                    if raw_len > ORACLE_SAFE_CLOB_CHUNK_UNITS {
                        return Err(AdbcError::with_message_and_status("ORA-06502: PL/SQL: numeric or value error: character string buffer too small", AdbcStatus::InvalidArguments));
                    }
                    let u16s: Vec<u16> = text.encode_utf16().collect();
                    let start = off.saturating_sub(1).min(u16s.len());
                    let mut end = start.saturating_add(raw_len.min(*server_cap)).min(u16s.len());
                    let slice = if *lossy_surrogate {
                        String::from_utf16_lossy(&u16s[start..end])
                    } else {
                        if end > start && (0xD800..=0xDBFF).contains(&u16s[end - 1]) { end -= 1; }
                        String::from_utf16(&u16s[start..end]).unwrap()
                    };
                    let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::Utf8View, true)]));
                    let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(StringViewArray::from(vec![slice]))]).unwrap();
                    Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)))
                }
                MockLobData::OracleBlob { bytes } => {
                    if raw_len > ORACLE_SAFE_BLOB_CHUNK_BYTES {
                        return Err(AdbcError::with_message_and_status("ORA-06502: RAW return exceeds 2000 bytes", AdbcStatus::InvalidArguments));
                    }
                    let start = off.saturating_sub(1).min(bytes.len());
                    let end = start.saturating_add(raw_len).min(bytes.len());
                    let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::BinaryView, true)]));
                    let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(BinaryViewArray::from(vec![&bytes[start..end]]))]).unwrap();
                    Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)))
                }
                MockLobData::MssqlBytes { bytes, server_cap, .. } => {
                    assert!(self.sql.contains("AS VARBINARY(MAX))"), "MSSQL LOB must cast to VARBINARY(MAX): {}", self.sql);
                    let start = off.saturating_sub(1).min(bytes.len());
                    let end = start.saturating_add(raw_len.min(*server_cap)).min(bytes.len());
                    let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::BinaryView, true)]));
                    let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(BinaryViewArray::from(vec![&bytes[start..end]]))]).unwrap();
                    Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)))
                }
            }
        }
    }
    impl Optionable for LobMockConn {
        type Option = OptionConnection;
        fn set_option(&mut self, k: Self::Option, v: OptVal) -> AdbcResult<()> {
            if k == OptionConnection::AutoCommit {
                if let OptVal::String(s) = v { self.tx.lock().unwrap().autocommit_log.push(s); }
            }
            Ok(())
        }
        fn get_option_string(&self, _: Self::Option) -> AdbcResult<String> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_bytes(&self, _: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_int(&self, _: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
        fn get_option_double(&self, _: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    }
    impl Connection for LobMockConn {
        type StatementType = LobMockStmt;
        fn new_statement(&mut self) -> AdbcResult<Self::StatementType> {
            Ok(LobMockStmt { data: self.data.clone(), tx: Arc::clone(&self.tx), sql: String::new(), bound: None })
        }
        fn cancel(&mut self) -> AdbcResult<()> { Ok(()) }
        fn get_info(&self, _: Option<std::collections::HashSet<adbc_core::options::InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_objects(&self, _: ObjectDepth, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: Option<Vec<&str>>, _: Option<&str>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_table_schema(&self, _: Option<&str>, _: Option<&str>, _: &str) -> AdbcResult<Schema> {
            match &self.data {
                MockLobData::MssqlBytes { col_dt, .. } => Ok(Schema::new(vec![Field::new("body", col_dt.clone(), true)])),
                _ => Ok(Schema::empty()),
            }
        }
        fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn get_statistics(&self, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: bool) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
        fn commit(&mut self) -> AdbcResult<()> {
            let mut st = self.tx.lock().unwrap();
            st.commits += 1;
            if st.fail_commit {
                return Err(AdbcError::with_message_and_status("commit failed", AdbcStatus::IO));
            }
            Ok(())
        }
        fn rollback(&mut self) -> AdbcResult<()> { self.tx.lock().unwrap().rollbacks += 1; Ok(()) }
        fn read_partition(&self, _: impl AsRef<[u8]>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
            Ok(Box::new(RecordBatchIterator::new(Vec::<Result<RecordBatch, arrow_schema::ArrowError>>::new(), Arc::new(Schema::empty()))))
        }
    }

    #[test]
    fn stream_chunked_lob_enforces_oracle_safe_bounds_and_mssql_varbinary_surrogate_safety() {
        let pk_row = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("order_id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![77]))],
        ).unwrap();
        // Default 65_536 lob_chunk_bytes MUST be clamped to <= 1000 (CLOB) / <= 2000 (BLOB) on Oracle!
        let default_cfg = AdbcSessionConfig::in_process("oracle://host/db");
        assert_eq!(default_cfg.lob_chunk_bytes, 65_536);

        // 1. Oracle CLOB with surrogate pair split at boundary (both lossy U+FFFD driver AND trimmed driver) + literal U+FFFD
        let ora_text = format!("{}🚀中文测试\u{FFFD}数据拼接完整\u{FFFD}", "a".repeat(999));
        for lossy in [false, true] {
            let tx = Arc::new(Mutex::new(MockTxState::default()));
            let mut ora = AdbcSessionExecutor::new(
                LobMockConn {
                    data: MockLobData::OracleClob { text: ora_text.clone(), server_cap: 1000, lossy_surrogate: lossy },
                    tx: Arc::clone(&tx),
                },
                AdbcSessionDialectKind::Oracle,
                default_cfg.clone(),
            ).unwrap();
            let got = ora.stream_chunked_lob(&TableId::new("FIN", "DOCS"), "BODY", &["order_id".into()], &pk_row).unwrap().unwrap();
            assert_eq!(String::from_utf8(got).unwrap(), ora_text, "lossy_surrogate={lossy} must reassemble bit-exact");
            assert_eq!(ora.stmt_cache_stats().misses, 1, "parameterized LOB SQL must prepare only once");
            assert!(tx.lock().unwrap().seen_lob_lens.iter().all(|&l| l <= ORACLE_SAFE_CLOB_CHUNK_UNITS));
        }

        // 2. Oracle BLOB with 5_000 arbitrary raw bytes (probe <= 1000, subsequent <= 2000)
        let raw_blob: Vec<u8> = (0..5_000usize).map(|i| (i % 251) as u8).collect();
        let tx_b = Arc::new(Mutex::new(MockTxState::default()));
        let mut ora_b = AdbcSessionExecutor::new(
            LobMockConn { data: MockLobData::OracleBlob { bytes: raw_blob.clone() }, tx: Arc::clone(&tx_b) },
            AdbcSessionDialectKind::Oracle,
            default_cfg.clone(),
        ).unwrap();
        let got_blob = ora_b.stream_chunked_lob(&TableId::new("FIN", "DOCS"), "BIN_BODY", &["order_id".into()], &pk_row).unwrap().unwrap();
        assert_eq!(got_blob, raw_blob);
        assert!(tx_b.lock().unwrap().seen_lob_lens.iter().all(|&l| l <= ORACLE_SAFE_BLOB_CHUNK_BYTES));

        // 3. MSSQL NVARCHAR(MAX) with rocket emoji 🚀 & odd 3-byte VARBINARY(MAX) slices (splits mid-UTF16 & mid-surrogate!)
        let ms_text = "a🚀中文测试ABC数据拼接";
        let ms_utf16le: Vec<u8> = ms_text.encode_utf16().flat_map(u16::to_le_bytes).collect();
        let tx_ms = Arc::new(Mutex::new(MockTxState::default()));
        let mut ms = AdbcSessionExecutor::new(
            LobMockConn {
                data: MockLobData::MssqlBytes { bytes: ms_utf16le, server_cap: 3, col_dt: DataType::Utf8View },
                tx: Arc::clone(&tx_ms),
            },
            AdbcSessionDialectKind::Mssql,
            default_cfg.clone(),
        ).unwrap();
        let got_ms = ms.stream_chunked_lob(&TableId::new("dbo", "docs"), "body", &["order_id".into()], &pk_row).unwrap().unwrap();
        assert_eq!(String::from_utf8(got_ms).unwrap(), ms_text);
        assert_eq!(ms.stmt_cache_stats().misses, 1);

        // 4. MSSQL VARBINARY(MAX) odd-length raw bytes pass through untouched
        let odd_bin = vec![0x00, 0xFF, 0xD8, 0x3D, 0x01, 0x02, 0xFE];
        let mut ms_bin = AdbcSessionExecutor::new(
            LobMockConn {
                data: MockLobData::MssqlBytes { bytes: odd_bin.clone(), server_cap: 3, col_dt: DataType::BinaryView },
                tx: Arc::new(Mutex::new(MockTxState::default())),
            },
            AdbcSessionDialectKind::Mssql,
            default_cfg,
        ).unwrap();
        let got_bin = ms_bin.stream_chunked_lob(&TableId::new("dbo", "docs"), "body", &["order_id".into()], &pk_row).unwrap().unwrap();
        assert_eq!(got_bin, odd_bin);
    }

    #[test]
    fn commit_tx_error_rolls_back_before_reset_and_drop_rolls_back_open_tx() {
        let cfg = AdbcSessionConfig::in_process("mssql://host/db");

        // 1. commit_tx() error MUST invoke conn.rollback() and restore AutoCommit=true before returning Err!
        let tx1 = Arc::new(Mutex::new(MockTxState { fail_commit: true, ..Default::default() }));
        {
            let mut exec = AdbcSessionExecutor::new(
                LobMockConn { data: MockLobData::OracleBlob { bytes: vec![] }, tx: Arc::clone(&tx1) },
                AdbcSessionDialectKind::Mssql,
                cfg.clone(),
            ).unwrap();
            exec.begin_tx().unwrap();
            assert!(exec.commit_tx().is_err());
            assert!(!exec.in_tx, "in_tx must be cleared after failed commit + rollback");
            // Subsequent rollback_tx() / Drop must not double-rollback!
            exec.rollback_tx().unwrap();
        }
        let s1 = tx1.lock().unwrap();
        assert_eq!(s1.commits, 1);
        assert_eq!(s1.rollbacks, 1, "failed commit_tx must roll back exactly once");
        assert_eq!(s1.autocommit_log.last().map(String::as_str), Some("true"));

        // 2. Dropping AdbcSessionExecutor with an open tx MUST automatically roll back!
        let tx2 = Arc::new(Mutex::new(MockTxState::default()));
        {
            let mut exec = AdbcSessionExecutor::new(
                LobMockConn { data: MockLobData::OracleBlob { bytes: vec![] }, tx: Arc::clone(&tx2) },
                AdbcSessionDialectKind::Mssql,
                cfg,
            ).unwrap();
            exec.begin_tx().unwrap();
        }
        let s2 = tx2.lock().unwrap();
        assert_eq!(s2.rollbacks, 1, "Drop on AdbcSessionExecutor must roll back open transaction");
        assert_eq!(s2.autocommit_log.last().map(String::as_str), Some("true"));
    }
}
