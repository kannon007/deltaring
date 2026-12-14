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
    apply_lob_size_guard, build_lob_chunk_sql, guard_delta_batch_lobs, LobGuardedBatch,
};
use super::adbc_lob::{extract_first_lob_bytes, parse_adbc_objects};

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

    /// Lazily reads a CLOB/BLOB in `lob_chunk_bytes` increments, stopping early and returning
    /// `Ok(Err(DlqErrorCode::MalformedPayload))` if total bytes exceed `max_lob_bytes`.
    pub fn stream_chunked_lob(
        &mut self,
        table: &TableId,
        lob_col: &str,
        pk_cols: &[String],
        pk_row: &RecordBatch,
    ) -> Result<Result<Vec<u8>, DlqErrorCode>, ConnectorError> {
        let (chunk_sz, max_sz, mut out, mut offset) = (self.config.lob_chunk_bytes, self.config.max_lob_bytes, Vec::new(), 1usize);
        loop {
            let sql = build_lob_chunk_sql(self.dialect, table, lob_col, pk_cols, offset, chunk_sz)?;
            let batches = self.query_batches(&sql, Some(pk_row))?;
            let Some(bytes) = extract_first_lob_bytes(&batches)? else { break };
            if bytes.is_empty() { break; }
            if out.len().saturating_add(bytes.len()) > max_sz {
                return Ok(Err(DlqErrorCode::MalformedPayload));
            }
            let got = bytes.len();
            out.extend_from_slice(&bytes);
            if got < chunk_sz { break; }
            offset = offset.saturating_add(got);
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
