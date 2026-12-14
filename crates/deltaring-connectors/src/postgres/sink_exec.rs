//! PostgreSQL Sink Execution Trait & Commit Mode (`sink_exec`).

use deltaring_connector::ConnectorError;

use crate::pg_wal::catalog::{discover_single_pg_table, DiscoveredPgTable};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::sink_ddl::quote_pg_ident;
use crate::pg_wal::wire::PgWalError;

#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum PgCommitMode {
    #[default]
    SingleTxnLedger,
    Prepared2Pc,
}

pub trait PgSqlExecutor {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError>;
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError>;
    fn query_string_column(&mut self, _sql: &str) -> Result<Vec<String>, PgWalError> {
        Ok(Vec::new())
    }
    fn inspect_pg_table(&mut self, namespace: &str, table: &str) -> Result<Option<DiscoveredPgTable>, PgWalError>;
    fn supports_copy_binary(&self) -> bool { false }
    fn copy_in_binary(&mut self, _copy_sql: &str, _chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
        Err(PgWalError::Protocol("PgSqlExecutor does not support COPY BINARY".into()))
    }
    fn is_ledger_ensured(&self, _namespace: &str) -> bool { false }
    fn record_ledger_ensured(&mut self, _namespace: &str) {}
    fn in_open_tx(&self) -> bool { false }
}

impl PgSqlExecutor for PgQueryClient {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> { self.execute(sql) }
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> { Ok(!self.query_rows(sql)?.rows.is_empty()) }
    fn query_string_column(&mut self, sql: &str) -> Result<Vec<String>, PgWalError> {
        let res = self.query_rows(sql)?;
        let mut out = Vec::with_capacity(res.rows.len());
        for row in res.rows {
            if let Some(Some(bytes)) = row.into_iter().next() {
                if let Ok(s) = String::from_utf8(bytes) {
                    out.push(s);
                }
            }
        }
        Ok(out)
    }
    fn inspect_pg_table(&mut self, namespace: &str, table: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        discover_single_pg_table(self, namespace, table)
    }
    fn supports_copy_binary(&self) -> bool { true }
    fn copy_in_binary(&mut self, copy_sql: &str, chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
        PgQueryClient::copy_in_binary(self, copy_sql, chunks)
    }
    fn is_ledger_ensured(&self, namespace: &str) -> bool {
        PgQueryClient::is_ledger_ensured(self, namespace)
    }
    fn record_ledger_ensured(&mut self, namespace: &str) {
        PgQueryClient::record_ledger_ensured(self, namespace);
    }
    fn in_open_tx(&self) -> bool {
        self.tx_status() != b'I'
    }
}

impl<T: PgSqlExecutor + ?Sized> PgSqlExecutor for &mut T {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> { (**self).execute_sql(sql) }
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> { (**self).query_has_row(sql) }
    fn query_string_column(&mut self, sql: &str) -> Result<Vec<String>, PgWalError> {
        (**self).query_string_column(sql)
    }
    fn inspect_pg_table(&mut self, ns: &str, tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        (**self).inspect_pg_table(ns, tbl)
    }
    fn supports_copy_binary(&self) -> bool { (**self).supports_copy_binary() }
    fn copy_in_binary(&mut self, copy_sql: &str, chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
        (**self).copy_in_binary(copy_sql, chunks)
    }
    fn is_ledger_ensured(&self, namespace: &str) -> bool { (**self).is_ledger_ensured(namespace) }
    fn record_ledger_ensured(&mut self, namespace: &str) { (**self).record_ledger_ensured(namespace); }
    fn in_open_tx(&self) -> bool { (**self).in_open_tx() }
}

/// Drops orphaned unlogged staging tables (`_qst_p{pipeline_id}_*`) in `namespace` that are NOT
/// held by any lock in `pg_catalog.pg_locks`. Invoked strictly ONCE at startup after all tables
/// finish crash-window recovery (`B5.1`).
pub(crate) fn cleanup_pg_orphan_staging_tables<E: PgSqlExecutor>(
    exec: &mut E,
    namespace: &str,
    pipeline_id: u32,
) -> Result<usize, ConnectorError> {
    let map_e = |e: PgWalError| ConnectorError::Transport(e.to_string());
    let esc_ns = namespace.replace('\'', "''");
    let qns = quote_pg_ident(namespace).map_err(map_e)?;
    let prefix = format!("_qst_p{pipeline_id}\\_%");
    let sql = format!(
        "SELECT c.relname FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE n.nspname = '{esc_ns}' AND c.relkind = 'r' AND c.relpersistence = 'u' \
           AND c.relname LIKE '{prefix}' ESCAPE '\\' \
           AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_locks l WHERE l.relation = c.oid)"
    );
    let orphans = exec.query_string_column(&sql).map_err(map_e)?;
    let mut dropped = 0usize;
    for rel in orphans {
        if !rel.starts_with(&format!("_qst_p{pipeline_id}_")) {
            continue;
        }
        let qrel = quote_pg_ident(&rel).map_err(map_e)?;
        exec.execute_sql(&format!("DROP TABLE IF EXISTS {qns}.{qrel}"))
            .map_err(map_e)?;
        dropped += 1;
    }
    Ok(dropped)
}
