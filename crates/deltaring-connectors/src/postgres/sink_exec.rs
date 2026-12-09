//! PostgreSQL Sink Execution Trait & Commit Mode (`sink_exec`).

use crate::pg_wal::catalog::{discover_single_pg_table, DiscoveredPgTable};
use crate::pg_wal::query_wire::PgQueryClient;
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
