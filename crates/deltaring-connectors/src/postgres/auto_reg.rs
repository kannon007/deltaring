//! Opt-in dynamic live `CREATE TABLE` auto-registration policy for [`super::MultiTableWalMultiplexer`].

use std::collections::BTreeMap;

use deltaring_connector::dblog::{DbLogConfig, DbLogCursor, DbLogWatermarkMachine};
use crate::pg_wal::bridge::PgWalDbLogBridge;
use crate::pg_wal::multiplexer::TableRegistration;
use crate::pg_wal::pgoutput::PgRelation;
use crate::pg_wal::wire::PgWalError;

/// Configuration policy for opt-in dynamic registration of previously unseen PostgreSQL relations
/// (`PgOutputMessage::Relation`) during whole-database logical replication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AutoRegisterPolicy {
    pub pipeline_id: u32,
    pub next_table_id: u32,
    pub vnode_id: u16,
    pub min_chunk_rows: usize,
    pub max_chunk_rows: usize,
    pub initial_chunk_rows: usize,
    pub target_chunk_bytes: usize,
    pub target_chunk_delta_ts: i64,
    pub schema_filter: Option<Vec<String>>,
}

impl AutoRegisterPolicy {
    /// Creates an auto-registration policy with standard chunking defaults and no schema filter.
    pub fn new(pipeline_id: u32, next_table_id: u32) -> Self {
        Self {
            pipeline_id,
            next_table_id,
            vnode_id: 0,
            min_chunk_rows: 1,
            max_chunk_rows: 4096,
            initial_chunk_rows: 256,
            target_chunk_bytes: 1024 * 1024,
            target_chunk_delta_ts: 1_000_000,
            schema_filter: None,
        }
    }

    /// Restricts dynamic auto-registration to PostgreSQL relations in the given schema allowlist.
    pub fn with_schema_filter(mut self, schemas: Vec<String>) -> Self {
        self.schema_filter = Some(schemas);
        self
    }

    /// Returns whether `namespace` is permitted by `schema_filter`.
    #[inline]
    pub fn matches_schema(&self, namespace: &str) -> bool {
        match &self.schema_filter {
            None => true,
            Some(allowed) => allowed.iter().any(|s| s == namespace),
        }
    }
}

/// Builds a [`TableRegistration`] for an unseen relation under `policy`, returning `Ok(None)` when
/// filtered out by `schema_filter` or when the relation has zero columns (`CREATE TABLE empty ()`).
///
/// Initializes the table's [`DbLogCursor`] with `backfill_complete = true` and
/// `confirmed_lsn = durable_flush_lsn` (never `received_lsn`, preventing first-commit skips).
pub(crate) fn build_auto_registered_table(
    policy: &mut AutoRegisterPolicy,
    rel: &PgRelation,
    existing_tables: &BTreeMap<u32, PgWalDbLogBridge>,
    current_epoch_id: u64,
    durable_flush_lsn: u64,
) -> Result<Option<TableRegistration>, PgWalError> {
    if !policy.matches_schema(&rel.namespace) || rel.columns.is_empty() {
        return Ok(None);
    }
    let mut table_id = policy.next_table_id;
    while existing_tables.contains_key(&table_id) {
        table_id = table_id
            .checked_add(1)
            .ok_or_else(|| PgWalError::Protocol("auto_register table_id exhausted".into()))?;
    }
    let mut pk_columns: Vec<String> = rel
        .columns
        .iter()
        .filter(|c| (c.flags & 1) != 0)
        .map(|c| c.name.clone())
        .collect();
    if pk_columns.is_empty() {
        pk_columns = rel.columns.iter().map(|c| c.name.clone()).collect();
    }
    let schema = rel.to_arrow_schema()?;
    let cfg = DbLogConfig {
        pipeline_id: policy.pipeline_id,
        table_id,
        vnode_id: policy.vnode_id,
        schema_ver: 1,
        epoch_id: current_epoch_id,
        pk_columns,
        min_chunk_rows: policy.min_chunk_rows,
        max_chunk_rows: policy.max_chunk_rows,
        initial_chunk_rows: policy.initial_chunk_rows,
        target_chunk_bytes: policy.target_chunk_bytes,
        target_chunk_delta_ts: policy.target_chunk_delta_ts,
    };
    let mut cursor = DbLogCursor::initial(table_id, policy.initial_chunk_rows);
    cursor.backfill_complete = true;
    cursor.confirmed_lsn = durable_flush_lsn;
    let bridge = PgWalDbLogBridge::new(DbLogWatermarkMachine::from_cursor(cfg, schema, cursor)?);
    policy.next_table_id = table_id.saturating_add(1);
    Ok(Some(TableRegistration {
        table_id,
        namespace: rel.namespace.clone(),
        name: rel.name.clone(),
        rel_id: Some(rel.rel_id),
        bridge,
    }))
}
