//! PostgreSQL Partitioned-Table Parent/Child Routing Fold & Idle Logical Heartbeat Helpers
//! (`postgres::cdc_stream_meta`).

use std::collections::BTreeMap;

use deltaring_connector::ConnectorError;

use super::cdc_stream_dml::pg_err;
use super::client::parse_pg_lsn;
use super::pgoutput::{PgRelation, TupleField};
use super::query_wire::PgQueryClient;

/// Prefix emitted by non-transactional `pg_logical_emit_message` heartbeats on idle databases.
pub const HEARTBEAT_MESSAGE_PREFIX: &str = "deltaring.heartbeat";

/// Queries `pg_publication.pubviaroot` (PG 13+) for `publication`. Returns `false` if unavailable.
pub(crate) fn query_pubviaroot(
    meta: &mut PgQueryClient,
    publication: &str,
) -> Result<bool, ConnectorError> {
    let esc = publication.replace('\'', "''");
    let sql = format!("SELECT pubviaroot FROM pg_catalog.pg_publication WHERE pubname = '{esc}' LIMIT 1");
    let Ok(res) = meta.query_rows(&sql) else {
        return Ok(false);
    };
    let flag = res
        .rows
        .first()
        .and_then(|r| r.first())
        .and_then(Option::as_deref)
        .and_then(|b| std::str::from_utf8(b).ok())
        .is_some_and(|v| matches!(v, "t" | "true" | "1"));
    Ok(flag)
}

pub(crate) type PartitionRootMap = BTreeMap<(String, String), (String, String)>;

/// Discovers all child-partition `(child_ns, child_name) -> (root_ns, root_name)` mappings by
/// recursively traversing `pg_inherits` to the topmost non-partition root (`relkind = 'p'`).
pub(crate) fn discover_partition_roots(
    meta: &mut PgQueryClient,
) -> Result<PartitionRootMap, ConnectorError> {
    let sql = "\
        WITH RECURSIVE inh(child_oid, root_oid) AS ( \
            SELECT i.inhrelid, i.inhparent \
            FROM pg_catalog.pg_inherits i \
            JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid AND c.relispartition \
            UNION ALL \
            SELECT inh.child_oid, p.inhparent \
            FROM inh JOIN pg_catalog.pg_inherits p ON p.inhrelid = inh.root_oid \
        ) \
        SELECT nc.nspname, cc.relname, nr.nspname, cr.relname \
        FROM inh \
        JOIN pg_catalog.pg_class cc ON cc.oid = inh.child_oid \
        JOIN pg_catalog.pg_namespace nc ON nc.oid = cc.relnamespace \
        JOIN pg_catalog.pg_class cr ON cr.oid = inh.root_oid \
        JOIN pg_catalog.pg_namespace nr ON nr.oid = cr.relnamespace \
        WHERE cr.relkind = 'p' AND NOT cr.relispartition";
    let res = meta.query_rows(sql).map_err(pg_err)?;
    let mut map = BTreeMap::new();
    for row in &res.rows {
        let Some(c_ns) = cell_utf8(row, 0) else { continue };
        let Some(c_nm) = cell_utf8(row, 1) else { continue };
        let Some(r_ns) = cell_utf8(row, 2) else { continue };
        let Some(r_nm) = cell_utf8(row, 3) else { continue };
        map.insert((c_ns.to_string(), c_nm.to_string()), (r_ns.to_string(), r_nm.to_string()));
    }
    Ok(map)
}

/// Dynamically resolves the topmost partitioned root `(root_ns, root_name)` for a newly attached
/// child relation `rel_oid` mid-stream (`ATTACH PARTITION`).
pub(crate) fn lookup_partition_root_by_oid(
    meta: &mut PgQueryClient,
    rel_oid: u32,
) -> Result<Option<(String, String)>, ConnectorError> {
    let sql = format!(
        "WITH RECURSIVE inh(root_oid) AS ( \
            SELECT i.inhparent FROM pg_catalog.pg_inherits i \
            JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid \
            WHERE i.inhrelid = {rel_oid} AND c.relispartition \
            UNION ALL \
            SELECT p.inhparent FROM inh JOIN pg_catalog.pg_inherits p ON p.inhrelid = inh.root_oid \
         ) \
         SELECT n.nspname, c.relname FROM inh \
         JOIN pg_catalog.pg_class c ON c.oid = inh.root_oid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind = 'p' AND NOT c.relispartition LIMIT 1"
    );
    let res = meta.query_rows(&sql).map_err(pg_err)?;
    let Some(row) = res.rows.first() else {
        return Ok(None);
    };
    let (Some(ns), Some(nm)) = (cell_utf8(row, 0), cell_utf8(row, 1)) else {
        return Ok(None);
    };
    Ok(Some((ns.to_string(), nm.to_string())))
}

/// Emits a non-transactional `pg_logical_emit_message` heartbeat so idle databases advance WAL
/// and let PostgreSQL advance `confirmed_flush_lsn` instead of retaining primary WAL segments.
pub(crate) fn emit_pg_heartbeat(meta: &mut PgQueryClient) -> Result<u64, ConnectorError> {
    let sql = format!(
        "SELECT pg_catalog.pg_logical_emit_message(false, '{HEARTBEAT_MESSAGE_PREFIX}', 'hb')::text"
    );
    let res = meta.query_rows(&sql).map_err(pg_err)?;
    let raw = res
        .rows
        .first()
        .and_then(|r| cell_utf8(r, 0))
        .ok_or_else(|| ConnectorError::Protocol("pg_logical_emit_message returned no LSN".into()))?;
    parse_pg_lsn(raw).map_err(pg_err)
}

/// Reorders a child partition's `TupleField` vector by column name to match the logical parent's
/// `PgRelation` column positions (handles `CREATE TABLE child (b, a)` + `ATTACH PARTITION`).
pub(crate) fn permute_tuple_to_parent<'a>(
    child_rel: &PgRelation,
    parent_rel: &PgRelation,
    tuple: &[TupleField<'a>],
) -> Vec<TupleField<'a>> {
    if same_column_order(child_rel, parent_rel) {
        return tuple.to_vec();
    }
    parent_rel
        .columns
        .iter()
        .map(|pc| {
            child_rel
                .columns
                .iter()
                .position(|cc| cc.name == pc.name)
                .and_then(|idx| tuple.get(idx).cloned())
                .unwrap_or(TupleField::Null)
        })
        .collect()
}

/// Reorders a child `PgRelation`'s columns into the parent's column order for schema comparison.
pub(crate) fn normalize_child_relation_to_parent(
    child_rel: &PgRelation,
    parent_cols: &[String],
) -> PgRelation {
    let mut cols = Vec::with_capacity(child_rel.columns.len());
    for pname in parent_cols {
        if let Some(c) = child_rel.columns.iter().find(|c| &c.name == pname) {
            cols.push(c.clone());
        }
    }
    for c in &child_rel.columns {
        if !parent_cols.iter().any(|p| p == &c.name) {
            cols.push(c.clone());
        }
    }
    PgRelation {
        rel_id: child_rel.rel_id,
        namespace: child_rel.namespace.clone(),
        name: child_rel.name.clone(),
        replica_identity: child_rel.replica_identity,
        columns: cols,
    }
}

fn same_column_order(a: &PgRelation, b: &PgRelation) -> bool {
    a.columns.len() == b.columns.len()
        && a.columns.iter().zip(b.columns.iter()).all(|(x, y)| x.name == y.name)
}

fn cell_utf8(row: &[Option<Vec<u8>>], idx: usize) -> Option<&str> {
    row.get(idx).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok())
}

pub(crate) fn validate_pg_ident(ident: &str, label: &str) -> Result<(), ConnectorError> {
    if ident.is_empty() || ident.len() > 63 {
        return Err(ConnectorError::InvalidInput(format!("invalid PostgreSQL {label} '{ident}'")));
    }
    let mut chars = ident.chars();
    let first = chars.next().unwrap_or('\0');
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(ConnectorError::InvalidInput(format!("invalid PostgreSQL {label} '{ident}'")));
    }
    Ok(())
}

pub(crate) fn ensure_pg_slot(
    meta: &mut PgQueryClient,
    slot_name: &str,
    create_slot: bool,
) -> Result<Option<u64>, ConnectorError> {
    let q = format!(
        "SELECT COALESCE(confirmed_flush_lsn::text, restart_lsn::text, '0/0') \
         FROM pg_replication_slots WHERE slot_name = '{slot_name}'"
    );
    let res = meta.query_rows(&q).map_err(pg_err)?;
    if let Some(row) = res.rows.first() {
        let lsn_s = cell_utf8(row, 0).unwrap_or("0/0");
        return Ok(Some(parse_pg_lsn(lsn_s).map_err(pg_err)?));
    }
    if !create_slot {
        return Err(ConnectorError::PreflightRejected(format!(
            "PostgreSQL replication slot '{slot_name}' does not exist and create_slot is false"
        )));
    }
    let create_q = format!("SELECT lsn::text FROM pg_create_logical_replication_slot('{slot_name}', 'pgoutput')");
    let created = meta.query_rows(&create_q).map_err(pg_err)?;
    let lsn_s = created.rows.first().and_then(|r| cell_utf8(r, 0)).unwrap_or("0/0");
    Ok(Some(parse_pg_lsn(lsn_s).map_err(pg_err)?))
}

pub(crate) fn query_current_wal_lsn(meta: &mut PgQueryClient) -> Result<u64, ConnectorError> {
    let res = meta.query_rows("SELECT pg_current_wal_lsn()::text").map_err(pg_err)?;
    let raw = res.rows.first().and_then(|r| cell_utf8(r, 0))
        .ok_or_else(|| ConnectorError::Protocol("pg_current_wal_lsn() returned no row".into()))?;
    parse_pg_lsn(raw).map_err(pg_err)
}
