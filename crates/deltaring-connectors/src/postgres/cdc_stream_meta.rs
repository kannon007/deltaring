//! PostgreSQL Partitioned-Table Parent/Child Routing Fold & Idle Logical Heartbeat Helpers
//! (`postgres::cdc_stream_meta`).

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::RecordBatch;
use arrow_buffer::ScalarBuffer;
use deltaring_connector::{ChangelogBatch, ConnectorError, RowKind};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope, LazyDlqBuilder};

use super::cdc_stream_dml::pg_err;
use super::client::{parse_pg_lsn, PgReplicationClientConfig};
use super::pgoutput::{PgRelation, TupleField};
use super::query_wire::PgQueryClient;
use super::wire::pg_ts_us_to_unix_us;

/// Prefix emitted by non-transactional `pg_logical_emit_message` heartbeats on idle databases.
pub const HEARTBEAT_MESSAGE_PREFIX: &str = "deltaring.heartbeat";

/// Queries `pg_publication.pubviaroot` (PG 13+) for `publication`. Returns `false` if unavailable.
pub(crate) fn query_pubviaroot(
    meta: &mut PgQueryClient,
    publication: &str,
) -> Result<bool, ConnectorError> {
    if !meta.capabilities().supports_pubviaroot {
        return Ok(false);
    }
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
    if !meta.capabilities().supports_relispartition {
        return Ok(BTreeMap::new());
    }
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
    if !meta.capabilities().supports_relispartition {
        return Ok(None);
    }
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
    crate::pg_wal::client::validate_pg_ident(ident, label)
        .map_err(|_| ConnectorError::InvalidInput(format!("invalid PostgreSQL {label} '{ident}'")))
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
    let fn_name = if meta.capabilities().is_opengauss() {
        "pg_current_xlog_location"
    } else {
        "pg_current_wal_lsn"
    };
    let res = meta.query_rows(&format!("SELECT {fn_name}()::text")).map_err(pg_err)?;
    let raw = res.rows.first().and_then(|r| cell_utf8(r, 0))
        .ok_or_else(|| ConnectorError::Protocol(format!("{fn_name}() returned no row")))?;
    parse_pg_lsn(raw).map_err(pg_err)
}

pub(crate) fn is_pg_disconnect_err(err: &ConnectorError) -> bool {
    let msg = err.to_string();
    msg.contains("57P01") || msg.contains("57P02") || msg.contains("57P05")
        || msg.contains("08006") || msg.contains("08003") || msg.contains("08000")
        || msg.contains("terminating connection")
}

/// Builds a 1-row [`ChangelogBatch`] with 1-bit `DlqErrorCode::ParseError` isolation.
pub(crate) fn build_changelog(
    pipeline_id: u32, table_ord: u32, last_server_ts_us: i64, batch: RecordBatch,
    kind: RowKind, has_parse_error: bool, changed_mask: Option<Vec<bool>>,
) -> Result<ChangelogBatch, ConnectorError> {
    let ts = pg_ts_us_to_unix_us(last_server_ts_us);
    let env = FrameEnvelope::new_data(pipeline_id, table_ord, 0, 1, ts, 1, 1);
    let (dlq_mask, dlq_entries) = if has_parse_error {
        let mut b = LazyDlqBuilder::new(1);
        b.mark_dirty(0, DlqErrorCode::ParseError);
        b.finish()
    } else {
        (None, Vec::new())
    };
    let weight = match kind {
        RowKind::Insert | RowKind::UpdateAfter => 1i32,
        RowKind::UpdateBefore | RowKind::Delete => -1i32,
    };
    let mut db = DeltaBatch::try_new(env, batch, dlq_mask, Some(ScalarBuffer::from(vec![weight])))
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    db.dlq_entries = dlq_entries;
    let mut cb = ChangelogBatch::from_deltaring(db).with_row_kinds(ScalarBuffer::from(vec![kind as u8]));
    if let Some(m) = changed_mask { cb = cb.with_changed_cols(m); }
    Ok(cb)
}

/// Reconnects `meta` using `cfg` when the socket was closed or poisoned.
pub(crate) fn ensure_pg_meta_client(
    meta: &mut PgQueryClient,
    cfg: &PgReplicationClientConfig,
) -> Result<(), ConnectorError> {
    if meta.is_closed() {
        *meta = PgQueryClient::connect(cfg).map_err(pg_err)?;
    }
    Ok(())
}

/// Runs a metadata query on `meta`, reconnecting and retrying once on closed/idle-dropped transport errors.
pub(crate) fn with_pg_meta_retry<T>(
    meta: &mut PgQueryClient,
    cfg: &PgReplicationClientConfig,
    mut op: impl FnMut(&mut PgQueryClient) -> Result<T, ConnectorError>,
) -> Result<T, ConnectorError> {
    ensure_pg_meta_client(meta, cfg)?;
    match op(meta) {
        Ok(v) => Ok(v),
        Err(e) if meta.is_closed() || is_pg_disconnect_err(&e) => {
            *meta = PgQueryClient::connect(cfg).map_err(pg_err)?;
            op(meta)
        }
        Err(e) => Err(e),
    }
}

fn key_flags_match_spec(rel: &PgRelation, pk_columns: &[String]) -> bool {
    if rel.replica_identity != b'd' {
        return false;
    }
    let rel_keys: BTreeSet<&str> = rel
        .columns
        .iter()
        .filter(|c| (c.flags & 1) != 0)
        .map(|c| c.name.as_str())
        .collect();
    let spec_pks: BTreeSet<&str> = pk_columns.iter().map(String::as_str).collect();
    rel_keys == spec_pks
}

/// Returns `true` when a `Relation` (`'R'`) message may reflect column, PK, or replica-identity DDL.
pub(crate) fn should_query_pg_pk(
    same_cols: bool,
    is_child: bool,
    is_reemission: bool,
    active_rel: Option<&PgRelation>,
    normalized_rel: &PgRelation,
    spec_pks: &[String],
) -> bool {
    let rel_key_or_ri_changed = active_rel.is_some_and(|prev| {
        prev.replica_identity != normalized_rel.replica_identity
            || prev.columns.len() != normalized_rel.columns.len()
            || prev
                .columns
                .iter()
                .zip(normalized_rel.columns.iter())
                .any(|(a, b)| a.name != b.name || (a.flags & 1) != (b.flags & 1))
    });
    !same_cols
        || rel_key_or_ri_changed
        || is_reemission
        || (!is_child && active_rel.is_some())
        || (active_rel.is_none() && !key_flags_match_spec(normalized_rel, spec_pks))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
        s.flush().unwrap();
    }

    fn read_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
        let mut body = vec![0u8; len];
        if !body.is_empty() { s.read_exact(&mut body).unwrap(); }
        (hdr[0], body)
    }

    #[test]
    fn query_pubviaroot_short_circuits_on_pg12_and_queries_on_pg13() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            for (ver, expect_query) in [("12.22", false), ("13.18", true)] {
                let (mut s, _) = listener.accept().unwrap();
                let mut len_buf = [0u8; 4];
                s.read_exact(&mut len_buf).unwrap();
                let mut sbody = vec![0u8; i32::from_be_bytes(len_buf) as usize - 4];
                s.read_exact(&mut sbody).unwrap();
                write_frame(&mut s, b'R', &0i32.to_be_bytes());
                let mut ps = b"server_version\0".to_vec();
                ps.extend_from_slice(ver.as_bytes());
                ps.push(0);
                write_frame(&mut s, b'S', &ps);
                write_frame(&mut s, b'Z', b"I");
                // Post-startup session GUCs
                assert_eq!(read_frame(&mut s).0, b'Q');
                write_frame(&mut s, b'C', b"SET\0");
                write_frame(&mut s, b'Z', b"I");
                if expect_query {
                    let (tag, body) = read_frame(&mut s);
                    assert_eq!(tag, b'Q');
                    assert!(std::str::from_utf8(&body).unwrap().contains("SELECT pubviaroot"));
                    let mut dr = Vec::new();
                    dr.extend_from_slice(&1i16.to_be_bytes());
                    dr.extend_from_slice(&1i32.to_be_bytes());
                    dr.push(b't');
                    write_frame(&mut s, b'D', &dr);
                    write_frame(&mut s, b'C', b"SELECT 1\0");
                    write_frame(&mut s, b'Z', b"I");
                }
                // Next frame MUST be Terminate ('X') (proving PG 12 sent zero pubviaroot queries!)
                assert_eq!(read_frame(&mut s).0, b'X');
            }
        });
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
        let mut c12 = PgQueryClient::connect(&cfg).unwrap();
        assert!(!query_pubviaroot(&mut c12, "dr_pub").unwrap());
        c12.close().unwrap();

        let mut c13 = PgQueryClient::connect(&cfg).unwrap();
        assert!(query_pubviaroot(&mut c13, "dr_pub").unwrap());
        c13.close().unwrap();
        srv.join().unwrap();
    }
}
