//! PostgreSQL `pg_catalog` full-database table/PK discovery and snapshot-consistent offline SQL pulls.
//!
//! Uses [`crate::pg_wal::query_wire::PgQueryClient`] (zero new deps, `#![forbid(unsafe_code)]`)
//! and shares 100% of type mapping & row decoding with logical replication CDC via
//! [`crate::pg_wal::pg_types::pg_col_to_arrow_field`] and
//! [`crate::pg_wal::tuple_codec::decode_text_rows_to_deltaring_batch`].

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_core::DeltaBatch;

use crate::pg_wal::adapter_keyless::format_typed_pg_literal;
use crate::pg_wal::cloud_compat::{
    build_pg_catalog_pk_sql, build_pg_single_table_pk_sql, PgServerCapabilities,
};
use crate::pg_wal::pg_types::pg_col_to_arrow_field;
use crate::pg_wal::pgoutput::PgColumn;
use crate::pg_wal::query_wire::{PgQueryClient, PgQueryResult};
use crate::pg_wal::tuple_codec::decode_text_rows_to_deltaring_batch;
use crate::pg_wal::wire::PgWalError;

/// `PgColumn.flags` bit indicating the column belongs to the primary / replica-identity key.
pub const PG_COL_FLAG_KEY: u8 = 0x01;
/// `PgColumn.flags` bit indicating `pg_attribute.attnotnull == true` on target reflection.
pub const PG_COL_FLAG_NOT_NULL: u8 = 0x02;

/// Metadata for a regular persistent PostgreSQL table discovered from `pg_catalog`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredPgTable {
    pub rel_oid: u32,
    pub namespace: String,
    pub name: String,
    pub relkind: u8,
    pub replica_identity: u8,
    pub columns: Vec<PgColumn>,
    pub pk_columns: Vec<String>,
}

impl DiscoveredPgTable {
    /// Builds a nullable Arrow [`SchemaRef`] for CDC / offline source pulls (preserving 1-bit DLQ null slots).
    pub fn to_arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| pg_col_to_arrow_field(&c.name, c.type_oid, c.atttypmod, true))
            .collect();
        Arc::new(Schema::new(fields))
    }

    /// Builds a strict target Arrow [`SchemaRef`] honoring reflected `attnotnull` and primary-key constraints.
    pub fn to_sink_arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self
            .columns
            .iter()
            .map(|c| {
                let is_not_null = (c.flags & (PG_COL_FLAG_KEY | PG_COL_FLAG_NOT_NULL)) != 0
                    || self.pk_columns.contains(&c.name);
                pg_col_to_arrow_field(&c.name, c.type_oid, c.atttypmod, !is_not_null)
            })
            .collect();
        Arc::new(Schema::new(fields))
    }
}

fn validate_schema_ident(ident: &str) -> Result<(), PgWalError> {
    if ident.is_empty() || ident.len() > 63 {
        return Err(PgWalError::Protocol(format!("invalid schema '{ident}': length must be 1..=63")));
    }
    let mut chars = ident.chars();
    let first = chars.next().unwrap_or('\0');
    if !(first.is_ascii_alphabetic() || first == '_') || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(PgWalError::Protocol(format!("invalid schema '{ident}': only ASCII [A-Za-z0-9_] allowed")));
    }
    Ok(())
}

pub(crate) fn quote_pg_ident(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

fn build_table_filter_clause_opts(
    schemas: Option<&[&str]>,
    fold_partitioned_tables: bool,
    caps: &PgServerCapabilities,
) -> Result<Option<String>, PgWalError> {
    let kind_pred = if fold_partitioned_tables && caps.supports_relispartition {
        "((c.relkind = 'r' AND NOT c.relispartition) OR (c.relkind = 'p' AND NOT c.relispartition))"
    } else {
        "c.relkind = 'r'"
    };
    let mut clause = format!(
        "{kind_pred} AND c.relpersistence = 'p' \
         AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
         AND n.nspname NOT LIKE 'pg_toast%' \
         AND n.nspname NOT LIKE 'pg_temp_%'"
    );
    if let Some(list) = schemas {
        if list.is_empty() { return Ok(None); }
        let mut quoted = Vec::with_capacity(list.len());
        for &s in list {
            validate_schema_ident(s)?;
            quoted.push(format!("'{s}'"));
        }
        clause.push_str(" AND n.nspname IN (");
        clause.push_str(&quoted.join(", "));
        clause.push(')');
    }
    Ok(Some(clause))
}

fn cell_str<'a>(row: &'a [Option<Vec<u8>>], idx: usize, ctx: &str) -> Result<&'a str, PgWalError> {
    let bytes = row
        .get(idx)
        .and_then(Option::as_deref)
        .ok_or_else(|| PgWalError::Protocol(format!("missing column {idx} in {ctx}")))?;
    std::str::from_utf8(bytes).map_err(PgWalError::InvalidUtf8)
}

/// Discovers all persistent regular tables (`relkind = 'r'`, `relpersistence = 'p'`), their
/// non-dropped non-generated columns, and ordered primary key columns (excluding PG 11+ `INCLUDE`
/// non-key columns) from `pg_catalog`, returned in deterministic `(namespace, name)` order.
pub fn discover_database_tables(
    client: &mut PgQueryClient,
    schemas: Option<&[&str]>,
) -> Result<Vec<DiscoveredPgTable>, PgWalError> {
    discover_database_tables_with_options(client, schemas, false)
}

/// Discovers persistent tables; when `fold_partitioned_tables == true`, includes logical
/// partitioned roots (`relkind = 'p' AND NOT relispartition`) and omits child partitions.
pub fn discover_database_tables_with_options(
    client: &mut PgQueryClient,
    schemas: Option<&[&str]>,
    fold_partitioned_tables: bool,
) -> Result<Vec<DiscoveredPgTable>, PgWalError> {
    let caps = client.capabilities().clone();
    let Some(filter) = build_table_filter_clause_opts(schemas, fold_partitioned_tables, &caps)? else {
        return Ok(Vec::new());
    };

    let tbl_sql = format!(
        "SELECT c.oid, n.nspname, c.relname, c.relkind, c.relreplident \
         FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE {filter} \
         ORDER BY n.nspname, c.relname"
    );
    let tbl_res = client.query_rows(&tbl_sql)?;
    if tbl_res.rows.is_empty() {
        return Ok(Vec::new());
    }

    let mut tables: Vec<(u32, String, String, u8, u8)> = Vec::with_capacity(tbl_res.rows.len());
    for row in &tbl_res.rows {
        let oid = cell_str(row, 0, "pg_class")?.parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid pg_class.oid".into()))?;
        let ns = cell_str(row, 1, "pg_class")?.to_string();
        let name = cell_str(row, 2, "pg_class")?.to_string();
        let relkind = row.get(3).and_then(Option::as_deref).and_then(|b| b.first().copied()).unwrap_or(b'r');
        let replica_identity = row.get(4).and_then(Option::as_deref).and_then(|b| b.first().copied()).unwrap_or(b'd');
        tables.push((oid, ns, name, relkind, replica_identity));
    }

    let gen_pred = if caps.supports_attgenerated { " AND a.attgenerated = ''" } else { "" };
    let col_res = client.query_rows(&format!(
        "SELECT c.oid, a.attname, a.atttypid, a.atttypmod FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
         WHERE {filter} AND a.attnum > 0 AND NOT a.attisdropped{gen_pred} ORDER BY c.oid, a.attnum"
    ))?;
    let mut cols_by_oid: BTreeMap<u32, Vec<(String, u32, i32)>> = BTreeMap::new();
    for row in &col_res.rows {
        let oid = cell_str(row, 0, "pg_attribute")?.parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid pg_attribute.attrelid".into()))?;
        let col_name = cell_str(row, 1, "pg_attribute")?.to_string();
        let type_oid = cell_str(row, 2, "pg_attribute")?.parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid pg_attribute.atttypid".into()))?;
        let atttypmod = cell_str(row, 3, "pg_attribute")?.parse::<i32>()
            .map_err(|_| PgWalError::Protocol("invalid pg_attribute.atttypmod".into()))?;
        cols_by_oid.entry(oid).or_default().push((col_name, type_oid, atttypmod));
    }

    let pk_res = client.query_rows(&build_pg_catalog_pk_sql(&filter, &caps))?;
    let mut pks_by_oid: BTreeMap<u32, Vec<String>> = BTreeMap::new();
    for row in &pk_res.rows {
        let oid = cell_str(row, 0, "pg_index")?.parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid pg_index.indrelid".into()))?;
        let pk_col = cell_str(row, 1, "pg_index")?.to_string();
        pks_by_oid.entry(oid).or_default().push(pk_col);
    }

    let mut out = Vec::with_capacity(tables.len());
    for (rel_oid, namespace, name, relkind, replica_identity) in tables {
        let pk_columns = pks_by_oid.remove(&rel_oid).unwrap_or_default();
        let pk_set: HashSet<&str> = pk_columns.iter().map(String::as_str).collect();
        let columns = cols_by_oid
            .remove(&rel_oid)
            .unwrap_or_default()
            .into_iter()
            .map(|(col_name, type_oid, atttypmod)| {
                let flags = u8::from(pk_set.contains(col_name.as_str()));
                PgColumn { flags, name: col_name, type_oid, atttypmod }
            })
            .collect();
        out.push(DiscoveredPgTable { rel_oid, namespace, name, relkind, replica_identity, columns, pk_columns });
    }
    out.sort_by(|a, b| a.namespace.cmp(&b.namespace).then_with(|| a.name.cmp(&b.name)));
    Ok(out)
}

/// Discovers a single regular, partitioned (`'p'`), or unlogged (`'u'`) PostgreSQL table
/// (`namespace.table`) via indexed `pg_class` lookup, preserving `attnotnull` metadata.
pub fn discover_single_pg_table(
    client: &mut PgQueryClient,
    namespace: &str,
    table: &str,
) -> Result<Option<DiscoveredPgTable>, PgWalError> {
    if namespace.is_empty() || table.is_empty() || namespace.contains('\0') || table.contains('\0') {
        return Err(PgWalError::Protocol("invalid PostgreSQL namespace or table name".into()));
    }
    let (esc_ns, esc_tbl) = (namespace.replace('\'', "''"), table.replace('\'', "''"));
    let tbl_sql = format!(
        "SELECT c.oid, c.relkind, c.relreplident FROM pg_catalog.pg_class c \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relkind IN ('r', 'p') AND c.relpersistence IN ('p', 'u') \
           AND n.nspname = '{esc_ns}' AND c.relname = '{esc_tbl}' LIMIT 1"
    );
    let tbl_res = client.query_rows(&tbl_sql)?;
    let Some(first) = tbl_res.rows.first() else { return Ok(None); };
    let rel_oid = cell_str(first, 0, "pg_class")?.parse::<u32>()
        .map_err(|_| PgWalError::Protocol("invalid pg_class.oid".into()))?;
    let relkind = first.get(1).and_then(Option::as_deref).and_then(|b| b.first().copied()).unwrap_or(b'r');
    let replica_identity = first.get(2).and_then(Option::as_deref).and_then(|b| b.first().copied()).unwrap_or(b'd');

    let caps = client.capabilities().clone();
    let gen_pred = if caps.supports_attgenerated { " AND a.attgenerated = ''" } else { "" };
    let col_res = client.query_rows(&format!(
        "SELECT a.attname, a.atttypid, a.atttypmod, a.attnotnull FROM pg_catalog.pg_attribute a \
         WHERE a.attrelid = {rel_oid} AND a.attnum > 0 AND NOT a.attisdropped{gen_pred} ORDER BY a.attnum"
    ))?;
    let pk_res = client.query_rows(&build_pg_single_table_pk_sql(rel_oid, &caps))?;
    let mut pk_columns = Vec::with_capacity(pk_res.rows.len());
    for r in &pk_res.rows { pk_columns.push(cell_str(r, 0, "pg_index")?.to_string()); }
    let pk_set: HashSet<&str> = pk_columns.iter().map(String::as_str).collect();
    let mut columns = Vec::with_capacity(col_res.rows.len());
    for r in &col_res.rows {
        let col_name = cell_str(r, 0, "pg_attribute")?.to_string();
        let type_oid = cell_str(r, 1, "pg_attribute")?.parse::<u32>()
            .map_err(|_| PgWalError::Protocol("invalid atttypid".into()))?;
        let atttypmod = cell_str(r, 2, "pg_attribute")?.parse::<i32>()
            .map_err(|_| PgWalError::Protocol("invalid atttypmod".into()))?;
        let not_null = matches!(cell_str(r, 3, "pg_attribute")?, "t" | "true" | "1");
        let flags = u8::from(pk_set.contains(col_name.as_str())) | if not_null { PG_COL_FLAG_NOT_NULL } else { 0 };
        columns.push(PgColumn { flags, name: col_name, type_oid, atttypmod });
    }
    Ok(Some(DiscoveredPgTable {
        rel_oid, namespace: namespace.to_string(), name: table.to_string(),
        relkind, replica_identity, columns, pk_columns,
    }))
}

fn schema_from_query_result(qr: &PgQueryResult) -> SchemaRef {
    let fields: Vec<Field> = qr
        .columns
        .iter()
        .map(|c| pg_col_to_arrow_field(&c.name, c.type_oid, c.atttypmod, true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Executes a SQL query and decodes the result set into an Arrow [`RecordBatch`] using
/// the exact same type mapping and value decoders as logical replication CDC.
pub fn query_to_record_batch(
    client: &mut PgQueryClient,
    sql: &str,
) -> Result<RecordBatch, PgWalError> {
    let qr = client.query_rows(sql)?;
    let schema = schema_from_query_result(&qr);
    let qb = decode_text_rows_to_deltaring_batch(&schema, &qr.rows, 0, 0, 0, 0, 0, 1)?;
    Ok(qb.payload)
}

/// Slot-free snapshot-consistent sharded offline pull of `table` returning [`DeltaBatch`] chunks
/// with CDC-identical 1-bit `DlqErrorCode::ParseError` isolation.
#[allow(clippy::too_many_arguments)]
pub fn fetch_table_deltaring_batches_offline(
    client: &mut PgQueryClient,
    table: &DiscoveredPgTable,
    where_clause: Option<&str>,
    chunk_rows: usize,
    pipeline_id: u32,
    table_id: u32,
    epoch_id: u64,
    watermark_ts: i64,
) -> Result<Vec<DeltaBatch>, PgWalError> {
    fetch_table_deltaring_batches_offline_with_tx(
        client, table, where_clause, chunk_rows, pipeline_id, table_id, epoch_id, watermark_ts, false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn fetch_table_deltaring_batches_offline_with_tx(
    client: &mut PgQueryClient,
    table: &DiscoveredPgTable,
    where_clause: Option<&str>,
    chunk_rows: usize,
    pipeline_id: u32,
    table_id: u32,
    epoch_id: u64,
    watermark_ts: i64,
    in_open_tx: bool,
) -> Result<Vec<DeltaBatch>, PgWalError> {
    if chunk_rows == 0 { return Err(PgWalError::Protocol("chunk_rows must be > 0".into())); }
    if table.columns.is_empty() { return Ok(Vec::new()); }
    let schema = table.to_arrow_schema();
    let cols_sql = table.columns.iter().map(|c| quote_pg_ident(&c.name)).collect::<Vec<_>>().join(", ");
    let order_sql = if table.pk_columns.is_empty() {
        if table.relkind == b'p' { "tableoid, ctid".to_string() } else { "ctid".to_string() }
    } else {
        table.pk_columns.iter().map(|c| quote_pg_ident(c)).collect::<Vec<_>>().join(", ")
    };
    let fqn = format!("{}.{}", quote_pg_ident(&table.namespace), quote_pg_ident(&table.name));
    let pk_spec: Option<Vec<(usize, &PgColumn)>> = (!table.pk_columns.is_empty())
        .then(|| table.pk_columns.iter().map(|pk| table.columns.iter().enumerate().find(|(_, c)| &c.name == pk)).collect())
        .flatten();
    let pk_lhs = pk_spec.as_ref().map(|pks| {
        if pks.len() == 1 { quote_pg_ident(&pks[0].1.name) }
        else { format!("({})", pks.iter().map(|(_, c)| quote_pg_ident(&c.name)).collect::<Vec<_>>().join(", ")) }
    });
    let where_base = where_clause.map(str::trim).filter(|w| !w.is_empty());

    if !in_open_tx { client.execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")?; }
    let fetch_res = (|| -> Result<Vec<DeltaBatch>, PgWalError> {
        let (mut out, mut offset, mut last_pk) = (Vec::new(), 0usize, None::<Vec<String>>);
        loop {
            let sql = if let (Some(pks), Some(lhs)) = (pk_spec.as_ref(), pk_lhs.as_ref()) {
                let mut preds = Vec::with_capacity(2);
                if let Some(w) = where_base { preds.push(format!("({w})")); }
                if let Some(vals) = last_pk.as_ref() {
                    let lits: Vec<String> = vals.iter().zip(pks.iter()).map(|(v, (_, c))| format_typed_pg_literal(v, c)).collect();
                    preds.push(format!("{lhs} > {}", if lits.len() == 1 { lits[0].clone() } else { format!("({})", lits.join(", ")) }));
                }
                let wh = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
                format!("SELECT {cols_sql} FROM {fqn}{wh} ORDER BY {order_sql} LIMIT {chunk_rows}")
            } else {
                let wh = where_base.map(|w| format!(" WHERE ({w})")).unwrap_or_default();
                format!("SELECT {cols_sql} FROM {fqn}{wh} ORDER BY {order_sql} LIMIT {chunk_rows} OFFSET {offset}")
            };
            let qr = client.query_rows(&sql)?;
            if qr.columns.len() != table.columns.len() { return Err(PgWalError::Protocol(format!("offline fetch column count {} != discovered {}", qr.columns.len(), table.columns.len()))); }
            let n = qr.rows.len();
            if n == 0 { break; }
            if let (Some(pks), true) = (pk_spec.as_ref(), n == chunk_rows) {
                let last_row = qr.rows.last().unwrap();
                last_pk = Some(pks.iter().map(|&(idx, _)| cell_str(last_row, idx, "offline PK").map(str::to_string)).collect::<Result<_, _>>()?);
            }
            out.push(decode_text_rows_to_deltaring_batch(&schema, &qr.rows, pipeline_id, table_id, 0, epoch_id, watermark_ts, 1)?);
            if n < chunk_rows { break; }
            offset = offset.checked_add(n).ok_or_else(|| PgWalError::Protocol("offline pagination offset overflow".into()))?;
        }
        Ok(out)
    })();
    if in_open_tx { return fetch_res; }
    match fetch_res {
        Ok(batches) => match client.execute("COMMIT;") {
            Ok(()) => Ok(batches),
            Err(e) => Err(match client.execute("ROLLBACK;") { Ok(()) => e, Err(rb) => PgWalError::Protocol(format!("{e}; ROLLBACK failed: {rb}")) }),
        },
        Err(e) => Err(match client.execute("ROLLBACK;") { Ok(()) => e, Err(rb) => PgWalError::Protocol(format!("{e}; ROLLBACK failed: {rb}")) }),
    }
}

/// Slot-free snapshot-consistent sharded offline pull of `table` inside a
/// `REPEATABLE READ READ ONLY` transaction, returning Arrow [`RecordBatch`] chunks.
pub fn fetch_table_batches_offline(
    client: &mut PgQueryClient,
    table: &DiscoveredPgTable,
    where_clause: Option<&str>,
    chunk_rows: usize,
) -> Result<Vec<RecordBatch>, PgWalError> {
    let qbs = fetch_table_deltaring_batches_offline(client, table, where_clause, chunk_rows, 0, 0, 0, 0)?;
    Ok(qbs.into_iter().map(|qb| qb.payload).collect())
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use arrow_array::{Array, Decimal128Array, Int64Array, StringViewArray};
    use arrow_schema::DataType;

    use super::*;
    use crate::pg_wal::client::PgReplicationClientConfig;

    fn build_table_filter_clause(schemas: Option<&[&str]>) -> Result<Option<String>, PgWalError> {
        build_table_filter_clause_opts(schemas, false, &PgServerCapabilities::default())
    }

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
    }

    fn read_query(s: &mut TcpStream) -> String {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        assert_eq!(hdr[0], b'Q');
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        s.read_exact(&mut body).unwrap();
        String::from_utf8(body[..body.len() - 1].to_vec()).unwrap()
    }

    fn handshake(s: &mut TcpStream) {
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut sbody = vec![0u8; slen - 4];
        s.read_exact(&mut sbody).unwrap();
        write_frame(s, b'R', &0i32.to_be_bytes());
        write_frame(s, b'Z', b"I");
        let _ = read_query(s);
        write_frame(s, b'C', b"SET\0");
        write_frame(s, b'Z', b"I");
    }

    fn send_result(s: &mut TcpStream, cols: &[(&str, u32, i32)], rows: &[Vec<Option<&[u8]>>], tx: u8) {
        let mut td = Vec::new();
        td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
        for &(name, oid, typmod) in cols {
            td.extend_from_slice(name.as_bytes()); td.push(0);
            td.extend_from_slice(&0u32.to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
            td.extend_from_slice(&oid.to_be_bytes());
            td.extend_from_slice(&(-1i16).to_be_bytes());
            td.extend_from_slice(&typmod.to_be_bytes());
            td.extend_from_slice(&0i16.to_be_bytes());
        }
        write_frame(s, b'T', &td);
        for row in rows {
            let mut dr = Vec::new();
            dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for cell in row {
                match cell {
                    None => dr.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(v) => {
                        dr.extend_from_slice(&(v.len() as i32).to_be_bytes());
                        dr.extend_from_slice(v);
                    }
                }
            }
            write_frame(s, b'D', &dr);
        }
        write_frame(s, b'C', b"SELECT\0");
        write_frame(s, b'Z', &[tx]);
    }

    #[test]
    fn schema_validation_blocks_sql_injection_and_filters_match_spec() {
        assert!(validate_schema_ident("public").is_ok());
        assert!(validate_schema_ident("biz_2").is_ok());
        assert!(validate_schema_ident("").is_err());
        assert!(validate_schema_ident("1bad").is_err());
        assert!(validate_schema_ident("public'; DROP TABLE x;--").is_err());
        assert_eq!(build_table_filter_clause(Some(&[])).unwrap(), None);
        let f = build_table_filter_clause(Some(&["public", "biz"])).unwrap().unwrap();
        assert!(f.contains("c.relkind = 'r' AND c.relpersistence = 'p'"));
        assert!(f.contains("n.nspname NOT IN ('pg_catalog', 'information_schema')"));
        assert!(f.contains("n.nspname NOT LIKE 'pg_toast%'"));
        assert!(f.contains("n.nspname NOT LIKE 'pg_temp_%'"));
        assert!(f.contains("n.nspname IN ('public', 'biz')"));
        assert_eq!(quote_pg_ident("my\"col"), "\"my\"\"col\"");
    }

    #[test]
    fn discover_tables_query_batch_and_sharded_offline_fetch_with_rollback_on_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let typmod_10_2 = ((10i32 << 16) | 2) + 4;
        let typmod_str = typmod_10_2.to_string();

        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            handshake(&mut s);

            // 1. discover_database_tables: 3 catalog queries
            let q_tbl = read_query(&mut s);
            assert!(q_tbl.contains("c.relkind = 'r' AND c.relpersistence = 'p'"));
            assert!(q_tbl.contains("n.nspname IN ('public', 'biz')"));
            send_result(
                &mut s,
                &[("oid", 26, -1), ("nspname", 19, -1), ("relname", 19, -1), ("relkind", 18, -1)],
                &[
                    vec![Some(b"200"), Some(b"public"), Some(b"orders"), Some(b"r")],
                    vec![Some(b"100"), Some(b"biz"), Some(b"items"), Some(b"r")],
                ],
                b'I',
            );

            let q_col = read_query(&mut s);
            assert!(q_col.contains("a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''"));
            send_result(
                &mut s,
                &[("oid", 26, -1), ("attname", 19, -1), ("atttypid", 26, -1), ("atttypmod", 23, -1)],
                &[
                    vec![Some(b"100"), Some(b"tenant_id"), Some(b"20"), Some(b"-1")],
                    vec![Some(b"100"), Some(b"item_id"), Some(b"20"), Some(b"-1")],
                    vec![Some(b"200"), Some(b"id"), Some(b"20"), Some(b"-1")],
                    vec![Some(b"200"), Some(b"amt"), Some(b"1700"), Some(typmod_str.as_bytes())],
                ],
                b'I',
            );

            let q_pk = read_query(&mut s);
            assert!(q_pk.contains("unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)"));
            assert!(q_pk.contains("k.ord <= i.indnkeyatts"));
            send_result(
                &mut s,
                &[("oid", 26, -1), ("attname", 19, -1)],
                &[
                    // Composite PK in non-attnum order: (item_id, tenant_id)
                    vec![Some(b"100"), Some(b"item_id")],
                    vec![Some(b"100"), Some(b"tenant_id")],
                    vec![Some(b"200"), Some(b"id")],
                ],
                b'I',
            );

            // 2. query_to_record_batch
            let q_direct = read_query(&mut s);
            assert_eq!(q_direct, "SELECT id, label FROM t");
            send_result(
                &mut s,
                &[("id", 20, -1), ("label", 25, -1)],
                &[vec![Some(b"7"), Some(b"alpha")]],
                b'I',
            );

            // 3. fetch_table_deltaring_batches_offline (chunk_rows=2, 3 rows total -> 2 chunks, row 2 has NaN DLQ)
            let q_begin = read_query(&mut s);
            assert_eq!(q_begin, "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");

            let q_p1 = read_query(&mut s);
            assert_eq!(
                q_p1,
                "SELECT \"id\", \"amt\" FROM \"public\".\"orders\" WHERE (id > 0) ORDER BY \"id\" LIMIT 2"
            );
            send_result(
                &mut s,
                &[("id", 20, -1), ("amt", 1700, typmod_10_2)],
                &[
                    vec![Some(b"1"), Some(b"10.50")],
                    vec![Some(b"2"), Some(b"NaN")],
                ],
                b'T',
            );

            let q_p2 = read_query(&mut s);
            assert_eq!(
                q_p2,
                "SELECT \"id\", \"amt\" FROM \"public\".\"orders\" WHERE (id > 0) AND \"id\" > '2'::pg_catalog.int8 ORDER BY \"id\" LIMIT 2"
            );
            send_result(
                &mut s,
                &[("id", 20, -1), ("amt", 1700, typmod_10_2)],
                &[vec![Some(b"3"), Some(b"-4.25")]],
                b'T',
            );

            let q_commit = read_query(&mut s);
            assert_eq!(q_commit, "COMMIT;");
            write_frame(&mut s, b'C', b"COMMIT\0");
            write_frame(&mut s, b'Z', b"I");

            // 4. Error inside fetch_table_batches_offline -> MUST drain 'Z' and execute ROLLBACK!
            assert_eq!(read_query(&mut s), "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");

            let _q_bad = read_query(&mut s);
            write_frame(&mut s, b'E', b"SERROR\0C42703\0Mbad where column\0\0");
            write_frame(&mut s, b'Z', b"E");

            assert_eq!(read_query(&mut s), "ROLLBACK;");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");

            // Consume Terminate
            let mut hdr = [0u8; 5];
            let _ = s.read_exact(&mut hdr);
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();

        let tables = discover_database_tables(&mut client, Some(&["public", "biz"])).unwrap();
        assert_eq!(tables.len(), 2);
        // Deterministic (namespace, name) order: biz.items before public.orders
        assert_eq!((tables[0].namespace.as_str(), tables[0].name.as_str()), ("biz", "items"));
        assert_eq!(tables[0].pk_columns, vec!["item_id", "tenant_id"]);
        assert_eq!(tables[0].columns[0].flags, 1);
        assert_eq!(tables[0].columns[1].flags, 1);

        assert_eq!((tables[1].namespace.as_str(), tables[1].name.as_str()), ("public", "orders"));
        assert_eq!(tables[1].pk_columns, vec!["id"]);
        let orders_schema = tables[1].to_arrow_schema();
        assert_eq!(orders_schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(orders_schema.field(1).data_type(), &DataType::Decimal128(10, 2));

        let rb = query_to_record_batch(&mut client, "SELECT id, label FROM t").unwrap();
        assert_eq!(rb.num_rows(), 1);
        assert_eq!(rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 7);
        assert_eq!(rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "alpha");

        let qbs = fetch_table_deltaring_batches_offline(&mut client, &tables[1], Some("id > 0"), 2, 1, 200, 1, 999).unwrap();
        assert_eq!(qbs.len(), 2);
        assert_eq!(qbs[0].num_rows(), 2);
        assert!(qbs[0].is_row_valid(0));
        assert!(!qbs[0].is_row_valid(1), "bounded NUMERIC 'NaN' must trigger 1-bit ParseError DLQ");
        assert_eq!(qbs[0].dlq_count(), 1);
        let dec0 = qbs[0].payload.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(dec0.value(0), 1050);
        assert!(dec0.is_null(1));
        assert_eq!(qbs[1].num_rows(), 1);
        assert_eq!(qbs[1].payload.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), -425);

        let err = fetch_table_batches_offline(&mut client, &tables[1], Some("bad_col = 1"), 2).unwrap_err();
        assert!(err.to_string().contains("bad where column"));
        assert_eq!(client.tx_status(), b'I', "ROLLBACK must restore idle transaction status");

        client.close().unwrap();
        srv.join().unwrap();
    }
}
