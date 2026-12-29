//! Keyless PostgreSQL Snapshot-Consistent Split Enumeration & Streaming Read Helpers.
//!
//! Dispatches strictly by `pg_class.relkind` inside a `REPEATABLE READ READ ONLY` transaction:
//! - `b'r'` (regular heap table): physical `ctid` block ranges via `pg_relation_size`
//! - `b'p' | b'm'` (partitioned / materialized view): `(tableoid, ctid)` keyset pagination
//! - Views / foreign tables: deterministic `ORDER BY ("c1")::text, ... LIMIT/OFFSET`

use deltaring_connector::{ConnectorError, SplitCursor, SplitDesc, TableSpec};
use deltaring_core::DeltaBatch;

use crate::pg_wal::adapter::{PgSplitBound, PgSplitCursor};
use crate::pg_wal::catalog::DiscoveredPgTable;
use crate::pg_wal::pgoutput::PgColumn;
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::sink_ddl::quote_pg_ident;
use crate::pg_wal::tuple_codec::decode_text_rows_to_deltaring_batch;

fn q_ident(id: &str) -> Result<String, ConnectorError> { quote_pg_ident(id).map_err(pg_proto) }

const KEYLESS_FETCH_CHUNK_ROWS: usize = 4096;

/// Formats a bound value as an explicitly OID-typed PostgreSQL literal (`'...'::<oid_cast>`),
/// preventing untyped text-vs-numeric/float/bytea comparison drift and blocking SQL injection.
pub(crate) fn format_typed_pg_literal(val: &str, col: &PgColumn) -> String {
    let escaped = val.replace('\'', "''");
    match col.type_oid {
        16 => format!("'{escaped}'::pg_catalog.bool"),
        17 => {
            let hex = val.strip_prefix("\\x").unwrap_or(val);
            let clean_hex: String = hex.chars().filter(|c| c.is_ascii_hexdigit()).collect();
            format!("pg_catalog.decode('{clean_hex}', 'hex')")
        }
        20 => format!("'{escaped}'::pg_catalog.int8"),
        21 => format!("'{escaped}'::pg_catalog.int2"),
        23 => format!("'{escaped}'::pg_catalog.int4"),
        26 => format!("'{escaped}'::pg_catalog.oid"),
        700 => format!("'{escaped}'::pg_catalog.float4"),
        701 => format!("'{escaped}'::pg_catalog.float8"),
        1082 => format!("'{escaped}'::pg_catalog.date"),
        1083 => format!("'{escaped}'::pg_catalog.time"),
        1114 => format!("'{escaped}'::pg_catalog.timestamp"),
        1184 => format!("'{escaped}'::pg_catalog.timestamptz"),
        1700 => format!("'{escaped}'::pg_catalog.numeric"),
        2950 => format!("'{escaped}'::pg_catalog.uuid"),
        _ => format!("'{escaped}'"),
    }
}

pub(crate) fn resolve_pk_pg_columns<'a>(
    discovered: &'a DiscoveredPgTable,
    pk_names: &[String],
) -> Result<Vec<&'a PgColumn>, ConnectorError> {
    let mut cols = Vec::with_capacity(pk_names.len());
    for pk in pk_names {
        let c = discovered
            .columns
            .iter()
            .find(|c| &c.name == pk)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("PK column '{pk}' missing in PG table")))?;
        cols.push(c);
    }
    Ok(cols)
}

pub(crate) fn build_tuple_bound_where(
    pk_cols: &[&PgColumn],
    bound: &PgSplitBound,
) -> Result<Option<String>, ConnectorError> {
    if pk_cols.is_empty() {
        return Ok(None);
    }
    let lhs = if pk_cols.len() == 1 {
        q_ident(&pk_cols[0].name)?
    } else {
        format!("({})", pk_cols.iter().map(|c| q_ident(&c.name)).collect::<Result<Vec<_>, _>>()?.join(", "))
    };
    let fmt_rhs = |vals: &[String]| -> Result<String, ConnectorError> {
        if vals.len() != pk_cols.len() {
            return Err(ConnectorError::Protocol(format!(
                "split bound tuple arity mismatch: expected {}, got {}",
                pk_cols.len(),
                vals.len()
            )));
        }
        let lits: Vec<String> = vals
            .iter()
            .zip(pk_cols.iter())
            .map(|(v, col)| format_typed_pg_literal(v, col))
            .collect();
        Ok(if lits.len() == 1 { lits[0].clone() } else { format!("({})", lits.join(", ")) })
    };

    let mut clauses = Vec::with_capacity(2);
    if let Some(ref low) = bound.lower_excl {
        clauses.push(format!("{lhs} > {}", fmt_rhs(low)?));
    }
    if let Some(ref high) = bound.upper_incl {
        clauses.push(format!("{lhs} <= {}", fmt_rhs(high)?));
    }
    Ok(if clauses.is_empty() { None } else { Some(clauses.join(" AND ")) })
}

fn validate_ctid(raw: &str) -> Result<&str, ConnectorError> {
    if raw.len() >= 5
        && raw.starts_with('(')
        && raw.ends_with(')')
        && raw.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'(' | b')' | b','))
    {
        Ok(raw)
    } else {
        Err(ConnectorError::Protocol(format!("invalid PostgreSQL ctid literal '{raw}'")))
    }
}

fn pg_proto(e: impl std::fmt::Display) -> ConnectorError {
    ConnectorError::Protocol(e.to_string())
}

fn parse_cell_utf8<'a>(row: &'a [Option<Vec<u8>>], idx: usize, ctx: &str) -> Result<&'a str, ConnectorError> {
    let bytes = row
        .get(idx)
        .and_then(Option::as_deref)
        .ok_or_else(|| ConnectorError::Protocol(format!("missing column {idx} in {ctx}")))?;
    std::str::from_utf8(bytes).map_err(pg_proto)
}

pub(crate) fn enumerate_keyless_split(
    client: &mut PgQueryClient,
    discovered: &DiscoveredPgTable,
    spec: &TableSpec,
    parsed_cur: Option<PgSplitCursor>,
    step: usize,
    split_id: u64,
) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
    let fqn = format!("{}.{}", q_ident(&spec.id.namespace)?, q_ident(&spec.id.name)?);
    match discovered.relkind {
        b'r' => {
            let (start_block, total_blocks) = match parsed_cur {
                None => {
                    let sql = format!(
                        "SELECT COALESCE((pg_catalog.pg_relation_size({}) + current_setting('block_size')::bigint - 1) / current_setting('block_size')::bigint, 0)",
                        discovered.rel_oid
                    );
                    let res = client.query_rows(&sql).map_err(pg_proto)?;
                    let blocks = res
                        .rows
                        .first()
                        .map(|r| parse_cell_utf8(r, 0, "pg_relation_size")?.parse::<u64>().map_err(pg_proto))
                        .transpose()?
                        .unwrap_or(0);
                    (0u64, blocks)
                }
                Some(PgSplitCursor::AfterTidBlock { next_block, total_blocks }) => (next_block, total_blocks),
                Some(PgSplitCursor::Exhausted) => return Ok(None),
                Some(other) => {
                    return Err(ConnectorError::Protocol(format!("unexpected cursor {other:?} for heap table")))
                }
            };
            if total_blocks == 0 {
                let bound = PgSplitBound { tid_range: Some((0, None)), ..Default::default() };
                return encode_split(split_id, &bound, &PgSplitCursor::Exhausted);
            }
            let blocks_per_split = ((step / 100) as u64).max(64);
            let end = start_block.saturating_add(blocks_per_split);
            if end >= total_blocks {
                let bound = PgSplitBound { tid_range: Some((start_block, None)), ..Default::default() };
                encode_split(split_id, &bound, &PgSplitCursor::Exhausted)
            } else {
                let bound = PgSplitBound { tid_range: Some((start_block, Some(end))), ..Default::default() };
                let cur = PgSplitCursor::AfterTidBlock { next_block: end, total_blocks };
                encode_split(split_id, &bound, &cur)
            }
        }
        b'p' | b'm' => {
            let lower = match parsed_cur {
                None => None,
                Some(PgSplitCursor::AfterTableOidCtid { tableoid, ctid }) => {
                    validate_ctid(&ctid)?;
                    Some((tableoid, ctid))
                }
                Some(PgSplitCursor::Exhausted) => return Ok(None),
                Some(other) => {
                    return Err(ConnectorError::Protocol(format!("unexpected cursor {other:?} for partitioned/matview")))
                }
            };
            let where_sql = match lower {
                Some((oid, ref tid)) => format!("WHERE (tableoid, ctid) > ({oid}::pg_catalog.oid, '{tid}'::pg_catalog.tid)"),
                None => String::new(),
            };
            let sql = format!(
                "SELECT tableoid::pg_catalog.oid::text AS \"_dr_toid\", ctid::text AS \"_dr_ctid\" FROM {fqn} {where_sql} ORDER BY {fqn}.tableoid, {fqn}.ctid LIMIT 2 OFFSET {}",
                step - 1
            );
            let qr = client.query_rows(&sql).map_err(pg_proto)?;
            if qr.rows.len() >= 2 {
                let row = &qr.rows[0];
                let hi_oid = parse_cell_utf8(row, 0, "tableoid")?.parse::<u32>().map_err(pg_proto)?;
                let hi_ctid = validate_ctid(parse_cell_utf8(row, 1, "ctid")?)?.to_string();
                let bound = PgSplitBound {
                    tableoid_ctid_range: Some((lower, Some((hi_oid, hi_ctid.clone())))),
                    ..Default::default()
                };
                let cur = PgSplitCursor::AfterTableOidCtid { tableoid: hi_oid, ctid: hi_ctid };
                encode_split(split_id, &bound, &cur)
            } else {
                if lower.is_some() {
                    let tail = client
                        .query_rows(&format!("SELECT 1 FROM {fqn} {where_sql} LIMIT 1"))
                        .map_err(pg_proto)?;
                    if tail.rows.is_empty() {
                        return Ok(None);
                    }
                }
                let bound = PgSplitBound {
                    tableoid_ctid_range: Some((lower, None)),
                    ..Default::default()
                };
                encode_split(split_id, &bound, &PgSplitCursor::Exhausted)
            }
        }
        _ => {
            let off = match parsed_cur {
                None => 0u64,
                Some(PgSplitCursor::AfterKeylessOffset(n)) => n,
                Some(PgSplitCursor::Exhausted) => return Ok(None),
                Some(other) => {
                    return Err(ConnectorError::Protocol(format!("unexpected cursor {other:?} for keyless view")))
                }
            };
            let order_sql = deterministic_all_cols_order(discovered)?;
            let probe = client
                .query_rows(&format!(
                    "SELECT 1 FROM {fqn} ORDER BY {order_sql} LIMIT 2 OFFSET {}",
                    off.saturating_add((step as u64).saturating_sub(1))
                ))
                .map_err(pg_proto)?;
            if off > 0 && probe.rows.is_empty() {
                let tail = client
                    .query_rows(&format!("SELECT 1 FROM {fqn} ORDER BY {order_sql} LIMIT 1 OFFSET {off}"))
                    .map_err(pg_proto)?;
                if tail.rows.is_empty() {
                    return Ok(None);
                }
            }
            let bound = PgSplitBound { keyless_limit_offset: Some((step, off)), ..Default::default() };
            let next_cur = if probe.rows.len() < 2 {
                PgSplitCursor::Exhausted
            } else {
                PgSplitCursor::AfterKeylessOffset(off.saturating_add(step as u64))
            };
            encode_split(split_id, &bound, &next_cur)
        }
    }
}

fn deterministic_all_cols_order(discovered: &DiscoveredPgTable) -> Result<String, ConnectorError> {
    if discovered.columns.is_empty() { return Ok("1".into()); }
    Ok(discovered.columns.iter().map(|c| q_ident(&c.name).map(|q| format!("({q})::text"))).collect::<Result<Vec<_>, _>>()?.join(", "))
}

fn encode_split(
    split_id: u64,
    bound: &PgSplitBound,
    next_cur: &PgSplitCursor,
) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
    let payload = serde_json::to_vec(bound).map_err(pg_proto)?;
    let cur_bytes = serde_json::to_vec(next_cur).map_err(pg_proto)?;
    Ok(Some((SplitDesc { split_id, payload }, SplitCursor(cur_bytes))))
}

/// Reads a keyless PostgreSQL split inside the already-open `REPEATABLE READ READ ONLY` snapshot tx.
pub(crate) fn read_keyless_split_in_tx(
    client: &mut PgQueryClient,
    discovered: &DiscoveredPgTable,
    bound: &PgSplitBound,
    pipeline_id: u32,
) -> Result<Vec<DeltaBatch>, ConnectorError> {
    if discovered.columns.is_empty() {
        return Ok(Vec::new());
    }
    let schema = discovered.to_arrow_schema();
    let cols_sql = discovered.columns.iter().map(|c| q_ident(&c.name)).collect::<Result<Vec<_>, _>>()?.join(", ");
    let fqn = format!("{}.{}", q_ident(&discovered.namespace)?, q_ident(&discovered.name)?);

    if let Some((lim, off)) = bound.keyless_limit_offset {
        let order_sql = deterministic_all_cols_order(discovered)?;
        let sql = format!("SELECT {cols_sql} FROM {fqn} ORDER BY {order_sql} LIMIT {lim} OFFSET {off}");
        let qr = client.query_rows(&sql).map_err(pg_proto)?;
        if qr.rows.is_empty() {
            return Ok(Vec::new());
        }
        let qb = decode_text_rows_to_deltaring_batch(
            &schema, &qr.rows, pipeline_id, discovered.rel_oid, 0, 1, 0, 1,
        )
        .map_err(pg_proto)?;
        return Ok(vec![qb]);
    }

    let (mut base_preds, is_toid) = if let Some((start_blk, end_blk_excl)) = bound.tid_range {
        let mut p = vec![format!("ctid >= '({start_blk},1)'::pg_catalog.tid")];
        if let Some(end_blk) = end_blk_excl { p.push(format!("ctid < '({end_blk},1)'::pg_catalog.tid")); }
        (p, false)
    } else if let Some((ref lo, ref hi)) = bound.tableoid_ctid_range {
        let mut p = Vec::with_capacity(2);
        if let Some((oid, ref tid)) = lo { validate_ctid(tid)?; p.push(format!("(tableoid, ctid) > ({oid}::pg_catalog.oid, '{tid}'::pg_catalog.tid)")); }
        if let Some((oid, ref tid)) = hi { validate_ctid(tid)?; p.push(format!("(tableoid, ctid) <= ({oid}::pg_catalog.oid, '{tid}'::pg_catalog.tid)")); }
        (p, true)
    } else {
        (Vec::new(), false)
    };
    let (sel_extra, order_sql) = if is_toid {
        (", tableoid::pg_catalog.oid::text AS \"_dr_k_toid\", ctid::text AS \"_dr_k_ctid\"", "tableoid, ctid")
    } else {
        (", ctid::text AS \"_dr_k_ctid\"", "ctid")
    };
    let (mut out, mut last_ctid, mut last_toid) = (Vec::new(), None::<String>, None::<(u32, String)>);
    loop {
        let cur_pred = if is_toid {
            last_toid.as_ref().map(|(o, t)| format!("(tableoid, ctid) > ({o}::pg_catalog.oid, '{t}'::pg_catalog.tid)"))
        } else {
            last_ctid.as_ref().map(|t| format!("ctid > '{t}'::pg_catalog.tid"))
        };
        let extra = usize::from(cur_pred.is_some());
        if let Some(p) = cur_pred { base_preds.push(p); }
        let wh = if base_preds.is_empty() { String::new() } else { format!("WHERE {}", base_preds.join(" AND ")) };
        let sql = format!("SELECT {cols_sql}{sel_extra} FROM {fqn} {wh} ORDER BY {order_sql} LIMIT {KEYLESS_FETCH_CHUNK_ROWS}");
        if extra > 0 { base_preds.pop(); }
        let mut qr = client.query_rows(&sql).map_err(pg_proto)?;
        let n = qr.rows.len();
        if n == 0 { break; }
        let extra_cols = if is_toid { 2 } else { 1 };
        if let Some(last) = qr.rows.last() {
            if is_toid {
                let o = parse_cell_utf8(last, last.len().saturating_sub(2), "tableoid")?.parse::<u32>().map_err(pg_proto)?;
                let t = validate_ctid(parse_cell_utf8(last, last.len().saturating_sub(1), "ctid")?)?.to_string();
                last_toid = Some((o, t));
            } else {
                last_ctid = Some(validate_ctid(parse_cell_utf8(last, last.len().saturating_sub(1), "ctid")?)?.to_string());
            }
        }
        for row in &mut qr.rows { row.truncate(row.len().saturating_sub(extra_cols)); }
        out.push(decode_text_rows_to_deltaring_batch(&schema, &qr.rows, pipeline_id, discovered.rel_oid, 0, 1, 0, 1).map_err(pg_proto)?);
        if n < KEYLESS_FETCH_CHUNK_ROWS { break; }
    }
    Ok(out)
}

pub(crate) fn extract_pg_pk_row(row: &[Option<Vec<u8>>]) -> Result<Vec<String>, ConnectorError> {
    let mut out = Vec::with_capacity(row.len());
    for cell in row {
        let raw = cell
            .as_ref()
            .ok_or_else(|| ConnectorError::Protocol("NULL primary key cell in PG split".into()))?;
        out.push(std::str::from_utf8(raw).map_err(pg_proto)?.to_string());
    }
    Ok(out)
}

/// Pins a PostgreSQL query session to a validated exported MVCC snapshot ID (`B2.2`).
pub(crate) fn pin_pg_exported_snapshot(
    client: &mut PgQueryClient,
    snapshot_id: &str,
) -> Result<(), ConnectorError> {
    if snapshot_id.is_empty()
        || !snapshot_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':'))
    {
        return Err(ConnectorError::InvalidInput(format!(
            "invalid PostgreSQL exported snapshot id '{snapshot_id}'"
        )));
    }
    client
        .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")
        .map_err(pg_proto)?;
    if let Err(e) = client.execute(&format!("SET TRANSACTION SNAPSHOT '{snapshot_id}';")) {
        let _ = client.execute("ROLLBACK;");
        return Err(pg_proto(e));
    }
    Ok(())
}
