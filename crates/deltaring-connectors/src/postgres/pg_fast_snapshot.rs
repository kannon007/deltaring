//! Zero-scan PostgreSQL `pg_stats` primary-key range planning and short-transaction
//! streaming `COPY ... TO STDOUT (FORMAT binary/text)` snapshot executor.
//! Pure Safe Rust (`#![forbid(unsafe_code)]`, zero `tokio`).

use deltaring_core::DeltaBatch;

use super::adapter_keyless::format_typed_pg_literal;
use super::catalog::{quote_pg_ident, DiscoveredPgTable};
use super::cloud_compat::query_rows_soft;
use super::pg_copy_binary::{supports_binary_copy_schema, PgCopyBinaryDecoder, PgCopyTextDecoder};
use super::pgoutput::PgColumn;
use super::query_wire::PgQueryClient;
use super::wire::PgWalError;

/// Wire format selected for a PostgreSQL `COPY ... TO STDOUT` snapshot range.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PgCopyFormat { Binary, Text }

/// Logical primary-key or physical heap-block predicate describing one snapshot range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SnapshotRangeKind {
    PkRange { pk_col: String, pk_type_oid: u32, lower_excl: Option<String>, upper_incl: Option<String> },
    CtidRange { start_block: u32, end_block: Option<u32> },
}

/// Planned non-overlapping snapshot range ready for parallel short-transaction `COPY`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PgSnapshotRange { pub range_id: u64, pub kind: SnapshotRangeKind, pub estimated_rows: u64 }

/// Tuning knobs for zero-scan snapshot range planning and streaming `COPY` execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FastSnapshotRangeConfig {
    pub target_range_bytes: u64,
    pub batch_rows: usize,
    pub use_string_view: bool,
    pub force_text: bool,
    pub max_ranges: usize,
}

impl Default for FastSnapshotRangeConfig {
    fn default() -> Self {
        Self { target_range_bytes: 64 * 1024 * 1024, batch_rows: 65_536, use_string_view: true, force_text: false, max_ranges: 256 }
    }
}

#[inline]
fn proto(msg: impl Into<String>) -> PgWalError { PgWalError::Protocol(msg.into()) }

#[inline]
fn escape_pg_literal(s: &str) -> String { s.replace('\'', "''") }

fn parse_optional_utf8(row: &[Option<Vec<u8>>], idx: usize) -> Result<Option<&str>, PgWalError> {
    match row.get(idx).and_then(Option::as_deref) {
        None => Ok(None),
        Some(bytes) => std::str::from_utf8(bytes).map(Some).map_err(PgWalError::InvalidUtf8),
    }
}

fn parse_u64_cell(row: &[Option<Vec<u8>>], idx: usize, default: u64) -> Result<u64, PgWalError> {
    Ok(parse_optional_utf8(row, idx)?.and_then(|s| s.parse::<u64>().ok()).unwrap_or(default))
}

fn distribute_rows(est_total_rows: u64, count: usize, idx: usize) -> u64 {
    let n = count.max(1) as u64;
    est_total_rows / n + u64::from((idx as u64) < (est_total_rows % n))
}

fn build_pk_ranges_from_splits(pk_col: &str, pk_type_oid: u32, splits: &[String], est_total_rows: u64) -> Vec<PgSnapshotRange> {
    if splits.is_empty() {
        return vec![PgSnapshotRange {
            range_id: 0,
            kind: SnapshotRangeKind::PkRange { pk_col: pk_col.into(), pk_type_oid, lower_excl: None, upper_incl: None },
            estimated_rows: est_total_rows,
        }];
    }
    let count = splits.len() + 1;
    (0..count).map(|i| PgSnapshotRange {
        range_id: i as u64,
        kind: SnapshotRangeKind::PkRange {
            pk_col: pk_col.into(),
            pk_type_oid,
            lower_excl: (i > 0).then(|| splits[i - 1].clone()),
            upper_incl: (i < splits.len()).then(|| splits[i].clone()),
        },
        estimated_rows: distribute_rows(est_total_rows, count, i),
    }).collect()
}

/// Parses a PostgreSQL `anyarray` text literal (`{v1,v2,"a,b","x\"y"}`) into element strings,
/// handling double-quoted elements, embedded commas, escaped quotes, and backslashes.
pub fn parse_pg_histogram_bounds(raw: &str) -> Vec<String> {
    let Some(inner) = raw.trim().strip_prefix('{').and_then(|s| s.strip_suffix('}')) else { return Vec::new(); };
    if inner.is_empty() { return Vec::new(); }
    let (mut out, mut chars) = (Vec::new(), inner.chars().peekable());
    while chars.peek().is_some() {
        while matches!(chars.peek(), Some(c) if c.is_ascii_whitespace()) { chars.next(); }
        let Some(&next) = chars.peek() else { break; };
        if next == '"' {
            chars.next();
            let mut val = String::new();
            while let Some(c) = chars.next() {
                match c { '\\' => if let Some(e) = chars.next() { val.push(e); }, '"' => break, o => val.push(o) }
            }
            out.push(val);
            for c in chars.by_ref() { if c == ',' { break; } }
        } else {
            let mut val = String::new();
            while let Some(c) = chars.next() {
                match c { ',' => break, '\\' => if let Some(e) = chars.next() { val.push(e); }, o => val.push(o) }
            }
            let item = val.trim();
            if !item.eq_ignore_ascii_case("NULL") { out.push(item.to_string()); }
        }
    }
    out
}

/// Samples `pg_stats.histogram_bounds` evenly into up to `desired_ranges` contiguous,
/// non-overlapping primary-key ranges: `(None, b1]`, `(b_i, b_{i+1}]`, ..., `(b_last, None)`.
pub fn build_pk_ranges_from_bounds(pk_col: &str, pk_type_oid: u32, bounds: &[String], desired_ranges: usize, est_total_rows: u64) -> Vec<PgSnapshotRange> {
    let desired = desired_ranges.max(1);
    if desired <= 1 || bounds.is_empty() { return build_pk_ranges_from_splits(pk_col, pk_type_oid, &[], est_total_rows); }
    let mut unique: Vec<&String> = Vec::with_capacity(bounds.len());
    for b in bounds { if unique.last().copied() != Some(b) { unique.push(b); } }
    let m = unique.len();
    let mut splits = Vec::new();
    if desired > m {
        splits.extend(unique.into_iter().cloned());
    } else {
        for i in 1..desired {
            let candidate = unique[((i * m) / desired).min(m - 1)];
            if splits.last() != Some(candidate) { splits.push(candidate.clone()); }
        }
    }
    build_pk_ranges_from_splits(pk_col, pk_type_oid, &splits, est_total_rows)
}

/// Uniformly splits a numeric primary key range `[min_val, max_val]` into up to `desired_ranges`
/// contiguous ranges, keeping the first range lower-unbounded and the last range upper-unbounded.
pub fn build_numeric_pk_ranges(pk_col: &str, pk_type_oid: u32, min_val: i128, max_val: i128, desired_ranges: usize, est_total_rows: u64) -> Vec<PgSnapshotRange> {
    let desired = desired_ranges.max(1);
    if desired <= 1 || min_val >= max_val { return build_pk_ranges_from_splits(pk_col, pk_type_oid, &[], est_total_rows); }
    let span = max_val.abs_diff(min_val);
    let k = (desired as u128).min(span.saturating_add(1)) as usize;
    let (ku, q, r) = (k as u128, span / (k as u128), span % (k as u128));
    let (mut splits, mut prev) = (Vec::with_capacity(k.saturating_sub(1)), None);
    for i in 1..k {
        let iu = i as u128;
        let cut = min_val.wrapping_add((q * iu + (r * iu) / ku) as i128);
        if prev != Some(cut) { splits.push(cut.to_string()); prev = Some(cut); }
    }
    build_pk_ranges_from_splits(pk_col, pk_type_oid, &splits, est_total_rows)
}

type LeafPartitionMeta = (u32, String, String, u64, u64);

fn query_leaf_heap_partitions(client: &mut PgQueryClient, parent_rel_oid: u32) -> Result<Vec<LeafPartitionMeta>, PgWalError> {
    let sql = format!(
        "WITH RECURSIVE parts AS (SELECT i.inhrelid AS oid FROM pg_catalog.pg_inherits i WHERE i.inhparent = {parent_rel_oid} \
         UNION ALL SELECT i.inhrelid FROM pg_catalog.pg_inherits i JOIN parts p ON i.inhparent = p.oid) \
         SELECT c.oid::bigint, n.nspname::text, c.relname::text, COALESCE(pg_catalog.pg_relation_size(c.oid), 0)::bigint, \
         GREATEST(COALESCE(c.reltuples, 0), 0)::bigint FROM parts p JOIN pg_catalog.pg_class c ON c.oid = p.oid \
         JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind = 'r' ORDER BY c.oid"
    );
    let Some(res) = query_rows_soft(client, &sql)? else { return Ok(Vec::new()); };
    let mut leaves = Vec::with_capacity(res.rows.len());
    for row in &res.rows {
        let oid = u32::try_from(parse_u64_cell(row, 0, 0)?).map_err(|_| proto("leaf partition OID overflows u32"))?;
        leaves.push((
            oid,
            parse_optional_utf8(row, 1)?.unwrap_or_default().to_string(),
            parse_optional_utf8(row, 2)?.unwrap_or_default().to_string(),
            parse_u64_cell(row, 3, 0)?,
            parse_u64_cell(row, 4, 0)?,
        ));
    }
    Ok(leaves)
}

/// Recursively discovers all leaf heap partitions (`relkind = 'r'`) under a partitioned parent
/// table via `pg_catalog.pg_inherits`, returning `(oid, schema, name, pg_relation_size_bytes)`.
pub fn discover_leaf_heap_partitions(client: &mut PgQueryClient, parent_rel_oid: u32) -> Result<Vec<(u32, String, String, u64)>, PgWalError> {
    Ok(query_leaf_heap_partitions(client, parent_rel_oid)?.into_iter().map(|(oid, ns, name, bytes, _)| (oid, ns, name, bytes)).collect())
}

/// Plans zero-scan primary-key ranges from `pg_catalog.pg_class` + `pg_catalog.pg_stats` (`< 1 ms`),
/// expanding `relkind = 'p'` partitioned tables across all leaf heap partitions via `pg_inherits`,
/// falling back to index-only `MIN/MAX` for single-column integer PKs (OID 20/21/23/26), or a single full scan.
pub fn plan_pk_ranges_from_pg_stats(client: &mut PgQueryClient, table: &DiscoveredPgTable, target_range_bytes: u64, max_ranges: usize) -> Result<Vec<PgSnapshotRange>, PgWalError> {
    let (rel_bytes, est_rows) = if table.relkind == b'p' {
        let leaves = query_leaf_heap_partitions(client, table.rel_oid)?;
        leaves.iter().fold((0u64, 0u64), |(b, t), leaf| (b.saturating_add(leaf.3), t.saturating_add(leaf.4)))
    } else {
        let meta_sql = format!(
            "SELECT COALESCE(pg_catalog.pg_relation_size({oid}), 0)::bigint, GREATEST(COALESCE(reltuples, 0), 0)::bigint FROM pg_catalog.pg_class WHERE oid = {oid}",
            oid = table.rel_oid
        );
        match query_rows_soft(client, &meta_sql)?.and_then(|m| m.rows.into_iter().next()) {
            Some(row) => (parse_u64_cell(&row, 0, 0)?, parse_u64_cell(&row, 1, 0)?),
            None => (0, 0),
        }
    };
    let Some(pk_col) = table.pk_columns.first().and_then(|pk| table.columns.iter().find(|c| &c.name == pk)) else {
        return Ok(build_pk_ranges_from_splits("", 0, &[], est_rows));
    };
    let (target, max_r) = (target_range_bytes.max(1), max_ranges.max(1));
    let desired_ranges = if rel_bytes == 0 { 1 } else { usize::try_from(rel_bytes.div_ceil(target)).unwrap_or(max_r).clamp(1, max_r) };
    if desired_ranges <= 1 { return Ok(build_pk_ranges_from_splits(&pk_col.name, pk_col.type_oid, &[], est_rows)); }

    let stats_sql = format!(
        "SELECT histogram_bounds::text FROM pg_catalog.pg_stats WHERE schemaname = '{}' AND tablename = '{}' AND attname = '{}' AND histogram_bounds IS NOT NULL LIMIT 1",
        escape_pg_literal(&table.namespace), escape_pg_literal(&table.name), escape_pg_literal(&pk_col.name),
    );
    if let Some(raw_bounds) = query_rows_soft(client, &stats_sql)?
        .and_then(|s| s.rows.into_iter().next())
        .and_then(|r| parse_optional_utf8(&r, 0).ok().flatten().map(str::to_string))
    {
        let bounds = parse_pg_histogram_bounds(&raw_bounds);
        if !bounds.is_empty() { return Ok(build_pk_ranges_from_bounds(&pk_col.name, pk_col.type_oid, &bounds, desired_ranges, est_rows)); }
    }
    if table.pk_columns.len() == 1 && matches!(pk_col.type_oid, 20 | 21 | 23 | 26) {
        let fqn = format!("{}.{}", quote_pg_ident(&table.namespace), quote_pg_ident(&table.name));
        let q_pk = quote_pg_ident(&pk_col.name);
        if let Some(row) = query_rows_soft(client, &format!("SELECT MIN({q_pk})::text, MAX({q_pk})::text FROM {fqn}"))?
            .and_then(|mm| mm.rows.into_iter().next())
        {
            if let (Some(lo), Some(hi)) = (parse_optional_utf8(&row, 0)?, parse_optional_utf8(&row, 1)?) {
                if let (Ok(min_v), Ok(max_v)) = (lo.parse::<i128>(), hi.parse::<i128>()) {
                    return Ok(build_numeric_pk_ranges(&pk_col.name, pk_col.type_oid, min_v, max_v, desired_ranges, est_rows));
                }
            }
        }
    }
    Ok(build_pk_ranges_from_splits(&pk_col.name, pk_col.type_oid, &[], est_rows))
}

/// Plans physical heap `ctid` block ranges `[start_block, end_block)` with `end_block: None`
/// on the final range. Strictly restricted to regular heap tables (`relkind == b'r'`) for
/// keyless tables or offline cold-import mode.
pub fn plan_ctid_ranges(client: &mut PgQueryClient, table: &DiscoveredPgTable, target_range_bytes: u64, max_ranges: usize) -> Result<Vec<PgSnapshotRange>, PgWalError> {
    if table.relkind != b'r' {
        return Err(proto(format!("plan_ctid_ranges requires regular heap table (relkind='r'), got '{}'", table.relkind as char)));
    }
    let sql = format!(
        "SELECT COALESCE(pg_catalog.pg_relation_size({oid}), 0)::bigint, current_setting('block_size')::bigint, GREATEST(COALESCE(reltuples, 0), 0)::bigint FROM pg_catalog.pg_class WHERE oid = {oid}",
        oid = table.rel_oid
    );
    let Some(res) = query_rows_soft(client, &sql)? else { return Ok(Vec::new()); };
    let (rel_bytes, block_size, est_rows) = match res.rows.first() {
        Some(row) => (parse_u64_cell(row, 0, 0)?, parse_u64_cell(row, 1, 8192)?.max(1), parse_u64_cell(row, 2, 0)?),
        None => (0, 8192, 0),
    };
    let total_blocks = rel_bytes.div_ceil(block_size);
    if total_blocks == 0 {
        return Ok(vec![PgSnapshotRange { range_id: 0, kind: SnapshotRangeKind::CtidRange { start_block: 0, end_block: None }, estimated_rows: est_rows }]);
    }
    let (max_r, target) = (max_ranges.max(1), target_range_bytes.max(1));
    let desired = usize::try_from(rel_bytes.div_ceil(target)).unwrap_or(max_r).clamp(1, max_r);
    let total_u32 = u32::try_from(total_blocks).unwrap_or(u32::MAX);
    let num_ranges = desired.min(total_u32 as usize).max(1);
    let blocks_per = u64::from(total_u32).div_ceil(num_ranges as u64).max(1);

    let (mut ranges, mut start) = (Vec::with_capacity(num_ranges), 0u64);
    while start < u64::from(total_u32) {
        let next = start.saturating_add(blocks_per);
        let is_last = next >= u64::from(total_u32) || ranges.len() + 1 == num_ranges;
        ranges.push(PgSnapshotRange {
            range_id: ranges.len() as u64,
            kind: SnapshotRangeKind::CtidRange { start_block: start as u32, end_block: (!is_last).then_some(next as u32) },
            estimated_rows: 0,
        });
        if is_last { break; }
        start = next;
    }
    let count = ranges.len();
    for (i, r) in ranges.iter_mut().enumerate() { r.estimated_rows = distribute_rows(est_rows, count, i); }
    Ok(ranges)
}

/// Selects `COPY BINARY` when all table columns use standard OIDs supported by
/// [`PgCopyBinaryDecoder`], automatically falling back to `COPY TEXT` for custom/array/geo types.
pub fn select_copy_format(table: &DiscoveredPgTable, force_text: bool) -> PgCopyFormat {
    if !force_text && supports_binary_copy_schema(table) { PgCopyFormat::Binary } else { PgCopyFormat::Text }
}

/// Builds an injection-safe `COPY (SELECT ... FROM "ns"."tbl" [WHERE ...]) TO STDOUT (FORMAT ...)`
/// statement for `range`, typing PK literals via explicit PostgreSQL OID casts.
pub fn build_range_copy_sql(table: &DiscoveredPgTable, range: &PgSnapshotRange, fmt: PgCopyFormat) -> Result<String, PgWalError> {
    if table.columns.is_empty() { return Err(proto("cannot build range COPY SQL for table with no columns")); }
    let cols_sql = table.columns.iter().map(|c| quote_pg_ident(&c.name)).collect::<Vec<_>>().join(", ");
    let fqn = format!("{}.{}", quote_pg_ident(&table.namespace), quote_pg_ident(&table.name));
    let where_clause = match &range.kind {
        SnapshotRangeKind::PkRange { pk_col, pk_type_oid, lower_excl, upper_incl } => {
            if lower_excl.is_none() && upper_incl.is_none() {
                None
            } else {
                if pk_col.is_empty() || pk_col.as_bytes().contains(&0) {
                    return Err(proto("PkRange with bounds requires valid non-empty pk_col"));
                }
                let col = PgColumn { flags: 0, name: pk_col.clone(), type_oid: *pk_type_oid, atttypmod: -1 };
                let q_pk = quote_pg_ident(pk_col);
                let mut preds = Vec::with_capacity(2);
                if let Some(lo) = lower_excl {
                    if lo.as_bytes().contains(&0) { return Err(proto("PkRange lower_excl must not contain NUL bytes")); }
                    preds.push(format!("{q_pk} > {}", format_typed_pg_literal(lo, &col)));
                }
                if let Some(hi) = upper_incl {
                    if hi.as_bytes().contains(&0) { return Err(proto("PkRange upper_incl must not contain NUL bytes")); }
                    preds.push(format!("{q_pk} <= {}", format_typed_pg_literal(hi, &col)));
                }
                Some(preds.join(" AND "))
            }
        }
        SnapshotRangeKind::CtidRange { start_block, end_block } => match end_block {
            Some(end) if *end <= *start_block => return Err(proto(format!("invalid CtidRange [{start_block}, {end})"))),
            Some(end) => Some(format!("ctid >= '({start_block},1)'::pg_catalog.tid AND ctid < '({end},1)'::pg_catalog.tid")),
            None => Some(format!("ctid >= '({start_block},1)'::pg_catalog.tid")),
        },
    };
    let fmt_str = match fmt { PgCopyFormat::Binary => "binary", PgCopyFormat::Text => "text" };
    Ok(match where_clause {
        Some(wh) => format!("COPY (SELECT {cols_sql} FROM {fqn} WHERE {wh}) TO STDOUT (FORMAT {fmt_str})"),
        None => format!("COPY (SELECT {cols_sql} FROM {fqn}) TO STDOUT (FORMAT {fmt_str})"),
    })
}

pub(crate) enum CopyDecoder { Binary(PgCopyBinaryDecoder), Text(PgCopyTextDecoder) }

impl CopyDecoder {
    pub(crate) fn new(table: &DiscoveredPgTable, fmt: PgCopyFormat, cfg: &FastSnapshotRangeConfig) -> Self {
        let schema = table.to_arrow_schema();
        match fmt {
            PgCopyFormat::Binary => Self::Binary(PgCopyBinaryDecoder::new(schema, cfg.batch_rows, cfg.use_string_view)),
            PgCopyFormat::Text => Self::Text(PgCopyTextDecoder::new(schema, cfg.batch_rows, cfg.use_string_view)),
        }
    }
    pub(crate) fn feed_chunk(&mut self, chunk: &[u8], out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        match self { Self::Binary(d) => d.feed_chunk(chunk, out), Self::Text(d) => d.feed_chunk(chunk, out) }
    }
    pub(crate) fn finish(&mut self, out: &mut Vec<DeltaBatch>) -> Result<(), PgWalError> {
        match self { Self::Binary(d) => d.finish(out), Self::Text(d) => d.finish(out) }
    }
}

/// Executes a single snapshot range inside a short `REPEATABLE READ READ ONLY` transaction,
/// streaming decoded [`DeltaBatch`]es immediately to `on_batch` and committing immediately after.
#[allow(clippy::too_many_arguments)]
pub fn execute_range_copy_short_tx<F>(
    client: &mut PgQueryClient,
    table: &DiscoveredPgTable,
    range: &PgSnapshotRange,
    cfg: &FastSnapshotRangeConfig,
    pipeline_id: u32,
    table_id: u32,
    epoch_id: u64,
    watermark_ts: i64,
    mut on_batch: F,
) -> Result<u64, PgWalError>
where
    F: FnMut(DeltaBatch) -> Result<(), PgWalError>,
{
    let fmt = select_copy_format(table, cfg.force_text);
    let sql = build_range_copy_sql(table, range, fmt)?;
    let mut decoder = CopyDecoder::new(table, fmt, cfg);

    client.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
    let (mut pending, mut total_rows) = (Vec::new(), 0u64);
    let mut emit_pending = |pending: &mut Vec<DeltaBatch>, total: &mut u64| -> Result<(), PgWalError> {
        for mut batch in pending.drain(..) {
            batch.envelope.pipeline_id = pipeline_id;
            batch.envelope.table_id = table_id;
            batch.envelope.epoch_id = epoch_id;
            batch.envelope.watermark_ts = watermark_ts;
            *total = total.saturating_add(batch.payload.num_rows() as u64);
            on_batch(batch)?;
        }
        Ok(())
    };

    let stream_res = (|| -> Result<(), PgWalError> {
        client.copy_out_stream(&sql, |chunk| {
            decoder.feed_chunk(chunk, &mut pending)?;
            emit_pending(&mut pending, &mut total_rows)
        })?;
        decoder.finish(&mut pending)?;
        emit_pending(&mut pending, &mut total_rows)
    })();

    if let Err(err) = stream_res {
        let _ = client.execute("ROLLBACK");
        return Err(err);
    }
    client.execute("COMMIT")?;
    Ok(total_rows)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use arrow_array::Int64Array;

    use super::*;
    use crate::postgres::client::PgReplicationClientConfig;

    fn sample_table(oids: &[(&str, u32)], pks: &[&str], relkind: u8) -> DiscoveredPgTable {
        DiscoveredPgTable {
            rel_oid: 16384,
            namespace: "public".into(),
            name: "orders".into(),
            relkind,
            replica_identity: b'd',
            columns: oids
                .iter()
                .map(|&(name, oid)| PgColumn { flags: 0, name: name.into(), type_oid: oid, atttypmod: -1 })
                .collect(),
            pk_columns: pks.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    fn write_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
        let len = (body.len() + 4) as i32;
        s.write_all(&[tag]).unwrap();
        s.write_all(&len.to_be_bytes()).unwrap();
        s.write_all(body).unwrap();
    }

    fn read_frontend_frame(s: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        if !body.is_empty() { s.read_exact(&mut body).unwrap(); }
        (hdr[0], body)
    }

    fn accept_pg_startup(listener: &TcpListener) -> TcpStream {
        let (mut s, _) = listener.accept().unwrap();
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut sbody = vec![0u8; slen - 4];
        s.read_exact(&mut sbody).unwrap();
        write_frame(&mut s, b'R', &0i32.to_be_bytes());
        write_frame(&mut s, b'Z', b"I");
        let (t, _) = read_frontend_frame(&mut s);
        assert_eq!(t, b'Q');
        write_frame(&mut s, b'C', b"SET\0");
        write_frame(&mut s, b'Z', b"I");
        s
    }

    fn encode_data_row(fields: &[Option<&[u8]>]) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&(fields.len() as i16).to_be_bytes());
        for f in fields {
            match f {
                None => b.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(v) => {
                    b.extend_from_slice(&(v.len() as i32).to_be_bytes());
                    b.extend_from_slice(v);
                }
            }
        }
        b
    }

    #[test]
    fn parse_pg_histogram_bounds_handles_numbers_quotes_commas_and_escapes() {
        assert_eq!(parse_pg_histogram_bounds("{1,20,300,4000}"), vec!["1", "20", "300", "4000"]);
        assert_eq!(
            parse_pg_histogram_bounds(r#"{alpha,"a,b","x\"y","p\\q","has space",""}"#),
            vec!["alpha", "a,b", "x\"y", "p\\q", "has space", ""]
        );
        assert_eq!(parse_pg_histogram_bounds(r#"{a,NULL,"NULL",b}"#), vec!["a", "NULL", "b"]);
        assert!(parse_pg_histogram_bounds("{}").is_empty());
        assert!(parse_pg_histogram_bounds("").is_empty());
        assert!(parse_pg_histogram_bounds("not_an_array").is_empty());
    }

    #[test]
    fn build_pk_ranges_from_bounds_covers_single_multi_and_unbounded_edges() {
        let bounds: Vec<String> = (1..=100).map(|v| v.to_string()).collect();

        let single = build_pk_ranges_from_bounds("id", 20, &bounds, 1, 10_000);
        assert_eq!(single.len(), 1);
        assert_eq!(
            single[0].kind,
            SnapshotRangeKind::PkRange { pk_col: "id".into(), pk_type_oid: 20, lower_excl: None, upper_incl: None }
        );
        assert_eq!(single[0].estimated_rows, 10_000);

        let multi = build_pk_ranges_from_bounds("id", 20, &bounds, 4, 10_000);
        assert_eq!(multi.len(), 4);
        assert_eq!(multi.iter().map(|r| r.estimated_rows).sum::<u64>(), 10_000);
        let mut prev_hi: Option<String> = None;
        for (i, r) in multi.iter().enumerate() {
            assert_eq!(r.range_id, i as u64);
            let SnapshotRangeKind::PkRange { lower_excl, upper_incl, .. } = &r.kind else { panic!("expected PkRange"); };
            assert_eq!(*lower_excl, prev_hi);
            if i == 0 { assert!(lower_excl.is_none()); }
            if i + 1 == multi.len() { assert!(upper_incl.is_none()); } else { assert!(upper_incl.is_some()); }
            prev_hi = upper_incl.clone();
        }

        let empty = build_pk_ranges_from_bounds("id", 20, &[], 8, 500);
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].estimated_rows, 500);
    }

    #[test]
    fn build_numeric_pk_ranges_splits_evenly_without_gaps_or_overlaps() {
        assert_eq!(build_numeric_pk_ranges("id", 20, 10, 10, 4, 1).len(), 1);

        let ranges = build_numeric_pk_ranges("id", 20, 1, 100, 4, 100);
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges.iter().map(|r| r.estimated_rows).sum::<u64>(), 100);
        let bounds: Vec<(Option<String>, Option<String>)> = ranges
            .iter()
            .map(|r| match &r.kind {
                SnapshotRangeKind::PkRange { lower_excl, upper_incl, .. } => (lower_excl.clone(), upper_incl.clone()),
                _ => panic!("expected PkRange"),
            })
            .collect();
        assert_eq!(
            bounds,
            vec![
                (None, Some("25".into())),
                (Some("25".into()), Some("50".into())),
                (Some("50".into()), Some("75".into())),
                (Some("75".into()), None),
            ]
        );

        let tiny = build_numeric_pk_ranges("id", 23, 1, 2, 10, 2);
        assert_eq!(tiny.len(), 2);
        assert_eq!(tiny[0].kind, SnapshotRangeKind::PkRange { pk_col: "id".into(), pk_type_oid: 23, lower_excl: None, upper_incl: Some("1".into()) });
        assert_eq!(tiny[1].kind, SnapshotRangeKind::PkRange { pk_col: "id".into(), pk_type_oid: 23, lower_excl: Some("1".into()), upper_incl: None });
    }

    #[test]
    fn select_copy_format_and_build_range_copy_sql_cover_binary_fallback_ctid_and_escaping() {
        let std_tbl = sample_table(&[("id", 20), ("name", 25)], &["id"], b'r');
        assert_eq!(select_copy_format(&std_tbl, false), PgCopyFormat::Binary);
        assert_eq!(select_copy_format(&std_tbl, true), PgCopyFormat::Text);

        let custom_tbl = sample_table(&[("id", 20), ("tags", 1007)], &["id"], b'r');
        assert_eq!(select_copy_format(&custom_tbl, false), PgCopyFormat::Text);

        let pk_range = PgSnapshotRange {
            range_id: 1,
            kind: SnapshotRangeKind::PkRange {
                pk_col: "name".into(),
                pk_type_oid: 25,
                lower_excl: Some("a' OR '1'='1".into()),
                upper_incl: Some("z'end".into()),
            },
            estimated_rows: 100,
        };
        assert_eq!(
            build_range_copy_sql(&std_tbl, &pk_range, PgCopyFormat::Binary).unwrap(),
            "COPY (SELECT \"id\", \"name\" FROM \"public\".\"orders\" WHERE \"name\" > 'a'' OR ''1''=''1' AND \"name\" <= 'z''end') TO STDOUT (FORMAT binary)"
        );

        let int_range = PgSnapshotRange {
            range_id: 0,
            kind: SnapshotRangeKind::PkRange { pk_col: "id".into(), pk_type_oid: 20, lower_excl: None, upper_incl: Some("1000".into()) },
            estimated_rows: 1000,
        };
        assert_eq!(
            build_range_copy_sql(&std_tbl, &int_range, PgCopyFormat::Text).unwrap(),
            "COPY (SELECT \"id\", \"name\" FROM \"public\".\"orders\" WHERE \"id\" <= '1000'::pg_catalog.int8) TO STDOUT (FORMAT text)"
        );

        let ctid_bounded = PgSnapshotRange { range_id: 0, kind: SnapshotRangeKind::CtidRange { start_block: 0, end_block: Some(128) }, estimated_rows: 500 };
        assert_eq!(
            build_range_copy_sql(&std_tbl, &ctid_bounded, PgCopyFormat::Binary).unwrap(),
            "COPY (SELECT \"id\", \"name\" FROM \"public\".\"orders\" WHERE ctid >= '(0,1)'::pg_catalog.tid AND ctid < '(128,1)'::pg_catalog.tid) TO STDOUT (FORMAT binary)"
        );
        let ctid_tail = PgSnapshotRange { range_id: 1, kind: SnapshotRangeKind::CtidRange { start_block: 128, end_block: None }, estimated_rows: 500 };
        assert_eq!(
            build_range_copy_sql(&std_tbl, &ctid_tail, PgCopyFormat::Text).unwrap(),
            "COPY (SELECT \"id\", \"name\" FROM \"public\".\"orders\" WHERE ctid >= '(128,1)'::pg_catalog.tid) TO STDOUT (FORMAT text)"
        );
    }

    #[test]
    fn short_tx_copy_streams_batches_commits_and_rolls_back_on_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert_eq!(q, b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY\0");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert!(std::str::from_utf8(&q).unwrap().contains("FORMAT text"));
            write_frame(&mut s, b'H', &[0, 0, 1, 0, 0]);
            write_frame(&mut s, b'd', b"10\n20\n");
            write_frame(&mut s, b'd', b"30\n\\.\n");
            write_frame(&mut s, b'c', &[]);
            write_frame(&mut s, b'C', b"COPY 3\0");
            write_frame(&mut s, b'Z', b"T");

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert_eq!(q, b"COMMIT\0");
            write_frame(&mut s, b'C', b"COMMIT\0");
            write_frame(&mut s, b'Z', b"I");

            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");

            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'H', &[0, 0, 1, 0, 0]);
            write_frame(&mut s, b'd', b"99\n\\.\n");
            write_frame(&mut s, b'c', &[]);
            write_frame(&mut s, b'C', b"COPY 1\0");
            write_frame(&mut s, b'Z', b"T");

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert_eq!(q, b"ROLLBACK\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        let table = sample_table(&[("id", 20)], &["id"], b'r');
        let range = PgSnapshotRange {
            range_id: 0,
            kind: SnapshotRangeKind::PkRange { pk_col: "id".into(), pk_type_oid: 20, lower_excl: None, upper_incl: None },
            estimated_rows: 3,
        };
        let snap_cfg = FastSnapshotRangeConfig { batch_rows: 2, force_text: true, ..Default::default() };

        let mut seen = Vec::new();
        let rows = execute_range_copy_short_tx(&mut client, &table, &range, &snap_cfg, 7, 42, 9, 1234, |b| {
            assert_eq!((b.envelope.pipeline_id, b.envelope.table_id, b.envelope.epoch_id, b.envelope.watermark_ts), (7, 42, 9, 1234));
            let col = b.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..col.len() { seen.push(col.value(i)); }
            Ok(())
        })
        .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(seen, vec![10, 20, 30]);
        assert_eq!(client.tx_status(), b'I');

        let err = execute_range_copy_short_tx(&mut client, &table, &range, &snap_cfg, 7, 42, 9, 1234, |_| {
            Err(PgWalError::Protocol("sink backpressure".into()))
        })
        .unwrap_err();
        assert!(err.to_string().contains("sink backpressure"));
        assert_eq!(client.tx_status(), b'I');

        client.close().unwrap();
        srv.join().unwrap();
    }

    #[test]
    fn plan_pk_and_ctid_ranges_query_catalog_without_full_scan() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);

            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"268435456"), Some(b"400000")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"{100,200,300,400,500,600,700,800}")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"262144"), Some(b"8192"), Some(b"1000")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        let table = sample_table(&[("id", 20)], &["id"], b'r');

        let pk_ranges = plan_pk_ranges_from_pg_stats(&mut client, &table, 64 * 1024 * 1024, 16).unwrap();
        assert_eq!(pk_ranges.len(), 4);
        assert_eq!(pk_ranges.iter().map(|r| r.estimated_rows).sum::<u64>(), 400_000);

        let ctid_ranges = plan_ctid_ranges(&mut client, &table, 128 * 1024, 16).unwrap();
        assert_eq!(ctid_ranges.len(), 2);
        assert_eq!(ctid_ranges[0].kind, SnapshotRangeKind::CtidRange { start_block: 0, end_block: Some(16) });
        assert_eq!(ctid_ranges[1].kind, SnapshotRangeKind::CtidRange { start_block: 16, end_block: None });

        let partitioned = sample_table(&[("id", 20)], &["id"], b'p');
        assert!(plan_ctid_ranges(&mut client, &partitioned, 128 * 1024, 16).is_err());

        client.close().unwrap();
        srv.join().unwrap();
    }

    #[test]
    fn discover_leaf_heap_partitions_and_plan_partitioned_table_pk_ranges() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);

            // 1) discover_leaf_heap_partitions
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            let sql = std::str::from_utf8(&q).unwrap();
            assert!(sql.contains("pg_catalog.pg_inherits") && sql.contains("c.relkind = 'r'"));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"20001"), Some(b"public"), Some(b"orders_p1"), Some(b"134217728"), Some(b"200000")]));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"20002"), Some(b"public"), Some(b"orders_p2"), Some(b"134217728"), Some(b"200000")]));
            write_frame(&mut s, b'C', b"SELECT 2\0");
            write_frame(&mut s, b'Z', b"I");

            // 2) plan_pk_ranges_from_pg_stats on relkind='p': recursive pg_inherits query
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert!(std::str::from_utf8(&q).unwrap().contains("pg_catalog.pg_inherits"));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"20001"), Some(b"public"), Some(b"orders_p1"), Some(b"134217728"), Some(b"250000")]));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"20002"), Some(b"public"), Some(b"orders_p2"), Some(b"134217728"), Some(b"150000")]));
            write_frame(&mut s, b'C', b"SELECT 2\0");
            write_frame(&mut s, b'Z', b"I");

            // 3) pg_stats histogram_bounds query
            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"{1000,2000,3000,4000,5000,6000,7000,8000}")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        let leaves = discover_leaf_heap_partitions(&mut client, 16384).unwrap();
        assert_eq!(
            leaves,
            vec![
                (20001, "public".to_string(), "orders_p1".to_string(), 134_217_728),
                (20002, "public".to_string(), "orders_p2".to_string(), 134_217_728),
            ]
        );

        let partitioned = sample_table(&[("id", 20)], &["id"], b'p');
        let ranges = plan_pk_ranges_from_pg_stats(&mut client, &partitioned, 64 * 1024 * 1024, 16).unwrap();
        assert_eq!(ranges.len(), 4);
        assert_eq!(ranges.iter().map(|r| r.estimated_rows).sum::<u64>(), 400_000);

        client.close().unwrap();
        srv.join().unwrap();
    }
}
