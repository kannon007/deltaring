//! Lazy Pull-Based Streaming MySQL Split Iterator & Split SQL Builder (`mysql::source_stream`).
//!
//! Eliminates full-split RAM buffering by pulling rows lazily from [`MysqlRowStreamIter`] into
//! [`MysqlColumnarTextBuilder`] one `batch_rows`-sized [`DeltaBatch`] at a time (`O(batch_rows)` RAM).

#![forbid(unsafe_code)]

use std::collections::HashMap;

use deltaring_connector::{ConnectorError, TableSpec};
use deltaring_core::DeltaBatch;

use super::sink_cell::append_escaped_mysql_str_mode;
use super::source::{
    my_err, DiscoveredMysqlTable, DiscoveredMysqlTableWithCollations, MysqlSqlExecutor,
};
use super::split_cursor::{build_mysql_lex_predicate, MysqlSplitBound};
use super::types::{DiscoveredMysqlColumn, MysqlColumnarTextBuilder};
use super::wire::MysqlError;
use super::wire_stream::MysqlRowStreamIter;

pub(crate) fn quote_mysql_ident(ident: &str) -> Result<String, MysqlError> {
    if ident.is_empty() || ident.contains('\0') {
        return Err(MysqlError::Protocol(format!("invalid MySQL identifier '{ident}'")));
    }
    Ok(format!("`{}`", ident.replace('`', "``")))
}

pub(crate) fn escape_mysql_str_mode(s: &str, no_backslash_escapes: bool) -> Result<String, MysqlError> {
    let mut out = String::with_capacity(s.len() + 4);
    append_escaped_mysql_str_mode(&mut out, s, false, no_backslash_escapes);
    Ok(out)
}

pub(super) fn cell_utf8_ref(row: &[Option<Vec<u8>>], idx: usize) -> Option<&str> {
    row.get(idx).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok())
}

pub(super) fn cell_utf8(row: &[Option<Vec<u8>>], idx: usize) -> Option<String> {
    cell_utf8_ref(row, idx).map(str::to_string)
}

pub fn discover_single_mysql_table<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E, db: &str, table: &str,
) -> Result<Option<DiscoveredMysqlTable>, MysqlError> {
    Ok(discover_single_mysql_table_with_collations(exec, db, table)?.map(|(t, _)| t))
}

pub(crate) fn discover_single_mysql_table_with_collations<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E, db: &str, table: &str,
) -> Result<Option<DiscoveredMysqlTableWithCollations>, MysqlError> {
    let nbe = exec.no_backslash_escapes();
    let (edb, etbl) = (escape_mysql_str_mode(db, nbe)?, escape_mysql_str_mode(table, nbe)?);
    let col_res = exec.query_mysql(&format!(
        "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, IS_NULLABLE, \
                CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, CHARACTER_SET_NAME, COLLATION_NAME \
         FROM information_schema.COLUMNS \
         WHERE TABLE_SCHEMA = {edb} AND TABLE_NAME = {etbl} \
         ORDER BY ORDINAL_POSITION"
    ))?;
    if col_res.rows.is_empty() { return Ok(None); }
    let mut columns = Vec::with_capacity(col_res.rows.len());
    let mut collations = HashMap::new();
    for r in &col_res.rows {
        let name = cell_utf8(r, 0).unwrap_or_default();
        if let Some(coll) = cell_utf8(r, 8).filter(|s| !s.is_empty()) {
            collations.insert(name.to_ascii_lowercase(), coll);
        }
        columns.push(DiscoveredMysqlColumn {
            name,
            data_type: cell_utf8(r, 1).unwrap_or_default(),
            column_type: cell_utf8(r, 2).unwrap_or_default(),
            nullable: cell_utf8(r, 3).is_none_or(|s| s.eq_ignore_ascii_case("YES")),
            char_max_len: cell_utf8(r, 4).and_then(|s| s.parse::<u64>().ok()).map(|v| v.min(u64::from(u32::MAX)) as u32),
            num_precision: cell_utf8(r, 5).and_then(|s| s.parse::<u8>().ok()),
            num_scale: cell_utf8(r, 6).and_then(|s| s.parse::<i8>().ok()),
            charset_name: cell_utf8(r, 7),
        });
    }
    let pk_res = exec.query_mysql(&format!(
        "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE \
         WHERE TABLE_SCHEMA = {edb} AND TABLE_NAME = {etbl} AND CONSTRAINT_NAME = 'PRIMARY' \
         ORDER BY ORDINAL_POSITION"
    ))?;
    let pk_columns = pk_res.rows.iter().filter_map(|r| cell_utf8(r, 0)).collect();
    Ok(Some((DiscoveredMysqlTable { database: db.to_string(), name: table.to_string(), columns, pk_columns }, collations)))
}

/// Boxed pull-based row iterator for custom/embedded MySQL executors.
pub type MysqlSplitRowBoxIter<'a> =
    Box<dyn Iterator<Item = Result<Vec<Option<Vec<u8>>>, ConnectorError>> + 'a>;

/// Pull-based row stream backing [`MysqlSplitStreamIter`].
pub enum MysqlSplitRowSource<'a> {
    /// Zero-copy live MySQL wire iterator borrowing directly from [`super::wire::MysqlWireClient`].
    Wire(MysqlRowStreamIter<'a>),
    /// Custom streaming iterator for embedded/test executors.
    Custom(MysqlSplitRowBoxIter<'a>),
}

/// Lazy `O(batch_rows)` RAM iterator yielding Arrow [`DeltaBatch`] chunks as rows arrive from MySQL.
pub struct MysqlSplitStreamIter<'a> {
    rows: MysqlSplitRowSource<'a>,
    builder: MysqlColumnarTextBuilder,
    finished: bool,
}

impl<'a> MysqlSplitStreamIter<'a> {
    pub(crate) fn new(rows: MysqlSplitRowSource<'a>, builder: MysqlColumnarTextBuilder) -> Self {
        Self { rows, builder, finished: false }
    }
}

impl Iterator for MysqlSplitStreamIter<'_> {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            match &mut self.rows {
                MysqlSplitRowSource::Wire(iter) => {
                    let builder = &mut self.builder;
                    match iter.next_row_with(|cells| builder.push_row(cells).map_err(my_err)) {
                        Ok(Some(Some(qb))) => return Some(Ok(qb)),
                        Ok(Some(None)) => continue,
                        Ok(None) => {
                            self.finished = true;
                            return self.builder.flush_batch().map_err(my_err).transpose();
                        }
                        Err(e) => {
                            self.finished = true;
                            return Some(Err(e));
                        }
                    }
                }
                MysqlSplitRowSource::Custom(iter) => match iter.next() {
                    Some(Ok(row)) => {
                        let slices: Vec<Option<&[u8]>> = row.iter().map(Option::as_deref).collect();
                        match self.builder.push_row(&slices) {
                            Ok(Some(qb)) => return Some(Ok(qb)),
                            Ok(None) => continue,
                            Err(e) => {
                                self.finished = true;
                                return Some(Err(my_err(e)));
                            }
                        }
                    }
                    Some(Err(e)) => {
                        self.finished = true;
                        return Some(Err(e));
                    }
                    None => {
                        self.finished = true;
                        return self.builder.flush_batch().map_err(my_err).transpose();
                    }
                },
            }
        }
    }
}

pub(super) fn build_mysql_read_split_sql(
    spec: &TableSpec,
    b: &MysqlSplitBound,
    no_backslash_escapes: bool,
) -> Result<String, ConnectorError> {
    let qdb = quote_mysql_ident(&spec.id.namespace).map_err(my_err)?;
    let qtbl = quote_mysql_ident(&spec.id.name).map_err(my_err)?;
    let qcols: Vec<String> = spec
        .schema
        .fields()
        .iter()
        .map(|f| quote_mysql_ident(f.name()))
        .collect::<Result<_, _>>()
        .map_err(my_err)?;
    let col_list = qcols.join(", ");
    if spec.pk_columns.is_empty() {
        return Ok(match b.keyless_limit_offset {
            Some((lim, off)) => format!("SELECT {col_list} FROM {qdb}.{qtbl} LIMIT {lim} OFFSET {off}"),
            None => format!("SELECT {col_list} FROM {qdb}.{qtbl}"),
        });
    }
    let qpks: Vec<String> = spec
        .pk_columns
        .iter()
        .map(|k| quote_mysql_ident(k))
        .collect::<Result<_, _>>()
        .map_err(my_err)?;
    let mut preds = Vec::with_capacity(2);
    if let Some(ref lo) = b.lower_excl {
        preds.push(build_mysql_lex_predicate(spec, &qpks, lo, ">", false, no_backslash_escapes).map_err(my_err)?);
    }
    if let Some(ref hi) = b.upper_incl {
        preds.push(build_mysql_lex_predicate(spec, &qpks, hi, "<", true, no_backslash_escapes).map_err(my_err)?);
    }
    let wh = if preds.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", preds.join(" AND "))
    };
    Ok(format!("SELECT {col_list} FROM {qdb}.{qtbl}{wh} ORDER BY {}", qpks.join(", ")))
}
