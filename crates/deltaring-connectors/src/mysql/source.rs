//! MySQL 8.0 `information_schema` Catalog Discovery & Skew-Proof Composite-PK Split Source (`mysql::source`).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{Field, Schema, SchemaRef};
use deltaring_connector::{
    ConnectorError, NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;

use super::binlog_sql::ShadowTableFilter;
use super::compat::MysqlServerCapabilities;
use super::fast_snapshot::{is_numeric_arrow_pk, plan_mysql_numeric_pk_ranges_with_max};
use super::types::{mysql_col_to_arrow_field, visit_mysql_row_slices, DiscoveredMysqlColumn, MysqlColumnarTextBuilder, MysqlRowCallback};
use super::wire::{MysqlError, MysqlQueryResult, MysqlWireClient};

pub(crate) fn quote_mysql_ident(ident: &str) -> Result<String, MysqlError> {
    if ident.is_empty() || ident.contains('\0') {
        return Err(MysqlError::Protocol(format!("invalid MySQL identifier '{ident}'")));
    }
    Ok(format!("`{}`", ident.replace('`', "``")))
}

pub(crate) fn escape_mysql_str(s: &str) -> Result<String, MysqlError> {
    let mut out = String::with_capacity(s.len() + 4);
    out.push('\'');
    for ch in s.chars() {
        match ch {
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("''"),
            c => out.push(c),
        }
    }
    out.push('\'');
    Ok(out)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveredMysqlTable {
    pub database: String, pub name: String,
    pub columns: Vec<DiscoveredMysqlColumn>, pub pk_columns: Vec<String>,
}

impl DiscoveredMysqlTable {
    pub fn to_source_arrow_schema(&self) -> SchemaRef {
        Arc::new(Schema::new(self.columns.iter().map(|c| mysql_col_to_arrow_field(c, true)).collect::<Vec<Field>>()))
    }

    pub fn to_sink_arrow_schema(&self) -> SchemaRef {
        let fields: Vec<Field> = self.columns.iter().map(|c| {
            let mut f = mysql_col_to_arrow_field(c, false);
            if self.pk_columns.iter().any(|k| k.eq_ignore_ascii_case(&c.name)) && f.is_nullable() {
                f = Field::new(f.name(), f.data_type().clone(), false).with_metadata(f.metadata().clone());
            }
            f
        }).collect();
        Arc::new(Schema::new(fields))
    }
}

pub type DiscoveredMysqlTableWithCollations = (DiscoveredMysqlTable, HashMap<String, String>);

pub trait MysqlSqlExecutor {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError>;
    fn query_mysql_rows_streaming(&mut self, sql: &str, on_row: &mut MysqlRowCallback<'_>) -> Result<(), MysqlError> {
        visit_mysql_row_slices(&self.query_mysql(sql)?.rows, None, on_row)
    }
    fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> { Ok(self.query_mysql(sql)?.affected_rows) }
    fn inspect_mysql_table(&mut self, db: &str, table: &str) -> Result<Option<DiscoveredMysqlTable>, MysqlError> { discover_single_mysql_table(self, db, table) }
    fn inspect_mysql_table_with_collations(&mut self, db: &str, table: &str) -> Result<Option<DiscoveredMysqlTableWithCollations>, MysqlError> {
        Ok(self.inspect_mysql_table(db, table)?.map(|t| (t, HashMap::new())))
    }
    fn supports_insert_row_alias(&self) -> bool { false }
    fn server_capabilities(&self) -> MysqlServerCapabilities { MysqlServerCapabilities::default() }
    fn is_ledger_ensured(&self, _db: &str) -> bool { false }
    fn record_ledger_ensured(&mut self, _db: &str) {}
}

impl MysqlSqlExecutor for MysqlWireClient {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> { self.query(sql) }
    fn query_mysql_rows_streaming(&mut self, sql: &str, on_row: &mut MysqlRowCallback<'_>) -> Result<(), MysqlError> { self.query_rows_streaming_mysql(sql, on_row) }
    fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> { self.execute(sql) }
    fn inspect_mysql_table_with_collations(&mut self, db: &str, table: &str) -> Result<Option<DiscoveredMysqlTableWithCollations>, MysqlError> { discover_single_mysql_table_with_collations(self, db, table) }
    fn supports_insert_row_alias(&self) -> bool { self.server_capabilities().supports_insert_row_alias }
    fn server_capabilities(&self) -> MysqlServerCapabilities { MysqlWireClient::server_capabilities(self) }
    fn is_ledger_ensured(&self, db: &str) -> bool { MysqlWireClient::is_ledger_ensured(self, db) }
    fn record_ledger_ensured(&mut self, db: &str) { MysqlWireClient::record_ledger_ensured(self, db); }
}

impl<T: MysqlSqlExecutor + ?Sized> MysqlSqlExecutor for &mut T {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> { (**self).query_mysql(sql) }
    fn query_mysql_rows_streaming(&mut self, sql: &str, on_row: &mut MysqlRowCallback<'_>) -> Result<(), MysqlError> { (**self).query_mysql_rows_streaming(sql, on_row) }
    fn execute_mysql(&mut self, sql: &str) -> Result<u64, MysqlError> { (**self).execute_mysql(sql) }
    fn inspect_mysql_table(&mut self, db: &str, tbl: &str) -> Result<Option<DiscoveredMysqlTable>, MysqlError> { (**self).inspect_mysql_table(db, tbl) }
    fn inspect_mysql_table_with_collations(&mut self, db: &str, tbl: &str) -> Result<Option<DiscoveredMysqlTableWithCollations>, MysqlError> { (**self).inspect_mysql_table_with_collations(db, tbl) }
    fn supports_insert_row_alias(&self) -> bool { (**self).supports_insert_row_alias() }
    fn server_capabilities(&self) -> MysqlServerCapabilities { (**self).server_capabilities() }
    fn is_ledger_ensured(&self, db: &str) -> bool { (**self).is_ledger_ensured(db) }
    fn record_ledger_ensured(&mut self, db: &str) { (**self).record_ledger_ensured(db); }
}

fn cell_utf8(row: &[Option<Vec<u8>>], idx: usize) -> Option<String> {
    row.get(idx).and_then(Option::as_deref).and_then(|b| std::str::from_utf8(b).ok()).map(str::to_string)
}

pub fn discover_single_mysql_table<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E, db: &str, table: &str,
) -> Result<Option<DiscoveredMysqlTable>, MysqlError> {
    Ok(discover_single_mysql_table_with_collations(exec, db, table)?.map(|(t, _)| t))
}

pub(crate) fn discover_single_mysql_table_with_collations<E: MysqlSqlExecutor + ?Sized>(
    exec: &mut E, db: &str, table: &str,
) -> Result<Option<DiscoveredMysqlTableWithCollations>, MysqlError> {
    let (edb, etbl) = (escape_mysql_str(db)?, escape_mysql_str(table)?);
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

pub use super::split_cursor::{MysqlPkToken, MysqlSplitBound, MysqlSplitCursor};
use super::split_cursor::{build_mysql_lex_predicate, encode_pk_cell_token};

fn my_err(e: MysqlError) -> ConnectorError { ConnectorError::Transport(e.to_string()) }

type PlannedRangeCache = (TableId, Vec<(Option<String>, Option<String>)>, usize, String);

/// Default batch size for MySQL snapshot `read_split` streaming materialization.
pub const DEFAULT_MYSQL_SNAPSHOT_BATCH_ROWS: usize = 16_384;

pub struct MysqlCatalogSplitAdapter<E: MysqlSqlExecutor> {
    exec: E, pipeline_id: u32, table_id: u32, next_split_id: u64,
    consistent_snapshot_open: bool, use_consistent_snapshot: bool,
    use_string_view: bool, batch_rows: usize,
    shadow_filter: Option<ShadowTableFilter>, planned_ranges: Option<PlannedRangeCache>,
}

impl<E: MysqlSqlExecutor> MysqlCatalogSplitAdapter<E> {
    pub fn new(exec: E, pipeline_id: u32, table_id: u32) -> Self {
        Self {
            exec, pipeline_id, table_id, next_split_id: 0,
            consistent_snapshot_open: false, use_consistent_snapshot: false,
            use_string_view: true, batch_rows: DEFAULT_MYSQL_SNAPSHOT_BATCH_ROWS,
            shadow_filter: None, planned_ranges: None,
        }
    }

    pub fn with_shadow_patterns(mut self, patterns: Vec<String>) -> Self { self.shadow_filter = (!patterns.is_empty()).then(|| ShadowTableFilter::new(patterns)); self }
    /// Wraps snapshot split enumeration & reading inside `START TRANSACTION WITH CONSISTENT SNAPSHOT` (`B-07`).
    pub fn with_consistent_snapshot(mut self, enabled: bool) -> Self { self.use_consistent_snapshot = enabled; self }
    pub fn with_use_string_view(mut self, use_sv: bool) -> Self { self.use_string_view = use_sv; self }
    pub fn set_use_string_view(&mut self, use_sv: bool) { self.use_string_view = use_sv; }
    pub fn with_batch_rows(mut self, batch_rows: usize) -> Self { self.batch_rows = batch_rows.max(1); self }

    fn ensure_snapshot_tx(&mut self) -> Result<(), ConnectorError> {
        if self.use_consistent_snapshot && !self.consistent_snapshot_open {
            self.exec.execute_mysql("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ").map_err(my_err)?;
            self.exec.execute_mysql("START TRANSACTION WITH CONSISTENT SNAPSHOT").map_err(my_err)?;
            self.consistent_snapshot_open = true;
        }
        Ok(())
    }

    fn try_next_planned_range(
        &mut self, spec: &TableSpec, prev: &MysqlSplitCursor, is_start: bool, step: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if spec.pk_columns.len() != 1 { return Ok(None); }
        let pk_name = &spec.pk_columns[0];
        if !spec.schema.column_with_name(pk_name).is_some_and(|(_, f)| is_numeric_arrow_pk(f.data_type())) {
            return Ok(None);
        }
        if is_start {
            self.planned_ranges = plan_mysql_numeric_pk_ranges_with_max(&mut self.exec, &spec.id.namespace, &spec.id.name, pk_name, step, 256)?
                .filter(|(r, _)| !r.is_empty()).map(|(r, max_pk)| (spec.id.clone(), r, 0, max_pk));
        }
        let Some((tid, ranges, idx, max_pk)) = self.planned_ranges.as_mut() else { return Ok(None); };
        if *tid != spec.id || *idx >= ranges.len() { self.planned_ranges = None; return Ok(None); }
        let (lo, hi) = ranges[*idx].clone();
        let max_pk_str = max_pk.clone();
        let cursor_matches = match lo.as_deref() {
            None => prev.last_pk.is_none(),
            Some(lo_s) => matches!(prev.last_pk.as_deref(), Some([MysqlPkToken::Text(t)]) if t == lo_s),
        };
        if !cursor_matches { self.planned_ranges = None; return Ok(None); }
        *idx += 1;
        let exhausted = *idx >= ranges.len();
        if exhausted { self.planned_ranges = None; }
        let lower_excl = lo.map(|s| vec![MysqlPkToken::Text(s)]);
        let upper_incl = hi.map(|s| vec![MysqlPkToken::Text(s)]);
        let cursor_pk = if exhausted { Some(vec![MysqlPkToken::Text(max_pk_str)]) } else { upper_incl.clone().or_else(|| lower_excl.clone()) };
        self.next_split_id += 1;
        let bound = MysqlSplitBound { lower_excl, upper_incl, keyless_limit_offset: None };
        let next_cur = MysqlSplitCursor { last_pk: cursor_pk, keyless_next_offset: 0, exhausted };
        Ok(Some((
            SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
            SplitCursor(serde_json::to_vec(&next_cur).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
        )))
    }
}

impl<E: MysqlSqlExecutor> SourceMetadata for MysqlCatalogSplitAdapter<E> {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: true, supports_exported_snapshot: false, emits_full_before_image: true, emits_unchanged_large_cols: true }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let res = self.exec.query_mysql(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_TYPE = 'BASE TABLE' \
               AND TABLE_SCHEMA NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys') \
             ORDER BY TABLE_SCHEMA, TABLE_NAME",
        ).map_err(my_err)?;
        let mut out = Vec::new();
        for r in &res.rows {
            if let (Some(ns), Some(tbl)) = (cell_utf8(r, 0), cell_utf8(r, 1)) {
                if self.shadow_filter.as_ref().is_some_and(|f| f.is_shadow_table(&tbl)) { continue; }
                if filter.namespaces.as_ref().is_none_or(|l| l.contains(&ns)) { out.push(TableId::new(ns, tbl)); }
            }
        }
        Ok(out)
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        let disc = self.exec.inspect_mysql_table(&table.namespace, &table.name).map_err(my_err)?
            .ok_or_else(|| ConnectorError::InvalidInput(format!("MySQL table not found: {table}")))?;
        Ok(TableSpec::new(table.clone(), disc.to_source_arrow_schema(), disc.pk_columns))
    }
}

impl<E: MysqlSqlExecutor> SplitEnumerator for MysqlCatalogSplitAdapter<E> {
    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, target_rows: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let prev = match cursor {
            Some(c) => serde_json::from_slice::<MysqlSplitCursor>(&c.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?,
            None => MysqlSplitCursor { last_pk: None, keyless_next_offset: 0, exhausted: false },
        };
        if prev.exhausted {
            if self.consistent_snapshot_open {
                self.consistent_snapshot_open = false;
                self.exec.execute_mysql("COMMIT").map_err(my_err)?;
            }
            return Ok(None);
        }
        self.ensure_snapshot_tx()?;
        let step = target_rows.max(1);
        if let Some(planned) = self.try_next_planned_range(spec, &prev, cursor.is_none(), step)? {
            return Ok(Some(planned));
        }
        let (qdb, qtbl) = (quote_mysql_ident(&spec.id.namespace).map_err(my_err)?, quote_mysql_ident(&spec.id.name).map_err(my_err)?);
        if spec.pk_columns.is_empty() {
            let probe = self.exec.query_mysql(&format!("SELECT 1 FROM {qdb}.{qtbl} LIMIT 2 OFFSET {}", prev.keyless_next_offset + (step as u64 - 1))).map_err(my_err)?;
            if prev.keyless_next_offset > 0 && probe.rows.is_empty() {
                let tail_probe = self.exec.query_mysql(&format!("SELECT 1 FROM {qdb}.{qtbl} LIMIT 1 OFFSET {}", prev.keyless_next_offset)).map_err(my_err)?;
                if tail_probe.rows.is_empty() {
                    if self.consistent_snapshot_open {
                        self.consistent_snapshot_open = false;
                        self.exec.execute_mysql("COMMIT").map_err(my_err)?;
                    }
                    return Ok(None);
                }
            }
            self.next_split_id += 1;
            let b = MysqlSplitBound { lower_excl: None, upper_incl: None, keyless_limit_offset: Some((step, prev.keyless_next_offset)) };
            let next_c = MysqlSplitCursor { last_pk: None, keyless_next_offset: prev.keyless_next_offset + step as u64, exhausted: probe.rows.len() < 2 };
            return Ok(Some((
                SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&b).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
                SplitCursor(serde_json::to_vec(&next_c).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
            )));
        }

        let qpks: Vec<String> = spec.pk_columns.iter().map(|k| quote_mysql_ident(k)).collect::<Result<_, _>>().map_err(my_err)?;
        let where_sql = match prev.last_pk.as_ref() {
            Some(lo) => format!(" WHERE {}", build_mysql_lex_predicate(spec, &qpks, lo, ">", false).map_err(my_err)?),
            None => String::new(),
        };
        let pk_list = qpks.join(", ");
        let jump_sql = format!("SELECT {pk_list} FROM {qdb}.{qtbl}{where_sql} ORDER BY {pk_list} LIMIT 2 OFFSET {}", step - 1);
        let qr = self.exec.query_mysql(&jump_sql).map_err(my_err)?;
        self.next_split_id += 1;
        let (bound, next_cur) = if qr.rows.len() >= 2 {
            let row = &qr.rows[0];
            let mut hi = Vec::with_capacity(qpks.len());
            for (i, pk_name) in spec.pk_columns.iter().enumerate() {
                let (_, f) = spec.schema.column_with_name(pk_name).ok_or_else(|| ConnectorError::Protocol(format!("missing PK '{pk_name}'")))?;
                hi.push(encode_pk_cell_token(f, row.get(i).and_then(Option::as_deref)).map_err(my_err)?);
            }
            (
                MysqlSplitBound { lower_excl: prev.last_pk, upper_incl: Some(hi.clone()), keyless_limit_offset: None },
                MysqlSplitCursor { last_pk: Some(hi), keyless_next_offset: 0, exhausted: false },
            )
        } else {
            let tail_row = if let Some(r) = qr.rows.first() {
                r.clone()
            } else {
                let pk_desc = qpks.iter().map(|k| format!("{k} DESC")).collect::<Vec<_>>().join(", ");
                let tail_sql = format!("SELECT {pk_list} FROM {qdb}.{qtbl}{where_sql} ORDER BY {pk_desc} LIMIT 1");
                let tail_qr = self.exec.query_mysql(&tail_sql).map_err(my_err)?;
                let Some(row) = tail_qr.rows.first() else {
                    if self.consistent_snapshot_open {
                        self.consistent_snapshot_open = false;
                        self.exec.execute_mysql("COMMIT").map_err(my_err)?;
                    }
                    return Ok(None);
                };
                row.clone()
            };
            let mut hi = Vec::with_capacity(qpks.len());
            for (i, pk_name) in spec.pk_columns.iter().enumerate() {
                let (_, f) = spec.schema.column_with_name(pk_name).ok_or_else(|| ConnectorError::Protocol(format!("missing PK '{pk_name}'")))?;
                hi.push(encode_pk_cell_token(f, tail_row.get(i).and_then(Option::as_deref)).map_err(my_err)?);
            }
            (
                MysqlSplitBound { lower_excl: prev.last_pk, upper_incl: Some(hi.clone()), keyless_limit_offset: None },
                MysqlSplitCursor { last_pk: Some(hi), keyless_next_offset: 0, exhausted: true },
            )
        };
        Ok(Some((
            SplitDesc { split_id: self.next_split_id, payload: serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))? },
            SplitCursor(serde_json::to_vec(&next_cur).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
        )))
    }

    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        let last_pk = serde_json::from_slice::<MysqlSplitCursor>(&cursor.0).ok()?.last_pk?;
        serde_json::to_vec(&MysqlSplitCursor { last_pk: Some(last_pk), keyless_next_offset: 0, exhausted: false }).ok().map(OpaqueCursor::opaque_token)
    }
}

impl<E: MysqlSqlExecutor> SplitReader for MysqlCatalogSplitAdapter<E> {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        self.ensure_snapshot_tx()?;
        let b: MysqlSplitBound = serde_json::from_slice(&split.payload).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let (qdb, qtbl) = (quote_mysql_ident(&spec.id.namespace).map_err(my_err)?, quote_mysql_ident(&spec.id.name).map_err(my_err)?);
        let qcols: Vec<String> = spec.schema.fields().iter().map(|f| quote_mysql_ident(f.name())).collect::<Result<_, _>>().map_err(my_err)?;
        let col_list = qcols.join(", ");
        let sql = if spec.pk_columns.is_empty() {
            match b.keyless_limit_offset {
                Some((lim, off)) => format!("SELECT {col_list} FROM {qdb}.{qtbl} LIMIT {lim} OFFSET {off}"),
                None => format!("SELECT {col_list} FROM {qdb}.{qtbl}"),
            }
        } else {
            let qpks: Vec<String> = spec.pk_columns.iter().map(|k| quote_mysql_ident(k)).collect::<Result<_, _>>().map_err(my_err)?;
            let mut preds = Vec::with_capacity(2);
            if let Some(ref lo) = b.lower_excl { preds.push(build_mysql_lex_predicate(spec, &qpks, lo, ">", false).map_err(my_err)?); }
            if let Some(ref hi) = b.upper_incl { preds.push(build_mysql_lex_predicate(spec, &qpks, hi, "<", true).map_err(my_err)?); }
            let wh = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
            format!("SELECT {col_list} FROM {qdb}.{qtbl}{wh} ORDER BY {}", qpks.join(", "))
        };
        let mut builder = MysqlColumnarTextBuilder::new_with_string_view(Arc::clone(&spec.schema), self.batch_rows, self.use_string_view, self.pipeline_id, self.table_id, split.split_id.max(1));
        let mut batches = Vec::new();
        self.exec.query_mysql_rows_streaming(&sql, &mut |row| {
            if let Some(qb) = builder.push_row(row)? { batches.push(qb); } Ok(())
        }).map_err(my_err)?;
        if let Some(qb) = builder.flush_batch().map_err(my_err)? { batches.push(qb); }
        Ok(Box::new(batches.into_iter().map(Ok)))
    }
    fn set_prefer_standard_arrow_wire(&mut self, prefer: bool) { self.set_use_string_view(!prefer); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;

    struct FastRangeMock { queries: Vec<String> }

    impl MysqlSqlExecutor for FastRangeMock {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.queries.push(sql.to_string());
            if sql.starts_with("SELECT MIN(") {
                return Ok(MysqlQueryResult { columns: Vec::new(), rows: vec![vec![Some(b"1".to_vec()), Some(b"100".to_vec())]], affected_rows: 0 });
            }
            if sql.contains("information_schema.TABLES") {
                return Ok(MysqlQueryResult { columns: Vec::new(), rows: vec![vec![Some(b"100".to_vec())]], affected_rows: 0 });
            }
            if sql.contains("LIMIT 2 OFFSET") {
                return Ok(MysqlQueryResult { columns: Vec::new(), rows: vec![vec![Some(b"100".to_vec())]], affected_rows: 0 });
            }
            Ok(MysqlQueryResult::default())
        }
    }

    #[test]
    fn adapter_uses_o1_planned_ranges_and_falls_back_on_arbitrary_resume_cursor() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let spec = TableSpec::new(TableId::new("shop", "items"), schema, vec!["id".into()]);

        let mut mock = FastRangeMock { queries: Vec::new() };
        let mut adapter = MysqlCatalogSplitAdapter::new(&mut mock, 1, 1);
        let mut cur = None;
        let mut bounds = Vec::new();
        while let Some((sp, nc)) = adapter.next_split(&spec, cur.as_ref(), 25).unwrap() {
            let b: MysqlSplitBound = serde_json::from_slice(&sp.payload).unwrap();
            bounds.push((b.lower_excl, b.upper_incl));
            cur = Some(nc);
        }
        assert_eq!(bounds.len(), 4);
        assert!(bounds[0].0.is_none());
        assert!(bounds[3].1.is_none());
        let inc_cur = adapter.extract_incremental_resume_cursor(cur.as_ref().unwrap()).expect("must preserve table max_pk");
        let parsed_inc: MysqlSplitCursor = serde_json::from_slice(inc_cur.raw_bytes()).unwrap();
        assert_eq!(parsed_inc.last_pk, Some(vec![MysqlPkToken::Text("100".into())]));
        assert!(!parsed_inc.exhausted);
        assert!(
            mock.queries.iter().all(|q| !q.contains("LIMIT 2 OFFSET")),
            "O(1) planned ranges must eliminate LIMIT 2 OFFSET scans: {:?}",
            mock.queries
        );

        // Fresh adapter resuming from mid-snapshot cursor must seamlessly fall back to keyset pagination.
        let resume = SplitCursor(
            serde_json::to_vec(&MysqlSplitCursor {
                last_pk: Some(vec![MysqlPkToken::Text("50".into())]),
                keyless_next_offset: 0,
                exhausted: false,
            })
            .unwrap(),
        );
        let mut mock2 = FastRangeMock { queries: Vec::new() };
        let mut adapter2 = MysqlCatalogSplitAdapter::new(&mut mock2, 1, 1);
        let (sp2, _) = adapter2.next_split(&spec, Some(&resume), 25).unwrap().unwrap();
        let b2: MysqlSplitBound = serde_json::from_slice(&sp2.payload).unwrap();
        assert_eq!(b2.lower_excl, Some(vec![MysqlPkToken::Text("50".into())]));
        assert!(mock2.queries.iter().any(|q| q.contains("LIMIT 2 OFFSET")));
    }

    struct StreamingOnlyMock {
        streaming_calls: usize,
        buffered_calls: usize,
        rows: usize,
    }

    impl MysqlSqlExecutor for StreamingOnlyMock {
        fn query_mysql(&mut self, _sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.buffered_calls += 1;
            Err(MysqlError::Protocol("read_split must use query_mysql_rows_streaming".into()))
        }
        fn query_mysql_rows_streaming(&mut self, _sql: &str, on_row: &mut MysqlRowCallback<'_>) -> Result<(), MysqlError> {
            self.streaming_calls += 1;
            for i in 0..self.rows {
                let s = i.to_string();
                let name = if i == 5 { b"alice".as_slice() } else { b"x".as_slice() };
                on_row(&[Some(s.as_bytes()), Some(name)])?;
            }
            Ok(())
        }
    }

    #[test]
    fn read_split_streams_zero_copy_into_16384_row_batches_and_supports_utf8_mode() {
        use arrow_array::StringArray;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8View, true),
        ]));
        let spec = TableSpec::new(TableId::new("shop", "orders"), schema, vec!["id".into()]);
        let split = SplitDesc {
            split_id: 7,
            payload: serde_json::to_vec(&MysqlSplitBound {
                lower_excl: None, upper_incl: None, keyless_limit_offset: None,
            }).unwrap(),
        };
        let mut mock = StreamingOnlyMock { streaming_calls: 0, buffered_calls: 0, rows: 16_386 };
        let mut adapter = MysqlCatalogSplitAdapter::new(&mut mock, 1, 2);
        let batches: Vec<DeltaBatch> = adapter.read_split(&spec, &split).unwrap().map(Result::unwrap).collect();
        assert_eq!(mock.streaming_calls, 1);
        assert_eq!(mock.buffered_calls, 0);
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 16_384);
        assert_eq!(batches[1].num_rows(), 2);
        assert_eq!(batches[0].envelope.epoch_id, 7);
        assert_eq!(batches[1].envelope.epoch_id, 7);
        assert_eq!(batches[0].payload.schema().field(1).data_type(), &DataType::Utf8View);

        let mut mock2 = StreamingOnlyMock { streaming_calls: 0, buffered_calls: 0, rows: 10 };
        let mut adapter2 = MysqlCatalogSplitAdapter::new(&mut mock2, 1, 2).with_use_string_view(false);
        let b2: Vec<DeltaBatch> = adapter2.read_split(&spec, &split).unwrap().map(Result::unwrap).collect();
        assert_eq!(b2.len(), 1);
        assert_eq!(b2[0].payload.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(b2[0].payload.column(1).as_any().downcast_ref::<StringArray>().unwrap().value(5), "alice");
    }
}
