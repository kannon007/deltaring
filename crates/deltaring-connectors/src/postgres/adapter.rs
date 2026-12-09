//! Thin `deltaring-connector` Trait Implementations for PostgreSQL (`PgCatalogSplitAdapter`).
//!
//! Enforces:
//! - Full composite primary-key tuple pagination (`(k1, k2) > (...) ORDER BY k1, k2`).
//! - Structured `PgSplitCursor` enum (`AfterKeyTuple` | `Exhausted`) — zero `"__EOF__"` in-band collisions.
//! - Structured `PgSplitBound` payload (zero raw SQL stored in `SplitDesc.payload`, preventing
//!   deserialization SQL injection) + monotonically increasing `split_id`.

use std::collections::BTreeMap;

use deltaring_connector::{
    ConnectorError, NamespaceFilter, SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc,
    SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::pg_wal::catalog::{
    discover_database_tables, fetch_table_deltaring_batches_offline, DiscoveredPgTable,
};
use crate::pg_wal::pgoutput::PgColumn;
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::vnode_scatter::scatter_batch_by_key_columns;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgSplitCursor {
    AfterKeyTuple(Vec<String>),
    Exhausted,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSplitBound {
    pub lower_excl: Option<Vec<String>>,
    pub upper_incl: Option<Vec<String>>,
}

fn quote_ident_pg(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// Formats a bound value as an explicitly OID-typed PostgreSQL literal (`'...'::<oid_cast>`),
/// preventing untyped text-vs-numeric/float/bytea comparison drift and blocking SQL injection.
fn format_typed_pg_literal(val: &str, col: &PgColumn) -> String {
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

fn resolve_pk_pg_columns<'a>(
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

fn build_tuple_bound_where(
    pk_cols: &[&PgColumn],
    bound: &PgSplitBound,
) -> Result<Option<String>, ConnectorError> {
    if pk_cols.is_empty() {
        return Ok(None);
    }
    let lhs = if pk_cols.len() == 1 {
        quote_ident_pg(&pk_cols[0].name)
    } else {
        format!(
            "({})",
            pk_cols.iter().map(|c| quote_ident_pg(&c.name)).collect::<Vec<_>>().join(", ")
        )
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

pub struct PgCatalogSplitAdapter<'a> {
    client: &'a mut PgQueryClient,
    expected_catalog: Option<String>,
    pipeline_id: u32,
    scatter_vnodes: bool,
    next_split_id: u64,
    cache_by_ns: BTreeMap<String, Vec<DiscoveredPgTable>>,
}

impl<'a> PgCatalogSplitAdapter<'a> {
    pub fn new(client: &'a mut PgQueryClient, pipeline_id: u32, scatter_vnodes: bool) -> Self {
        Self {
            client,
            expected_catalog: None,
            pipeline_id,
            scatter_vnodes,
            next_split_id: 0,
            cache_by_ns: BTreeMap::new(),
        }
    }

    pub fn with_expected_catalog(mut self, catalog: impl Into<String>) -> Self {
        self.expected_catalog = Some(catalog.into());
        self
    }

    pub fn invalidate_cache(&mut self) {
        self.cache_by_ns.clear();
    }

    fn alloc_split_id(&mut self) -> u64 {
        let id = self.next_split_id;
        self.next_split_id = self.next_split_id.saturating_add(1);
        id
    }

    fn find_discovered(&mut self, table: &TableId) -> Result<DiscoveredPgTable, ConnectorError> {
        if let (Some(exp), Some(got)) = (&self.expected_catalog, &table.catalog) {
            if exp != got {
                return Err(ConnectorError::InvalidInput(format!(
                    "table catalog '{got}' mismatches connected PG database '{exp}'"
                )));
            }
        }
        if !self.cache_by_ns.contains_key(&table.namespace) {
            let ns_slice = [table.namespace.as_str()];
            let list = discover_database_tables(self.client, Some(&ns_slice))
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            self.cache_by_ns.insert(table.namespace.clone(), list);
        }
        self.cache_by_ns
            .get(&table.namespace)
            .and_then(|v| v.iter().find(|d| d.name == table.name))
            .cloned()
            .ok_or_else(|| ConnectorError::InvalidInput(format!("PG table '{table}' not found")))
    }
}

impl SourceMetadata for PgCatalogSplitAdapter<'_> {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: true,
            supports_exported_snapshot: true,
            emits_full_before_image: false,
            emits_unchanged_large_cols: false,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        if let (Some(exp), Some(got)) = (&self.expected_catalog, &filter.catalog) {
            if exp != got {
                return Ok(Vec::new());
            }
        }
        let refs: Option<Vec<&str>> =
            filter.namespaces.as_ref().map(|v| v.iter().map(String::as_str).collect());
        let list = discover_database_tables(self.client, refs.as_deref())
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let mut ids = Vec::with_capacity(list.len());
        for t in list {
            ids.push(match &self.expected_catalog {
                Some(c) => TableId::with_catalog(c, &t.namespace, &t.name),
                None => TableId::new(&t.namespace, &t.name),
            });
            self.cache_by_ns.entry(t.namespace.clone()).or_default().push(t);
        }
        for bucket in self.cache_by_ns.values_mut() {
            bucket.sort_by(|a, b| a.name.cmp(&b.name));
            bucket.dedup_by(|a, b| a.name == b.name);
        }
        Ok(ids)
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        let d = self.find_discovered(table)?;
        Ok(TableSpec::new(table.clone(), d.to_arrow_schema(), d.pk_columns.clone()))
    }
}

impl SplitEnumerator for PgCatalogSplitAdapter<'_> {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let step = target_rows.max(1);
        let parsed_cur: Option<PgSplitCursor> = match cursor {
            Some(c) => Some(
                serde_json::from_slice(&c.0)
                    .map_err(|e| ConnectorError::Protocol(format!("invalid PgSplitCursor: {e}")))?,
            ),
            None => None,
        };
        if matches!(parsed_cur, Some(PgSplitCursor::Exhausted)) {
            return Ok(None);
        }

        if spec.pk_columns.is_empty() {
            let payload = serde_json::to_vec(&PgSplitBound::default())
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&PgSplitCursor::Exhausted)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            return Ok(Some((
                SplitDesc { split_id: self.alloc_split_id(), payload },
                SplitCursor(next_cur),
            )));
        }

        let discovered = self.find_discovered(&spec.id)?;
        let pk_cols = resolve_pk_pg_columns(&discovered, &spec.pk_columns)?;
        let lower_tuple = match parsed_cur {
            Some(PgSplitCursor::AfterKeyTuple(v)) => Some(v),
            Some(PgSplitCursor::Exhausted) | None => None,
        };
        let probe_bound = PgSplitBound { lower_excl: lower_tuple.clone(), upper_incl: None };
        let where_sql = build_tuple_bound_where(&pk_cols, &probe_bound)?
            .map(|w| format!("WHERE {w}"))
            .unwrap_or_default();
        let select_pks = pk_cols
            .iter()
            .enumerate()
            .map(|(i, c)| format!("({})::text AS \"_qpk{i}\"", quote_ident_pg(&c.name)))
            .collect::<Vec<_>>()
            .join(", ");
        let order_pks = pk_cols
            .iter()
            .map(|c| quote_ident_pg(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        let fqn = format!("{}.{}", quote_ident_pg(&spec.id.namespace), quote_ident_pg(&spec.id.name));

        let sql = format!(
            "SELECT {select_pks} FROM {fqn} {where_sql} ORDER BY {order_pks} LIMIT 1 OFFSET {}",
            step - 1
        );
        let res = self.client.query_rows(&sql).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        if let Some(row) = res.rows.first() {
            let mut upper_tuple = Vec::with_capacity(pk_cols.len());
            for cell in row {
                let raw = cell
                    .as_ref()
                    .ok_or_else(|| ConnectorError::Protocol("NULL primary key cell in PG split".into()))?;
                upper_tuple.push(
                    std::str::from_utf8(raw)
                        .map_err(|e| ConnectorError::Protocol(e.to_string()))?
                        .to_string(),
                );
            }
            let bound = PgSplitBound {
                lower_excl: lower_tuple,
                upper_incl: Some(upper_tuple.clone()),
            };
            let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&PgSplitCursor::AfterKeyTuple(upper_tuple))
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            Ok(Some((
                SplitDesc { split_id: self.alloc_split_id(), payload },
                SplitCursor(next_cur),
            )))
        } else {
            let exists_sql = format!("SELECT 1 FROM {fqn} {where_sql} LIMIT 1");
            let has_tail = !self
                .client
                .query_rows(&exists_sql)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?
                .rows
                .is_empty();
            if !has_tail {
                return Ok(None);
            }
            let bound = PgSplitBound { lower_excl: lower_tuple, upper_incl: None };
            let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&PgSplitCursor::Exhausted)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            Ok(Some((
                SplitDesc { split_id: self.alloc_split_id(), payload },
                SplitCursor(next_cur),
            )))
        }
    }
}

impl SplitReader for PgCatalogSplitAdapter<'_> {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let discovered = self.find_discovered(&spec.id)?;
        let bound: PgSplitBound = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::Protocol(format!("invalid PgSplitBound payload: {e}")))?;
        let pk_cols = resolve_pk_pg_columns(&discovered, &spec.pk_columns)?;
        let where_clause = build_tuple_bound_where(&pk_cols, &bound)?;

        let raw_batches = fetch_table_deltaring_batches_offline(
            self.client,
            &discovered,
            where_clause.as_deref(),
            4096,
            self.pipeline_id,
            discovered.rel_oid,
            1,
            0,
        )
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;

        if !self.scatter_vnodes || spec.pk_columns.is_empty() {
            return Ok(Box::new(raw_batches.into_iter().map(Ok)));
        }
        let key_refs: Vec<&str> = spec.pk_columns.iter().map(String::as_str).collect();
        let mut scattered = Vec::with_capacity(raw_batches.len());
        for qb in raw_batches {
            let parts = scatter_batch_by_key_columns(qb, &key_refs, discovered.rel_oid)
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            scattered.extend(parts);
        }
        Ok(Box::new(scattered.into_iter().map(Ok)))
    }
}
