//! Thin `deltaring-connector` Trait Implementations for PostgreSQL (`PgCatalogSplitAdapter`).
//!
//! Enforces:
//! - Full composite primary-key tuple pagination (`(k1, k2) > (...) ORDER BY k1, k2`).
//! - Structured `PgSplitCursor` enum (`AfterKeyTuple` | `Exhausted`) — zero `"__EOF__"` in-band collisions.
//! - Structured `PgSplitBound` payload (zero raw SQL stored in `SplitDesc.payload`, preventing
//!   deserialization SQL injection) + monotonically increasing `split_id`.

use std::borrow::BorrowMut;
use std::collections::BTreeMap;

use deltaring_connector::{
    ConnectorError, NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::pg_wal::adapter_keyless::{
    build_tuple_bound_where, enumerate_keyless_split, extract_pg_pk_row, pin_pg_exported_snapshot,
    read_keyless_split_in_tx, resolve_pk_pg_columns,
};
use crate::pg_wal::catalog::{
    discover_database_tables_with_options, fetch_table_deltaring_batches_offline_with_tx,
    quote_pg_ident, DiscoveredPgTable,
};
use crate::pg_wal::copy_stream::{extract_single_bound, probe_single_pk_max, PgRangeCopyIter};
use crate::pg_wal::pg_fast_snapshot::{
    plan_pk_ranges_from_pg_stats, FastSnapshotRangeConfig, PgSnapshotRange, SnapshotRangeKind,
};
use crate::pg_wal::query_wire::PgQueryClient;
use crate::pg_wal::vnode_scatter::scatter_batch_by_key_columns;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgSplitCursor {
    AfterKeyTuple(Vec<String>),
    AfterTidBlock { next_block: u64, total_blocks: u64 },
    AfterTableOidCtid { tableoid: u32, ctid: String },
    AfterKeylessOffset(u64),
    ExhaustedAtKeyTuple(Vec<String>),
    Exhausted,
}

pub type PgTableOidCtid = (u32, String);
pub type PgTableOidCtidRange = (Option<PgTableOidCtid>, Option<PgTableOidCtid>);

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PgSplitBound {
    pub lower_excl: Option<Vec<String>>,
    pub upper_incl: Option<Vec<String>>,
    #[serde(default)]
    pub tid_range: Option<(u64, Option<u64>)>,
    #[serde(default)]
    pub tableoid_ctid_range: Option<PgTableOidCtidRange>,
    #[serde(default)]
    pub keyless_limit_offset: Option<(usize, u64)>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum SnapshotTxMode { None, KeylessAuto, ExportedPinned }

pub struct PgCatalogSplitAdapter<C: BorrowMut<PgQueryClient>> {
    client: C, expected_catalog: Option<String>, pipeline_id: u32, scatter_vnodes: bool,
    next_split_id: u64, snapshot_tx: SnapshotTxMode, fold_partitioned_tables: bool,
    fast_snap_cfg: FastSnapshotRangeConfig,
    cache_by_ns: BTreeMap<String, Vec<DiscoveredPgTable>>,
    planned_pk_ranges: BTreeMap<TableId, Vec<PgSnapshotRange>>,
}

impl<C: BorrowMut<PgQueryClient>> PgCatalogSplitAdapter<C> {
    pub fn new(client: C, pipeline_id: u32, scatter_vnodes: bool) -> Self {
        Self {
            client, expected_catalog: None, pipeline_id, scatter_vnodes,
            next_split_id: 0, snapshot_tx: SnapshotTxMode::None, fold_partitioned_tables: false,
            fast_snap_cfg: FastSnapshotRangeConfig {
                target_range_bytes: 12 * 1024 * 1024, batch_rows: 32_768, max_ranges: 512,
                ..FastSnapshotRangeConfig::default()
            },
            cache_by_ns: BTreeMap::new(), planned_pk_ranges: BTreeMap::new(),
        }
    }

    pub fn with_fold_partitioned_tables(mut self, fold: bool) -> Self { self.fold_partitioned_tables = fold; self }
    pub fn with_expected_catalog(mut self, catalog: impl Into<String>) -> Self { self.expected_catalog = Some(catalog.into()); self }
    pub fn with_use_string_view(mut self, use_sv: bool) -> Self { self.fast_snap_cfg.use_string_view = use_sv; self }
    pub fn set_use_string_view(&mut self, use_sv: bool) { self.fast_snap_cfg.use_string_view = use_sv; }
    pub fn invalidate_cache(&mut self) { self.cache_by_ns.clear(); self.planned_pk_ranges.clear(); }

    #[inline]
    fn has_open_snapshot_tx(&self) -> bool { self.snapshot_tx != SnapshotTxMode::None }

    fn ensure_snapshot_tx(&mut self) -> Result<(), ConnectorError> {
        if self.snapshot_tx == SnapshotTxMode::None {
            self.client.borrow_mut()
                .execute("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            self.snapshot_tx = SnapshotTxMode::KeylessAuto;
        }
        Ok(())
    }

    fn close_snapshot_tx_commit(&mut self, close_pinned: bool) -> Result<(), ConnectorError> {
        if self.snapshot_tx == SnapshotTxMode::KeylessAuto
            || (close_pinned && self.snapshot_tx == SnapshotTxMode::ExportedPinned)
        {
            self.snapshot_tx = SnapshotTxMode::None;
            let client = self.client.borrow_mut();
            if let Err(e) = client.execute("COMMIT;") {
                return Err(match client.execute("ROLLBACK;") {
                    Ok(()) => ConnectorError::Protocol(e.to_string()),
                    Err(rb) => ConnectorError::Protocol(format!("{e}; ROLLBACK failed: {rb}")),
                });
            }
        }
        Ok(())
    }

    fn rollback_snapshot_tx_on_err(&mut self, e: ConnectorError) -> ConnectorError {
        if self.has_open_snapshot_tx() {
            self.snapshot_tx = SnapshotTxMode::None;
            if let Err(rb) = self.client.borrow_mut().execute("ROLLBACK;") {
                return ConnectorError::Protocol(format!("{e}; ROLLBACK failed: {rb}"));
            }
        }
        e
    }

    fn alloc_split_id(&mut self) -> u64 { let id = self.next_split_id; self.next_split_id = id.saturating_add(1); id }

    fn try_next_planned_pk_split(
        &mut self,
        spec: &TableSpec,
        discovered: &DiscoveredPgTable,
        lower_tuple: Option<&[String]>,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if spec.pk_columns.len() != 1 { return Ok(None); }
        if lower_tuple.is_none() {
            match plan_pk_ranges_from_pg_stats(
                self.client.borrow_mut(), discovered,
                self.fast_snap_cfg.target_range_bytes, self.fast_snap_cfg.max_ranges,
            ) {
                Ok(ranges) if !ranges.is_empty() => { self.planned_pk_ranges.insert(spec.id.clone(), ranges); }
                _ => { self.planned_pk_ranges.remove(&spec.id); return Ok(None); }
            }
        }
        let target_lower = match lower_tuple {
            None => None,
            Some(v) if v.len() == 1 => Some(v[0].as_str()),
            _ => return Ok(None),
        };
        let matched = self.planned_pk_ranges.get(&spec.id).and_then(|ranges| {
            ranges.iter().find_map(|r| match &r.kind {
                SnapshotRangeKind::PkRange { lower_excl, upper_incl, .. }
                    if lower_excl.as_deref() == target_lower => Some((lower_excl.clone(), upper_incl.clone())),
                _ => None,
            })
        });
        let Some((lo, mut hi)) = matched else { return Ok(None); };
        let next_cur = match hi.clone() {
            Some(upper) => PgSplitCursor::AfterKeyTuple(vec![upper]),
            None => match probe_single_pk_max(self.client.borrow_mut(), &spec.id, &spec.pk_columns[0])? {
                Some(max_v) => { hi = Some(max_v.clone()); PgSplitCursor::ExhaustedAtKeyTuple(vec![max_v]) }
                None => lo.as_ref().map_or(PgSplitCursor::Exhausted, |p| PgSplitCursor::ExhaustedAtKeyTuple(vec![p.clone()])),
            },
        };
        let bound = PgSplitBound {
            lower_excl: lo.map(|s| vec![s]), upper_incl: hi.map(|s| vec![s]), ..Default::default()
        };
        let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let cur_bytes = serde_json::to_vec(&next_cur).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id: self.alloc_split_id(), payload }, SplitCursor(cur_bytes))))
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
            let list = discover_database_tables_with_options(
                self.client.borrow_mut(), Some(&ns_slice), self.fold_partitioned_tables,
            )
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

impl<C: BorrowMut<PgQueryClient>> SourceMetadata for PgCatalogSplitAdapter<C> {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: true, supports_exported_snapshot: true, emits_full_before_image: false, emits_unchanged_large_cols: false }
    }

    fn table_capabilities(&mut self, table: &TableId) -> Result<SourceCapabilities, ConnectorError> {
        let full = self.find_discovered(table)?.replica_identity == b'f';
        Ok(SourceCapabilities { supports_cdc: true, supports_exported_snapshot: true, emits_full_before_image: full, emits_unchanged_large_cols: full })
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        if let (Some(exp), Some(got)) = (&self.expected_catalog, &filter.catalog) {
            if exp != got { return Ok(Vec::new()); }
        }
        let refs: Option<Vec<&str>> = filter.namespaces.as_ref().map(|v| v.iter().map(String::as_str).collect());
        let list = discover_database_tables_with_options(
            self.client.borrow_mut(), refs.as_deref(), self.fold_partitioned_tables,
        )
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

impl<C: BorrowMut<PgQueryClient>> SplitEnumerator for PgCatalogSplitAdapter<C> {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let step = target_rows.max(1);
        let parsed_cur: Option<PgSplitCursor> = match cursor {
            Some(c) => Some(serde_json::from_slice(&c.0)
                .map_err(|e| ConnectorError::Protocol(format!("invalid PgSplitCursor: {e}")))?),
            None => None,
        };
        if matches!(parsed_cur, Some(PgSplitCursor::Exhausted | PgSplitCursor::ExhaustedAtKeyTuple(_))) {
            self.close_snapshot_tx_commit(false)?;
            return Ok(None);
        }

        let discovered = self.find_discovered(&spec.id)?;
        if spec.pk_columns.is_empty() {
            self.ensure_snapshot_tx()?;
            let sid = self.alloc_split_id();
            return match enumerate_keyless_split(self.client.borrow_mut(), &discovered, spec, parsed_cur, step, sid) {
                Ok(None) => { self.close_snapshot_tx_commit(false)?; Ok(None) }
                Ok(some_split) => Ok(some_split),
                Err(e) => Err(self.rollback_snapshot_tx_on_err(e)),
            };
        }

        let lower_tuple = match parsed_cur { Some(PgSplitCursor::AfterKeyTuple(v)) => Some(v), _ => None };
        if let Some(p) = self.try_next_planned_pk_split(spec, &discovered, lower_tuple.as_deref()).map_err(|e| self.rollback_snapshot_tx_on_err(e))? {
            return Ok(Some(p));
        }

        let pk_cols = resolve_pk_pg_columns(&discovered, &spec.pk_columns)?;
        let probe_bound = PgSplitBound { lower_excl: lower_tuple.clone(), ..Default::default() };
        let where_sql = build_tuple_bound_where(&pk_cols, &probe_bound)?.map(|w| format!("WHERE {w}")).unwrap_or_default();
        let select_pks = pk_cols.iter().enumerate()
            .map(|(i, c)| format!("({})::text AS \"_qpk{i}\"", quote_pg_ident(&c.name))).collect::<Vec<_>>().join(", ");
        let order_pks = pk_cols.iter().map(|c| quote_pg_ident(&c.name)).collect::<Vec<_>>().join(", ");
        let fqn = format!("{}.{}", quote_pg_ident(&spec.id.namespace), quote_pg_ident(&spec.id.name));

        let sql = format!("SELECT {select_pks} FROM {fqn} {where_sql} ORDER BY {order_pks} LIMIT 1 OFFSET {}", step - 1);
        let res = self.client.borrow_mut().query_rows(&sql).map_err(|e| ConnectorError::Protocol(e.to_string()));
        let res = match res { Ok(r) => r, Err(e) => return Err(self.rollback_snapshot_tx_on_err(e)) };
        if let Some(row) = res.rows.first() {
            let upper_tuple = extract_pg_pk_row(row)?;
            let bound = PgSplitBound { lower_excl: lower_tuple, upper_incl: Some(upper_tuple.clone()), ..Default::default() };
            let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&PgSplitCursor::AfterKeyTuple(upper_tuple))
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            Ok(Some((SplitDesc { split_id: self.alloc_split_id(), payload }, SplitCursor(next_cur))))
        } else {
            let order_desc = pk_cols.iter().map(|c| format!("{} DESC", quote_pg_ident(&c.name))).collect::<Vec<_>>().join(", ");
            let tail_sql = format!("SELECT {select_pks} FROM {fqn} {where_sql} ORDER BY {order_desc} LIMIT 1");
            let tail_res = self.client.borrow_mut().query_rows(&tail_sql).map_err(|e| ConnectorError::Protocol(e.to_string()));
            let tail_res = match tail_res { Ok(r) => r, Err(e) => return Err(self.rollback_snapshot_tx_on_err(e)) };
            let Some(tail_row) = tail_res.rows.first() else {
                self.close_snapshot_tx_commit(false)?;
                return Ok(None);
            };
            let tail_pk = extract_pg_pk_row(tail_row)?;
            let bound = PgSplitBound { lower_excl: lower_tuple, upper_incl: Some(tail_pk.clone()), ..Default::default() };
            let payload = serde_json::to_vec(&bound).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next_cur = serde_json::to_vec(&PgSplitCursor::ExhaustedAtKeyTuple(tail_pk))
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            Ok(Some((SplitDesc { split_id: self.alloc_split_id(), payload }, SplitCursor(next_cur))))
        }
    }

    fn extract_incremental_resume_cursor(&self, cursor: &SplitCursor) -> Option<OpaqueCursor> {
        match serde_json::from_slice::<PgSplitCursor>(&cursor.0).ok()? {
            PgSplitCursor::AfterKeyTuple(_) => Some(OpaqueCursor::opaque_token(cursor.0.clone())),
            PgSplitCursor::ExhaustedAtKeyTuple(pk) => {
                serde_json::to_vec(&PgSplitCursor::AfterKeyTuple(pk)).ok().map(OpaqueCursor::opaque_token)
            }
            _ => None,
        }
    }
}

impl<C: BorrowMut<PgQueryClient>> SplitReader for PgCatalogSplitAdapter<C> {
    fn pin_exported_snapshot(&mut self, snapshot_id: &str) -> Result<(), ConnectorError> {
        if self.has_open_snapshot_tx() { self.close_snapshot_tx_commit(true)?; }
        pin_pg_exported_snapshot(self.client.borrow_mut(), snapshot_id)?;
        self.snapshot_tx = SnapshotTxMode::ExportedPinned;
        Ok(())
    }

    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let discovered = self.find_discovered(&spec.id)?;
        let bound: PgSplitBound = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::Protocol(format!("invalid PgSplitBound payload: {e}")))?;

        if !spec.pk_columns.is_empty() && !self.has_open_snapshot_tx() && spec.pk_columns.len() == 1 {
            let pk_cols = resolve_pk_pg_columns(&discovered, &spec.pk_columns)?;
            let range = PgSnapshotRange {
                range_id: split.split_id,
                kind: SnapshotRangeKind::PkRange {
                    pk_col: pk_cols[0].name.clone(), pk_type_oid: pk_cols[0].type_oid,
                    lower_excl: extract_single_bound(&bound.lower_excl)?, upper_incl: extract_single_bound(&bound.upper_incl)?,
                },
                estimated_rows: 0,
            };
            let scatter = self.scatter_vnodes.then(|| spec.pk_columns.clone());
            return Ok(Box::new(PgRangeCopyIter::start(
                self.client.borrow_mut(), &discovered, &range, &self.fast_snap_cfg,
                self.pipeline_id, discovered.rel_oid, 1, 0, scatter,
            )?));
        }

        let raw_batches = if spec.pk_columns.is_empty() {
            self.ensure_snapshot_tx()?;
            match read_keyless_split_in_tx(self.client.borrow_mut(), &discovered, &bound, self.pipeline_id) {
                Ok(bs) => bs,
                Err(e) => return Err(self.rollback_snapshot_tx_on_err(e)),
            }
        } else {
            let pk_cols = resolve_pk_pg_columns(&discovered, &spec.pk_columns)?;
            let where_clause = build_tuple_bound_where(&pk_cols, &bound)?;
            let in_open_tx = self.has_open_snapshot_tx();
            match fetch_table_deltaring_batches_offline_with_tx(
                self.client.borrow_mut(), &discovered, where_clause.as_deref(),
                4096, self.pipeline_id, discovered.rel_oid, 1, 0, in_open_tx,
            ) {
                Ok(bs) => bs,
                Err(e) => {
                    let err = ConnectorError::Protocol(e.to_string());
                    return Err(if in_open_tx { self.rollback_snapshot_tx_on_err(err) } else { err });
                }
            }
        };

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
    fn set_prefer_standard_arrow_wire(&mut self, prefer: bool) { self.set_use_string_view(!prefer); }
}

impl<C: BorrowMut<PgQueryClient>> Drop for PgCatalogSplitAdapter<C> {
    fn drop(&mut self) {
        if self.has_open_snapshot_tx() {
            self.snapshot_tx = SnapshotTxMode::None;
            let _ = self.client.borrow_mut().execute("ROLLBACK;");
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;

    use arrow_array::Int64Array;

    use super::*;
    use crate::pg_wal::client::PgReplicationClientConfig;
    use crate::pg_wal::pgoutput::PgColumn;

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
    fn fast_snapshot_wiring_plans_zero_scan_pk_ranges_and_reads_via_short_tx_copy() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);

            // 1) plan_pk_ranges_from_pg_stats: pg_relation_size (41 MiB -> 4 ranges at 12 MiB target) + reltuples
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert!(std::str::from_utf8(&q).unwrap().contains("pg_relation_size"));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"42991616"), Some(b"400000")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            // 2) plan_pk_ranges_from_pg_stats: pg_stats histogram_bounds
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert!(std::str::from_utf8(&q).unwrap().contains("pg_catalog.pg_stats"));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"{100,200,300,400}")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            // 2b) Final planned range probes O(1) index tail PK for ExhaustedAtKeyTuple incremental resume
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            let qs = std::str::from_utf8(&q).unwrap();
            assert!(qs.contains("AS \"_dr_pk_max\"") && qs.contains("ORDER BY \"public\".") && qs.contains(".\"id\" DESC LIMIT 1"), "unexpected probe_single_pk_max SQL: {qs}");
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"450")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"I");

            // 3) read_split on split 0: streaming short-tx COPY (no ORDER BY LIMIT/OFFSET!)
            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert_eq!(q, b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY\0");
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            let copy_sql = std::str::from_utf8(&q).unwrap();
            assert!(copy_sql.starts_with("COPY (SELECT \"id\" FROM \"public\".\"orders\" WHERE \"id\" <= '200'::pg_catalog.int8) TO STDOUT (FORMAT text)"));
            write_frame(&mut s, b'H', &[0, 0, 1, 0, 0]);
            write_frame(&mut s, b'd', b"10\n20\n\\.\n");
            write_frame(&mut s, b'c', &[]);
            write_frame(&mut s, b'C', b"COPY 2\0");
            write_frame(&mut s, b'Z', b"T");

            let (t, q) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            assert_eq!(q, b"COMMIT\0");
            write_frame(&mut s, b'C', b"COMMIT\0");
            write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 7, false);
            assert!(adapter.fast_snap_cfg.use_string_view);
            adapter = adapter.with_use_string_view(false);
            assert!(!adapter.fast_snap_cfg.use_string_view);
            adapter.set_use_string_view(true);
            assert!(adapter.fast_snap_cfg.use_string_view);
            assert_eq!(adapter.fast_snap_cfg.target_range_bytes, 12 * 1024 * 1024);
            assert_eq!(adapter.fast_snap_cfg.batch_rows, 32_768);
            assert_eq!(adapter.fast_snap_cfg.max_ranges, 512);
            adapter.fast_snap_cfg.force_text = true;
            let tbl = DiscoveredPgTable {
                rel_oid: 16384,
                namespace: "public".into(),
                name: "orders".into(),
                relkind: b'r',
                replica_identity: b'd',
                columns: vec![PgColumn { flags: 0, name: "id".into(), type_oid: 20, atttypmod: -1 }],
                pk_columns: vec!["id".into()],
            };
            adapter.cache_by_ns.insert("public".into(), vec![tbl.clone()]);
            let spec = TableSpec::new(TableId::new("public", "orders"), tbl.to_arrow_schema(), vec!["id".into()]);

            // Enumerate all 4 zero-scan splits and preserve ExhaustedAtKeyTuple for incremental resume!
            let mut splits = Vec::new();
            let mut cur = None;
            while let Some((split, next_cur)) = adapter.next_split(&spec, cur.as_ref(), 4096).unwrap() {
                splits.push(split);
                cur = Some(next_cur);
            }
            assert_eq!(splits.len(), 4);
            let final_cur = cur.as_ref().unwrap();
            let resume = adapter.extract_incremental_resume_cursor(final_cur).expect("must preserve incremental resume cursor");
            assert_eq!(
                serde_json::from_slice::<PgSplitCursor>(resume.raw_bytes()).unwrap(),
                PgSplitCursor::AfterKeyTuple(vec!["450".into()])
            );

            // Read split 0 via streaming short-tx COPY.
            let batches: Vec<DeltaBatch> = adapter.read_split(&spec, &splits[0]).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(batches.len(), 1);
            let ids = batches[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            assert_eq!(ids.values(), &[10, 20]);
        }

        client.close().unwrap();
        srv.join().unwrap();
    }

    fn encode_row_desc(cols: &[(&str, u32, i32)]) -> Vec<u8> {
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
        td
    }

    #[test]
    fn exported_snapshot_on_keyed_table_preserves_pinned_tx_across_multiple_tables_and_splits() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);
            // 1) pin_exported_snapshot -> BEGIN ... + SET TRANSACTION SNAPSHOT
            let (_, q_beg) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_beg).unwrap().contains("REPEATABLE READ"));
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let (_, q_snap) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_snap).unwrap().contains("SET TRANSACTION SNAPSHOT '00000003-00000001-1'"));
            write_frame(&mut s, b'C', b"SET\0");
            write_frame(&mut s, b'Z', b"T");

            // 2) Table 1 Split 0 & Split 1 reads MUST NOT emit BEGIN or COMMIT!
            for expected_val in [b"10".as_slice(), b"20".as_slice()] {
                let (t, q) = read_frontend_frame(&mut s);
                assert_eq!(t, b'Q');
                let sql = std::str::from_utf8(&q).unwrap();
                assert!(sql.starts_with("SELECT \"id\" FROM \"public\".\"orders\""), "unexpected nested tx stmt: {sql}");
                write_frame(&mut s, b'T', &encode_row_desc(&[("id", 20, -1)]));
                write_frame(&mut s, b'D', &encode_data_row(&[Some(expected_val)]));
                write_frame(&mut s, b'C', b"SELECT 1\0");
                write_frame(&mut s, b'Z', b"T");
            }

            // 3) Table 1 Exhausted cursor MUST NOT emit COMMIT; Table 2 reads in SAME pinned snapshot tx!
            let (t, q_t2) = read_frontend_frame(&mut s);
            assert_eq!(t, b'Q');
            let sql_t2 = std::str::from_utf8(&q_t2).unwrap();
            assert!(sql_t2.starts_with("SELECT \"id\" FROM \"public\".\"items\""), "Table 2 must run in pinned tx without COMMIT/BEGIN: {sql_t2}");
            write_frame(&mut s, b'T', &encode_row_desc(&[("id", 20, -1)]));
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"99")]));
            write_frame(&mut s, b'C', b"SELECT 1\0");
            write_frame(&mut s, b'Z', b"T");

            // 4) Drop closes pinned read-only snapshot tx via ROLLBACK
            let (_, q_rb) = read_frontend_frame(&mut s);
            assert_eq!(q_rb, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0");
            write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 7, false);
            assert!(adapter.fast_snap_cfg.use_string_view);
            adapter = adapter.with_use_string_view(false);
            assert!(!adapter.fast_snap_cfg.use_string_view);
            adapter.set_use_string_view(true);
            assert!(adapter.fast_snap_cfg.use_string_view);
            let tbl1 = DiscoveredPgTable {
                rel_oid: 16384, namespace: "public".into(), name: "orders".into(),
                relkind: b'r', replica_identity: b'd',
                columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
                pk_columns: vec!["id".into()],
            };
            let tbl2 = DiscoveredPgTable {
                rel_oid: 16385, namespace: "public".into(), name: "items".into(),
                relkind: b'r', replica_identity: b'd',
                columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
                pk_columns: vec!["id".into()],
            };
            adapter.cache_by_ns.insert("public".into(), vec![tbl1.clone(), tbl2.clone()]);
            let spec1 = TableSpec::new(TableId::new("public", "orders"), tbl1.to_arrow_schema(), vec!["id".into()]);
            let spec2 = TableSpec::new(TableId::new("public", "items"), tbl2.to_arrow_schema(), vec!["id".into()]);

            adapter.pin_exported_snapshot("00000003-00000001-1").unwrap();
            let s0 = SplitDesc { split_id: 0, payload: serde_json::to_vec(&PgSplitBound { upper_incl: Some(vec!["10".into()]), ..Default::default() }).unwrap() };
            let s1 = SplitDesc { split_id: 1, payload: serde_json::to_vec(&PgSplitBound { lower_excl: Some(vec!["10".into()]), upper_incl: Some(vec!["20".into()]), ..Default::default() }).unwrap() };

            let b0: Vec<_> = adapter.read_split(&spec1, &s0).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(b0[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 10);
            let b1: Vec<_> = adapter.read_split(&spec1, &s1).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(b1[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 20);
            let done_cur = SplitCursor(serde_json::to_vec(&PgSplitCursor::Exhausted).unwrap());
            assert!(adapter.next_split(&spec1, Some(&done_cur), 100).unwrap().is_none());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::ExportedPinned, "ExportedPinned must stay open after Table 1 exhaustion");

            let s2 = SplitDesc { split_id: 2, payload: serde_json::to_vec(&PgSplitBound { upper_incl: Some(vec!["99".into()]), ..Default::default() }).unwrap() };
            let b2: Vec<_> = adapter.read_split(&spec2, &s2).unwrap().collect::<Result<_, _>>().unwrap();
            assert_eq!(b2[0].payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().value(0), 99);
            assert!(adapter.next_split(&spec2, Some(&done_cur), 100).unwrap().is_none());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::ExportedPinned);
        }
        client.close().unwrap();
        srv.join().unwrap();
    }

    #[test]
    fn keyless_auto_snapshot_tx_still_commits_on_exhaustion() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);
            let (_, q_beg) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_beg).unwrap().contains("REPEATABLE READ"));
            write_frame(&mut s, b'C', b"BEGIN\0");
            write_frame(&mut s, b'Z', b"T");
            let (_, q_com) = read_frontend_frame(&mut s);
            assert_eq!(q_com, b"COMMIT;\0");
            write_frame(&mut s, b'C', b"COMMIT\0");
            write_frame(&mut s, b'Z', b"I");
            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });
        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 7, false);
            assert!(adapter.fast_snap_cfg.use_string_view);
            adapter = adapter.with_use_string_view(false);
            assert!(!adapter.fast_snap_cfg.use_string_view);
            adapter.set_use_string_view(true);
            assert!(adapter.fast_snap_cfg.use_string_view);
            let tbl = DiscoveredPgTable {
                rel_oid: 16390, namespace: "public".into(), name: "logs".into(),
                relkind: b'r', replica_identity: b'n',
                columns: vec![PgColumn { flags: 0, name: "msg".into(), type_oid: 25, atttypmod: -1 }],
                pk_columns: Vec::new(),
            };
            adapter.cache_by_ns.insert("public".into(), vec![tbl.clone()]);
            let spec = TableSpec::new(TableId::new("public", "logs"), tbl.to_arrow_schema(), Vec::new());
            adapter.ensure_snapshot_tx().unwrap();
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::KeylessAuto);
            let done_cur = SplitCursor(serde_json::to_vec(&PgSplitCursor::Exhausted).unwrap());
            assert!(adapter.next_split(&spec, Some(&done_cur), 100).unwrap().is_none());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::None);
        }
        client.close().unwrap();
        srv.join().unwrap();
    }

    fn write_pg_err(s: &mut TcpStream, code: &str, msg: &str, tx_status: u8) {
        let mut body = Vec::new();
        body.push(b'S'); body.extend_from_slice(b"ERROR\0");
        body.push(b'C'); body.extend_from_slice(code.as_bytes()); body.push(0);
        body.push(b'M'); body.extend_from_slice(msg.as_bytes()); body.push(0);
        body.push(0);
        write_frame(s, b'E', &body);
        write_frame(s, b'Z', &[tx_status]);
    }

    #[test]
    fn exported_pinned_survives_pg_stats_size_sql_error_and_rolls_back_on_keyed_split_error() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let srv = thread::spawn(move || {
            let mut s = accept_pg_startup(&listener);

            // 1) Pin exported snapshot #1 -> ExportedPinned ('T')
            let (_, q_beg) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_beg).unwrap().contains("REPEATABLE READ"));
            write_frame(&mut s, b'C', b"BEGIN\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_snap) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_snap).unwrap().contains("SET TRANSACTION SNAPSHOT"));
            write_frame(&mut s, b'C', b"SET\0"); write_frame(&mut s, b'Z', b"T");

            // 2) Single-PK table: plan_pk_ranges_from_pg_stats runs pg_relation_size inside SAVEPOINT,
            //    receives 42501 permission denied -> rolls back SAVEPOINT -> tx stays 'T'!
            let (_, q_sp) = read_frontend_frame(&mut s);
            assert_eq!(q_sp, b"SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"SAVEPOINT\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_sz) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_sz).unwrap().contains("pg_relation_size"));
            write_pg_err(&mut s, "42501", "permission denied for function pg_relation_size", b'E');
            let (_, q_rb_sp) = read_frontend_frame(&mut s);
            assert_eq!(q_rb_sp, b"ROLLBACK TO SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_rel_sp) = read_frontend_frame(&mut s);
            assert_eq!(q_rel_sp, b"RELEASE SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"RELEASE\0"); write_frame(&mut s, b'Z', b"T");
            // probe_single_pk_max runs via query_rows_soft (SAVEPOINT -> SELECT -> RELEASE) on healthy 'T' tx!
            let (_, q_sp_m1) = read_frontend_frame(&mut s);
            assert_eq!(q_sp_m1, b"SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"SAVEPOINT\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_max) = read_frontend_frame(&mut s);
            let qs = std::str::from_utf8(&q_max).unwrap();
            assert!(qs.contains("AS \"_dr_pk_max\"") && qs.contains("ORDER BY \"public\".") && qs.contains(".\"id\" DESC LIMIT 1"), "unexpected probe_single_pk_max SQL: {qs}");
            write_frame(&mut s, b'D', &encode_data_row(&[Some(b"42")]));
            write_frame(&mut s, b'C', b"SELECT 1\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_rel_m1) = read_frontend_frame(&mut s);
            assert_eq!(q_rel_m1, b"RELEASE SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"RELEASE\0"); write_frame(&mut s, b'Z', b"T");

            // 3) Partitioned table (relkind='p'): pg_inherits inside SAVEPOINT returns 42P01 -> tx stays 'T'!
            let (_, q_sp2) = read_frontend_frame(&mut s);
            assert_eq!(q_sp2, b"SAVEPOINT _dr_soft_probe\0");
            write_frame(&mut s, b'C', b"SAVEPOINT\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_inh) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_inh).unwrap().contains("pg_catalog.pg_inherits"));
            write_pg_err(&mut s, "42P01", "relation disappeared", b'E');
            let (_, _) = read_frontend_frame(&mut s); // ROLLBACK TO SAVEPOINT
            write_frame(&mut s, b'C', b"ROLLBACK\0"); write_frame(&mut s, b'Z', b"T");
            let (_, _) = read_frontend_frame(&mut s); // RELEASE SAVEPOINT
            write_frame(&mut s, b'C', b"RELEASE\0"); write_frame(&mut s, b'Z', b"T");
            // probe_single_pk_max SAVEPOINT itself fails (error in try_next_planned_pk_split at line 270)
            // -> adapter MUST emit ROLLBACK; and reset tx_status='I'!
            let (_, q_sp_fail) = read_frontend_frame(&mut s);
            assert_eq!(q_sp_fail, b"SAVEPOINT _dr_soft_probe\0");
            write_pg_err(&mut s, "57014", "statement timeout on savepoint", b'E');
            let (_, q_rb1) = read_frontend_frame(&mut s);
            assert_eq!(q_rb1, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0"); write_frame(&mut s, b'Z', b"I");

            // 4) Pin exported snapshot #2 + composite-PK keyed next_split error at line 283 -> MUST ROLLBACK;!
            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'C', b"BEGIN\0"); write_frame(&mut s, b'Z', b"T");
            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'C', b"SET\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_comp) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_comp).unwrap().contains("LIMIT 1 OFFSET"));
            write_pg_err(&mut s, "42501", "permission denied for composite table", b'E');
            let (_, q_rb2) = read_frontend_frame(&mut s);
            assert_eq!(q_rb2, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0"); write_frame(&mut s, b'Z', b"I");

            // 5) Pin exported snapshot #3 + composite-PK tail query error at line 294 -> MUST ROLLBACK;!
            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'C', b"BEGIN\0"); write_frame(&mut s, b'Z', b"T");
            let (_, _) = read_frontend_frame(&mut s);
            write_frame(&mut s, b'C', b"SET\0"); write_frame(&mut s, b'Z', b"T");
            let (_, _) = read_frontend_frame(&mut s); // LIMIT 1 OFFSET returns 0 rows
            write_frame(&mut s, b'C', b"SELECT 0\0"); write_frame(&mut s, b'Z', b"T");
            let (_, q_tail) = read_frontend_frame(&mut s);
            assert!(std::str::from_utf8(&q_tail).unwrap().contains("DESC LIMIT 1"));
            write_pg_err(&mut s, "57014", "canceling statement due to statement timeout", b'E');
            let (_, q_rb3) = read_frontend_frame(&mut s);
            assert_eq!(q_rb3, b"ROLLBACK;\0");
            write_frame(&mut s, b'C', b"ROLLBACK\0"); write_frame(&mut s, b'Z', b"I");

            let (x, _) = read_frontend_frame(&mut s);
            assert_eq!(x, b'X');
        });

        let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pguser", "testdb");
        let mut client = PgQueryClient::connect(&cfg).unwrap();
        {
            let mut adapter = PgCatalogSplitAdapter::new(&mut client, 7, false);
            assert!(adapter.fast_snap_cfg.use_string_view);
            adapter = adapter.with_use_string_view(false);
            assert!(!adapter.fast_snap_cfg.use_string_view);
            adapter.set_use_string_view(true);
            assert!(adapter.fast_snap_cfg.use_string_view);
            let tbl_single = DiscoveredPgTable {
                rel_oid: 16400, namespace: "public".into(), name: "orders".into(),
                relkind: b'r', replica_identity: b'd',
                columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
                pk_columns: vec!["id".into()],
            };
            let tbl_part = DiscoveredPgTable {
                rel_oid: 16401, namespace: "public".into(), name: "parts".into(),
                relkind: b'p', replica_identity: b'd',
                columns: vec![PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 }],
                pk_columns: vec!["id".into()],
            };
            let tbl_comp = DiscoveredPgTable {
                rel_oid: 16402, namespace: "public".into(), name: "comp".into(),
                relkind: b'r', replica_identity: b'd',
                columns: vec![
                    PgColumn { flags: 1, name: "k1".into(), type_oid: 20, atttypmod: -1 },
                    PgColumn { flags: 1, name: "k2".into(), type_oid: 20, atttypmod: -1 },
                ],
                pk_columns: vec!["k1".into(), "k2".into()],
            };
            adapter.cache_by_ns.insert("public".into(), vec![tbl_single.clone(), tbl_part.clone(), tbl_comp.clone()]);
            let spec_s = TableSpec::new(TableId::new("public", "orders"), tbl_single.to_arrow_schema(), vec!["id".into()]);
            let spec_p = TableSpec::new(TableId::new("public", "parts"), tbl_part.to_arrow_schema(), vec!["id".into()]);
            let spec_c = TableSpec::new(TableId::new("public", "comp"), tbl_comp.to_arrow_schema(), vec!["k1".into(), "k2".into()]);

            adapter.pin_exported_snapshot("00000003-00000001-1").unwrap();
            assert!(adapter.next_split(&spec_s, None, 100).unwrap().is_some());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::ExportedPinned, "soft pg_relation_size error must keep ExportedPinned healthy");

            assert!(adapter.next_split(&spec_p, None, 100).is_err());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::None, "keyed probe_single_pk_max error must roll back ExportedPinned");

            adapter.pin_exported_snapshot("00000003-00000001-2").unwrap();
            assert!(adapter.next_split(&spec_c, None, 100).is_err());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::None, "composite keyed OFFSET error must roll back ExportedPinned");

            adapter.pin_exported_snapshot("00000003-00000001-3").unwrap();
            assert!(adapter.next_split(&spec_c, None, 100).is_err());
            assert_eq!(adapter.snapshot_tx, SnapshotTxMode::None, "composite keyed tail error must roll back ExportedPinned");
        }
        assert_eq!(client.tx_status(), b'I');
        client.close().unwrap();
        srv.join().unwrap();
    }
}
