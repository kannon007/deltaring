//! Native Pure Safe-Rust ClickHouse Cursor-Split Batch Source (`clickhouse::source`).
//!
//! Implements [`SourceMetadata`], [`SplitEnumerator`], and [`SplitReader`] using O(1) `MIN/MAX`
//! numeric PK range planning (with automatic keyset boundary fallback for composite/non-numeric
//! PKs) and true single-query streaming `FORMAT ArrowStream` reads with zero `LIMIT/OFFSET`
//! amplification, optional `FINAL` collapsing/dedup reads, and `read_rows_by_pks` point-lookups.

use arrow_array::RecordBatch;
use arrow_schema::DataType;
use deltaring_connector::{
    ConnectorError, NamespaceFilter, OpaqueCursor, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};

use crate::clickhouse::ddl::{
    inspect_clickhouse_table, quote_ch_ident, table_info_to_spec, validate_ch_ident,
    ClickHouseTableInfo,
};
use crate::clickhouse::fast_snapshot::{
    step_planned_numeric_split, ChCursorState, ChSplitPayload, PlannedRangeCache, PlannedSplitStep,
};
use crate::clickhouse::source_sql::{
    arrow_pk_cell_sql_literal, format_pk_cmp, format_tsv_bytes_sql_literal,
};
use crate::clickhouse::{ClickHouseArrowStreamIter, ClickHouseHttpClient};
use crate::error::LakehouseError;

const CH_MAX_IN_CHUNK_ROWS: usize = 16_384;
const CH_MAX_IN_QUERY_BYTES: usize = 128 * 1024;

/// Pure Safe-Rust ClickHouse batch source compatible with `deltaring run` and C1 `reconcile`.
pub struct ClickHouseSource {
    client: ClickHouseHttpClient,
    pipeline_id: u32,
    use_final: bool,
    hidden_cols: Vec<String>,
    is_deleted_filter_col: Option<String>,
    sign_positive_filter_col: Option<String>,
    batch_size: usize,
    cached_info: Option<ClickHouseTableInfo>,
    planned_ranges: Option<PlannedRangeCache>,
}

impl ClickHouseSource {
    pub fn new(client: ClickHouseHttpClient, pipeline_id: u32) -> Self {
        Self {
            client, pipeline_id, use_final: false, hidden_cols: Vec::new(),
            is_deleted_filter_col: None, sign_positive_filter_col: None,
            batch_size: 65_536, cached_info: None, planned_ranges: None,
        }
    }

    pub fn with_use_final(mut self, enabled: bool) -> Self { self.use_final = enabled; self }
    pub fn with_batch_size(mut self, bs: usize) -> Self { self.batch_size = bs.max(1); self }
    pub fn batch_size(&self) -> usize { self.batch_size }
    pub fn with_hidden_internal_cols(mut self, cols: Vec<String>, is_deleted_col: Option<String>) -> Self {
        self.hidden_cols = cols;
        self.is_deleted_filter_col = is_deleted_col;
        self
    }
    pub fn with_sign_positive_filter_col(mut self, sign_col: Option<String>) -> Self {
        self.sign_positive_filter_col = sign_col;
        self
    }

    fn load_info(&mut self, table: &TableId) -> Result<ClickHouseTableInfo, LakehouseError> {
        validate_ch_ident(&table.namespace)?;
        validate_ch_ident(&table.name)?;
        if let Some(ref info) = self.cached_info {
            if &info.table_id == table {
                return Ok(info.clone());
            }
        }
        let hidden_refs: Vec<&str> = self.hidden_cols.iter().map(String::as_str).collect();
        let info = inspect_clickhouse_table(&mut self.client, &table.namespace, &table.name, &hidden_refs)?
            .ok_or_else(|| LakehouseError::InvalidInput(format!("ClickHouse table '{table}' not found")))?;
        self.cached_info = Some(info.clone());
        Ok(info)
    }

    fn select_from_clause(&self, table: &TableId, engine: &str) -> Result<String, LakehouseError> {
        let base = format!("{}.{}", quote_ch_ident(&table.namespace)?, quote_ch_ident(&table.name)?);
        let auto_final = self.use_final
            || engine.contains("CollapsingMergeTree")
            || engine.contains("ReplacingMergeTree");
        Ok(if auto_final { format!("{base} FINAL") } else { base })
    }

    fn base_where_pred(&self) -> Result<Option<String>, LakehouseError> {
        Ok(match (&self.is_deleted_filter_col, &self.sign_positive_filter_col) {
            (Some(d), Some(s)) => Some(format!("{} = 0 AND {} > 0", quote_ch_ident(d)?, quote_ch_ident(s)?)),
            (Some(d), None) => Some(format!("{} = 0", quote_ch_ident(d)?)),
            (None, Some(s)) => Some(format!("{} > 0", quote_ch_ident(s)?)),
            (None, None) => None,
        })
    }
}

impl SourceMetadata for ClickHouseSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities {
            supports_cdc: false,
            supports_exported_snapshot: false,
            emits_full_before_image: false,
            emits_unchanged_large_cols: true,
        }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        let db = self.client.database().to_string();
        let rows = self.client.query_tsv(&format!(
            "SELECT database, name FROM system.tables WHERE database = {} AND NOT is_temporary ORDER BY name",
            crate::clickhouse::source_sql::escape_ch_string(&db)
        ))?;
        let mut out = Vec::new();
        for r in rows {
            if let (Some(d), Some(n)) = (r.first(), r.get(1)) {
                if let Some(ref ns_list) = filter.namespaces {
                    if !ns_list.iter().any(|x| x == d) { continue; }
                }
                out.push(TableId::new(d, n));
            }
        }
        Ok(out)
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        let info = self.load_info(table)?;
        Ok(table_info_to_spec(&info))
    }
}

impl SplitEnumerator for ClickHouseSource {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        target_rows: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let prev_state: Option<ChCursorState> = match cursor {
            None => None,
            Some(c) => Some(serde_json::from_slice(&c.0).map_err(|e| ConnectorError::Protocol(e.to_string()))?),
        };
        if prev_state.as_ref().is_some_and(|s| s.exhausted) {
            return Ok(None);
        }
        let info = self.load_info(&spec.id)?;
        let pks = if !spec.pk_columns.is_empty() {
            spec.pk_columns.clone()
        } else {
            info.pk_columns.clone()
        };
        if pks.is_empty() {
            let payload = serde_json::to_vec(&ChSplitPayload { low_excl: None, high_incl: None, full_scan: true })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            let next = serde_json::to_vec(&ChCursorState { last_pk: Vec::new(), exhausted: true })
                .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
            return Ok(Some((SplitDesc { split_id: 0, payload }, SplitCursor(next))));
        }

        let pk_types: Vec<DataType> = pks
            .iter()
            .map(|k| spec.schema.field_with_name(k).map(|f| f.data_type().clone()))
            .collect::<Result<_, _>>()
            .map_err(|e| ConnectorError::InvalidInput(format!("ClickHouse PK column missing: {e}")))?;

        let from = self.select_from_clause(&spec.id, &info.engine)?;
        let base_where = self.base_where_pred()?;
        match step_planned_numeric_split(
            &mut self.client,
            &mut self.planned_ranges,
            spec,
            &from,
            base_where.as_deref(),
            &pks,
            &pk_types,
            prev_state.as_ref(),
            target_rows,
        )? {
            PlannedSplitStep::Split(desc, next) => return Ok(Some((desc, next))),
            PlannedSplitStep::Empty => return Ok(None),
            PlannedSplitStep::Fallback => {}
        }

        let pk_quoted: Vec<String> = pks
            .iter()
            .map(|k| quote_ch_ident(k.as_str()))
            .collect::<Result<_, _>>()?;
        let pk_sel = pk_quoted.join(", ");
        let pk_desc = pk_quoted.iter().map(|q| format!("{q} DESC")).collect::<Vec<_>>().join(", ");
        let mut preds = Vec::new();
        if let Some(ref bp) = base_where { preds.push(bp.clone()); }
        let low_excl = prev_state.as_ref().map(|s| s.last_pk.clone());
        if let Some(ref low) = low_excl {
            preds.push(format_pk_cmp(&pks, low, ">")?);
        }
        let where_sql = if preds.is_empty() { String::new() } else { format!("WHERE {}", preds.join(" AND ")) };
        let limit = target_rows.max(1);
        // Keyset jump: fetch the boundary PK at `limit` rows without scanning full offsets
        let bound_sql = format!(
            "SELECT {pk_sel} FROM (SELECT {pk_sel} FROM {from} {where_sql} ORDER BY {pk_sel} LIMIT {limit}) \
             ORDER BY {pk_desc} LIMIT 1"
        );
        let rows = self.client.query_tsv_nullable_bytes(&bound_sql)?;
        let Some(bound_row) = rows.first() else {
            return Ok(None);
        };
        if bound_row.len() != pk_types.len() {
            return Err(ConnectorError::Protocol(format!(
                "ClickHouse boundary query returned {} columns, expected {} PK columns",
                bound_row.len(),
                pk_types.len()
            )));
        }
        let high_lits: Vec<String> = bound_row
            .iter()
            .zip(&pk_types)
            .map(|(cell, dt)| {
                let raw = cell.as_deref().ok_or_else(|| {
                    ConnectorError::Protocol("ClickHouse keyset boundary returned NULL (\\N) for PK column".into())
                })?;
                format_tsv_bytes_sql_literal(raw, dt)
            })
            .collect::<Result<_, _>>()?;

        // Check if any row exists beyond `high_lits`
        let mut more_preds = Vec::new();
        if let Some(ref bp) = base_where { more_preds.push(bp.clone()); }
        more_preds.push(format_pk_cmp(&pks, &high_lits, ">")?);
        let more_rows = self.client.query_tsv(&format!(
            "SELECT 1 FROM {from} WHERE {} LIMIT 1",
            more_preds.join(" AND ")
        ))?;
        let exhausted = more_rows.is_empty();
        let split_id = deltaring_core::deterministic_hash64(high_lits.join(",").as_bytes());
        let payload = serde_json::to_vec(&ChSplitPayload {
            low_excl,
            high_incl: Some(high_lits.clone()),
            full_scan: false,
        })
        .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let next = serde_json::to_vec(&ChCursorState { last_pk: high_lits, exhausted })
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        Ok(Some((SplitDesc { split_id, payload }, SplitCursor(next))))
    }

    fn incremental_high_water(&mut self, _: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        Ok(None)
    }
}

impl SplitReader for ClickHouseSource {
    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: ChSplitPayload = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::Protocol(e.to_string()))?;
        let info = self.load_info(&spec.id)?;
        let from = self.select_from_clause(&spec.id, &info.engine)?;
        let cols_sql = spec
            .schema
            .fields()
            .iter()
            .map(|f| quote_ch_ident(f.name()))
            .collect::<Result<Vec<_>, _>>()?
            .join(", ");
        let pks = if !spec.pk_columns.is_empty() { &spec.pk_columns } else { &info.pk_columns };
        let mut preds = Vec::new();
        if let Some(bp) = self.base_where_pred()? { preds.push(bp); }
        if !p.full_scan {
            if let Some(ref low) = p.low_excl { preds.push(format_pk_cmp(pks, low, ">")?); }
            if let Some(ref high) = p.high_incl { preds.push(format_pk_cmp(pks, high, "<=")?); }
        }
        let where_sql = if preds.is_empty() { String::new() } else { format!(" WHERE {}", preds.join(" AND ")) };
        let full_scan_no_pk = p.full_scan || pks.is_empty();
        let order_sql = if full_scan_no_pk {
            String::new()
        } else {
            let pk_sel = pks
                .iter()
                .map(|k| quote_ch_ident(k.as_str()))
                .collect::<Result<Vec<_>, _>>()?
                .join(", ");
            format!(" ORDER BY {pk_sel}")
        };
        let base_sql = format!("SELECT {cols_sql} FROM {from}{where_sql}{order_sql}");
        let inner = self
            .client
            .query_arrow_stream_iter_with_block_size_for_schema(&base_sql, self.batch_size, &spec.schema)?;
        Ok(Box::new(ChStreamingSplitIter {
            inner,
            pipeline_id: self.pipeline_id,
            epoch_id: split.split_id.saturating_add(1),
            seq: 1,
        }))
    }

    fn read_rows_by_pks(
        &mut self,
        spec: &TableSpec,
        pk_batch: &RecordBatch,
    ) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        if pk_batch.num_rows() == 0 || spec.pk_columns.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if pk_batch.num_columns() != spec.pk_columns.len() {
            return Err(ConnectorError::InvalidInput(format!(
                "ClickHouse read_rows_by_pks arity mismatch: got {} cols, expected {}",
                pk_batch.num_columns(), spec.pk_columns.len()
            )));
        }
        let psc = pk_batch.schema();
        let pk_idxs: Vec<usize> = spec.pk_columns.iter().map(|pk| {
            psc.index_of(pk).map_err(|_| ConnectorError::InvalidInput(format!("ClickHouse PK column '{pk}' missing in pk_batch schema")))
        }).collect::<Result<_, _>>()?;
        let info = self.load_info(&spec.id)?;
        let from = self.select_from_clause(&spec.id, &info.engine)?;
        let cols_sql = spec.schema.fields().iter().map(|f| quote_ch_ident(f.name())).collect::<Result<Vec<_>, _>>()?.join(", ");
        let lhs = if spec.pk_columns.len() == 1 {
            quote_ch_ident(&spec.pk_columns[0])?
        } else {
            let parts = spec.pk_columns.iter().map(|k| quote_ch_ident(k.as_str())).collect::<Result<Vec<_>, _>>()?;
            format!("({})", parts.join(", "))
        };
        let prefix = format!("SELECT {cols_sql} FROM {from} WHERE {lhs} IN (");
        let suffix = self.base_where_pred()?.map_or_else(|| ")".to_string(), |bp| format!(") AND {bp}"));
        let (mut out, mut seq, mut sql, mut chunk_rows) = (Vec::new(), 1u32, prefix.clone(), 0usize);
        let mut row_vals = Vec::with_capacity(pk_idxs.len());
        let pipe = self.pipeline_id;
        let flush = |cli: &mut ClickHouseHttpClient, q: &mut String, out: &mut Vec<DeltaBatch>, seq: &mut u32| -> Result<(), ConnectorError> {
            q.push_str(&suffix);
            for rb in cli.query_arrow_stream_for_schema(q, &spec.schema)? {
                let env = FrameEnvelope::new_data(pipe, 1, 0, 1, 0, *seq, rb.num_rows() as u32);
                *seq = seq.saturating_add(1);
                out.push(DeltaBatch::try_new(env, rb, None, None)?);
            }
            q.clear(); q.push_str(&prefix); Ok(())
        };
        for r in 0..pk_batch.num_rows() {
            row_vals.clear();
            for &ci in &pk_idxs { row_vals.push(arrow_pk_cell_sql_literal(pk_batch.column(ci).as_ref(), r)?); }
            let tup = if row_vals.len() == 1 { row_vals[0].clone() } else { format!("({})", row_vals.join(", ")) };
            let add_len = tup.len() + if chunk_rows > 0 { 2 } else { 0 };
            if chunk_rows > 0 && (chunk_rows >= CH_MAX_IN_CHUNK_ROWS || sql.len() + add_len + suffix.len() + 19 > CH_MAX_IN_QUERY_BYTES) {
                flush(&mut self.client, &mut sql, &mut out, &mut seq)?;
                chunk_rows = 0;
            }
            if chunk_rows > 0 { sql.push_str(", "); }
            sql.push_str(&tup);
            chunk_rows += 1;
        }
        if chunk_rows > 0 { flush(&mut self.client, &mut sql, &mut out, &mut seq)?; }
        Ok(Some(out))
    }
}

struct ChStreamingSplitIter {
    inner: ClickHouseArrowStreamIter,
    pipeline_id: u32,
    epoch_id: u64,
    seq: u32,
}

impl Iterator for ChStreamingSplitIter {
    type Item = Result<DeltaBatch, ConnectorError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self.inner.next()? {
            Ok(rb) => {
                let env = FrameEnvelope::new_data(
                    self.pipeline_id,
                    1,
                    0,
                    self.epoch_id,
                    0,
                    self.seq,
                    rb.num_rows() as u32,
                );
                self.seq = self.seq.saturating_add(1);
                Some(DeltaBatch::try_new(env, rb, None, None).map_err(Into::into))
            }
            Err(e) => Some(Err(e.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::ClickHouseClientConfig;
    use arrow_array::Int64Array;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn format_pk_cmp_validates_arity() {
        assert!(format_pk_cmp(&[], &[], ">").is_err());
        assert!(format_pk_cmp(&["id".into()], &[], ">").is_err());
        assert!(format_pk_cmp(&["a".into(), "b".into()], &["1".into()], ">").is_err());
        assert_eq!(format_pk_cmp(&["id".into()], &["42".into()], ">").unwrap(), "`id` > 42");
    }

    #[test]
    fn source_escapes_backslash_in_db_and_streams_split_without_limit_offset() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut queries = Vec::new();
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            // 1: list_tables; 2-3: inspect_table; 4: ONE streaming ArrowStream read_split (2 IPC batches)
            for _ in 0..4 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                queries.push(q.clone());
                let body: Vec<u8> = if q.contains("FROM system.tables WHERE database =") && q.contains("NOT is_temporary") {
                    b"a\\b\tev\n".to_vec()
                } else if q.contains("FROM system.tables") {
                    b"MergeTree\tCREATE TABLE t\n".to_vec()
                } else if q.contains("FROM system.columns") {
                    b"id\tInt64\t1\t1\n".to_vec()
                } else {
                    let rb1 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![1i64, 2]))]).unwrap();
                    let rb2 = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![3i64]))]).unwrap();
                    let mut ipc = Vec::new();
                    let mut w = StreamWriter::try_new(&mut ipc, schema.as_ref()).unwrap();
                    w.write(&rb1).unwrap();
                    w.write(&rb2).unwrap();
                    w.finish().unwrap();
                    ipc
                };
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            queries
        });

        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], r"a\b'c")).unwrap();
        let mut src = ClickHouseSource::new(cli, 1).with_batch_size(2);
        assert_eq!(src.batch_size(), 2);
        let tbls = src.list_tables(&NamespaceFilter::default()).unwrap();
        assert_eq!(tbls.len(), 1);

        let split = SplitDesc {
            split_id: 1,
            payload: serde_json::to_vec(&ChSplitPayload { low_excl: None, high_incl: Some(vec!["3".into()]), full_scan: false }).unwrap(),
        };
        let bad_spec = TableSpec::new(
            TableId::new("a\\b", "ev"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        assert!(
            matches!(src.read_split(&bad_spec, &split), Err(ConnectorError::InvalidInput(_))),
            "backslash in ClickHouse database identifier must fail closed"
        );

        let spec = TableSpec::new(
            TableId::new("app_db", "ev"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        let batches: Vec<DeltaBatch> = src.read_split(&spec, &split).unwrap().map(Result::unwrap).collect();
        assert_eq!(batches.len(), 2);
        let rows: usize = batches.iter().map(|b| b.payload.num_rows()).sum();
        assert_eq!(rows, 3);
        let qs = h.join().unwrap();
        assert!(qs[0].contains(r"database = 'a\\b\'c'"), "must escape backslash & quote: {}", qs[0]);
        assert!(qs[3].contains("WHERE `id` <= 3 ORDER BY `id` SETTINGS max_block_size = 2 FORMAT ArrowStream"), "expected single streaming query with max_block_size: {}", qs[3]);
        assert!(!qs[3].contains("LIMIT") && !qs[3].contains("OFFSET"), "must NOT emit LIMIT/OFFSET: {}", qs[3]);
    }

    #[test]
    fn numeric_pk_uses_o1_min_max_range_planning_and_handles_empty_and_resume_fallback() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut queries = Vec::new();
            // 1-2: inspect t1; 3: MIN/MAX/count -> 1..=100, count=100 (4 splits, 0 extra queries!)
            // 4-5: inspect empty_t; 6: MIN/MAX/count -> 0, 0, 0 (0 splits!)
            // 7-8: fresh source inspect t1; 9: keyset boundary fallback from mid-cursor; 10: more check
            for _ in 0..10 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                queries.push(q.clone());
                let body: Vec<u8> = if q.contains("FROM system.tables") {
                    b"ReplacingMergeTree\tCREATE TABLE t\n".to_vec()
                } else if q.contains("FROM system.columns") {
                    b"id\tInt64\t1\t1\n".to_vec()
                } else if q.contains("SELECT MIN(`id`), MAX(`id`), count()") && q.contains("empty_t") {
                    b"0\t0\t0\n".to_vec()
                } else if q.contains("SELECT MIN(`id`), MAX(`id`), count()") {
                    b"1\t100\t100\n".to_vec()
                } else if q.contains("ORDER BY `id` DESC LIMIT 1") {
                    b"100\n".to_vec()
                } else {
                    Vec::new()
                };
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            queries
        });

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
        let mut src = ClickHouseSource::new(cli, 1)
            .with_use_final(true)
            .with_hidden_internal_cols(vec!["_v".into(), "_d".into()], Some("_d".into()));

        let spec = TableSpec::new(TableId::new("db", "t1"), Arc::clone(&schema), vec!["id".into()]);
        let mut cur = None;
        let mut ranges = Vec::new();
        while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 25).unwrap() {
            let p: ChSplitPayload = serde_json::from_slice(&sp.payload).unwrap();
            ranges.push((p.low_excl, p.high_incl));
            cur = Some(nc);
        }
        assert_eq!(
            ranges,
            vec![
                (None, Some(vec!["25".into()])),
                (Some(vec!["25".into()]), Some(vec!["50".into()])),
                (Some(vec!["50".into()]), Some(vec!["75".into()])),
                (Some(vec!["75".into()]), None),
            ]
        );

        let empty_spec = TableSpec::new(TableId::new("db", "empty_t"), Arc::clone(&schema), vec!["id".into()]);
        assert!(src.next_split(&empty_spec, None, 25).unwrap().is_none());

        // Fresh source resuming from mid-table cursor seamlessly falls back to keyset pagination.
        let cli2 = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
        let mut src2 = ClickHouseSource::new(cli2, 1);
        let mid_cur = SplitCursor(
            serde_json::to_vec(&ChCursorState { last_pk: vec!["50".into()], exhausted: false }).unwrap(),
        );
        let (sp_res, cur_res) = src2.next_split(&spec, Some(&mid_cur), 50).unwrap().unwrap();
        let p_res: ChSplitPayload = serde_json::from_slice(&sp_res.payload).unwrap();
        assert_eq!(p_res.low_excl, Some(vec!["50".into()]));
        assert_eq!(p_res.high_incl, Some(vec!["100".into()]));
        assert!(src2.next_split(&spec, Some(&cur_res), 50).unwrap().is_none());

        let qs = h.join().unwrap();
        assert_eq!(qs.iter().filter(|q| q.contains("SELECT MIN(`id`), MAX(`id`), count()")).count(), 2);
        assert!(qs[2].contains("FINAL WHERE `_d` = 0"), "MIN/MAX planner must honor FINAL & base WHERE: {}", qs[2]);
    }

    #[test]
    fn composite_pk_boundary_uses_desc_per_column_and_keyless_streams_without_limit_offset() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = thread::spawn(move || {
            let mut queries = Vec::new();
            let keyless_schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
            // 1-2: inspect composite table; 3: boundary query; 4: more check;
            // 5-6: inspect keyless table; 7: single ArrowStream read_split (2 batches = 5 rows > batch_size=2)
            for _ in 0..7 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                queries.push(q.clone());
                let body: Vec<u8> = if q.contains("FROM system.tables") {
                    b"MergeTree\tCREATE TABLE t\n".to_vec()
                } else if q.contains("FROM system.columns") && q.contains("comp_t") {
                    b"a\tInt64\t1\t1\nb\tInt64\t2\t2\n".to_vec()
                } else if q.contains("FROM system.columns") {
                    b"v\tInt64\t0\t0\n".to_vec()
                } else if q.contains("ORDER BY `a` DESC, `b` DESC LIMIT 1") {
                    b"100\t1\n".to_vec()
                } else if q.starts_with("SELECT 1 FROM") {
                    Vec::new()
                } else {
                    // Return 2 ArrowStream batches (3 + 2 = 5 rows) in ONE single query!
                    let rb1 = RecordBatch::try_new(Arc::clone(&keyless_schema), vec![Arc::new(Int64Array::from(vec![10, 20, 30]))]).unwrap();
                    let rb2 = RecordBatch::try_new(Arc::clone(&keyless_schema), vec![Arc::new(Int64Array::from(vec![40, 50]))]).unwrap();
                    let mut ipc = Vec::new();
                    let mut w = StreamWriter::try_new(&mut ipc, keyless_schema.as_ref()).unwrap();
                    w.write(&rb1).unwrap();
                    w.write(&rb2).unwrap();
                    w.finish().unwrap();
                    ipc
                };
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            queries
        });

        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
        let mut src = ClickHouseSource::new(cli, 1).with_batch_size(2);

        let comp_spec = TableSpec::new(
            TableId::new("db", "comp_t"),
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false), Field::new("b", DataType::Int64, false)])),
            vec!["a".into(), "b".into()],
        );
        let (sp, cur) = src.next_split(&comp_spec, None, 100).unwrap().unwrap();
        assert!(src.next_split(&comp_spec, Some(&cur), 100).unwrap().is_none());
        let sp_p: ChSplitPayload = serde_json::from_slice(&sp.payload).unwrap();
        assert_eq!(sp_p.high_incl, Some(vec!["100".into(), "1".into()]));

        let kl_spec = TableSpec::new(
            TableId::new("db", "log_t"),
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![],
        );
        let (kl_sp, kl_cur) = src.next_split(&kl_spec, None, 2).unwrap().unwrap();
        assert!(src.next_split(&kl_spec, Some(&kl_cur), 2).unwrap().is_none());
        let collected: Vec<i64> = src.read_split(&kl_spec, &kl_sp).unwrap()
            .flat_map(|r| {
                let rb = r.unwrap().payload;
                rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec()
            })
            .collect();
        assert_eq!(collected, vec![10, 20, 30, 40, 50]);

        let qs = h.join().unwrap();
        assert!(qs[2].contains("ORDER BY `a` DESC, `b` DESC LIMIT 1"), "must apply DESC to every PK col: {}", qs[2]);
        let kl_q = &qs[6];
        assert!(kl_q.contains("FORMAT ArrowStream"), "keyless scan must use ArrowStream: {kl_q}");
        assert!(!kl_q.contains("LIMIT") && !kl_q.contains("OFFSET"), "keyless scan must NOT paginate LIMIT/OFFSET: {kl_q}");
    }

    #[test]
    fn r8_rl_2_decimal256_pk_keyset_and_read_rows_by_pks() {
        use crate::clickhouse::source_sql::format_tsv_sql_literal;
        use arrow_array::{Decimal128Array, Decimal256Array};
        use arrow_buffer::i256;

        let big_text = "12345678901234567890123456789012345678.91";
        let big_next_text = "12345678901234567890123456789012345678.92";
        let big_lit = format!("toDecimal256('{big_text}', 2)");
        let big_next_lit = format!("toDecimal256('{big_next_text}', 2)");
        let dt_d256 = DataType::Decimal256(40, 2);

        // Formatter unit checks (TSV text, TSV bytes, Arrow PK cells, extremes, and negative guards).
        assert_eq!(format_tsv_sql_literal(big_text, &dt_d256).unwrap(), big_lit);
        assert_eq!(format_tsv_bytes_sql_literal(big_text.as_bytes(), &dt_d256).unwrap(), big_lit);
        assert_eq!(format_tsv_sql_literal("-0.05", &dt_d256).unwrap(), "toDecimal256('-0.05', 2)");
        let v1 = i256::from_string("1234567890123456789012345678901234567891").unwrap();
        let v2 = i256::from_string("1234567890123456789012345678901234567892").unwrap();
        let arr_d256 = Decimal256Array::from(vec![v1, v2, i256::from_i128(-5), i256::ZERO])
            .with_precision_and_scale(40, 2)
            .unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d256, 0).unwrap(), big_lit);
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d256, 1).unwrap(), big_next_lit);
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d256, 2).unwrap(), "toDecimal256('-0.05', 2)");
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d256, 3).unwrap(), "toDecimal256('0.00', 2)");

        let arr_s0 = Decimal256Array::from(vec![i256::from_i128(42)])
            .with_precision_and_scale(40, 0)
            .unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_s0, 0).unwrap(), "toDecimal256('42', 0)");

        let arr_min_d256 = Decimal256Array::from(vec![i256::MIN])
            .with_precision_and_scale(76, 0)
            .unwrap();
        assert_eq!(
            arrow_pk_cell_sql_literal(&arr_min_d256, 0).unwrap(),
            "toDecimal256('-57896044618658097711785492504343953926634992332820282019728792003956564819968', 0)"
        );

        let arr_min_d128 = Decimal128Array::from(vec![i128::MIN])
            .with_precision_and_scale(38, 0)
            .unwrap();
        assert_eq!(
            arrow_pk_cell_sql_literal(&arr_min_d128, 0).unwrap(),
            "toDecimal128('-170141183460469231731687303715884105728', 0)"
        );
        let arr_neg_d128 = Decimal128Array::from(vec![-50i128])
            .with_precision_and_scale(10, 2)
            .unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_neg_d128, 0).unwrap(), "toDecimal128('-0.50', 2)");

        for bad in [r"\N", "nan", "1.2' OR 1=1", "1.2.3"] {
            assert!(format_tsv_sql_literal(bad, &dt_d256).is_err(), "must reject invalid Decimal256 text {bad:?}");
        }
        for bad_scale in [-1i8, 77i8] {
            assert!(format_tsv_sql_literal("1", &DataType::Decimal256(76, bad_scale)).is_err());
            let bad_arr = Decimal256Array::from(vec![i256::from_i128(1)])
                .with_data_type(DataType::Decimal256(76, bad_scale));
            assert!(matches!(arrow_pk_cell_sql_literal(&bad_arr, 0), Err(ConnectorError::InvalidInput(_))));
        }

        // Loopback HTTP transport check: keyset next_split + read_split + read_rows_by_pks.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", dt_d256.clone(), false)]));
        let srv_schema = Arc::clone(&schema);
        let srv_big = big_text.to_string();
        let h = thread::spawn(move || {
            let mut queries = Vec::new();
            // 1-2: inspect dec_t; 3: boundary TSV; 4: probe; 5: read_split IPC; 6: read_rows_by_pks IPC
            for idx in 0..6 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                queries.push(q.clone());
                let body: Vec<u8> = if q.contains("FROM system.tables") {
                    b"MergeTree\tCREATE TABLE dec_t\n".to_vec()
                } else if q.contains("FROM system.columns") {
                    b"id\tDecimal(40, 2)\t1\t1\n".to_vec()
                } else if q.contains("ORDER BY `id` DESC LIMIT 1") {
                    format!("{srv_big}\n").into_bytes()
                } else if q.starts_with("SELECT 1 FROM") {
                    b"1\n".to_vec()
                } else {
                    let vals = if idx == 4 { vec![v1] } else { vec![v1, v2] };
                    let col = Decimal256Array::from(vals).with_precision_and_scale(40, 2).unwrap();
                    let rb = RecordBatch::try_new(Arc::clone(&srv_schema), vec![Arc::new(col)]).unwrap();
                    let mut ipc = Vec::new();
                    let mut w = StreamWriter::try_new(&mut ipc, srv_schema.as_ref()).unwrap();
                    w.write(&rb).unwrap();
                    w.finish().unwrap();
                    ipc
                };
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            queries
        });

        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
        let mut src = ClickHouseSource::new(cli, 1);
        let spec = TableSpec::new(TableId::new("db", "dec_t"), Arc::clone(&schema), vec!["id".into()]);
        let (split, _cursor) = src.next_split(&spec, None, 10).unwrap().unwrap();
        let split_rows: usize = src
            .read_split(&spec, &split)
            .unwrap()
            .map(|r| r.unwrap().payload.num_rows())
            .sum();
        assert_eq!(split_rows, 1);

        let pk_col = Decimal256Array::from(vec![v1, v2]).with_precision_and_scale(40, 2).unwrap();
        let pk_batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(pk_col)]).unwrap();
        let lookup_batches = src.read_rows_by_pks(&spec, &pk_batch).unwrap().unwrap();
        let lookup_rows: usize = lookup_batches.iter().map(|b| b.payload.num_rows()).sum();
        assert_eq!(lookup_rows, 2);

        let qs = h.join().unwrap();
        assert!(!qs.iter().any(|q| q.contains("MIN(") || q.contains("MAX(")), "Decimal256 PK must fall back to keyset");
        assert!(qs[3].contains(&format!("WHERE `id` > {big_lit} LIMIT 1")), "probe must use toDecimal256: {}", qs[3]);
        assert!(qs[4].contains(&format!("WHERE `id` <= {big_lit} ORDER BY `id`")), "read_split must use toDecimal256: {}", qs[4]);
        let expected_in = format!("WHERE `id` IN ({big_lit}, {big_next_lit})");
        assert!(qs[5].contains(&expected_in), "read_rows_by_pks must emit exact toDecimal256 IN list: {}", qs[5]);
        for q in &qs[3..] {
            assert!(!q.contains("> '123456") && !q.contains("<= '123456"), "must never emit raw quoted decimal: {q}");
        }
    }

    #[test]
    fn r9_rl_1_decimal128_pk_keyset_and_read_rows_by_pks() {
        use crate::clickhouse::source_sql::format_tsv_sql_literal;
        use arrow_array::Decimal128Array;

        let big_text = "123456789012345678.91";
        let big_next_text = "123456789012345678.92";
        let big_lit = format!("toDecimal128('{big_text}', 2)");
        let big_next_lit = format!("toDecimal128('{big_next_text}', 2)");
        let dt_d32 = DataType::Decimal128(9, 2);
        let dt_d64 = DataType::Decimal128(18, 2);
        let dt_d128 = DataType::Decimal128(38, 2);

        // Formatter checks across Decimal32(2), Decimal64(2), and Decimal128(2) Arrow mappings.
        assert_eq!(format_tsv_sql_literal("1234567.89", &dt_d32).unwrap(), "toDecimal128('1234567.89', 2)");
        assert_eq!(format_tsv_sql_literal("1234567890123456.78", &dt_d64).unwrap(), "toDecimal128('1234567890123456.78', 2)");
        assert_eq!(format_tsv_sql_literal(big_text, &dt_d128).unwrap(), big_lit);
        assert_eq!(format_tsv_bytes_sql_literal(big_text.as_bytes(), &dt_d128).unwrap(), big_lit);
        assert_eq!(format_tsv_sql_literal(big_next_text, &dt_d128).unwrap(), big_next_lit);
        assert_eq!(format_tsv_bytes_sql_literal(big_next_text.as_bytes(), &dt_d128).unwrap(), big_next_lit);
        assert_eq!(format_tsv_sql_literal("-0.05", &dt_d128).unwrap(), "toDecimal128('-0.05', 2)");
        assert_eq!(format_tsv_sql_literal("0.00", &dt_d128).unwrap(), "toDecimal128('0.00', 2)");
        assert_eq!(format_tsv_sql_literal("42", &DataType::Decimal128(18, 0)).unwrap(), "toDecimal128('42', 0)");

        let v1: i128 = 12_345_678_901_234_567_891;
        let v2: i128 = 12_345_678_901_234_567_892;
        let arr_d32 = Decimal128Array::from(vec![123_456_789i128]).with_precision_and_scale(9, 2).unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d32, 0).unwrap(), "toDecimal128('1234567.89', 2)");
        let arr_d64 = Decimal128Array::from(vec![123_456_789_012_345_678i128]).with_precision_and_scale(18, 2).unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d64, 0).unwrap(), "toDecimal128('1234567890123456.78', 2)");
        let arr_d128 = Decimal128Array::from(vec![v1, v2, -5, 0]).with_precision_and_scale(38, 2).unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d128, 0).unwrap(), big_lit);
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d128, 1).unwrap(), big_next_lit);
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d128, 2).unwrap(), "toDecimal128('-0.05', 2)");
        assert_eq!(arrow_pk_cell_sql_literal(&arr_d128, 3).unwrap(), "toDecimal128('0.00', 2)");

        let arr_s0 = Decimal128Array::from(vec![42i128]).with_precision_and_scale(18, 0).unwrap();
        assert_eq!(arrow_pk_cell_sql_literal(&arr_s0, 0).unwrap(), "toDecimal128('42', 0)");
        let arr_min_d128 = Decimal128Array::from(vec![i128::MIN]).with_precision_and_scale(38, 0).unwrap();
        assert_eq!(
            arrow_pk_cell_sql_literal(&arr_min_d128, 0).unwrap(),
            "toDecimal128('-170141183460469231731687303715884105728', 0)"
        );

        for bad in [r"\N", "nan", "1.2' OR 1=1", "1.2.3"] {
            assert!(
                matches!(format_tsv_sql_literal(bad, &dt_d128), Err(ConnectorError::Protocol(_))),
                "must reject invalid Decimal128 text {bad:?}"
            );
        }
        for bad_scale in [-1i8, 39i8] {
            assert!(
                matches!(format_tsv_sql_literal("1", &DataType::Decimal128(38, bad_scale)), Err(ConnectorError::Protocol(_))),
                "must reject invalid Decimal128 TSV scale {bad_scale}"
            );
            let bad_arr = Decimal128Array::from(vec![1i128]).with_data_type(DataType::Decimal128(38, bad_scale));
            assert!(
                matches!(arrow_pk_cell_sql_literal(&bad_arr, 0), Err(ConnectorError::InvalidInput(_))),
                "must reject invalid Decimal128 Arrow scale {bad_scale}"
            );
        }

        // Loopback HTTP transport check: keyset next_split + read_split + read_rows_by_pks.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", dt_d128.clone(), false)]));
        let srv_schema = Arc::clone(&schema);
        let srv_big = big_text.to_string();
        let h = thread::spawn(move || {
            let mut queries = Vec::new();
            // 1-2: inspect dec128_t; 3: boundary TSV; 4: probe; 5: read_split IPC; 6: read_rows_by_pks IPC
            for idx in 0..6 {
                let (mut s, _) = listener.accept().unwrap();
                let mut raw = Vec::new();
                let mut hdr_end = None;
                let mut buf = [0u8; 4096];
                while hdr_end.is_none() {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                    hdr_end = raw.windows(4).position(|w| w == b"\r\n\r\n").map(|p| p + 4);
                }
                let end = hdr_end.unwrap();
                let hdr = String::from_utf8_lossy(&raw[..end]).into_owned();
                let clen: usize = hdr.lines().find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").and_then(|v| v.trim().parse().ok())).unwrap_or(0);
                while raw.len() < end + clen {
                    let n = s.read(&mut buf).unwrap();
                    raw.extend_from_slice(&buf[..n]);
                }
                let q = String::from_utf8_lossy(&raw[end..end + clen]).into_owned();
                queries.push(q.clone());
                let body: Vec<u8> = if q.contains("FROM system.tables") {
                    b"MergeTree\tCREATE TABLE dec128_t\n".to_vec()
                } else if q.contains("FROM system.columns") {
                    b"id\tDecimal(38, 2)\t1\t1\n".to_vec()
                } else if q.contains("ORDER BY `id` DESC LIMIT 1") {
                    format!("{srv_big}\n").into_bytes()
                } else if q.starts_with("SELECT 1 FROM") {
                    b"1\n".to_vec()
                } else {
                    let vals = if idx == 4 { vec![v1] } else { vec![v1, v2] };
                    let col = Decimal128Array::from(vals).with_precision_and_scale(38, 2).unwrap();
                    let rb = RecordBatch::try_new(Arc::clone(&srv_schema), vec![Arc::new(col)]).unwrap();
                    let mut ipc = Vec::new();
                    let mut w = StreamWriter::try_new(&mut ipc, srv_schema.as_ref()).unwrap();
                    w.write(&rb).unwrap();
                    w.finish().unwrap();
                    ipc
                };
                write!(s, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).unwrap();
                s.write_all(&body).unwrap();
            }
            queries
        });

        let cli = ClickHouseHttpClient::new(ClickHouseClientConfig::new(vec![format!("http://{addr}")], "db")).unwrap();
        let mut src = ClickHouseSource::new(cli, 1);
        let spec = TableSpec::new(TableId::new("db", "dec128_t"), Arc::clone(&schema), vec!["id".into()]);
        let (split, _cursor) = src.next_split(&spec, None, 10).unwrap().unwrap();
        let split_rows: usize = src
            .read_split(&spec, &split)
            .unwrap()
            .map(|r| r.unwrap().payload.num_rows())
            .sum();
        assert_eq!(split_rows, 1);

        let pk_col = Decimal128Array::from(vec![v1, v2]).with_precision_and_scale(38, 2).unwrap();
        let pk_batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(pk_col)]).unwrap();
        let lookup_batches = src.read_rows_by_pks(&spec, &pk_batch).unwrap().unwrap();
        let lookup_rows: usize = lookup_batches.iter().map(|b| b.payload.num_rows()).sum();
        assert_eq!(lookup_rows, 2);

        let qs = h.join().unwrap();
        assert!(!qs.iter().any(|q| q.contains("MIN(") || q.contains("MAX(")), "Decimal128 PK must fall back to keyset");
        assert!(qs[3].contains(&format!("WHERE `id` > {big_lit} LIMIT 1")), "probe must use toDecimal128: {}", qs[3]);
        assert!(qs[4].contains(&format!("WHERE `id` <= {big_lit} ORDER BY `id`")), "read_split must use toDecimal128: {}", qs[4]);
        let expected_in = format!("WHERE `id` IN ({big_lit}, {big_next_lit})");
        assert!(qs[5].contains(&expected_in), "read_rows_by_pks must emit exact toDecimal128 IN list: {}", qs[5]);
        for q in &qs[3..] {
            assert!(
                !q.contains("> '123456")
                    && !q.contains("<= '123456")
                    && !q.contains("IN ('123456")
                    && !q.contains("> 123456")
                    && !q.contains("<= 123456")
                    && !q.contains("IN (123456"),
                "must never emit raw quoted or unquoted Decimal128 literal: {q}"
            );
        }
    }
}
