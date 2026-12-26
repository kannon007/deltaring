//! Snowflake Partition-Streaming & Watermark Incremental Source (`snowflake::source`).
//!
//! - `FullSnapshot`: executes `SELECT ... FROM tbl` ONCE via SQL REST API v2 and enumerates all
//!   returned `partition=0..N` splits (`StatementPartition { handle, partition_idx, total_partitions }`)
//!   with zero double-scanning (partition 0 served directly from initial 200 payload).
//! - `IncrementalBatch`: watermark cursor (`WHERE "wm" > ... [AND "wm" <= ...] ORDER BY "wm"`)
//!   persisted in [`OpaqueCursor`] with nanosecond precision & empty-table watermark tracking.
//! - Reconcile readback (`from_sink_config`) + multi-partition `list_tables`/`read_rows_by_pks`
//!   (chunked `IN <= 16,384`) + `1-bit dlq_mask` on malformed cells.

#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use deltaring_connector::{
    ConnectorError, NamespaceFilter, OpaqueCursor, SnowflakeSinkConfig, SnowflakeSourceConfig,
    SourceCapabilities, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader,
    TableId, TableSpec,
};
use deltaring_core::DeltaBatch;
use serde::{Deserialize, Serialize};

use crate::bigquery::inc_cursor::{
    build_sf_incremental_select, build_sf_tie_sql, current_unix_ms, is_time_travel_unsupported_err,
    parse_sf_tie_row, sf_snapshot_table_expr,
};
use crate::snowflake::client::{SnowflakeClient, StatementResult};
use crate::snowflake::sql::{
    build_inspect_columns_sql, decode_sf_rows_to_delta_batch, escape_sql_string,
    format_arrow_sql_literal, parse_info_schema_columns, parse_info_schema_table_names,
    qualify_table, quote_snowflake_ident, try_format_watermark_sql_literal, SF_MAX_IN_LIST_ITEMS,
};
use crate::snowflake::stage_upload::find_col_ci;

/// Snapshot-pinned, concurrent-tie-safe watermark cursor stored inside [`OpaqueCursor`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnowflakeWatermarkCursor {
    pub value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tie_count_at_wm: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tie_pk_values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_ts_ms: Option<i64>,
}

/// Result-partition split descriptor referencing a single Snowflake statement handle & partition index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatementPartition {
    pub handle: String,
    pub partition_idx: usize,
    pub total_partitions: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct SnowflakeSplitCursorState {
    handle: String,
    next_partition: usize,
    total_partitions: usize,
    exhausted: bool,
}

/// Pure Safe-Rust Snowflake SQL REST API v2 partition-streaming & incremental batch source.
pub struct SnowflakeSource {
    client: SnowflakeClient,
    database: String,
    schema: String,
    configured_table: Option<String>,
    reconcile_override: Option<(TableId, String)>,
    pk_columns: Vec<String>,
    watermark_column: Option<String>,
    pipeline_id: u32,
    cached_schema: Option<(TableId, SchemaRef)>,
    canonical_targets: HashMap<TableId, (String, String)>,
    incremental_since: Option<SnowflakeWatermarkCursor>,
    incremental_until: Option<SnowflakeWatermarkCursor>,
    incremental_upper_excl: Option<SnowflakeWatermarkCursor>,
    active_snapshot_ts_ms: Option<i64>,
    incremental_empty: bool,
    cached_part0: Option<(String, Vec<Vec<Option<String>>>)>,
}

impl SnowflakeSource {
    pub fn from_config(cfg: &SnowflakeSourceConfig, pipeline_id: u32) -> Result<Self, ConnectorError> {
        cfg.validate(false)?;
        let client = SnowflakeClient::from_source_config(cfg)?;
        let clean = |o: Option<&str>| o.map(str::trim).filter(|s| !s.is_empty()).map(String::from);
        Ok(Self {
            client, database: cfg.database.trim().to_string(), schema: cfg.schema.trim().to_string(),
            configured_table: clean(cfg.table.as_deref()), reconcile_override: None,
            pk_columns: cfg.pk_columns.clone(), watermark_column: clean(cfg.watermark_column.as_deref()),
            pipeline_id, cached_schema: None, canonical_targets: HashMap::new(),
            incremental_since: None, incremental_until: None, incremental_upper_excl: None,
            active_snapshot_ts_ms: None, incremental_empty: false, cached_part0: None,
        })
    }

    pub fn from_sink_config(
        cfg: &SnowflakeSinkConfig, target: &TableId, pk_columns: &[String], pipeline_id: u32,
    ) -> Result<Self, ConnectorError> {
        cfg.validate()?;
        let client = SnowflakeClient::from_sink_config(cfg)?;
        let sf_table = cfg.table_name.as_deref().map(str::trim).filter(|s| !s.is_empty())
            .map(String::from).unwrap_or_else(|| target.name.clone());
        Ok(Self {
            client, database: cfg.database.trim().to_string(), schema: cfg.schema.trim().to_string(),
            configured_table: Some(sf_table.clone()), reconcile_override: Some((target.clone(), sf_table)),
            pk_columns: pk_columns.to_vec(), watermark_column: None, pipeline_id,
            cached_schema: None, canonical_targets: HashMap::new(), incremental_since: None,
            incremental_until: None, incremental_upper_excl: None, active_snapshot_ts_ms: None,
            incremental_empty: false, cached_part0: None,
        })
    }

    pub fn client(&self) -> &SnowflakeClient { &self.client }

    fn resolve_target<'a>(&'a self, table: &'a TableId) -> (&'a str, &'a str, &'a str) {
        if let Some((ref expected_id, ref sf_tbl)) = self.reconcile_override {
            if table == expected_id || table.name.eq_ignore_ascii_case(sf_tbl) {
                return (&self.database, &self.schema, sf_tbl.as_str());
            }
        }
        let db = table.catalog.as_deref().filter(|s| !s.is_empty()).unwrap_or(&self.database);
        if let Some((ref canon_sch, ref canon_tbl)) = self.canonical_targets.get(table) {
            return (db, canon_sch.as_str(), canon_tbl.as_str());
        }
        let sch = if table.namespace.is_empty() { &self.schema } else { &table.namespace };
        let tbl = if table.name.is_empty() { self.configured_table.as_deref().unwrap_or("") } else { &table.name };
        (db, sch, tbl)
    }

    fn resolve_wm_col(&self, schema: &SchemaRef, wm: &str) -> (String, DataType) {
        find_col_ci(schema, wm)
            .map(|i| (schema.field(i).name().clone(), schema.field(i).data_type().clone()))
            .unwrap_or_else(|| (wm.to_string(), DataType::Utf8View))
    }

    fn canonical_pk_cols(&self, schema: &SchemaRef) -> Vec<String> {
        self.pk_columns.iter()
            .map(|pk| find_col_ci(schema, pk).map_or_else(|| pk.clone(), |i| schema.field(i).name().clone()))
            .collect()
    }

    fn exec_with_snap_fallback<F>(&self, fq: &str, snap_ms: &mut Option<i64>, build_sql: F) -> Result<StatementResult, ConnectorError>
    where F: Fn(&str) -> String {
        match self.client.execute_sql(&build_sql(&sf_snapshot_table_expr(fq, *snap_ms)), None) {
            Ok(res) => Ok(res),
            Err(e) if snap_ms.is_some() && is_time_travel_unsupported_err(&e) => {
                *snap_ms = None;
                self.client.execute_sql(&build_sql(fq), None)
            }
            Err(e) => Err(e),
        }
    }

    fn collect_all_partitions(&self, res: StatementResult) -> Result<Vec<Vec<Option<String>>>, ConnectorError> {
        let mut rows = res.data;
        if res.total_partitions > 1 && !res.statement_handle.is_empty() {
            for p in 1..res.total_partitions {
                rows.extend(self.client.fetch_partition(&res.statement_handle, p)?);
            }
        }
        Ok(rows)
    }
}

fn encode_opt_wm(c: Option<&SnowflakeWatermarkCursor>) -> Result<Option<OpaqueCursor>, ConnectorError> {
    c.map(|v| serde_json::to_vec(v).map(OpaqueCursor::opaque_token).map_err(|e| ConnectorError::Protocol(e.to_string()))).transpose()
}

fn encode_partition_pair(handle: String, idx: usize, total: usize) -> Result<(SplitDesc, SplitCursor), ConnectorError> {
    let split = StatementPartition { handle: handle.clone(), partition_idx: idx, total_partitions: total };
    let next = SnowflakeSplitCursorState { handle, next_partition: idx + 1, total_partitions: total, exhausted: idx + 1 >= total };
    let payload = serde_json::to_vec(&split).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    let cur = serde_json::to_vec(&next).map_err(|e| ConnectorError::Protocol(e.to_string()))?;
    Ok((SplitDesc { split_id: idx as u64, payload }, SplitCursor(cur)))
}

impl SourceMetadata for SnowflakeSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: false, emits_full_before_image: false, emits_unchanged_large_cols: true }
    }

    fn list_tables(&mut self, filter: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        if let Some((ref tid, _)) = self.reconcile_override { return Ok(vec![tid.clone()]); }
        if let Some(ref tbl) = self.configured_table {
            if filter.namespaces.as_ref().is_some_and(|ns| !ns.iter().any(|n| n.eq_ignore_ascii_case(&self.schema))) {
                return Ok(Vec::new());
            }
            return Ok(vec![TableId::with_catalog(&self.database, &self.schema, tbl)]);
        }
        let sql = format!(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM {}.INFORMATION_SCHEMA.TABLES \
             WHERE UPPER(TABLE_SCHEMA) = UPPER('{}') AND TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_NAME",
            quote_snowflake_ident(&self.database), escape_sql_string(&self.schema)
        );
        let res = self.client.execute_sql(&sql, None)?;
        let rows = self.collect_all_partitions(res)?;
        let mut out = Vec::new();
        for row in rows {
            if let (Some(sch), Some(name)) = (row.first().and_then(|c| c.as_deref()), row.get(1).and_then(|c| c.as_deref())) {
                if filter.namespaces.as_ref().is_some_and(|ns| !ns.iter().any(|n| n.eq_ignore_ascii_case(sch))) { continue; }
                out.push(TableId::with_catalog(&self.database, sch, name));
            }
        }
        Ok(out)
    }

    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        if let Some((ref cached_id, ref sc)) = self.cached_schema {
            if cached_id == table { return Ok(TableSpec::new(table.clone(), Arc::clone(sc), self.pk_columns.clone())); }
        }
        let (db, sch, tbl) = self.resolve_target(table);
        let (db_s, sch_s, tbl_s) = (db.to_string(), sch.to_string(), tbl.to_string());
        let res = self.client.execute_sql(&build_inspect_columns_sql(&db_s, &sch_s, &tbl_s), None)?;
        let rows = self.collect_all_partitions(res)?;
        let sc = parse_info_schema_columns(&rows)
            .ok_or_else(|| ConnectorError::InvalidInput(format!("Snowflake table '{db_s}.{sch_s}.{tbl_s}' not found")))?;
        if let Some((canon_sch, canon_tbl)) = parse_info_schema_table_names(&rows) {
            if let Some((ref expected_id, ref mut sf_tbl)) = self.reconcile_override {
                if table == expected_id || table.name.eq_ignore_ascii_case(sf_tbl) {
                    self.schema = canon_sch.clone();
                    *sf_tbl = canon_tbl.clone();
                }
            }
            self.canonical_targets.insert(table.clone(), (canon_sch, canon_tbl));
        }
        self.cached_schema = Some((table.clone(), Arc::clone(&sc)));
        Ok(TableSpec::new(table.clone(), sc, self.pk_columns.clone()))
    }
}

impl SplitEnumerator for SnowflakeSource {
    fn configure_incremental_from(&mut self, _: &TableId, since: Option<&OpaqueCursor>) -> Result<(), ConnectorError> {
        if self.watermark_column.is_none() {
            return Err(ConnectorError::PreflightRejected(
                "Snowflake IncrementalBatch requires a non-empty watermark_column".into(),
            ));
        }
        self.cached_part0 = None;
        self.incremental_until = None;
        self.incremental_upper_excl = None;
        self.active_snapshot_ts_ms = None;
        self.incremental_empty = false;
        self.incremental_since = since.map(|cur| {
            serde_json::from_slice(cur.raw_bytes()).map_err(|e| ConnectorError::Protocol(format!("corrupt Snowflake watermark cursor: {e}")))
        }).transpose()?;
        Ok(())
    }

    fn incremental_high_water(&mut self, table: &TableId) -> Result<Option<OpaqueCursor>, ConnectorError> {
        let Some(wm) = self.watermark_column.clone() else { return Ok(None); };
        let spec = self.table_spec(table)?;
        let ((wm_col, wm_dt), pks) = (self.resolve_wm_col(&spec.schema, &wm), self.canonical_pk_cols(&spec.schema));
        let (db, sch, tbl) = self.resolve_target(table);
        let (q_wm, fq, mut snap) = (quote_snowflake_ident(&wm_col), qualify_table(db, sch, tbl), Some(current_unix_ms()));
        let lo_lit = self.incremental_since.as_ref().map(|lo| try_format_watermark_sql_literal(&lo.value, &wm_dt)).transpose()?;
        let op = if pks.is_empty() { ">" } else { ">=" };
        let res = self.exec_with_snap_fallback(&fq, &mut snap, |t| match lo_lit.as_deref() {
            Some(lit) => format!("SELECT MAX({q_wm}) FROM {t} WHERE {q_wm} {op} {lit}"),
            None => format!("SELECT MAX({q_wm}) FROM {t}"),
        })?;
        let Some(val) = res.data.first().and_then(|r| r.first()).and_then(|c| c.as_deref()).map(str::trim).filter(|s| !s.is_empty()).map(String::from) else {
            self.active_snapshot_ts_ms = snap; self.incremental_until = self.incremental_since.clone();
            self.incremental_upper_excl = None; self.incremental_empty = true;
            return encode_opt_wm(self.incremental_since.as_ref());
        };
        let hi_lit = try_format_watermark_sql_literal(&val, &wm_dt)?;
        if !pks.is_empty() {
            let tie_res = self.client.execute_sql(&build_sf_tie_sql(&fq, snap, &q_wm, &hi_lit, &pks), None)?;
            let (tie_count, tie_pks) = parse_sf_tie_row(&tie_res.data);
            if self.incremental_since.as_ref().is_some_and(|prev| {
                prev.value == val && prev.tie_count_at_wm.is_some() && prev.tie_count_at_wm == tie_count && prev.tie_pk_values == tie_pks
            }) {
                self.active_snapshot_ts_ms = snap; self.incremental_until = self.incremental_since.clone();
                self.incremental_upper_excl = None; self.incremental_empty = true;
                return encode_opt_wm(self.incremental_since.as_ref());
            }
            let hw = SnowflakeWatermarkCursor { value: val, tie_count_at_wm: tie_count, tie_pk_values: tie_pks, snapshot_ts_ms: snap };
            self.active_snapshot_ts_ms = snap; self.incremental_until = Some(hw.clone());
            self.incremental_upper_excl = None; self.incremental_empty = false;
            return encode_opt_wm(Some(&hw));
        }
        let comp_res = self.exec_with_snap_fallback(&fq, &mut snap, |t| match lo_lit.as_deref() {
            Some(lit) => format!("SELECT MAX({q_wm}) FROM {t} WHERE {q_wm} > {lit} AND {q_wm} < {hi_lit}"),
            None => format!("SELECT MAX({q_wm}) FROM {t} WHERE {q_wm} < {hi_lit}"),
        })?;
        let Some(comp_val) = comp_res.data.first().and_then(|r| r.first()).and_then(|c| c.as_deref()).map(str::trim).filter(|s| !s.is_empty()).map(String::from) else {
            self.active_snapshot_ts_ms = snap; self.incremental_until = self.incremental_since.clone();
            self.incremental_upper_excl = None; self.incremental_empty = true;
            return encode_opt_wm(self.incremental_since.as_ref());
        };
        let hw = SnowflakeWatermarkCursor { value: comp_val, tie_count_at_wm: None, tie_pk_values: None, snapshot_ts_ms: snap };
        self.active_snapshot_ts_ms = snap; self.incremental_until = Some(hw.clone());
        self.incremental_upper_excl = Some(SnowflakeWatermarkCursor { value: val, tie_count_at_wm: None, tie_pk_values: None, snapshot_ts_ms: snap });
        self.incremental_empty = false;
        encode_opt_wm(Some(&hw))
    }

    fn extract_incremental_resume_cursor(&self, _cursor: &SplitCursor) -> Option<OpaqueCursor> { None }

    fn next_split(&mut self, spec: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if let Some(c) = cursor {
            let st: SnowflakeSplitCursorState = serde_json::from_slice(&c.0)
                .map_err(|e| ConnectorError::Protocol(format!("corrupt Snowflake SplitCursor: {e}")))?;
            if st.exhausted || st.next_partition >= st.total_partitions { return Ok(None); }
            return Ok(Some(encode_partition_pair(st.handle, st.next_partition, st.total_partitions)?));
        }
        if self.watermark_column.is_some()
            && (self.incremental_empty || (self.incremental_since.is_some() && self.incremental_since == self.incremental_until))
        {
            return Ok(None);
        }
        let (db, sch, tbl) = self.resolve_target(&spec.id);
        let cols = spec.schema.fields().iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
        let fq = qualify_table(db, sch, tbl);
        let sql = if let Some(ref wm) = self.watermark_column {
            let ((wm_col, wm_dt), pks) = (self.resolve_wm_col(&spec.schema, wm), self.canonical_pk_cols(&spec.schema));
            let lo = self.incremental_since.as_ref().map(|x| try_format_watermark_sql_literal(&x.value, &wm_dt)).transpose()?;
            let hi = self.incremental_until.as_ref().map(|x| try_format_watermark_sql_literal(&x.value, &wm_dt)).transpose()?;
            let ex = self.incremental_upper_excl.as_ref().map(|x| try_format_watermark_sql_literal(&x.value, &wm_dt)).transpose()?;
            build_sf_incremental_select(&cols, &fq, self.active_snapshot_ts_ms, &wm_col, &quote_snowflake_ident(&wm_col), &pks, lo.as_deref(), hi.as_deref(), ex.as_deref())
        } else {
            format!("SELECT {cols} FROM {fq}")
        };
        let res = self.client.execute_sql(&sql, None)?;
        if res.total_partitions == 0 { return Ok(None); }
        let part0_expected = res.partition_row_counts.first().copied().unwrap_or(0);
        if !res.data.is_empty() || part0_expected == 0 {
            self.cached_part0 = Some((res.statement_handle.clone(), res.data));
        }
        Ok(Some(encode_partition_pair(res.statement_handle, 0, res.total_partitions)?))
    }
}

impl SplitReader for SnowflakeSource {
    fn read_split(&mut self, spec: &TableSpec, split: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let p: StatementPartition = serde_json::from_slice(&split.payload)
            .map_err(|e| ConnectorError::Protocol(format!("corrupt Snowflake SplitDesc: {e}")))?;
        let rows = if p.partition_idx == 0 && self.cached_part0.as_ref().is_some_and(|(h, _)| h == &p.handle) {
            self.cached_part0.take().map_or_else(Vec::new, |(_, r)| r)
        } else {
            self.client.fetch_partition(&p.handle, p.partition_idx)?
        };
        if rows.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let batch = decode_sf_rows_to_delta_batch(&rows, &spec.schema, self.pipeline_id, split.split_id.saturating_add(1), 1)?;
        Ok(Box::new(std::iter::once(Ok(batch))))
    }

    fn read_rows_by_pks(&mut self, spec: &TableSpec, pk_batch: &RecordBatch) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        if pk_batch.num_rows() == 0 || spec.pk_columns.is_empty() { return Ok(Some(Vec::new())); }
        let (db, sch, tbl) = self.resolve_target(&spec.id);
        let cols = spec.schema.fields().iter().map(|f| quote_snowflake_ident(f.name())).collect::<Vec<_>>().join(", ");
        let psc = pk_batch.schema();
        let pk_batch_idxs: Vec<usize> = spec.pk_columns.iter().enumerate().map(|(pos, pk)| {
            if let Some(ci) = find_col_ci(&psc, pk) {
                Ok(ci)
            } else if pk_batch.num_columns() == spec.pk_columns.len() {
                Ok(pos)
            } else {
                Err(ConnectorError::InvalidInput(format!("Snowflake PK column '{pk}' missing in pk_batch")))
            }
        }).collect::<Result<_, _>>()?;
        let canonical_pks: Vec<String> = spec.pk_columns.iter()
            .map(|pk| find_col_ci(&spec.schema, pk).map_or_else(|| pk.clone(), |i| spec.schema.field(i).name().clone()))
            .collect();
        let mut tuples = Vec::with_capacity(pk_batch.num_rows());
        for r in 0..pk_batch.num_rows() {
            let vals: Vec<String> = pk_batch_idxs.iter()
                .map(|&ci| format_arrow_sql_literal(pk_batch.column(ci).as_ref(), r, psc.field(ci), false))
                .collect::<Result<_, _>>()?;
            tuples.push(if vals.len() == 1 { vals[0].clone() } else { format!("({})", vals.join(", ")) });
        }
        let lhs = if canonical_pks.len() == 1 {
            quote_snowflake_ident(&canonical_pks[0])
        } else {
            format!("({})", canonical_pks.iter().map(|k| quote_snowflake_ident(k)).collect::<Vec<_>>().join(", "))
        };
        let fq = qualify_table(db, sch, tbl);
        let mut out_batches = Vec::new();
        for (chunk_idx, chunk) in tuples.chunks(SF_MAX_IN_LIST_ITEMS).enumerate() {
            let sql = format!("SELECT {cols} FROM {fq} WHERE {lhs} IN ({})", chunk.join(", "));
            let res = self.client.execute_sql(&sql, None)?;
            let rows = self.collect_all_partitions(res)?;
            if !rows.is_empty() {
                out_batches.push(decode_sf_rows_to_delta_batch(&rows, &spec.schema, self.pipeline_id, 1, (chunk_idx + 1) as u32)?);
            }
        }
        Ok(Some(out_batches))
    }
}
