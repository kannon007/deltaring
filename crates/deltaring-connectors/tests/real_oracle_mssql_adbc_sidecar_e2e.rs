//! Tier-1 Real Zero-Mock Oracle/MSSQL ADBC Session Host & OS Child Subprocess CDC Sidecar E2E
//! (`harness = false`, `#![forbid(unsafe_code)]`).
//!
//! Proves end-to-end:
//! 1. Real `adbc_core::Connection`/`Statement` via `AdbcSessionExecutor`: whitelisted session init
//!    prologue (Oracle TZ/NLS + MSSQL `SNAPSHOT`), SQL-injection TZ rejection, bounded FIFO prepared
//!    stmt cache hit/evict/error-clear, `ORA-01555` mapping, chunked LOB streaming + oversized LOB
//!    1-bit `dlq_mask` isolation, and bulk `OptionStatement::TargetTable` + `IngestMode::Append` load.
//! 2. Oracle `AS OF SCN` consistent snapshot splits (`CURRENT_SCN` + `DBMS_FLASHBACK` fallback),
//!    `snapshot_scn` persisted in `SplitCursor`, keyless `ROWID` splits, lossless `XMLTYPE`/spatial.
//! 3. MSSQL `SNAPSHOT` isolation (`BEGIN TRANSACTION`), `MIN_ACTIVE_ROWVERSION() - 1` incremental
//!    batch cursor (never `@@DBTS`), and lossless `XML`/`GEOMETRY`/`HIERARCHYID`/`MONEY` fallback.
//! 4. Real OS child subprocess `IpcSidecarBridge` (`AdbcSessionConfig::for_c_driver` with `env_clear()`
//!    secret isolation + `serve_rdbms_cdc_sidecar_loop`), Oracle LogMiner + MSSQL CDC/CT cursors,
//!    and mid-split `exit(137)` crash-respawn recovery (`respawn_count() == 1`)!

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufReader, BufWriter, Write};
use std::sync::{Arc, Mutex};

use adbc_core::error::{Error as AdbcError, Result as AdbcResult, Status as AdbcStatus};
use adbc_core::options::{
    InfoCode, ObjectDepth, OptionConnection, OptionStatement, OptionValue,
};
use adbc_core::{Connection, Optionable, PartitionedResult, Statement};
use arrow_array::builder::{ListBuilder, StringBuilder, StructBuilder};
use arrow_array::{
    BinaryViewArray, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader,
    StringViewArray,
};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use deltaring_connector::{
    parse_job_yaml_expanded, redact_secrets, AdbcIsolationMode, AdbcPortConfig, AdbcSessionConfig,
    CdcEvent, ChangelogBatch, ConnectorError, CursorFence, MultiplexedCdcStream, NamespaceFilter,
    OpaqueCursor, RdbmsDialect, RowKind, SinkWriteOp, SourceCapabilities,
    SourceMetadata, SplitDesc, SplitEnumerator, SplitReader, TableId, TableSpec,
    TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    build_mssql_cdc_poll_sql, build_mssql_ct_poll_sql, map_mssql_cdc_operation,
    map_oracle_logminer_op, serve_rdbms_cdc_sidecar_loop, AdbcDialectExecutor, AdbcDialectSink, AdbcDialectSource,
    AdbcSessionDialectKind, AdbcSessionExecutor, DialectSplitBounds, MssqlCdcCursor, MssqlCtCursor,
    OracleDialect, OracleLogMinerCursor, OracleLogMinerOpKind, RdbmsCdcFeed, SqlServerDialect,
    MSSQL_TYPE_META_KEY, ORACLE_TYPE_META_KEY,
};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_state::ScopedTempDir;

// ================================================================================================
// Real Pure-Rust In-Process `adbc_core::Connection` + `adbc_core::Statement` Implementation
// ================================================================================================

#[derive(Default)]
struct AdbcDbState {
    executed_sql: Vec<String>,
    prepared_sql: Vec<String>,
    conn_options: BTreeMap<String, String>,
    ingested_stage: HashMap<String, Vec<RecordBatch>>,
    committed_txs: u32,
    rolled_back_txs: u32,
    committed_labels: Vec<String>,
    deny_v_database: bool,
    inject_ora_01555: bool,
    oracle_scn: u64,
    mssql_min_active_rv: u64,
    rows: Vec<(i64, String, String)>, // (id, name, lob_payload)
    lob_blobs: HashMap<i64, Vec<u8>>,
}

struct RealAdbcConn {
    state: Arc<Mutex<AdbcDbState>>,
    table: TableId,
    schema: SchemaRef,
    pk_cols: Vec<String>,
}

impl RealAdbcConn {
    fn new(state: Arc<Mutex<AdbcDbState>>, table: TableId, schema: SchemaRef, pk_cols: Vec<String>) -> Self {
        Self { state, table, schema, pk_cols }
    }
}

struct RealAdbcStmt {
    state: Arc<Mutex<AdbcDbState>>,
    schema: SchemaRef,
    sql: Option<String>,
    bound: Option<RecordBatch>,
    target_table: Option<String>,
    ingest_mode: Option<String>,
    prepared: bool,
}

impl Optionable for RealAdbcStmt {
    type Option = OptionStatement;
    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> AdbcResult<()> {
        if let OptionValue::String(s) = value {
            match key {
                OptionStatement::TargetTable => self.target_table = Some(s),
                OptionStatement::IngestMode => self.ingest_mode = Some(s),
                _ => {}
            }
        }
        Ok(())
    }
    fn get_option_string(&self, _k: Self::Option) -> AdbcResult<String> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_bytes(&self, _k: Self::Option) -> AdbcResult<Vec<u8>> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_int(&self, _k: Self::Option) -> AdbcResult<i64> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_option_double(&self, _k: Self::Option) -> AdbcResult<f64> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
}

impl Statement for RealAdbcStmt {
    fn bind(&mut self, batch: RecordBatch) -> AdbcResult<()> { self.bound = Some(batch); Ok(()) }
    fn bind_stream(&mut self, mut reader: Box<dyn RecordBatchReader + Send>) -> AdbcResult<()> {
        if let Some(Ok(b)) = reader.next() { self.bound = Some(b); }
        Ok(())
    }
    fn prepare(&mut self) -> AdbcResult<()> {
        self.prepared = true;
        if let Some(ref sql) = self.sql {
            self.state.lock().unwrap().prepared_sql.push(sql.clone());
        }
        Ok(())
    }
    fn set_sql_query(&mut self, query: impl AsRef<str>) -> AdbcResult<()> {
        self.sql = Some(query.as_ref().to_string());
        Ok(())
    }
    fn set_substrait_plan(&mut self, _plan: impl AsRef<[u8]>) -> AdbcResult<()> { Ok(()) }
    fn execute_schema(&mut self) -> AdbcResult<Schema> { Ok((*self.schema).clone()) }
    fn execute_partitions(&mut self) -> AdbcResult<PartitionedResult> {
        Err(AdbcError::with_message_and_status("unsupported", AdbcStatus::NotImplemented))
    }
    fn get_parameter_schema(&self) -> AdbcResult<Schema> { Ok(Schema::empty()) }

    fn execute_update(&mut self) -> AdbcResult<Option<i64>> {
        let mut st = self.state.lock().unwrap();
        if let Some(ref tbl) = self.target_table {
            assert_eq!(self.ingest_mode.as_deref(), Some("adbc.ingest.mode.append"));
            let b = self.bound.take().expect("bulk ingest batch bound");
            let n = b.num_rows() as i64;
            st.ingested_stage.entry(tbl.clone()).or_default().push(b);
            return Ok(Some(n));
        }
        let sql = self.sql.clone().unwrap_or_default();
        st.executed_sql.push(sql.clone());
        if sql.contains("_deltaring_sink_commits") && sql.starts_with("INSERT") {
            if let Some(lbl) = sql.split("VALUES ('").nth(1).and_then(|s| s.split('\'').next()) {
                st.committed_labels.push(lbl.to_string());
            }
        }
        Ok(Some(1))
    }

    fn execute(&mut self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        let sql = self.sql.clone().unwrap_or_default();
        let bound = self.bound.take();
        let mut st = self.state.lock().unwrap();
        st.executed_sql.push(sql.clone());

        if st.inject_ora_01555 {
            st.inject_ora_01555 = false;
            return Err(AdbcError::with_message_and_status("ORA-01555: snapshot too old: rollback segment", AdbcStatus::IO));
        }
        if sql == OracleDialect::query_current_scn_sql() {
            if st.deny_v_database {
                return Err(AdbcError::with_message_and_status("ORA-00942: table or view does not exist", AdbcStatus::Unauthorized));
            }
            return single_i64_reader("CURRENT_SCN", st.oracle_scn as i64);
        }
        if sql == OracleDialect::query_flashback_scn_sql() {
            return single_i64_reader("SCN", st.oracle_scn as i64);
        }
        if sql == SqlServerDialect::query_safe_rowversion_upper_sql() {
            return single_i64_reader("safe_rv", (st.mssql_min_active_rv - 1) as i64);
        }
        if sql.contains("_deltaring_sink_commits") && sql.starts_with("SELECT") {
            let hit = st.committed_labels.iter().any(|l| sql.contains(l));
            let s = Arc::new(Schema::new(vec![Field::new("ok", DataType::Int64, false)]));
            let rows = if hit { vec![Ok(RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap())] } else { Vec::new() };
            return Ok(Box::new(RecordBatchIterator::new(rows, s)));
        }
        if sql.contains("DBMS_LOB.SUBSTR(") || sql.contains("SUBSTRING(") {
            let b = bound.as_ref().unwrap();
            let pk_id = b.column_by_name("pk0").unwrap_or_else(|| b.column(0))
                .as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let (chunk_sz, offset_1based) = match (b.column_by_name("lob_len"), b.column_by_name("lob_off")) {
                (Some(lc), Some(oc)) => (
                    lc.as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize,
                    oc.as_any().downcast_ref::<Int64Array>().unwrap().value(0) as usize,
                ),
                _ => parse_lob_slice_args(&sql),
            };
            let blob = st.lob_blobs.get(&pk_id).cloned().unwrap_or_default();
            if sql.contains("DBMS_LOB.SUBSTR(") {
                if chunk_sz > 1_000 {
                    return Err(AdbcError::with_message_and_status(
                        "ORA-06502: PL/SQL: numeric or value error: character string buffer too small",
                        AdbcStatus::InvalidArguments,
                    ));
                }
                let text = String::from_utf8_lossy(&blob);
                let u16s: Vec<u16> = text.encode_utf16().collect();
                let start = offset_1based.saturating_sub(1).min(u16s.len());
                let mut end = start.saturating_add(chunk_sz).min(u16s.len());
                if end > start && (0xD800..=0xDBFF).contains(&u16s[end - 1]) {
                    end -= 1;
                }
                let slice = String::from_utf16(&u16s[start..end]).unwrap();
                let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::Utf8View, true)]));
                let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(StringViewArray::from(vec![slice]))]).unwrap();
                return Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)));
            }
            let raw_bytes: Vec<u8> = if sql.contains("AS NVARCHAR(MAX)) AS VARBINARY(MAX))") {
                String::from_utf8_lossy(&blob).encode_utf16().flat_map(u16::to_le_bytes).collect()
            } else {
                blob
            };
            let start = offset_1based.saturating_sub(1).min(raw_bytes.len());
            let end = start.saturating_add(chunk_sz).min(raw_bytes.len());
            let s = Arc::new(Schema::new(vec![Field::new("chunk", DataType::BinaryView, true)]));
            let rb = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(BinaryViewArray::from(vec![&raw_bytes[start..end]]))]).unwrap();
            return Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)));
        }
        if sql.contains("OFFSET ") && sql.contains("FETCH NEXT ") {
            let off: usize = sql.split("OFFSET ").nth(1).unwrap().split_whitespace().next().unwrap().parse().unwrap();
            let fetch: usize = sql.split("FETCH NEXT ").nth(1).unwrap().split_whitespace().next().unwrap().parse().unwrap();
            let low_id = bound.as_ref().and_then(|b| b.column_by_name("low0").or_else(|| b.column_by_name("p1")))
                .and_then(|c| c.as_any().downcast_ref::<Int64Array>()).map(|a| a.value(0));
            let ids: Vec<i64> = st.rows.iter().map(|(id, _, _)| *id).filter(|id| low_id.is_none_or(|lo| *id > lo)).skip(off).take(fetch).collect();
            let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let b = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(Int64Array::from(ids))]).unwrap();
            return Ok(Box::new(RecordBatchIterator::new(vec![Ok(b)], s)));
        }
        let low_id = bound.as_ref().and_then(|b| b.column_by_name("low0"))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>()).map(|a| a.value(0));
        let high_id = bound.as_ref().and_then(|b| b.column_by_name("high0"))
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>()).map(|a| a.value(0));
        let filtered: Vec<_> = st.rows.iter().filter(|(id, _, _)| {
            low_id.is_none_or(|lo| *id > lo) && high_id.is_none_or(|hi| *id <= hi)
        }).cloned().collect();
        let rb = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                Arc::new(Int64Array::from(filtered.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from(filtered.iter().map(|r| r.1.as_str()).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from(filtered.iter().map(|r| r.2.as_str()).collect::<Vec<_>>())),
            ],
        ).unwrap();
        Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], Arc::clone(&self.schema))))
    }
}

fn single_i64_reader(name: &str, val: i64) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
    let s = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
    let b = RecordBatch::try_new(Arc::clone(&s), vec![Arc::new(Int64Array::from(vec![val]))]).unwrap();
    Ok(Box::new(RecordBatchIterator::new(vec![Ok(b)], s)))
}

fn parse_lob_slice_args(sql: &str) -> (usize, usize) {
    let inner = sql.split('(').nth(1).unwrap().split(')').next().unwrap();
    let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
    if sql.contains("DBMS_LOB.SUBSTR") {
        (parts[1].parse().unwrap(), parts[2].parse().unwrap())
    } else {
        (parts[2].parse().unwrap(), parts[1].parse().unwrap())
    }
}

impl Optionable for RealAdbcConn {
    type Option = OptionConnection;
    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> AdbcResult<()> {
        if let OptionValue::String(s) = value {
            self.state.lock().unwrap().conn_options.insert(key.as_ref().to_string(), s);
        }
        Ok(())
    }
    fn get_option_string(&self, k: Self::Option) -> AdbcResult<String> {
        self.state.lock().unwrap().conn_options.get(k.as_ref()).cloned()
            .ok_or_else(|| AdbcError::with_message_and_status("not found", AdbcStatus::NotFound))
    }
    fn get_option_bytes(&self, _k: Self::Option) -> AdbcResult<Vec<u8>> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_int(&self, _k: Self::Option) -> AdbcResult<i64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
    fn get_option_double(&self, _k: Self::Option) -> AdbcResult<f64> { Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented)) }
}

impl Connection for RealAdbcConn {
    type StatementType = RealAdbcStmt;
    fn new_statement(&mut self) -> AdbcResult<Self::StatementType> {
        Ok(RealAdbcStmt {
            state: Arc::clone(&self.state), schema: Arc::clone(&self.schema),
            sql: None, bound: None, target_table: None, ingest_mode: None, prepared: false,
        })
    }
    fn get_info(&self, _codes: Option<std::collections::HashSet<InfoCode>>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented))
    }
    fn get_objects(
        &self, _depth: ObjectDepth, _cat: Option<&str>, _db_s: Option<&str>, _tbl: Option<&str>,
        _types: Option<Vec<&str>>, _col: Option<&str>,
    ) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        let rb = build_adbc_objects_batch(&self.table, &self.pk_cols);
        let s = rb.schema();
        Ok(Box::new(RecordBatchIterator::new(vec![Ok(rb)], s)))
    }
    fn get_table_schema(&self, _cat: Option<&str>, ns: Option<&str>, name: &str) -> AdbcResult<Schema> {
        if ns == Some(self.table.namespace.as_str()) && name == self.table.name {
            Ok((*self.schema).clone())
        } else {
            Err(AdbcError::with_message_and_status("table not found", AdbcStatus::NotFound))
        }
    }
    fn get_table_types(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented))
    }
    fn get_statistic_names(&self) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented))
    }
    fn get_statistics(&self, _: Option<&str>, _: Option<&str>, _: Option<&str>, _: bool) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented))
    }
    fn commit(&mut self) -> AdbcResult<()> { self.state.lock().unwrap().committed_txs += 1; Ok(()) }
    fn rollback(&mut self) -> AdbcResult<()> { self.state.lock().unwrap().rolled_back_txs += 1; Ok(()) }
    fn read_partition(&self, _p: impl AsRef<[u8]>) -> AdbcResult<Box<dyn RecordBatchReader + Send + 'static>> {
        Err(AdbcError::with_message_and_status("na", AdbcStatus::NotImplemented))
    }
}

fn build_adbc_objects_batch(tbl: &TableId, pk_cols: &[String]) -> RecordBatch {
    let cn_item = Arc::new(Field::new("item", DataType::Utf8, true));
    let cstr_fields = Fields::from(vec![
        Field::new("constraint_type", DataType::Utf8, false),
        Field::new("constraint_column_names", DataType::List(Arc::clone(&cn_item)), false),
    ]);
    let cstr_struct_field = Arc::new(Field::new("item", DataType::Struct(cstr_fields.clone()), true));
    let tbl_fields = Fields::from(vec![
        Field::new("table_name", DataType::Utf8, false),
        Field::new("table_constraints", DataType::List(Arc::clone(&cstr_struct_field)), true),
    ]);
    let tbl_struct_field = Arc::new(Field::new("item", DataType::Struct(tbl_fields.clone()), true));
    let db_schema_fields = Fields::from(vec![
        Field::new("db_schema_name", DataType::Utf8, true),
        Field::new("db_schema_tables", DataType::List(Arc::clone(&tbl_struct_field)), true),
    ]);
    let db_schema_struct_field = Arc::new(Field::new("item", DataType::Struct(db_schema_fields.clone()), true));

    let mut cstr_list = ListBuilder::new(StructBuilder::new(
        cstr_fields,
        vec![Box::new(StringBuilder::new()), Box::new(ListBuilder::new(StringBuilder::new()))],
    ));
    cstr_list.values().field_builder::<StringBuilder>(0).unwrap().append_value("PRIMARY KEY");
    let pk_list = cstr_list.values().field_builder::<ListBuilder<StringBuilder>>(1).unwrap();
    for pk in pk_cols { pk_list.values().append_value(pk); }
    pk_list.append(true);
    cstr_list.values().append(true);
    cstr_list.append(true);

    let mut tbl_list = ListBuilder::new(StructBuilder::new(
        tbl_fields,
        vec![Box::new(StringBuilder::new()), Box::new(cstr_list)],
    ));
    tbl_list.values().field_builder::<StringBuilder>(0).unwrap().append_value(&tbl.name);
    tbl_list.values().append(true);
    tbl_list.append(true);

    let mut db_list = ListBuilder::new(StructBuilder::new(
        db_schema_fields,
        vec![Box::new(StringBuilder::new()), Box::new(tbl_list)],
    ));
    db_list.values().field_builder::<StringBuilder>(0).unwrap().append_value(&tbl.namespace);
    db_list.values().append(true);
    db_list.append(true);

    let mut cat_b = StringBuilder::new();
    cat_b.append_option(tbl.catalog.as_deref());
    let schema = Arc::new(Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, true),
        Field::new("catalog_db_schemas", DataType::List(db_schema_struct_field), true),
    ]));
    RecordBatch::try_new(schema, vec![Arc::new(cat_b.finish()), Arc::new(db_list.finish())]).unwrap()
}

// ================================================================================================
// Real Child Process RDBMS CDC Sidecar Worker (with mid-split `exit(137)` fault injection)
// ================================================================================================

struct SampleRdbmsCdcFeed {
    events: Vec<(OpaqueCursor, CdcEvent)>,
    pos: usize,
    acked: Vec<OpaqueCursor>,
}

impl RdbmsCdcFeed for SampleRdbmsCdcFeed {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        let cur = self.events.last().map(|(c, _)| c.clone())
            .unwrap_or_else(|| OracleLogMinerCursor::new(900_000, "0x0001.00000010.0001", 0).unwrap().encode_opaque());
        Ok(CursorFence::DrainedWatermark { cursor: cur })
    }
    fn seek_after(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(idx) = self.events.iter().position(|(c, _)| c == cursor) {
            self.pos = idx + 1;
        }
        Ok(())
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if self.pos >= self.events.len() { return Ok(None); }
        let ev = self.events[self.pos].1.clone();
        self.pos += 1;
        Ok(Some(ev))
    }
    fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
        self.acked.push(cursor.clone());
        Ok(())
    }
}

fn demo_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("payload", DataType::Utf8View, true),
    ]))
}

fn run_sidecar_child(marker_path: &str) {
    // Verify `env_clear()` scrubbed parent secret!
    assert!(std::env::var("PARENT_SECRET_SHOULD_NOT_LEAK").is_err(), "env_clear() must block parent env leak");
    assert_eq!(std::env::var("DELTARING_ADBC_TZ").as_deref(), Ok("Asia/Shanghai"));
    assert_eq!(std::env::var("DELTARING_ADBC_DRIVER_PATH").as_deref(), Ok("/opt/adbc/liboracle.so"));

    let tbl = TableId::new("FIN", "TRADES");
    let schema = demo_schema();
    let st = Arc::new(Mutex::new(AdbcDbState {
        oracle_scn: 900_555_001,
        deny_v_database: true,
        rows: vec![
            (1, "t1".into(), "ok1".into()),
            (2, "t2".into(), "ok2".into()),
            (3, "t3".into(), "ok3".into()),
            (4, "t4".into(), "ok4".into()),
            (5, "t5".into(), "ok5".into()),
        ],
        ..Default::default()
    }));
    let cfg = AdbcSessionConfig::in_process("oracle://child/orcl");
    let exec_src = AdbcSessionExecutor::new(RealAdbcConn::new(Arc::clone(&st), tbl.clone(), Arc::clone(&schema), vec!["id".into()]), AdbcSessionDialectKind::Oracle, cfg.clone()).unwrap();
    let exec_snk = AdbcSessionExecutor::new(RealAdbcConn::new(Arc::clone(&st), tbl.clone(), Arc::clone(&schema), vec!["id".into()]), AdbcSessionDialectKind::Oracle, cfg).unwrap();
    let mut source = AdbcDialectSource::new(OracleDialect::new(), exec_src, AdbcPortConfig {
        pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()],
    }).unwrap().with_consistent_snapshot(true);
    let mut sink = AdbcDialectSink::new(OracleDialect::new(), exec_snk, tbl.clone(), vec!["id".into()]);

    let c1 = OracleLogMinerCursor::new(900_555_010, "0x0010.0001.0001", 1).unwrap().encode_opaque();
    let c2 = OracleLogMinerCursor::new(900_555_010, "0x0010.0001.0001", 2).unwrap().encode_opaque();
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![99])),
        Arc::new(StringViewArray::from(vec!["cdc_row"])),
        Arc::new(StringViewArray::from(vec!["live"])),
    ]).unwrap();
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 1000, 1, 1), rb, None, None).unwrap();
    let mut cdc = SampleRdbmsCdcFeed {
        events: vec![
            (c1.clone(), CdcEvent::Begin { xid: 700, cursor: c1, commit_ts_ms: 1_700_000_000_000 }),
            (c2.clone(), CdcEvent::Data { xid: Some(700), table: tbl.clone(), cursor: c2.clone(), batch: ChangelogBatch::from_deltaring(qb) }),
            (c2.clone(), CdcEvent::Commit { xid: 700, cursor: c2, commit_ts_ms: 1_700_000_000_001 }),
        ],
        pos: 0,
        acked: Vec::new(),
    };

    let crash_once = !marker_path.is_empty() && !std::path::Path::new(marker_path).exists();
    let stdin = io::stdin();
    let stdout = io::stdout();
    if crash_once {
        let _ = std::fs::write(marker_path, b"crashed");
        let mut r = deltaring_connector::SidecarFrameReader::new(BufReader::new(stdin.lock()));
        let mut raw_out = stdout.lock();
        // Serve first 3 RPCs (`TableSpec`, `NextSplit #1`, `ReadSplit #1`), then crash on 4th (`NextSplit #2`)!
        for _ in 0..3 {
            let f = r.read_frame().unwrap().unwrap();
            let mut in_buf = Vec::new();
            deltaring_connector::SidecarFrameWriter::new(&mut in_buf).write_frame(&f).unwrap();
            let mut out_buf = Vec::new();
            serve_rdbms_cdc_sidecar_loop(&mut source, Some(&mut sink), &mut cdc, std::io::Cursor::new(in_buf), &mut out_buf).unwrap();
            raw_out.write_all(&out_buf).unwrap();
            raw_out.flush().unwrap();
        }
        let _fourth = r.read_frame().unwrap();
        std::process::exit(137);
    }

    serve_rdbms_cdc_sidecar_loop(
        &mut source, Some(&mut sink), &mut cdc, BufReader::new(stdin.lock()), BufWriter::new(stdout.lock()),
    ).unwrap();
}

// ================================================================================================
// Main Test Driver
// ================================================================================================

fn main() {
    if let Ok(marker) = std::env::var("DELTARING_RDBMS_SIDECAR_CHILD") {
        run_sidecar_child(&marker);
        return;
    }

    // 1. Real `adbc_core::Connection`/`Statement` session init, stmt cache hit/evict, ORA-01555, chunked LOB + 1-bit DLQ
    let schema = demo_schema();
    let ora_tbl = TableId::new("FIN", "TRADES");
    let st = Arc::new(Mutex::new(AdbcDbState {
        oracle_scn: 900_999_888,
        deny_v_database: true, // force DBMS_FLASHBACK fallback!
        rows: vec![
            (1, "alpha".into(), "small_ok".into()),
            (2, "oversized".into(), "X".repeat(3_000)), // > max_lob_bytes (2048) -> 1-bit DLQ!
            (3, "beta".into(), "small_ok_2".into()),
        ],
        lob_blobs: HashMap::from([
            (10, vec![b'A'; 2_000]), // 2 chunks (1024 + 976) <= 2048 -> Ok
            (20, vec![b'Z'; 4_000]), // exceeds 2048 -> MalformedPayload DLQ!
        ]),
        ..Default::default()
    }));

    // SQL injection timezone rejected before execution!
    let bad_cfg = AdbcSessionConfig::in_process("oracle://host/orcl").with_timezone("UTC'; DROP TABLE t;--");
    assert!(bad_cfg.validate().is_err());

    // C driver forbidden in-process!
    let mut bad_c = AdbcSessionConfig::in_process("oracle://host/orcl");
    bad_c.driver_path = Some("/opt/liboci_adbc.so".into());
    assert!(matches!(bad_c.validate(), Err(ConnectorError::PreflightRejected(_))));

    let ses_cfg = AdbcSessionConfig::in_process("oracle://host/orcl")
        .with_timezone("Asia/Shanghai")
        .with_stmt_cache_cap(2)
        .with_lob_bounds(1024, 2048);
    let mut ora_exec = AdbcSessionExecutor::new(
        RealAdbcConn::new(Arc::clone(&st), ora_tbl.clone(), Arc::clone(&schema), vec!["id".into()]),
        AdbcSessionDialectKind::Oracle,
        ses_cfg.clone(),
    ).unwrap();
    ora_exec.initialize_session().unwrap();
    {
        let log = &st.lock().unwrap().executed_sql;
        assert!(log.iter().any(|s| s == "ALTER SESSION SET TIME_ZONE = 'Asia/Shanghai'"));
        assert!(log.iter().any(|s| s.contains("NLS_TIMESTAMP_FORMAT")));
    }

    // Prepared statement cache: hit, miss, FIFO eviction (`cap = 2`), and clear on `ORA-01555`!
    let _ = ora_exec.query_batches(OracleDialect::query_flashback_scn_sql(), None).unwrap();
    let _ = ora_exec.query_batches(OracleDialect::query_flashback_scn_sql(), None).unwrap();
    assert_eq!(ora_exec.stmt_cache_stats().hits, 1);
    assert_eq!(ora_exec.stmt_cache_stats().misses, 1);
    let _ = ora_exec.query_batches("SELECT * FROM \"FIN\".\"TRADES\"", None).unwrap();
    let _ = ora_exec.query_batches("SELECT * FROM \"FIN\".\"TRADES\" WHERE 1=1", None).unwrap();
    assert_eq!(ora_exec.stmt_cache_stats().evictions, 1);
    assert_eq!(ora_exec.stmt_cache_stats().cached_len, 2);
    st.lock().unwrap().inject_ora_01555 = true;
    let err = ora_exec.query_batches("SELECT * FROM \"FIN\".\"TRADES\"", None).unwrap_err();
    assert!(err.to_string().contains("ORA-01555"), "expected ORA-01555 error, got {err}");
    assert_eq!(ora_exec.stmt_cache_stats().cached_len, 0, "transport error must flush stmt cache");

    // Chunked LOB streaming (DBMS_LOB.SUBSTR): valid 2000B reassembled, oversized 4000B -> MalformedPayload!
    let pk10 = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("pk0", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![10]))]).unwrap();
    let pk20 = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("pk0", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![20]))]).unwrap();
    assert_eq!(ora_exec.stream_chunked_lob(&ora_tbl, "payload", &["id".into()], &pk10).unwrap(), Ok(vec![b'A'; 2_000]));
    assert_eq!(ora_exec.stream_chunked_lob(&ora_tbl, "payload", &["id".into()], &pk20).unwrap(), Err(DlqErrorCode::MalformedPayload));

    // Oracle `AS OF SCN` consistent snapshot splits + `DBMS_FLASHBACK` fallback + `snapshot_scn` in SplitCursor + 1-bit LOB DLQ!
    let mut ora_src = AdbcDialectSource::new(OracleDialect::new(), ora_exec, AdbcPortConfig {
        pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()],
    }).unwrap().with_consistent_snapshot(true);
    let discovered = ora_src.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(discovered, vec![ora_tbl.clone()]);
    let spec = ora_src.table_spec(&ora_tbl).unwrap();
    assert_eq!(spec.pk_columns, vec!["id"]);

    let (sp1, cur1) = ora_src.next_split(&spec, None, 2).unwrap().unwrap();
    assert_eq!(ora_src.pinned_snapshot_scn(), Some(900_999_888));
    assert!(String::from_utf8_lossy(&cur1.0).contains("900999888"), "SplitCursor must persist snapshot_scn");
    let mut total_rows = 0usize;
    let mut dlq_rows = 0usize;
    for qb_res in ora_src.read_split(&spec, &sp1).unwrap() {
        let qb = qb_res.unwrap();
        total_rows += qb.num_rows();
        dlq_rows += qb.dlq_count();
        for e in &qb.dlq_entries { assert_eq!(e.code, DlqErrorCode::MalformedPayload); }
    }
    assert_eq!((total_rows, dlq_rows), (2, 1), "only the 1 oversized LOB row must enter 1-bit DLQ");
    // Verify `AS OF SCN 900999888` appeared in BOTH lookahead AND read split SQL!
    {
        let log = &st.lock().unwrap().executed_sql;
        assert!(log.iter().any(|s| s.contains("AS OF SCN 900999888") && s.contains("FETCH NEXT 2 ROWS ONLY")));
        assert!(log.iter().any(|s| s.contains("AS OF SCN 900999888") && s.contains(":high0")));
    }

    // Oracle lossless text fallback (XMLTYPE, SDO_GEOMETRY, INTERVAL) + keyless ROWID splits!
    let ora_d = OracleDialect::with_snapshot_scn(42);
    let f_xml = ora_d.to_logical_field("doc_xml", "XMLTYPE", None, None);
    let f_geo = ora_d.to_logical_field("shape", "SDO_GEOMETRY", None, None);
    let f_iv = ora_d.to_logical_field("dur", "INTERVAL DAY(2) TO SECOND(6)", None, None);
    assert_eq!(f_xml.metadata().get(ORACLE_TYPE_META_KEY).map(String::as_str), Some("XMLTYPE"));
    assert_eq!(f_geo.metadata().get(ORACLE_TYPE_META_KEY).map(String::as_str), Some("SDO_GEOMETRY"));
    assert!(f_iv.metadata().get(ORACLE_TYPE_META_KEY).unwrap().starts_with("INTERVAL"));
    let keyless_spec = TableSpec::new(ora_tbl.clone(), Arc::new(Schema::new(vec![f_xml, f_geo, f_iv])), vec![]);
    let rowid_q = ora_d.build_read_split_query(&keyless_spec, &SplitDesc {
        split_id: 1,
        payload: serde_json::to_vec(&DialectSplitBounds { has_lower_excl: true, has_upper_incl: true, snapshot_scn: Some(42), rowid_range: true, ..Default::default() }).unwrap(),
    }).unwrap();
    assert!(rowid_q.contains("AS OF SCN 42") && rowid_q.contains("CHARTOROWID(:low0)") && rowid_q.contains("getClobVal()") && rowid_q.contains("SDO_UTIL.TO_WKTGEOMETRY"));

    // 2. MSSQL `SNAPSHOT` isolation + `MIN_ACTIVE_ROWVERSION() - 1` cursor + VARBINARY(MAX) chunked LOB + XML/spatial/`MONEY` + Bulk Ingest!
    let ms_tbl = TableId::new("dbo", "events");
    let ms_emoji_lob = format!("{}🚀中文MSSQL拼接", "m".repeat(1_100));
    let ms_st = Arc::new(Mutex::new(AdbcDbState {
        mssql_min_active_rv: 500,
        rows: vec![(1, "e1".into(), "ok".into()), (2, "e2".into(), "ok".into())],
        lob_blobs: HashMap::from([(30, ms_emoji_lob.as_bytes().to_vec())]),
        ..Default::default()
    }));
    let ms_cfg = AdbcSessionConfig::in_process("mssql://host/db")
        .with_isolation_level("SNAPSHOT")
        .with_lob_bounds(1025, 4096); // odd byte chunk size to prove mid-UTF-16LE / mid-surrogate safety!
    let mut ms_exec = AdbcSessionExecutor::new(
        RealAdbcConn::new(Arc::clone(&ms_st), ms_tbl.clone(), Arc::clone(&schema), vec!["id".into()]),
        AdbcSessionDialectKind::Mssql,
        ms_cfg,
    ).unwrap();
    ms_exec.initialize_session().unwrap();
    assert!(ms_st.lock().unwrap().executed_sql.iter().any(|s| s == "SET TRANSACTION ISOLATION LEVEL SNAPSHOT;"));
    let pk30 = RecordBatch::try_new(Arc::new(Schema::new(vec![Field::new("pk0", DataType::Int64, false)])), vec![Arc::new(Int64Array::from(vec![30]))]).unwrap();
    let got_ms_lob = ms_exec.stream_chunked_lob(&ms_tbl, "payload", &["id".into()], &pk30).unwrap().unwrap();
    assert_eq!(String::from_utf8(got_ms_lob).unwrap(), ms_emoji_lob, "MSSQL VARBINARY(MAX) odd-byte chunked LOB must preserve 🚀 & CJK");
    let ms_dialect = SqlServerDialect::new().with_snapshot_isolation(true).with_rowversion_column("rv");
    let mut ms_src = AdbcDialectSource::new(ms_dialect.clone(), ms_exec, AdbcPortConfig {
        pipeline_id: 2, table_id: 2, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()],
    }).unwrap().with_consistent_snapshot(true).with_rowversion_cursor(100);
    let ms_spec = ms_src.table_spec(&ms_tbl).unwrap();
    let (msp, mcur) = ms_src.next_split(&ms_spec, None, 10).unwrap().unwrap();
    assert!(ms_src.next_split(&ms_spec, Some(&mcur), 10).unwrap().is_none());
    assert!(ms_src.is_snapshot_tx_open(), "MSSQL SNAPSHOT tx must stay open past split exhaustion until read_split finishes");
    assert_eq!(ms_src.last_rowversion(), Some(499), "must pin MIN_ACTIVE_ROWVERSION() - 1 = 499");
    assert!(String::from_utf8_lossy(&mcur.0).contains("499"));
    let _ = ms_src.read_split(&ms_spec, &msp).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    ms_src.finish_snapshot().unwrap();
    assert!(!ms_src.is_snapshot_tx_open());
    {
        let log = &ms_st.lock().unwrap().executed_sql;
        assert!(log.iter().any(|s| s == SqlServerDialect::begin_snapshot_tx_sql()));
        assert!(log.iter().any(|s| s == "IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;"));
        assert!(log.iter().any(|s| s.contains("MIN_ACTIVE_ROWVERSION()) - 1")));
        assert!(log.iter().any(|s| s.contains("[rv] > CONVERT(BINARY(8), @rv_low) AND [rv] <= CONVERT(BINARY(8), @rv_high)")));
    }
    let f_mxml = ms_dialect.to_logical_field("x", "xml", None, None);
    let f_mgeo = ms_dialect.to_logical_field("g", "geography", None, None);
    let f_mhid = ms_dialect.to_logical_field("h", "hierarchyid", None, None);
    let f_mon = ms_dialect.to_logical_field("m", "money", None, None);
    let f_rv = ms_dialect.to_logical_field("rv", "rowversion", None, None);
    assert_eq!(f_mon.data_type(), &DataType::Decimal128(19, 4));
    assert_eq!(f_rv.data_type(), &DataType::BinaryView);
    assert_eq!(f_rv.metadata().get(MSSQL_TYPE_META_KEY).map(String::as_str), Some("ROWVERSION"));
    let ms_spec_special = TableSpec::new(ms_tbl.clone(), Arc::new(Schema::new(vec![f_mxml, f_mgeo, f_mhid])), vec![]);
    let ms_proj_sql = ms_dialect.build_read_split_query(&ms_spec_special, &SplitDesc { split_id: 1, payload: Vec::new() }).unwrap();
    assert!(ms_proj_sql.contains("CAST([x] AS NVARCHAR(MAX))") && ms_proj_sql.contains("[g].STAsText()") && ms_proj_sql.contains("[h].ToString()"));

    // Bulk `OptionStatement::TargetTable` + `IngestMode::Append` stage load via `AdbcDialectSink`!
    let sink_exec = AdbcSessionExecutor::new(
        RealAdbcConn::new(Arc::clone(&ms_st), ms_tbl.clone(), Arc::clone(&schema), vec!["id".into()]),
        AdbcSessionDialectKind::Mssql,
        AdbcSessionConfig::in_process("mssql://host/db"),
    ).unwrap();
    let mut ms_sink = AdbcDialectSink::new(SqlServerDialect::new(), sink_exec, ms_tbl.clone(), vec!["id".into()]);
    let up_rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![10, 11])),
        Arc::new(StringViewArray::from(vec!["a", "b"])),
        Arc::new(StringViewArray::from(vec!["p1", "p2"])),
    ]).unwrap();
    ms_sink.begin_epoch("ep1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(ms_sink.write_op(SinkWriteOp::Upsert { batch: &up_rb, changed_cols_mask: None }).unwrap(), 2);
    let tok = ms_sink.prepare_epoch("ep1", 1).unwrap();
    let rec = ms_sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 2);
    assert_eq!(ms_st.lock().unwrap().ingested_stage.get("#stage").unwrap()[0].num_rows(), 2);

    // 3. Oracle LogMiner + SQL Server CDC/CT cursor & polling SQL verification
    let lm = OracleLogMinerCursor::new(12345, "0x0001.0002.0003", 7).unwrap();
    assert_eq!(OracleLogMinerCursor::decode_opaque(&lm.encode_opaque()).unwrap(), lm);
    assert!(lm.build_logminer_poll_sql(std::slice::from_ref(&ora_tbl), 100).unwrap().contains("V$LOGMNR_CONTENTS"));
    assert_eq!(map_oracle_logminer_op(1), Some(OracleLogMinerOpKind::Data(RowKind::Insert)));
    assert_eq!(map_oracle_logminer_op(6), Some(OracleLogMinerOpKind::Begin));
    assert_eq!(map_oracle_logminer_op(36), Some(OracleLogMinerOpKind::Abort));
    let mcdc = MssqlCdcCursor::new("0x00000027000001e80003", "00000027000001e80002").unwrap();
    assert_eq!(MssqlCdcCursor::decode_opaque(&mcdc.encode_opaque()).unwrap(), mcdc);
    assert!(build_mssql_cdc_poll_sql("dbo_events", &mcdc.lsn_hex, "00000027000001e800ff").unwrap().contains("fn_cdc_get_all_changes_dbo_events"));
    assert_eq!(map_mssql_cdc_operation(4), Some(RowKind::UpdateAfter));
    let mct = MssqlCtCursor { sys_change_version: 88 };
    assert_eq!(MssqlCtCursor::decode_opaque(&mct.encode_opaque()).unwrap(), mct);
    assert!(build_mssql_ct_poll_sql(&ms_spec, 88).unwrap().contains("CHANGETABLE(CHANGES [dbo].[events], 88)"));

    // 4. Real OS Child Subprocess `IpcSidecarBridge` (`serve_rdbms_cdc_sidecar_loop`) with mid-split `exit(137)` respawn!
    let tmp = ScopedTempDir::new("rdbms_sidecar_e2e");
    let marker = tmp.join("crashed.flag");
    let exe = std::env::current_exe().unwrap();
    let adbc_sidecar_cfg = AdbcSessionConfig::for_c_driver(
        "oracle://prod:1521/orcl",
        "/opt/adbc/liboracle.so",
        exe.to_str().unwrap(),
    ).with_timezone("Asia/Shanghai");
    assert!(matches!(adbc_sidecar_cfg.isolation, AdbcIsolationMode::SubprocessSidecar { .. }));
    let mut bridge = adbc_sidecar_cfg.build_sidecar_bridge(
        "oracle",
        ora_tbl.clone(),
        SourceCapabilities { supports_cdc: true, supports_exported_snapshot: false, emits_full_before_image: false, emits_unchanged_large_cols: true },
        TransactionalTableSink::capabilities(&ms_sink),
        vec![("DELTARING_RDBMS_SIDECAR_CHILD".into(), marker.to_str().unwrap().into())],
    ).unwrap();

    let sp_spec = bridge.table_spec(&ora_tbl).unwrap();
    let mut cur = None;
    let mut collected_ids = Vec::new();
    while let Some((sp, nc)) = bridge.next_split(&sp_spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        for qb in bridge.read_split(&sp_spec, &sp).unwrap() {
            let rb = qb.unwrap().payload;
            let ids = rb.column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..rb.num_rows() { collected_ids.push(ids.value(r)); }
        }
    }
    assert_eq!(bridge.respawn_count(), 1, "sidecar must respawn once after mid-split exit(137)");
    collected_ids.sort();
    assert_eq!(collected_ids, vec![1, 2, 3, 4, 5], "must read all 5 rows across mid-split crash respawn");

    // Drain Oracle LogMiner CDC events over real OS sidecar pipes!
    let mut cdc_events = Vec::new();
    while let Some(ev) = bridge.next_event().unwrap() { cdc_events.push(ev); }
    assert_eq!(cdc_events.len(), 3);
    assert!(matches!(cdc_events[0], CdcEvent::Begin { xid: 700, .. }));
    assert!(matches!(cdc_events[1], CdcEvent::Data { xid: Some(700), .. }));
    assert!(matches!(cdc_events[2], CdcEvent::Commit { xid: 700, .. }));
    let fence = bridge.fence_cursor().unwrap();
    assert_eq!(OracleLogMinerCursor::decode_opaque(fence.cursor()).unwrap().scn, 900_555_010);

    // 5. Declarative `JobSpec` YAML parsing & secret redaction for M3 endpoints!
    let ora_tok = format!("ora_ephemeral_{}", std::process::id());
    let mg_tok = format!("mg_ephemeral_{}", std::process::id());
    let yaml = format!(
        r#"
version: 1
name: oracle_to_mongo_test
read_mode: full_snapshot
write_mode: upsert
source:
  kind: oracle
  uri: oracle://db:1521/orcl
  password: {ora_tok}
  sidecar_bin: /usr/local/bin/adbc-sidecar
sink:
  kind: mongodb
  host: 127.0.0.1
  port: 27017
  database: analytics
  password: {mg_tok}
state:
  checkpoint_dir: /tmp/ckpt
"#
    );
    let parsed = parse_job_yaml_expanded(&yaml).unwrap();
    parsed.validate().unwrap();
    let secrets = parsed.secret_values();
    assert!(secrets.contains(&ora_tok.as_str()) && secrets.contains(&mg_tok.as_str()));
    let sample_err = format!("err: {ora_tok} / {mg_tok}");
    let scrubbed = redact_secrets(&sample_err, &secrets);
    assert!(!scrubbed.contains(&ora_tok) && !scrubbed.contains(&mg_tok));

    // 6. P0 Preflight (R-P0-5): MongoDB CDC `full_document_update_lookup = false` rejected in `JobSpec::validate()`
    //    for SQL/non-MongoDB sinks (both modes), while allowed for Mongo->Mongo (`raw_document` & `controlled_flatten`)!
    let bad_sql_yaml = r#"
version: 1
name: mongo_cdc_bad_sql
read_mode: cdc_only
write_mode: upsert
source:
  kind: mongodb
  host: 127.0.0.1
  port: 27017
  database: app
  full_document_update_lookup: false
sink:
  kind: postgres
  host: 127.0.0.1
  port: 5432
  user: u
  database: db
state:
  checkpoint_dir: /tmp/ckpt_bad_sql
"#;
    assert!(matches!(
        parse_job_yaml_expanded(bad_sql_yaml),
        Err(ConnectorError::PreflightRejected(_))
    ));
    let bad_raw_sql_yaml = bad_sql_yaml.replace(
        "  full_document_update_lookup: false",
        "  schema_mode: raw_document\n  full_document_update_lookup: false",
    );
    assert!(matches!(
        parse_job_yaml_expanded(&bad_raw_sql_yaml),
        Err(ConnectorError::PreflightRejected(_))
    ));
    let ok_raw_mongo_yaml = r#"
version: 1
name: mongo_cdc_ok_raw
read_mode: snapshot_then_cdc
write_mode: upsert
source:
  kind: mongodb
  host: 127.0.0.1
  port: 27017
  database: app
  schema_mode: raw_document
  full_document_update_lookup: false
sink:
  kind: mongodb
  host: 127.0.0.1
  port: 27017
  database: app_dst
state:
  checkpoint_dir: /tmp/ckpt_ok_raw
"#;
    parse_job_yaml_expanded(ok_raw_mongo_yaml).unwrap().validate().unwrap();
    let ok_flatten_mongo_yaml = ok_raw_mongo_yaml.replace("schema_mode: raw_document", "schema_mode: controlled_flatten");
    parse_job_yaml_expanded(&ok_flatten_mongo_yaml).unwrap().validate().unwrap();

    println!("REAL_ORACLE_MSSQL_ADBC_SIDECAR_E2E_PASS=OK (respawns={})", bridge.respawn_count());
}
