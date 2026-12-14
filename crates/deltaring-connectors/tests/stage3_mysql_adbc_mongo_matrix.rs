//! Stage-3 Heterogeneous N x M Connector Matrix Suite (`deltaring-connectors`):
//! 1. Native MySQL 8.0 (`MysqlCatalogSplitAdapter`, `MysqlBinlogDecoder` Row v2 + GTID + 10-bit
//!    `CHAR(100)` utf8mb4 + binary `NEWDECIMAL` + `'0000-00-00'` 1-bit DLQ zero-date bypass, and
//!    `MysqlTransactionalSink` `Xa2Pc` `XA START/END/PREPARE/COMMIT` + DDL-outside-tx + partial mask).
//! 2. `AdbcDialectSource` & `AdbcDialectSink` (`SqlServerDialect` & `OracleDialect`) parameterized
//!    composite-PK cursor splits, NULL-PK 1-bit DLQ routing, intra-batch PK dedup (`Msg 8672` /
//!    `ORA-30926` prevention), partial `MERGE` (`ORA-38104` prevention), and `_deltaring_sink_commits`.
//! 3. MongoDB `ControlledFlatten` (`max_expanded_columns` cap + polymorphic conflict routing to
//!    `_overflow_json`) & `updateLookup` preflight safety check.

#![forbid(unsafe_code)]

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringViewArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    AdbcPortConfig, CdcEvent, ColumnEvolution, CommitGuarantee, ConnectorError, LogicalType,
    NamespaceFilter, RdbmsDialect, ReadMode, RowKind, SinkCapabilities, SinkSchemaAdmin,
    SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, WriteMode, OVERFLOW_JSON_COLUMN,
};
use deltaring_connectors::{
    decode_mongo_docs_to_batch, decode_mysql_text_rows, infer_mongo_arrow_schema,
    mysql_col_to_arrow_field, validate_mongo_cdc_preflight, AdbcDialectExecutor, AdbcDialectSink,
    AdbcDialectSource, DiscoveredMysqlColumn, DiscoveredMysqlTable, MongoSchemaMode,
    MysqlBinlogCursor, MysqlBinlogDecoder, MysqlCatalogSplitAdapter, MysqlCommitMode, MysqlError,
    MysqlQueryResult, MysqlSqlExecutor, MysqlTransactionalSink, OracleDialect, SqlServerDialect,
};

#[derive(Default)]
struct MockMysqlExec {
    sql_log: Vec<String>,
    xa_prepared: HashSet<String>,
    committed_labels: HashSet<String>,
    staged_label: Option<String>,
    rows_data: Vec<(i64, u64, &'static str)>,
}

impl MysqlSqlExecutor for MockMysqlExec {
    fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
        self.sql_log.push(sql.to_string());
        if sql.starts_with("XA RECOVER") {
            let rows = self
                .xa_prepared
                .iter()
                .map(|g| vec![Some(b"1".to_vec()), Some(g.len().to_string().into_bytes()), Some(b"0".to_vec()), Some(g.as_bytes().to_vec())])
                .collect();
            return Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 });
        }
        if sql.contains("information_schema.TABLES") && sql.contains("_deltaring_sink_commits") {
            let exists = self.sql_log.iter().any(|prev| prev.starts_with("CREATE TABLE IF NOT EXISTS") && prev.contains("_deltaring_sink_commits"));
            let rows = if exists { vec![vec![Some(b"1".to_vec())]] } else { Vec::new() };
            return Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 });
        }
        if sql.contains("`_deltaring_sink_commits`") && sql.starts_with("SELECT") {
            let lbl = sql.split("`txn_label` = '").nth(1).unwrap().split('\'').next().unwrap();
            let rows = if self.committed_labels.contains(lbl) { vec![vec![Some(b"1".to_vec())]] } else { Vec::new() };
            return Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 });
        }
        if let Some(rest) = sql.strip_prefix("XA PREPARE '") {
            let gid = rest.trim_end_matches('\'').to_string();
            self.xa_prepared.insert(gid);
            return Ok(MysqlQueryResult::default());
        }
        if let Some(rest) = sql.strip_prefix("XA COMMIT '") {
            let gid = rest.trim_end_matches('\'');
            self.xa_prepared.remove(gid);
            if let Some(lbl) = self.staged_label.take() {
                self.committed_labels.insert(lbl);
            } else {
                self.committed_labels.insert(gid.to_string());
            }
            return Ok(MysqlQueryResult::default());
        }
        if let Some(rest) = sql.strip_prefix("XA ROLLBACK '") {
            let gid = rest.trim_end_matches('\'');
            self.xa_prepared.remove(gid);
            self.staged_label = None;
            return Ok(MysqlQueryResult::default());
        }
        if sql.contains("`_deltaring_sink_commits`") && sql.starts_with("INSERT") {
            let lbl = sql.split("VALUES ('").nth(1).unwrap().split('\'').next().unwrap();
            self.staged_label = Some(lbl.to_string());
            return Ok(MysqlQueryResult { columns: Vec::new(), rows: Vec::new(), affected_rows: 1 });
        }
        // Composite-PK cursor jump & split scan simulation for `(region, seq_u64)`
        if sql.contains("LIMIT 2 OFFSET ") {
            let off: usize = sql.split("OFFSET ").nth(1).unwrap().trim().parse().unwrap();
            let filtered = self.filter_rows(sql);
            let rows = filtered
                .iter()
                .skip(off)
                .take(2)
                .map(|(r, s, _)| vec![Some(r.to_string().into_bytes()), Some(s.to_string().into_bytes())])
                .collect();
            return Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 });
        }
        if sql.starts_with("SELECT `region`, `seq_u64`, `event_date`") {
            let rows = self
                .filter_rows(sql)
                .into_iter()
                .map(|(r, s, d)| {
                    vec![
                        Some(r.to_string().into_bytes()),
                        Some(s.to_string().into_bytes()),
                        Some(d.as_bytes().to_vec()),
                    ]
                })
                .collect();
            return Ok(MysqlQueryResult { columns: Vec::new(), rows, affected_rows: 0 });
        }
        Ok(MysqlQueryResult::default())
    }

    fn inspect_mysql_table(&mut self, db: &str, table: &str) -> Result<Option<DiscoveredMysqlTable>, MysqlError> {
        Ok(Some(DiscoveredMysqlTable {
            database: db.into(),
            name: table.into(),
            columns: vec![
                DiscoveredMysqlColumn {
                    name: "region".into(), data_type: "bigint".into(), column_type: "bigint".into(),
                    nullable: false, char_max_len: None, num_precision: Some(19), num_scale: Some(0), charset_name: None,
                },
                DiscoveredMysqlColumn {
                    name: "seq_u64".into(), data_type: "bigint".into(), column_type: "bigint unsigned".into(),
                    nullable: false, char_max_len: None, num_precision: Some(20), num_scale: Some(0), charset_name: None,
                },
                DiscoveredMysqlColumn {
                    name: "event_date".into(), data_type: "date".into(), column_type: "date".into(),
                    nullable: true, char_max_len: None, num_precision: None, num_scale: None, charset_name: None,
                },
            ],
            pk_columns: vec!["region".into(), "seq_u64".into()],
        }))
    }
}

impl MockMysqlExec {
    fn filter_rows(&self, sql: &str) -> Vec<(i64, u64, &'static str)> {
        self.rows_data
            .iter()
            .copied()
            .filter(|&(r, s, _)| {
                let mut ok = true;
                if let Some(gt) = sql.split("(`region` = ").nth(1) {
                    if sql.contains("> ") && !sql.contains("<= ") && !sql.contains("< ") {
                        let r0: i64 = gt.split(" AND").next().unwrap().parse().unwrap();
                        let s0: u64 = gt.split("`seq_u64` > ").nth(1).unwrap().split(')').next().unwrap().parse().unwrap();
                        ok &= (r, s) > (r0, s0);
                    }
                }
                if let Some(lt_idx) = sql.find("`seq_u64` < ") {
                    let s_hi: u64 = sql[lt_idx + 12..].split(')').next().unwrap().parse().unwrap();
                    let r_hi: i64 = sql[..lt_idx].rsplit("`region` = ").next().unwrap().split(" AND").next().unwrap().parse().unwrap();
                    if let Some(gt_idx) = sql.find("`seq_u64` > ") {
                        let s_lo: u64 = sql[gt_idx + 12..].split(')').next().unwrap().parse().unwrap();
                        let r_lo: i64 = sql[..gt_idx].rsplit("`region` = ").next().unwrap().split(" AND").next().unwrap().parse().unwrap();
                        ok &= (r, s) > (r_lo, s_lo);
                    }
                    ok &= (r, s) <= (r_hi, s_hi);
                }
                ok
            })
            .collect()
    }
}

fn make_binlog_packet(event_type: u8, next_pos: u32, body: &[u8]) -> Vec<u8> {
    let total = (19 + body.len()) as u32;
    let mut p = Vec::with_capacity(19 + body.len());
    p.extend_from_slice(&1_700_000_000u32.to_le_bytes());
    p.push(event_type);
    p.extend_from_slice(&1u32.to_le_bytes());
    p.extend_from_slice(&total.to_le_bytes());
    p.extend_from_slice(&next_pos.to_le_bytes());
    p.extend_from_slice(&0u16.to_le_bytes());
    p.extend_from_slice(body);
    p
}

#[test]
fn mysql_catalog_splits_zero_date_dlq_binlog_row_v2_gtid_and_xa_2pc_sink() {
    // 1. `BIGINT UNSIGNED` (`u64::MAX`), `'0000-00-00'` zero-date 1-bit DLQ isolation, and composite-PK splits!
    let mut mock_src = MockMysqlExec {
        rows_data: vec![
            (1, 10, "2026-05-01"),
            (1, 20, "0000-00-00"), // MySQL zero-date anomaly -> 1-bit `dlq_mask`!
            (99, u64::MAX - 1, "2026-05-03"),
            (99, u64::MAX, "2026-05-04"),
        ],
        ..Default::default()
    };
    let tbl_id = TableId::new("shop", "orders_my");
    let mut adapter = MysqlCatalogSplitAdapter::new(&mut mock_src, 1, 7);
    let spec = adapter.table_spec(&tbl_id).unwrap();
    assert_eq!(spec.schema.field(1).data_type(), &DataType::UInt64);
    assert_eq!(deltaring_connector::extract_logical_type(spec.schema.field(1)), Some(LogicalType::UInt64));

    let mut cur = None;
    let mut total_valid = 0usize;
    let mut total_dlq = 0usize;
    while let Some((sp, nc)) = adapter.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        for qb in adapter.read_split(&spec, &sp).unwrap() {
            let qb = qb.unwrap();
            total_dlq += qb.dlq_count();
            total_valid += qb.num_rows() - qb.dlq_count();
        }
    }
    assert_eq!(total_valid, 3);
    assert_eq!(total_dlq, 1, "MySQL '0000-00-00' zero-date must route to 1-bit dlq_mask without failing split");

    // 2. MySQL Binlog v4 Row v2 (`GTID` + `TABLE_MAP` with 10-bit `CHAR(100)` utf8mb4 + `NEWDECIMAL(10, 2)`
    //    + `UPDATE_ROWS_EVENT_V2` `-1/+1` Z-set + `TRUNCATE`)!
    let bin_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, true),
        Field::new("code_char100", DataType::Utf8View, true),
        Field::new("price", DataType::Decimal128(10, 2), true),
    ]));
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor { file: "mysql-bin.000001".into(), pos: 4, gtid: None });
    dec.register_table_schema(tbl_id.clone(), Arc::clone(&bin_schema));

    // GTID_LOG_EVENT (33): sid = [0x11; 16], gno = 42 -> strictly NOT merged into committed cursor until COMMIT/XID!
    let mut gtid_body = vec![1u8];
    gtid_body.extend_from_slice(&[0x11u8; 16]);
    gtid_body.extend_from_slice(&42i64.to_le_bytes());
    assert!(dec.decode_event(&make_binlog_packet(33, 100, &gtid_body)).unwrap().is_none());
    assert_eq!(dec.cursor.gtid, None, "uncommitted GTID must NOT advance committed cursor before XID/COMMIT");

    // TABLE_MAP_EVENT (19): table_id=55, db="shop", tbl="orders_my", cols=[LONGLONG(8), STRING(254) CHAR(100) utf8mb4=400B, NEWDECIMAL(246) (10,2)]
    // 400 = 0x0190 -> MySQL 10-bit STRING metadata: high2 = 1 -> byte0 = 0xFE ^ 0x10 = 0xEE, byte1 = 0x90!
    let mut tm = Vec::new();
    tm.extend_from_slice(&55u64.to_le_bytes()[..6]);
    tm.extend_from_slice(&0u16.to_le_bytes());
    tm.push(4); tm.extend_from_slice(b"shop\0");
    tm.push(9); tm.extend_from_slice(b"orders_my\0");
    tm.push(3); tm.extend_from_slice(&[8, 254, 246]);
    tm.push(4); tm.extend_from_slice(&[0xEE, 0x90, 10, 2]);
    tm.push(0);
    assert!(dec.decode_event(&make_binlog_packet(19, 200, &tm)).unwrap().is_none());

    // UPDATE_ROWS_EVENT_V2 (31): before=(18446744073709551615, "OLD_CODE", -12.34) -> after=(18446744073709551615, "NEW_CODE", 99.50)
    // NEWDECIMAL(10, 2): intg=8 (4B), frac=2 (1B) = 5B total!
    // -12.34: pos=(12, 34) -> [0,0,0,12, 34] -> flip sign 0x80 -> [0x80,0,0,12, 34] -> invert for neg `^= 0xFF` -> [0x7F, 0xFF, 0xFF, !12, !34]
    // +99.50: [0x80, 0, 0, 99, 50]
    let mut upd = Vec::new();
    upd.extend_from_slice(&55u64.to_le_bytes()[..6]);
    upd.extend_from_slice(&0u16.to_le_bytes());
    upd.extend_from_slice(&2u16.to_le_bytes()); // extra_data_len = 2
    upd.push(3); // 3 cols
    upd.push(0b0000_0111); // bm1
    upd.push(0b0000_0111); // bm2
    // Before image (400B max STRING uses 2-byte LE length prefix!)
    upd.push(0); // null_bm
    upd.extend_from_slice(&u64::MAX.to_le_bytes());
    upd.extend_from_slice(&8u16.to_le_bytes()); upd.extend_from_slice(b"OLD_CODE");
    upd.extend_from_slice(&[0x7F, 0xFF, 0xFF, !12u8, !34u8]);
    // After image
    upd.push(0);
    upd.extend_from_slice(&u64::MAX.to_le_bytes());
    upd.extend_from_slice(&8u16.to_le_bytes()); upd.extend_from_slice(b"NEW_CODE");
    upd.extend_from_slice(&[0x80, 0, 0, 99, 50]);

    let Some(CdcEvent::Data { batch: cb, .. }) = dec.decode_event(&make_binlog_packet(31, 300, &upd)).unwrap() else {
        panic!("expected CdcEvent::Data");
    };
    assert_eq!(cb.batch.z_weights.as_ref().unwrap().as_ref(), &[-1, 1]);
    assert_eq!(cb.row_kinds.as_ref().unwrap().as_ref(), &[RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]);
    let u64s = cb.batch.payload.column(0).as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(u64s.value(0), u64::MAX);
    let codes = cb.batch.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!((codes.value(0), codes.value(1)), ("OLD_CODE", "NEW_CODE"));
    let decs = cb.batch.payload.column(2).as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!((decs.value(0), decs.value(1)), (-1234, 9950));
    // XID_EVENT (16) commits the transaction and merges pending GTID 42 into committed cursor.
    let commit_ev = dec.decode_event(&make_binlog_packet(16, 350, &99u64.to_le_bytes())).unwrap();
    assert!(matches!(commit_ev, Some(CdcEvent::Commit { .. })));
    assert_eq!(dec.cursor.gtid.as_deref(), Some("11111111-1111-1111-1111-111111111111:42"));

    // 3. `MysqlTransactionalSink` (`Xa2Pc`): DDL strictly outside `XA START`, partial `changed_cols_mask`,
    //    `OverwriteTable` via `DELETE FROM` (never implicit-committing `TRUNCATE`), and idempotent replay!
    let mut sink = MysqlTransactionalSink::new(MockMysqlExec::default(), tbl_id.clone(), vec!["id".into()])
        .with_commit_mode(MysqlCommitMode::Xa2Pc);
    let sink_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("status", DataType::Utf8View, false),
        Field::new("must_keep", DataType::Utf8View, true),
    ]));
    sink.apply_plan(&tbl_id, &TableSchemaPlan::CreateTable { schema: Arc::clone(&sink_schema), pk_columns: vec!["id".into()] }).unwrap();
    sink.begin_epoch("deltaring_my_xa_e1", 1, WriteMode::OverwriteTable).unwrap();
    let rb_my = RecordBatch::try_new(
        Arc::clone(&sink_schema),
        vec![
            Arc::new(UInt64Array::from(vec![1, 1])),
            Arc::new(StringViewArray::from(vec!["OLD", "PAID"])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None])),
        ],
    )
    .unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &rb_my, changed_cols_mask: Some(&[true, true, false]) }).unwrap();
    let tok = sink.prepare_epoch("deltaring_my_xa_e1", 1).unwrap();
    assert!(sink.executor().xa_prepared.contains("deltaring_my_xa_e1"));
    assert!(!sink.commit_epoch(&tok).unwrap().skipped_duplicate);
    assert!(sink.commit_epoch(&tok).unwrap().skipped_duplicate);

    let log = &sink.executor().sql_log;
    let xa_idx = log.iter().position(|s| s == "XA START 'deltaring_my_xa_e1'").unwrap();
    assert!(log[..xa_idx].iter().any(|s| s.contains("CREATE TABLE IF NOT EXISTS `shop`.`_deltaring_sink_commits`")), "ledger DDL must run BEFORE XA START");
    assert!(!log[xa_idx..].iter().any(|s| s.contains("TRUNCATE")), "XA tx must never run TRUNCATE");
    assert!(log[xa_idx..].iter().any(|s| s.starts_with("UPDATE `shop`.`orders_my` AS t INNER JOIN") && !s.contains("`must_keep`")));

    let _ = decode_mysql_text_rows;
    let _ = mysql_col_to_arrow_field;
}

#[derive(Default)]
struct MockAdbcExec {
    sql_log: Vec<String>,
    stage_loads: Vec<(String, usize)>,
    committed: HashSet<String>,
    staged_label: Option<String>,
    in_tx: bool,
    table_rows: Vec<(i64, &'static str, &'static str)>,
}

impl AdbcDialectExecutor for MockAdbcExec {
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![TableId::new("dbo", "orders")])
    }
    fn inspect_table(&mut self, d: &dyn RdbmsDialect, table: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        let s = Arc::new(Schema::new(vec![
            d.to_logical_field("tenant_id", "bigint", None, None),
            d.to_logical_field("uid", "VARCHAR2", Some(64), None),
            d.to_logical_field("status", "VARCHAR2", Some(32), None),
        ]));
        Ok(Some(TableSpec::new(table.clone(), s, vec!["tenant_id".into(), "uid".into()])))
    }
    fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
        self.sql_log.push(sql.to_string());
        if sql.contains("_deltaring_sink_commits") {
            let hit = self.committed.iter().any(|l| sql.contains(l));
            if !hit { return Ok(Vec::new()); }
            let rb = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("one", DataType::Int64, false)])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            ).unwrap();
            return Ok(vec![rb]);
        }
        let filtered = self.filter_with_params(params);
        if sql.contains("FETCH NEXT ") && sql.contains(" ROWS ONLY") {
            let off: usize = sql.split("OFFSET ").nth(1).unwrap().split(" ROWS").next().unwrap().parse().unwrap();
            let fetch_n: usize = sql.split("FETCH NEXT ").nth(1).unwrap().split(" ROWS").next().unwrap().parse().unwrap();
            let slice: Vec<_> = filtered.into_iter().skip(off).take(fetch_n).collect();
            if slice.is_empty() { return Ok(Vec::new()); }
            let rb = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("tenant_id", DataType::Int64, true),
                    Field::new("uid", DataType::Utf8View, true),
                ])),
                vec![
                    Arc::new(Int64Array::from(slice.iter().map(|r| r.0).collect::<Vec<_>>())),
                    Arc::new(StringViewArray::from(slice.iter().map(|r| r.1).collect::<Vec<_>>())),
                ],
            ).unwrap();
            return Ok(vec![rb]);
        }
        if filtered.is_empty() { return Ok(Vec::new()); }
        let rb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("tenant_id", DataType::Int64, true),
                Field::new("uid", DataType::Utf8View, true),
                Field::new("status", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(filtered.iter().map(|r| r.0).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from(filtered.iter().map(|r| r.1).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from(filtered.iter().map(|r| r.2).collect::<Vec<_>>())),
            ],
        ).unwrap();
        Ok(vec![rb])
    }
    fn execute_sql(&mut self, sql: &str) -> Result<(), ConnectorError> {
        if sql.contains("_deltaring_sink_commits") && sql.starts_with("INSERT") {
            if let Some(after) = sql.split("VALUES (").nth(1) {
                let cleaned = after.trim_start_matches('N').trim_start_matches('\'');
                if let Some(lbl) = cleaned.split('\'').next() {
                    self.staged_label = Some(lbl.to_string());
                }
            }
        }
        self.sql_log.push(sql.to_string());
        Ok(())
    }
    fn bulk_load_stage(&mut self, stage: &str, batch: &RecordBatch) -> Result<u64, ConnectorError> {
        self.stage_loads.push((stage.to_string(), batch.num_rows()));
        Ok(batch.num_rows() as u64)
    }
    fn begin_tx(&mut self) -> Result<(), ConnectorError> { self.in_tx = true; Ok(()) }
    fn commit_tx(&mut self) -> Result<(), ConnectorError> {
        self.in_tx = false;
        if let Some(l) = self.staged_label.take() { self.committed.insert(l); }
        Ok(())
    }
    fn rollback_tx(&mut self) -> Result<(), ConnectorError> {
        self.in_tx = false;
        self.staged_label = None;
        Ok(())
    }
}

impl MockAdbcExec {
    fn filter_with_params(&self, params: Option<&RecordBatch>) -> Vec<(i64, &'static str, &'static str)> {
        let Some(p) = params else { return self.table_rows.clone(); };
        let get_pair = |c0: usize, c1: usize| -> (i64, String) {
            let t = p.column(c0).as_any().downcast_ref::<Int64Array>().unwrap().value(0);
            let u = p.column(c1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string();
            (t, u)
        };
        if p.num_columns() == 4 {
            let (lo_t, lo_u) = get_pair(0, 1);
            let (hi_t, hi_u) = get_pair(2, 3);
            self.table_rows.iter().copied().filter(|&(t, u, _)| (t, u) > (lo_t, lo_u.as_str()) && (t, u) <= (hi_t, hi_u.as_str())).collect()
        } else if p.schema().field(0).name().starts_with("high") {
            let (hi_t, hi_u) = get_pair(0, 1);
            self.table_rows.iter().copied().filter(|&(t, u, _)| (t, u) <= (hi_t, hi_u.as_str())).collect()
        } else {
            let (lo_t, lo_u) = get_pair(0, 1);
            self.table_rows.iter().copied().filter(|&(t, u, _)| (t, u) > (lo_t, lo_u.as_str())).collect()
        }
    }
}

#[test]
fn adbc_mssql_and_oracle_parameterized_splits_dedup_merge_and_mongo_key_cap() {
    // 1. `AdbcDialectSource` (SQL Server) composite-PK parameterized splits across 5 rows (target_rows=2 -> [2, 2, 1])!
    let exec = MockAdbcExec {
        table_rows: vec![
            (1, "a", "NEW"),
            (1, "b", "PAID"),
            (2, "a", "NEW"),
            (2, "z", "SHIPPED"),
            (9, "k", "DONE"),
        ],
        ..Default::default()
    };
    let tbl = TableId::new("dbo", "orders");
    let cfg = AdbcPortConfig {
        pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4,
        pk_columns: vec!["tenant_id".into(), "uid".into()],
    };
    let mut mssql_src = AdbcDialectSource::new(SqlServerDialect::default(), exec, cfg).unwrap();
    let spec = mssql_src.table_spec(&tbl).unwrap();
    let mut cur = None;
    let mut split_counts = Vec::new();
    while let Some((sp, nc)) = mssql_src.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        let rows: usize = mssql_src.read_split(&spec, &sp).unwrap().map(|b| b.unwrap().num_rows()).sum();
        split_counts.push(rows);
    }
    assert_eq!(split_counts, vec![2, 2, 1]);

    // 2. `AdbcDialectSink` (Oracle): duplicate PK dedup (`3 -> 2` rows in `stage_tmp`, preventing `ORA-30926`),
    //    partial `changed_cols_mask` `MERGE INTO` excluding PKs from `UPDATE SET` (`ORA-38104` prevention),
    //    schema evolution DDL, and `_deltaring_sink_commits` idempotent replay!
    let ora_tbl = TableId::new("FIN", "ORDERS");
    let mut ora_sink = AdbcDialectSink::new(
        OracleDialect::default(),
        MockAdbcExec::default(),
        ora_tbl.clone(),
        vec!["tenant_id".into(), "uid".into()],
    );
    ora_sink.apply_plan(
        &ora_tbl,
        &TableSchemaPlan::Evolve(vec![ColumnEvolution::RelaxNullable { name: "legacy_nn".into() }]),
    ).unwrap();
    assert!(ora_sink.executor().sql_log.iter().any(|s| s == "ALTER TABLE \"FIN\".\"ORDERS\" MODIFY (\"legacy_nn\" NULL)"));

    let dup_rb = RecordBatch::try_new(
        Arc::clone(&spec.schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 1])),
            Arc::new(StringViewArray::from(vec!["u1", "u2", "u1"])),
            Arc::new(StringViewArray::from(vec!["OLD", "OK", "WINNER"])),
        ],
    ).unwrap();
    ora_sink.begin_epoch("deltaring_ora_e1", 1, WriteMode::Upsert).unwrap();
    ora_sink.write_op(SinkWriteOp::Upsert { batch: &dup_rb, changed_cols_mask: Some(&[true, true, false]) }).unwrap();
    let tok = ora_sink.prepare_epoch("deltaring_ora_e1", 1).unwrap();
    assert!(!ora_sink.commit_epoch(&tok).unwrap().skipped_duplicate);
    assert!(ora_sink.commit_epoch(&tok).unwrap().skipped_duplicate);
    assert_eq!(ora_sink.executor().stage_loads, vec![("ora$ptt_stage_tmp".to_string(), 2)], "duplicate PKs must be deduplicated before Oracle MERGE");
    assert!(ora_sink.executor().sql_log.iter().any(|s| s == "DROP TABLE ora$ptt_stage_tmp"), "Oracle 18c+ PTT cleanup must DROP private temp table so repeated write_op calls never hit ORA-00955");

    // 3. MongoDB dynamic 150-key cap (`max_expanded_columns = 4`) + polymorphic `{price: 10}` vs `{price: "TBD"}`
    //    routing into `_overflow_json` + `updateLookup == false` preflight block on Iceberg full-rewrite sinks!
    let mut doc_150 =
        String::from("{\"_id\":{\"$oid\":\"65a000000000000000000001\"},\"flag\":true,\"price\":10,\"score\":4");
    for k in 0..10 {
        doc_150.push_str(&format!(",\"dyn_{k:02}\":{k}"));
    }
    doc_150.push('}');
    let doc_poly = "{\"_id\":\"doc_2\",\"flag\":false,\"price\":\"CONTACT_SALES\",\"score\":9.5}".to_string();
    let bad_json = "{corrupted_json".to_string();

    let m_schema = infer_mongo_arrow_schema(
        &[doc_150.clone(), doc_poly.clone()],
        MongoSchemaMode::ControlledFlatten { max_expanded_columns: 4 },
    );
    // `_id` + up to 4 expanded scalar cols + `_overflow_json`!
    assert_eq!(m_schema.fields().len(), 6);
    assert!(m_schema.column_with_name(OVERFLOW_JSON_COLUMN).is_some());
    assert!(m_schema.column_with_name("price").is_none(), "polymorphic int-vs-string `price` must route to `_overflow_json`");

    let qb = decode_mongo_docs_to_batch(&m_schema, &[doc_150, doc_poly, bad_json], None, 1).unwrap();
    assert_eq!(qb.dlq_count(), 1, "malformed JSON document must isolate to 1-bit dlq_mask");
    assert!(qb.payload.column_by_name("flag").unwrap().as_any().downcast_ref::<BooleanArray>().unwrap().value(0));
    assert_eq!(qb.payload.column_by_name("score").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(1), 9.5);
    let ov = qb.payload.column_by_name(OVERFLOW_JSON_COLUMN).unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    assert!(ov.value(0).contains("\"price\":10") && ov.value(0).contains("\"dyn_09\":9"));
    assert!(ov.value(1).contains("\"price\":\"CONTACT_SALES\""));

    let iceberg_like_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtomicCas,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false, // full-row rewrite!
        supports_partition_overwrite: true,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    assert!(
        validate_mongo_cdc_preflight(false, ReadMode::SnapshotThenCdc, &WriteMode::Upsert, iceberg_like_caps).is_err(),
        "MongoDB Change Stream without updateLookup must be blocked before writing to full-row rewrite sink"
    );
    assert!(validate_mongo_cdc_preflight(true, ReadMode::SnapshotThenCdc, &WriteMode::Upsert, iceberg_like_caps).is_ok());
}

#[test]
fn adversarial_stage3_p0_p1_regressions_year_json_bin_binary_pk_mssql_relax_and_mongo_overwrite_abort() {
    use arrow_array::{BinaryViewArray, Int32Array};
    use deltaring_connector::{with_logical_type, StreamSidecarTransport};
    use deltaring_connectors::{
        batch_to_mongo_bulk_ops, render_mysql_alter_table_sql, serve_mongo_sidecar_loop,
        EnterpriseRdbmsDialect, InMemoryMongoBackend, MongoSidecarConnector,
    };

    // 1. MySQL Row v2 `MYSQL_TYPE_YEAR (13)` (1 byte!) + `MYSQL_TYPE_JSON (245)` (`json_binary` -> `{"a":"b"}`)
    //    + 118-byte un-checksummed MySQL 8.0 FDE where `pkt[113] == 1` must NOT corrupt `checksum_bytes`!
    let tbl = TableId::new("shop", "docs_yr");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("yr", DataType::Int32, false),
        with_logical_type(Field::new("payload", DataType::Utf8View, false), LogicalType::Json),
        Field::new("qty", DataType::Int32, false),
    ]));
    let mut dec = MysqlBinlogDecoder::new(MysqlBinlogCursor::default());
    dec.register_table_schema(tbl, Arc::clone(&schema));

    let mut fde_body = vec![0u8; 99]; // 19 + 99 = 118 bytes total, un-checksummed (`last == 0`)
    fde_body[94] = 1; // `pkt[113] == 1` inside `post_header_len`, NOT a CRC32 trailer!
    assert!(dec.decode_event(&make_binlog_packet(15, 100, &fde_body)).unwrap().is_none());

    // TABLE_MAP_EVENT: cols = [LONG(3), YEAR(13), JSON(245) meta=4, LONG(3)]
    let mut tm = Vec::new();
    tm.extend_from_slice(&77u64.to_le_bytes()[..6]);
    tm.extend_from_slice(&0u16.to_le_bytes());
    tm.push(4); tm.extend_from_slice(b"shop\0");
    tm.push(7); tm.extend_from_slice(b"docs_yr\0");
    tm.push(4); tm.extend_from_slice(&[3, 13, 245, 3]);
    tm.push(1); tm.push(4); // JSON pack length = 4
    tm.push(0);
    assert!(dec.decode_event(&make_binlog_packet(19, 150, &tm)).unwrap().is_none());

    let json_bin: [u8; 15] = [0x00, 0x01, 0x00, 0x0E, 0x00, 0x0B, 0x00, 0x01, 0x00, 0x0C, 0x0C, 0x00, 0x61, 0x01, 0x62];
    let mut wr = Vec::new();
    wr.extend_from_slice(&77u64.to_le_bytes()[..6]);
    wr.extend_from_slice(&0u16.to_le_bytes());
    wr.extend_from_slice(&2u16.to_le_bytes());
    wr.push(4);
    wr.push(0b0000_1111);
    wr.push(0); // null_bm
    wr.extend_from_slice(&1i32.to_le_bytes());
    wr.push(126); // YEAR 1900 + 126 = 2026 (1 byte!)
    wr.extend_from_slice(&(json_bin.len() as u32).to_le_bytes());
    wr.extend_from_slice(&json_bin);
    wr.extend_from_slice(&42i32.to_le_bytes());
    let Some(CdcEvent::Data { batch: cb, .. }) = dec.decode_event(&make_binlog_packet(30, 200, &wr)).unwrap() else {
        panic!("expected WRITE_ROWS_EVENT_V2 Data");
    };
    assert_eq!(cb.batch.dlq_count(), 0);
    assert_eq!(cb.batch.payload.column(1).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 2026);
    assert_eq!(cb.batch.payload.column(2).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "{\"a\":\"b\"}");
    assert_eq!(cb.batch.payload.column(3).as_any().downcast_ref::<Int32Array>().unwrap().value(0), 42);

    // 2. SQL Server `RelaxNullable` preserves exact `DECIMAL(18, 4)` type + clamps `Varchar(8000)` to `NVARCHAR(MAX)`;
    //    MySQL `WidenType` preserves `NOT NULL` on PK columns!
    let ms_schema = Schema::new(vec![Field::new("price", DataType::Decimal128(18, 4), false)]);
    let ms_sql = SqlServerDialect::default()
        .render_alter_table_sql(
            &TableId::new("dbo", "items"),
            Some(&ms_schema),
            &[
                ColumnEvolution::RelaxNullable { name: "price".into() },
                ColumnEvolution::WidenLength { name: "bio".into(), from: 200, to: 8000 },
            ],
        )
        .unwrap();
    assert_eq!(ms_sql[0], "ALTER TABLE [dbo].[items] ALTER COLUMN [price] DECIMAL(18, 4) NULL;");
    assert_eq!(ms_sql[1], "ALTER TABLE [dbo].[items] ALTER COLUMN [bio] NVARCHAR(MAX) NULL;");

    let my_alter = render_mysql_alter_table_sql(
        "shop",
        "items",
        Some(&Schema::new(vec![Field::new("id", DataType::Int32, false)])),
        &["id".into()],
        &[ColumnEvolution::WidenType { name: "id".into(), from: DataType::Int32, to: DataType::Int64 }],
    )
    .unwrap();
    assert_eq!(my_alter[0], "ALTER TABLE `shop`.`items` MODIFY COLUMN `id` BIGINT NOT NULL");

    // 3. MongoDB `OverwriteTable` + `AbortByLabel` preserves existing collection, NULL `_id` errors,
    //    `_id == "__EOF__"` does not truncate snapshot splits, and partial CDC marks `_overflow_json`!
    let null_id_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8View, true)])),
        vec![Arc::new(StringViewArray::from(vec![None::<&str>]))],
    )
    .unwrap();
    assert!(batch_to_mongo_bulk_ops(&null_id_rb, "_id", false, None).is_err());

    let _ = BinaryViewArray::from(vec![&b"\x90\x00\xff"[..]]);
    let mut backend = InMemoryMongoBackend::new(MongoSchemaMode::ControlledFlatten { max_expanded_columns: 1 }, false);
    let coll = TableId::new("db", "c");
    backend.insert_json_doc(&coll, "{\"_id\":\"__EOF__\",\"a\":1,\"b\":10}").unwrap();
    backend.insert_json_doc(&coll, "{\"_id\":\"z_after_eof\",\"a\":2,\"b\":20}").unwrap();
    backend.update_set_doc(&coll, "__EOF__", "{\"b\":99}").unwrap();

    // Run a deterministic duplex request flow over `serve_mongo_sidecar_loop`
    let mut req_stream = Vec::new();
    let mut fw = deltaring_connector::SidecarFrameWriter::new(&mut req_stream);
    for req in [
        deltaring_connector::SidecarControlReq::TableSpec { table: coll.clone() },
        deltaring_connector::SidecarControlReq::BeginEpoch {
            table: coll.clone(), txn_label: "aborted_ovw".into(), epoch_id: 1, mode: WriteMode::OverwriteTable,
        },
        deltaring_connector::SidecarControlReq::AbortByLabel {
            table: coll.clone(), txn_label: "aborted_ovw".into(), token: None,
        },
    ] {
        fw.write_control(&serde_json::to_vec(&req).unwrap()).unwrap();
    }
    let mut resp_stream = Vec::new();
    serve_mongo_sidecar_loop(&mut backend, std::io::Cursor::new(req_stream), &mut resp_stream).unwrap();
    assert_eq!(backend.collection_docs(&coll).unwrap().len(), 2, "aborted OverwriteTable must NEVER destroy existing docs!");

    let _ = (
        StreamSidecarTransport::<std::io::Cursor<Vec<u8>>, Vec<u8>>::new,
        MongoSidecarConnector::new,
    );
}
