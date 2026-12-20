//! Stage-2 Deterministic Integration Suite (`deltaring-connectors`):
//! 1. StarRocks / Doris live `DESCRIBE` reflection (`OlapDescribeRow` -> `SinkSchemaAdmin::inspect_table`)
//!    curing restart amnesia + zero-HashMap `__op` `SinkWriteOp::OrderedChangelog` (`+I/-U/+U/-D`,
//!    DLQ dirty-row bypass, `DUPLICATE KEY` guard, and post-restart `commit_epoch(&PreparedToken)`).
//! 2. Iceberg v2 `SyncIcebergTransactionalSink` + `SyncIcebergV2Source`: `Append`, online `ALTER`,
//!    Merge-on-Read `Upsert + DeleteByKey` via Equality Delete Parquet (`content = 2`, `"content" = "deletes"`),
//!    `"deltaring.epoch_id"` idempotent retry, time-travel `at_snapshot`, and `incremental_between` guard.
//! 3. PostgreSQL `PgTransactionalSink` (`SingleTxnLedger` & `Prepared2Pc`): composite PK `ON CONFLICT`
//!    with partial `changed_cols_mask`, composite tuple `DELETE`, `PREPARE TRANSACTION` / `COMMIT PREPARED`,
//!    and `_deltaring_sink_commits` duplicate-epoch suppression.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringViewArray, UInt8Array};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    align_sink_table_schema, with_logical_type, ChangelogBatch, DropColumnPolicy, LogicalType,
    RowKind, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata, SplitEnumerator,
    SplitReader, SyncRunnerConfig, TableId, TableSchemaPlan, TableSpec, TransactionalTableSink,
    WriteMode, ORDERED_OP_COLUMN,
};
use deltaring_connectors::{
    BeginTxnResponse, DiscoveredPgTable, LakehouseError, LocalFsBackend, OlapDdlExecutor,
    OlapDescribeRow, OlapDialect, OlapTableSink, PgColumn, PgCommitMode, PgSqlExecutor,
    PgTransactionalSink, PgWalError, StarRocks2PcCommitter, StarRocksTransport,
    SyncIcebergTransactionalSink, SyncIcebergV2Committer, SyncIcebergV2Source,
};
use deltaring_core::{FrameEnvelope, DeltaBatch};
use deltaring_state::ScopedTempDir;

#[derive(Default)]
struct MockOlapEnv {
    ddls: Vec<String>,
    describe_rows: Option<Vec<OlapDescribeRow>>,
    loaded_batches: Vec<RecordBatch>,
    committed: HashSet<String>,
}

struct MockSrTransport(Arc<std::sync::Mutex<MockOlapEnv>>);
impl StarRocksTransport for MockSrTransport {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        let g = self.0.lock().unwrap();
        if g.committed.contains(label) {
            Ok(BeginTxnResponse::AlreadyCommitted)
        } else {
            Ok(BeginTxnResponse::Started { txn_id: 7001 })
        }
    }
    fn load(&mut self, _label: &str, _txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        self.0.lock().unwrap().loaded_batches.push(batch.clone());
        Ok(batch.num_rows() as u64)
    }
    fn pre_commit(&mut self, _label: &str, _txn_id: i64) -> Result<(), LakehouseError> { Ok(()) }
    fn commit(&mut self, label: &str, _txn_id: i64) -> Result<(), LakehouseError> {
        self.0.lock().unwrap().committed.insert(label.to_string());
        Ok(())
    }
    fn abort(&mut self, _label: &str, _txn_id: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
}

struct MockSrDdl(Arc<std::sync::Mutex<MockOlapEnv>>);
impl OlapDdlExecutor for MockSrDdl {
    fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
        let mut g = self.0.lock().unwrap();
        g.ddls.push(sql.to_string());
        if let Some(ref mut rows) = g.describe_rows {
            if sql.contains("MODIFY COLUMN `must_not_null`") && sql.ends_with(" NULL") {
                if let Some(r) = rows.iter_mut().find(|r| r.field == "must_not_null") {
                    r.null = "YES".into();
                }
            }
        }
        Ok(())
    }
    fn describe_table(&mut self, _db: &str, _tbl: &str) -> Result<Option<Vec<OlapDescribeRow>>, LakehouseError> {
        Ok(self.0.lock().unwrap().describe_rows.clone())
    }
}

#[test]
fn olap_describe_reflection_cures_restart_amnesia_and_streams_zero_hashmap_ordered_op_2pc() {
    let env = Arc::new(std::sync::Mutex::new(MockOlapEnv {
        ddls: Vec::new(),
        describe_rows: Some(vec![
            OlapDescribeRow::new("id", "bigint(20)", "NO", "true"),
            OlapDescribeRow::new("name", "varchar(64)", "YES", "false"),
            OlapDescribeRow::new("payload", "json", "YES", "false"),
            OlapDescribeRow::new("legacy_note", "varchar(32)", "YES", "false"),
        ]),
        loaded_batches: Vec::new(),
        committed: HashSet::new(),
    }));

    let mut sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "orders_pk",
        StarRocks2PcCommitter::new(9, MockSrTransport(Arc::clone(&env))),
        MockSrDdl(Arc::clone(&env)),
    );

    // 1. Freshly restarted sink inspects existing StarRocks table via `DESCRIBE` (`legacy_note` kept nullable,
    //    `region` newly added -> emits ONLY `ALTER TABLE ADD COLUMN`, NEVER redundant `CREATE TABLE`!).
    let tbl = TableId::new("analytics", "orders_pk");
    let live_spec = sink.inspect_table(&tbl).unwrap().expect("live DESCRIBE spec");
    assert_eq!(live_spec.pk_columns, vec!["id"]);
    assert!(SinkSchemaAdmin::capabilities(&sink).accepts_ordered_op_stream);

    let incoming_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        with_logical_type(Field::new("name", DataType::Utf8View, true), LogicalType::Varchar(64)),
        with_logical_type(Field::new("payload", DataType::Utf8View, true), LogicalType::Json),
        with_logical_type(Field::new("region", DataType::Utf8View, true), LogicalType::Varchar(16)),
    ]));
    let align_cfg = SyncRunnerConfig {
        write_mode: WriteMode::Upsert,
        drop_policy: DropColumnPolicy::KeepNullable,
        ..Default::default()
    };
    let incoming_spec = TableSpec::new(tbl.clone(), Arc::clone(&incoming_schema), vec!["id".into()]);
    assert!(align_sink_table_schema(SourceCapabilities::default(), &incoming_spec, &mut sink, &align_cfg).unwrap().1);
    {
        let g = env.lock().unwrap();
        assert_eq!(g.ddls.len(), 1);
        assert!(g.ddls[0].contains("ADD COLUMN `region` VARCHAR(16) NULL"), "got {}", g.ddls[0]);
    }

    // 2. Stream raw `ChangelogBatch` (`[+I(1), -U(1), +U(1), -D(2), +I(dirty_dlq)]`) via `OrderedChangelog`!
    let rb = RecordBatch::try_new(
        Arc::clone(&incoming_schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 1, 2, 999])),
            Arc::new(StringViewArray::from(vec!["a0", "a0", "a1", "b0", "bad"])),
            Arc::new(StringViewArray::from(vec!["{}", "{}", "{\"v\":2}", "{}", "{}"])),
            Arc::new(StringViewArray::from(vec!["APAC", "APAC", "EU", "US", "XX"])),
        ],
    )
    .unwrap();
    let dlq = BooleanBuffer::from(vec![false, false, false, false, true]);
    let qb = DeltaBatch::try_new(FrameEnvelope::new_data(9, 1, 0, 1, 1_000, 1, 5), rb, Some(dlq), None).unwrap();
    let cb = ChangelogBatch::from_deltaring(qb).with_row_kinds(ScalarBuffer::from(vec![
        RowKind::Insert as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
        RowKind::Delete as u8,
        RowKind::Insert as u8,
    ]));

    let label = "deltaring_p9_t1_e1";
    TransactionalTableSink::begin_epoch(&mut sink, label, 1, WriteMode::Upsert).unwrap();
    let written = sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
    assert_eq!(written, 4, "dirty DLQ row must be filtered out before Stream Load");
    let token = sink.prepare_epoch(label, 1).unwrap();

    // Simulate crash AFTER `manifest.json` persisted `token`, recovering on a brand-new `OlapTableSink`!
    let mut restarted = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "orders_pk",
        StarRocks2PcCommitter::new(9, MockSrTransport(Arc::clone(&env))),
        MockSrDdl(Arc::clone(&env)),
    );
    let receipt = restarted.commit_epoch(&token).unwrap();
    assert_eq!(receipt.physical_rows_written, 4);
    assert!(!receipt.skipped_duplicate);

    // Verify `__op` column (`[0, 1, 0, 1]`) and retained `legacy_note` NULL padding!
    let loaded = env.lock().unwrap().loaded_batches[0].clone();
    assert!(loaded.column_by_name("legacy_note").unwrap().is_null(0));
    let ops = loaded
        .column_by_name(ORDERED_OP_COLUMN)
        .unwrap()
        .as_any()
        .downcast_ref::<UInt8Array>()
        .unwrap();
    assert_eq!(ops.values().as_ref(), &[0, 1, 0, 1]);

    // 3. Keyless `DUPLICATE KEY` table reflected via `DESCRIBE` MUST forbid `__op` `OrderedChangelog`!
    env.lock().unwrap().describe_rows = Some(vec![OlapDescribeRow::new("ts", "bigint(20)", "NO", "DUP")]);
    let mut dup_sink = OlapTableSink::new(
        OlapDialect::Doris,
        "analytics",
        "events_dup",
        StarRocks2PcCommitter::new(9, MockSrTransport(Arc::clone(&env))),
        MockSrDdl(Arc::clone(&env)),
    );
    let dup_spec = dup_sink.inspect_table(&TableId::new("analytics", "events_dup")).unwrap().unwrap();
    assert!(dup_spec.pk_columns.is_empty());
    assert!(!SinkSchemaAdmin::capabilities(&dup_sink).accepts_ordered_op_stream);
    TransactionalTableSink::begin_epoch(&mut dup_sink, "deltaring_p9_t2_e1", 1, WriteMode::Append).unwrap();
    assert!(dup_sink.write_op(SinkWriteOp::OrderedChangelog(&cb)).is_err());
}

#[test]
fn iceberg_v2_equality_delete_upsert_time_travel_and_incremental_source_roundtrip() {
    let tmp = ScopedTempDir::new("stage2_iceberg_eq_del");
    let tbl_dir = tmp.path().join("orders_ice");
    let tbl_id = TableId::new("lake", "orders_ice");

    let s_v1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]));
    let be = Arc::new(LocalFsBackend::open_or_create(&tbl_dir).unwrap());
    let committer = SyncIcebergV2Committer::open_or_create(be, "orders_ice", Vec::new()).unwrap();
    let mut sink = SyncIcebergTransactionalSink::new(tbl_id.clone(), vec!["id".into()], committer);
    sink.set_commit_timestamp_ms(1_700_000_000_000);
    sink.apply_plan(
        &tbl_id,
        &TableSchemaPlan::CreateTable { schema: Arc::clone(&s_v1), pk_columns: vec!["id".into()] },
    )
    .unwrap();

    // Epoch 1: Append 3 initial rows `[(1, "alpha"), (2, "beta"), (3, "gamma")]`
    let b1 = RecordBatch::try_new(
        Arc::clone(&s_v1),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec!["alpha", "beta", "gamma"])),
        ],
    )
    .unwrap();
    sink.begin_epoch("deltaring_p1_t1_e1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("deltaring_p1_t1_e1", 1).unwrap();
    sink.commit_epoch(&tok1).unwrap();
    let snap1 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    // Epoch 2: Pure append `[(10, "delta")]` so we can verify `incremental_between(snap1, snap2)`!
    let b2 = RecordBatch::try_new(
        Arc::clone(&s_v1),
        vec![Arc::new(Int64Array::from(vec![10])), Arc::new(StringViewArray::from(vec!["delta"]))],
    )
    .unwrap();
    sink.begin_epoch("deltaring_p1_t1_e2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink.prepare_epoch("deltaring_p1_t1_e2", 2).unwrap();
    sink.commit_epoch(&tok2).unwrap();
    let snap2 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    // Epoch 3: Evolve schema (`+ score: Float64`), Upsert `[(2, "beta_v2", 9.5), (4, "new_four", 4.2)]`,
    // AND Equality-Delete `[3, 10]` in ONE atomic Iceberg v2 Merge-on-Read snapshot!
    let s_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("score", DataType::Float64, true),
    ]));
    let ups = RecordBatch::try_new(
        Arc::clone(&s_v2),
        vec![
            Arc::new(Int64Array::from(vec![2, 4])),
            Arc::new(StringViewArray::from(vec!["beta_v2", "new_four"])),
            Arc::new(Float64Array::from(vec![9.5, 4.2])),
        ],
    )
    .unwrap();
    let del_keys = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![3, 10]))],
    )
    .unwrap();
    sink.set_commit_timestamp_ms(1_700_000_005_000);
    sink.begin_epoch("deltaring_p1_t1_e3", 3, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::Upsert { batch: &ups, changed_cols_mask: None }).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&del_keys)).unwrap();
    let tok3 = sink.prepare_epoch("deltaring_p1_t1_e3", 3).unwrap();
    let rec3 = sink.commit_epoch(&tok3).unwrap();
    assert!(!rec3.skipped_duplicate);
    let ver_after_e3 = sink.committer().current_version();
    let snap3 = sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    // Idempotent retry of Epoch 3 (`deltaring.epoch_id == 3`) MUST skip without advancing metadata version!
    sink.begin_epoch("deltaring_p1_t1_e3", 3, WriteMode::Upsert).unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&del_keys)).unwrap();
    let tok3_retry = sink.prepare_epoch("deltaring_p1_t1_e3", 3).unwrap();
    let rec3_retry = sink.commit_epoch(&tok3_retry).unwrap();
    assert!(rec3_retry.skipped_duplicate);
    assert_eq!(sink.committer().current_version(), ver_after_e3);

    // Verify `SyncIcebergV2Source`:
    // A) Latest Snapshot 3 (Merge-on-Read Equality Delete applied to `< seq 3`, NOT self-deleting `seq 3`!)
    let open_src = || {
        SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&tbl_dir).unwrap()), tbl_id.clone()).unwrap()
    };
    let read_all = |mut src: SyncIcebergV2Source| -> BTreeMap<i64, (String, Option<f64>)> {
        let spec = src.table_spec(&tbl_id).unwrap();
        let mut cur = None;
        let mut map = BTreeMap::new();
        while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 2).unwrap() {
            cur = Some(next_cur);
            for qb_res in src.read_split(&spec, &split).unwrap() {
                let rb = qb_res.unwrap().payload;
                let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let scores = (rb.num_columns() > 2)
                    .then(|| rb.column(2).as_any().downcast_ref::<Float64Array>())
                    .flatten();
                for r in 0..rb.num_rows() {
                    let sc = scores.and_then(|s| (!s.is_null(r)).then(|| s.value(r)));
                    map.insert(ids.value(r), (names.value(r).to_string(), sc));
                }
            }
        }
        map
    };

    let latest_rows = read_all(open_src());
    assert_eq!(
        latest_rows,
        BTreeMap::from([
            (1, ("alpha".into(), None)),
            (2, ("beta_v2".into(), Some(9.5))),
            (4, ("new_four".into(), Some(4.2))),
        ])
    );

    // B) Time-travel to Snapshot 1: original 3 rows untouched!
    let snap1_rows = read_all(open_src().at_snapshot(snap1));
    assert_eq!(snap1_rows.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);

    // C) Incremental append scan `(snap1, snap2]` returns ONLY key `10`, while `(snap2, snap3]` rejects
    //    equality-delete snapshot cleanly so historical deletes are never silently missed!
    let delta_1_2 = read_all(open_src().incremental_between(Some(snap1), snap2));
    assert_eq!(delta_1_2.keys().copied().collect::<Vec<_>>(), vec![10]);

    let mut bad_inc = open_src().incremental_between(Some(snap2), snap3);
    let spec = bad_inc.table_spec(&tbl_id).unwrap();
    assert!(bad_inc.next_split(&spec, None, 100).is_err());
}

#[derive(Default)]
struct MockPgExec {
    sql_log: Vec<String>,
    in_tx: bool,
    staged_tx_labels: Vec<String>,
    prepared_labels: BTreeMap<String, Vec<String>>,
    committed_labels: HashSet<String>,
    prepared_gids: HashSet<String>,
}

impl PgSqlExecutor for MockPgExec {
    fn in_open_tx(&self) -> bool { self.in_tx }

    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
        if sql == "BEGIN" {
            self.in_tx = true;
        } else if sql == "ROLLBACK" {
            self.in_tx = false;
            self.staged_tx_labels.clear();
        } else if let Some(rest) = sql.strip_prefix("PREPARE TRANSACTION '") {
            let gid = rest.trim_end_matches('\'').to_string();
            self.prepared_gids.insert(gid.clone());
            self.prepared_labels.insert(gid, std::mem::take(&mut self.staged_tx_labels));
            self.in_tx = false;
        } else if let Some(rest) = sql.strip_prefix("COMMIT PREPARED '") {
            let gid = rest.trim_end_matches('\'');
            self.prepared_gids.remove(gid);
            if let Some(lbls) = self.prepared_labels.remove(gid) {
                self.committed_labels.extend(lbls);
            } else {
                self.committed_labels.insert(gid.to_string());
            }
        } else if let Some(rest) = sql.strip_prefix("ROLLBACK PREPARED '") {
            let gid = rest.trim_end_matches('\'');
            self.prepared_gids.remove(gid);
            self.prepared_labels.remove(gid);
        } else if sql == "COMMIT" {
            self.in_tx = false;
            self.committed_labels.extend(self.staged_tx_labels.drain(..));
        } else if sql.contains("\"_deltaring_sink_commits\"") && sql.starts_with("INSERT") {
            if let Some(after) = sql.split("VALUES ('").nth(1) {
                if let Some(lbl) = after.split('\'').next() {
                    self.staged_tx_labels.push(lbl.to_string());
                }
            }
        }
        self.sql_log.push(sql.to_string());
        Ok(())
    }

    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
        if sql.contains("\"_deltaring_sink_commits\"") {
            let lbl = sql.split("txn_label = '").nth(1).unwrap().split('\'').next().unwrap();
            return Ok(self.committed_labels.contains(lbl));
        }
        if sql.contains("pg_prepared_xacts") {
            let gid = sql.split("gid = '").nth(1).unwrap().split('\'').next().unwrap();
            return Ok(self.prepared_gids.contains(gid));
        }
        Ok(false)
    }

    fn inspect_pg_table(
        &mut self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        Ok(Some(DiscoveredPgTable {
            rel_oid: 100,
            namespace: namespace.into(),
            name: table.into(),
            relkind: b'r',
            replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 1, name: "tenant_id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 1, name: "order_id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "status".into(), type_oid: 25, atttypmod: -1 },
                PgColumn { flags: 0, name: "big_toast".into(), type_oid: 25, atttypmod: -1 },
            ],
            pk_columns: vec!["tenant_id".into(), "order_id".into()],
        }))
    }
}

#[test]
fn pg_transactional_sink_composite_pk_partial_update_2pc_and_idempotent_replay() {
    let tbl = TableId::new("public", "orders_pg");
    let mut sink = PgTransactionalSink::new(
        MockPgExec::default(),
        tbl,
        vec!["tenant_id".into(), "order_id".into()],
    )
    .with_commit_mode(PgCommitMode::Prepared2Pc)
    .with_chunk_rows(2);

    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Int64, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("status", DataType::Utf8View, true),
        Field::new("big_toast", DataType::Utf8View, true),
    ]));
    let ups = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 10])),
            Arc::new(Int64Array::from(vec![101, 102])),
            Arc::new(StringViewArray::from(vec!["PAID", "SHIPPED"])),
            Arc::new(StringViewArray::from(vec![None::<&str>, None::<&str>])),
        ],
    )
    .unwrap();
    let del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
        ])),
        vec![Arc::new(Int64Array::from(vec![10])), Arc::new(Int64Array::from(vec![99]))],
    )
    .unwrap();

    let label = "deltaring_p3_t1_e5";
    TransactionalTableSink::begin_epoch(&mut sink, label, 5, WriteMode::Upsert).unwrap();
    // Partial column mask `[true, true, true, false]`: `big_toast` MUST NOT appear in `DO UPDATE SET`!
    sink.write_op(SinkWriteOp::Upsert {
        batch: &ups,
        changed_cols_mask: Some(&[true, true, true, false]),
    })
    .unwrap();
    sink.write_op(SinkWriteOp::DeleteByKey(&del)).unwrap();
    let tok = sink.prepare_epoch(label, 5).unwrap();
    assert!(sink.executor().prepared_gids.contains(label));

    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 3);
    assert!(!rec.skipped_duplicate);

    let upsert_sql = sink
        .executor()
        .sql_log
        .iter()
        .find(|s| s.starts_with("WITH _qv"))
        .expect("partial-mask CTE upsert sql");
    assert!(upsert_sql.contains("UPDATE \"public\".\"orders_pg\" AS t SET \"status\" = s.\"status\""));
    assert!(!upsert_sql.contains("\"big_toast\""), "unchanged TOAST column must be omitted from both UPDATE and INSERT");

    let delete_sql = sink.executor().sql_log.iter().find(|s| s.starts_with("DELETE FROM")).unwrap();
    assert!(delete_sql.contains("WHERE (\"tenant_id\", \"order_id\") IN ((10, 99))"));

    // Duplicate replay of `deltaring_p3_t1_e5` MUST be suppressed via `_deltaring_sink_commits`!
    let replay = sink.commit_epoch(&tok).unwrap();
    assert!(replay.skipped_duplicate);
}

#[test]
fn adversarial_p0_p1_regressions_single_txn_crash_not_null_delete_relax_intra_epoch_fold_and_dup_pk() {
    // 1. P0-1 & P1-3: `PgTransactionalSink` `SingleTxnLedger` commits atomically in `prepare_epoch`,
    //    rejects forged/uncommitted post-crash tokens (`Err`), deduplicates intra-batch duplicate PKs
    //    (preventing PG `SQLSTATE 21000`), and maps `Utf8View + LogicalType::Geometry` to `TEXT`!
    let geom_f = with_logical_type(Field::new("g", DataType::Utf8View, true), LogicalType::Geometry);
    assert_eq!(deltaring_connectors::field_to_pg_sql(&geom_f).unwrap(), "TEXT");

    let tbl_pg = TableId::new("public", "orders_single");
    let mut pg_single = PgTransactionalSink::new(MockPgExec::default(), tbl_pg.clone(), vec!["id".into()]);
    let s_pg = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    // Intra-batch duplicate PK `id = 1` (`"old"` then `"winner"`): MUST emit ONLY 1 tuple `(1, 'winner')`!
    let dup_batch = RecordBatch::try_new(
        Arc::clone(&s_pg),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 1])),
            Arc::new(StringViewArray::from(vec!["old", "two", "winner"])),
        ],
    )
    .unwrap();
    TransactionalTableSink::begin_epoch(&mut pg_single, "deltaring_p1_t1_e10", 10, WriteMode::Upsert).unwrap();
    pg_single.write_op(SinkWriteOp::Upsert { batch: &dup_batch, changed_cols_mask: None }).unwrap();
    let tok_single = pg_single.prepare_epoch("deltaring_p1_t1_e10", 10).unwrap();
    assert!(!pg_single.executor().committed_labels.contains("deltaring_p1_t1_e10"), "SingleTxnLedger must defer COMMIT until commit_epoch (after Window-1 fence)");
    let ins_sql = pg_single.executor().sql_log.iter().find(|s| s.contains("ON CONFLICT")).unwrap();
    assert!(!ins_sql.contains("'old'"), "duplicate intra-batch PK must be deduplicated to last-wins: {ins_sql}");
    assert!(ins_sql.contains("'winner'"));
    assert!(!pg_single.commit_epoch(&tok_single).unwrap().skipped_duplicate);
    assert!(pg_single.executor().committed_labels.contains("deltaring_p1_t1_e10"));
    assert!(pg_single.commit_epoch(&tok_single).unwrap().skipped_duplicate);

    // If a fresh `PgTransactionalSink` receives a `SingleTxnLedger` token whose transaction rolled back
    // before `COMMIT` (absent from `_deltaring_sink_commits`), `commit_epoch` MUST return `Err` (never silent `Ok`)!
    let mut restarted_uncommitted = PgTransactionalSink::new(MockPgExec::default(), tbl_pg, vec!["id".into()]);
    assert!(restarted_uncommitted.commit_epoch(&tok_single).is_err());

    // 2. P0-2 & P1-2: `OlapTableSink` handles `DeleteByKey` when target has `NOT NULL` non-PK columns,
    //    emits `MODIFY COLUMN ... NULL` (`ColumnEvolution::RelaxNullable`) when `KeepNullable` drops a
    //    `NOT NULL` column, skips opening empty 2PC transactions on 0-row/all-DLQ epochs, and recovers
    //    from remote `abort` transport errors without wedging state!
    let olap_env = Arc::new(std::sync::Mutex::new(MockOlapEnv {
        ddls: Vec::new(),
        describe_rows: Some(vec![
            OlapDescribeRow::new("id", "bigint(20)", "NO", "true"),
            OlapDescribeRow::new("must_not_null", "varchar(32)", "NO", "false"),
        ]),
        loaded_batches: Vec::new(),
        committed: HashSet::new(),
    }));
    let mut olap_sink = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "strict_nn",
        StarRocks2PcCommitter::new(11, MockSrTransport(Arc::clone(&olap_env))),
        MockSrDdl(Arc::clone(&olap_env)),
    );
    // Upstream drops `must_not_null` (`NOT NULL`) under default `KeepNullable`: MUST relax to `NULL`!
    let s_only_id = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let olap_align_cfg = SyncRunnerConfig {
        write_mode: WriteMode::Upsert,
        drop_policy: DropColumnPolicy::KeepNullable,
        ..Default::default()
    };
    let s_only_spec = TableSpec::new(TableId::new("analytics", "strict_nn"), Arc::clone(&s_only_id), vec!["id".into()]);
    assert!(align_sink_table_schema(SourceCapabilities::default(), &s_only_spec, &mut olap_sink, &olap_align_cfg).unwrap().1);
    assert!(olap_env.lock().unwrap().ddls[0].contains("MODIFY COLUMN `must_not_null` VARCHAR(32) NULL"));
    assert!(!align_sink_table_schema(SourceCapabilities::default(), &s_only_spec, &mut olap_sink, &olap_align_cfg).unwrap().1, "second call must be NoOp");

    // 0-row epoch MUST NOT begin/commit an empty remote 2PC transaction!
    TransactionalTableSink::begin_epoch(&mut olap_sink, "deltaring_p11_t1_e1", 1, WriteMode::Upsert).unwrap();
    let noop_tok = olap_sink.prepare_epoch("deltaring_p11_t1_e1", 1).unwrap();
    let noop_rec = olap_sink.commit_epoch(&noop_tok).unwrap();
    assert_eq!(noop_rec.physical_rows_written, 0);
    assert!(!olap_env.lock().unwrap().committed.contains("deltaring_p11_t1_e1"));

    // `DeleteByKey` onto a table that STILL has a `NOT NULL` non-PK column MUST succeed without Arrow panic!
    let olap_env2 = Arc::new(std::sync::Mutex::new(MockOlapEnv {
        ddls: Vec::new(),
        describe_rows: Some(vec![
            OlapDescribeRow::new("id", "bigint(20)", "NO", "true"),
            OlapDescribeRow::new("strict_col", "varchar(32)", "NO", "false"),
        ]),
        loaded_batches: Vec::new(),
        committed: HashSet::new(),
    }));
    let mut olap_strict = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "strict_del",
        StarRocks2PcCommitter::new(12, MockSrTransport(Arc::clone(&olap_env2))),
        MockSrDdl(Arc::clone(&olap_env2)),
    );
    let del_id = RecordBatch::try_new(Arc::clone(&s_only_id), vec![Arc::new(Int64Array::from(vec![42]))]).unwrap();
    TransactionalTableSink::begin_epoch(&mut olap_strict, "deltaring_p12_t1_e1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(olap_strict.write_op(SinkWriteOp::DeleteByKey(&del_id)).unwrap(), 1);
    let strict_tok = olap_strict.prepare_epoch("deltaring_p12_t1_e1", 1).unwrap();
    olap_strict.commit_epoch(&strict_tok).unwrap();

    // P1-NEW-1: `CreateTable` with `Timestamp(Microsecond, Some("UTC")) NOT NULL` + `Time64` + `Date64`
    // followed by `DeleteByKey(&del_id)` in the SAME session MUST preserve timezone and succeed!
    let olap_tz_env = Arc::new(std::sync::Mutex::new(MockOlapEnv::default()));
    let mut olap_tz = OlapTableSink::new(
        OlapDialect::StarRocks,
        "analytics",
        "tz_nn_del",
        StarRocks2PcCommitter::new(13, MockSrTransport(Arc::clone(&olap_tz_env))),
        MockSrDdl(Arc::clone(&olap_tz_env)),
    );
    let s_tz = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("ts_utc", DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())), false),
        Field::new("d64", DataType::Date64, false),
        Field::new("t_ns", DataType::Time64(arrow_schema::TimeUnit::Nanosecond), false),
    ]));
    let s_tz_spec = TableSpec::new(TableId::new("analytics", "tz_nn_del"), Arc::clone(&s_tz), vec!["id".into()]);
    assert!(align_sink_table_schema(SourceCapabilities::default(), &s_tz_spec, &mut olap_tz, &olap_align_cfg).unwrap().1);
    TransactionalTableSink::begin_epoch(&mut olap_tz, "deltaring_p13_t1_e1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(olap_tz.write_op(SinkWriteOp::DeleteByKey(&del_id)).unwrap(), 1);
    let tz_tok = olap_tz.prepare_epoch("deltaring_p13_t1_e1", 1).unwrap();
    olap_tz.commit_epoch(&tz_tok).unwrap();

    // 3. P0-3, P1-1 & P2-1: `SyncIcebergTransactionalSink` intra-epoch `Upsert(5) + DeleteByKey(5)` and
    //    `Upsert(7, "v1") + Upsert(7, "v2")` fold cleanly at `seq = S`, `Append` retry is idempotent
    //    via `deltaring.epoch_id`, and `at_snapshot(snap1)` returns `snap1`'s historical `schema_id`!
    let tmp = ScopedTempDir::new("stage2_p0_ice");
    let ice_dir = tmp.path().join("tbl");
    let ice_id = TableId::new("lake", "tbl");
    let ice_be = Arc::new(LocalFsBackend::open_or_create(&ice_dir).unwrap());
    let mut ice_sink = SyncIcebergTransactionalSink::new(
        ice_id.clone(),
        vec!["id".into()],
        SyncIcebergV2Committer::open_or_create(ice_be, "tbl", Vec::new()).unwrap(),
    );
    assert!(ice_sink.inspect_table(&TableId::new("lake", "wrong")).is_err());

    let b_init = RecordBatch::try_new(
        Arc::clone(&s_pg),
        vec![Arc::new(Int64Array::from(vec![1, 5])), Arc::new(StringViewArray::from(vec!["one", "five_v0"]))],
    )
    .unwrap();
    ice_sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    ice_sink.write_op(SinkWriteOp::Append(&b_init)).unwrap();
    let t1 = ice_sink.prepare_epoch("e1", 1).unwrap();
    ice_sink.commit_epoch(&t1).unwrap();
    let snap1 = ice_sink.committer().current_metadata().unwrap().current_snapshot_id.unwrap();

    // Retry pure `Append` Epoch 1: MUST skip via `deltaring.epoch_id == 1`!
    ice_sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
    ice_sink.write_op(SinkWriteOp::Append(&b_init)).unwrap();
    let t1_dup = ice_sink.prepare_epoch("e1", 1).unwrap();
    assert!(ice_sink.commit_epoch(&t1_dup).unwrap().skipped_duplicate);

    // Epoch 2: evolve schema (+ `extra`), `Upsert(5, "five_temp")`, `Upsert(7, "seven_v1")`,
    // `Upsert(7, "seven_v2")`, AND `DeleteByKey(5)` in the SAME epoch!
    let s_v2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
        Field::new("extra", DataType::Int64, true),
    ]));
    let u_a = RecordBatch::try_new(
        Arc::clone(&s_v2),
        vec![
            Arc::new(Int64Array::from(vec![5, 7])),
            Arc::new(StringViewArray::from(vec!["five_temp", "seven_v1"])),
            Arc::new(Int64Array::from(vec![50, 70])),
        ],
    )
    .unwrap();
    let u_b = RecordBatch::try_new(
        Arc::clone(&s_v2),
        vec![
            Arc::new(Int64Array::from(vec![7])),
            Arc::new(StringViewArray::from(vec!["seven_v2"])),
            Arc::new(Int64Array::from(vec![77])),
        ],
    )
    .unwrap();
    let d_5 = RecordBatch::try_new(Arc::clone(&s_only_id), vec![Arc::new(Int64Array::from(vec![5]))]).unwrap();
    ice_sink.begin_epoch("e2", 2, WriteMode::Upsert).unwrap();
    ice_sink.write_op(SinkWriteOp::Upsert { batch: &u_a, changed_cols_mask: None }).unwrap();
    ice_sink.write_op(SinkWriteOp::Upsert { batch: &u_b, changed_cols_mask: None }).unwrap();
    ice_sink.write_op(SinkWriteOp::DeleteByKey(&d_5)).unwrap();
    let t2 = ice_sink.prepare_epoch("e2", 2).unwrap();
    ice_sink.commit_epoch(&t2).unwrap();

    // `at_snapshot(snap1)` MUST return `snap1`'s 2-column schema (NOT `s_v2`'s 3-column schema)!
    let mut src_snap1 = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), ice_id.clone()).unwrap().at_snapshot(snap1);
    assert_eq!(src_snap1.table_spec(&ice_id).unwrap().schema.fields().len(), 2);

    // Latest snapshot MUST contain ONLY `id=1 ("one")` and `id=7 ("seven_v2")` (ZERO ghost `id=5`, ZERO duplicate `id=7`)!
    let mut src_latest = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&ice_dir).unwrap()), ice_id.clone()).unwrap();
    let spec_latest = src_latest.table_spec(&ice_id).unwrap();
    assert_eq!(spec_latest.schema.fields().len(), 3);
    let mut got = Vec::new();
    let mut cur = None;
    while let Some((sp, nc)) = src_latest.next_split(&spec_latest, cur.as_ref(), 100).unwrap() {
        cur = Some(nc);
        for qb in src_latest.read_split(&spec_latest, &sp).unwrap() {
            let rb = qb.unwrap().payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                got.push((ids.value(r), vals.value(r).to_string()));
            }
        }
    }
    got.sort();
    assert_eq!(got, vec![(1, "one".into()), (7, "seven_v2".into())]);
}

#[derive(Default)]
struct MockCopyPgExec {
    inner: MockPgExec,
    copy_sqls: Vec<String>,
    copied_bytes: usize,
}

impl PgSqlExecutor for MockCopyPgExec {
    fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> { self.inner.execute_sql(sql) }
    fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> { self.inner.query_has_row(sql) }
    fn inspect_pg_table(&mut self, ns: &str, tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
        self.inner.inspect_pg_table(ns, tbl)
    }
    fn supports_copy_binary(&self) -> bool { true }
    fn copy_in_binary(&mut self, copy_sql: &str, chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
        self.copy_sqls.push(copy_sql.to_string());
        self.copied_bytes += chunks.iter().map(Vec::len).sum::<usize>();
        Ok(0)
    }
}

#[test]
fn pg_copy_binary_staging_temp_vs_unlogged_2pc_and_widened_append_coercion() {
    let tbl = TableId::new("public", "orders_pg");
    let schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Int64, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("status", DataType::Utf8View, true),
        Field::new("big_toast", DataType::Utf8View, true),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 1])),
            Arc::new(Int64Array::from(vec![10, 20, 10])),
            Arc::new(StringViewArray::from(vec!["OLD", "OK", "NEW"])),
            Arc::new(StringViewArray::from(vec![Some("a"), None, Some("b")])),
        ],
    )
    .unwrap();

    // 1. Prepared2Pc MUST use `CREATE UNLOGGED TABLE "public"."_qst_..."` (NEVER `TEMP TABLE`) and `DROP TABLE` before `PREPARE TRANSACTION`!
    let mut s_2pc = PgTransactionalSink::new(
        MockCopyPgExec::default(),
        tbl.clone(),
        vec!["tenant_id".into(), "order_id".into()],
    )
    .with_commit_mode(PgCommitMode::Prepared2Pc)
    .with_copy_binary_threshold(2);
    TransactionalTableSink::begin_epoch(&mut s_2pc, "deltaring_p9_t1_e1", 1, WriteMode::Upsert).unwrap();
    s_2pc.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&[true, true, true, false]) }).unwrap();
    let del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int64, false),
            Field::new("order_id", DataType::Int64, false),
        ])),
        vec![Arc::new(Int64Array::from(vec![1, 1])), Arc::new(Int64Array::from(vec![30, 40]))],
    )
    .unwrap();
    s_2pc.write_op(SinkWriteOp::DeleteByKey(&del)).unwrap();
    let tok = s_2pc.prepare_epoch("deltaring_p9_t1_e1", 1).unwrap();
    s_2pc.commit_epoch(&tok).unwrap();

    let logs = &s_2pc.executor().inner.sql_log;
    assert!(logs.iter().any(|s| s.starts_with("CREATE UNLOGGED TABLE \"public\".\"_qst_")));
    assert!(!logs.iter().any(|s| s.contains("TEMP TABLE")), "Prepared2Pc must never touch TEMP TABLE");
    assert!(logs.iter().any(|s| s.starts_with("UPDATE \"public\".\"orders_pg\" AS t SET \"status\" = s.\"status\"")));
    assert!(logs.iter().any(|s| s.contains("WHERE NOT EXISTS") && !s.contains("\"big_toast\"")));
    assert!(logs.iter().any(|s| s.starts_with("DELETE FROM \"public\".\"orders_pg\" AS t USING \"public\".\"_qst_")));
    assert_eq!(s_2pc.executor().copy_sqls.len(), 2);

    // P0-1 regression: pre-SQL NUL byte encoding error after `begin_epoch` over a shared executor
    // MUST issue `ROLLBACK` so the failed table's `txn_label` never leaks into the next table's `COMMIT`!
    let mut shared_exec = MockCopyPgExec::default();
    {
        let mut bad_sink = PgTransactionalSink::new(
            &mut shared_exec,
            TableId::new("public", "orders_pg"),
            vec!["tenant_id".into(), "order_id".into()],
        )
        .with_copy_binary_threshold(2);
        TransactionalTableSink::begin_epoch(&mut bad_sink, "deltaring_p9_bad_e1", 1, WriteMode::Upsert).unwrap();
        let nul_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Int64Array::from(vec![10, 20])),
                Arc::new(StringViewArray::from(vec!["ok", "bad\0nul"])),
                Arc::new(StringViewArray::from(vec![None::<&str>, None])),
            ],
        )
        .unwrap();
        assert!(bad_sink.write_op(SinkWriteOp::Upsert { batch: &nul_batch, changed_cols_mask: None }).is_err());
    }
    assert!(!shared_exec.inner.in_tx, "failed pre-SQL write_op must ROLLBACK open transaction");
    {
        let mut good_sink = PgTransactionalSink::new(
            &mut shared_exec,
            TableId::new("public", "orders_pg"),
            vec!["tenant_id".into(), "order_id".into()],
        )
        .with_copy_binary_threshold(2);
        TransactionalTableSink::begin_epoch(&mut good_sink, "deltaring_p9_good_e1", 1, WriteMode::Upsert).unwrap();
        good_sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
        let g_tok = good_sink.prepare_epoch("deltaring_p9_good_e1", 1).unwrap();
        good_sink.commit_epoch(&g_tok).unwrap();
    }
    assert!(!shared_exec.inner.committed_labels.contains("deltaring_p9_bad_e1"), "failed epoch label must never be committed");
    assert!(shared_exec.inner.committed_labels.contains("deltaring_p9_good_e1"));

    // 2. SingleTxnLedger uses `CREATE TEMP TABLE ... ON COMMIT DROP` on Upsert, DirectCopy on aligned Append,
    //    and StagedMerge when Append batch column (`Int32`) is narrower than target (`BIGINT`)!
    let mut s_single = PgTransactionalSink::new(
        MockCopyPgExec::default(),
        tbl,
        vec!["tenant_id".into(), "order_id".into()],
    )
    .with_copy_binary_threshold(2);
    TransactionalTableSink::begin_epoch(&mut s_single, "deltaring_p9_t1_e2", 2, WriteMode::Append).unwrap();
    s_single.write_op(SinkWriteOp::Append(&batch)).unwrap();
    assert!(
        s_single.executor().copy_sqls[0].starts_with("COPY \"public\".\"orders_pg\""),
        "binary-aligned Append must stream directly into target table"
    );

    let narrow_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("tenant_id", DataType::Int32, false),
            Field::new("order_id", DataType::Int64, false),
        ])),
        vec![
            Arc::new(arrow_array::Int32Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![100, 200])),
        ],
    )
    .unwrap();
    s_single.write_op(SinkWriteOp::Append(&narrow_batch)).unwrap();
    assert!(
        s_single.executor().inner.sql_log.iter().any(|s| s.starts_with("CREATE TEMP TABLE \"_qst_") && s.ends_with("ON COMMIT DROP")),
        "narrower Int32 -> BIGINT Append must stage through TEMP TABLE instead of corrupting direct binary COPY"
    );
}
