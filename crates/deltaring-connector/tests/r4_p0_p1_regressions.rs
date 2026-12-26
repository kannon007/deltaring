//! Round 4 P0 & P1 Regression Tests (`#263` #2, #3, #4, #5) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    accumulate_batch_column_checksums, encode_fingerprint_file, fingerprint_file_path,
};
use deltaring_connector::{
    apply_evolutions_to_schema, parse_job_yaml_expanded, run_job_reconcile, BatchTransformStage,
    CdcEvent,
    ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence, FingerprintMode,
    FsSyncCheckpointStore, JobConnectorHost, JobSpec, ManagedBatchSource, ManagedTableSink,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreparedToken, ReconcileMode, ReconcileOptions, SinkCapabilities,
    SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig,
    SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore,
    SyncIronLedger, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec,
    TransactionalTableSink, VNodeFingerprintTracker, VoqConfig, WriteMode, FINGERPRINT_OPERATOR_ID,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn schema_id_amt() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn schema_id_amt_note() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
    ]))
}

fn make_amt_batch(rows: &[(i64, i64)]) -> DeltaBatch {
    let ids: Vec<i64> = rows.iter().map(|(i, _)| *i).collect();
    let amts: Vec<i64> = rows.iter().map(|(_, a)| *a).collect();
    let rb = RecordBatch::try_new(
        schema_id_amt(),
        vec![Arc::new(Int64Array::from(ids)), Arc::new(Int64Array::from(amts))],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn make_amt_note_batch(rows: &[(i64, i64, Option<&str>)]) -> DeltaBatch {
    let ids: Vec<i64> = rows.iter().map(|(i, _, _)| *i).collect();
    let amts: Vec<i64> = rows.iter().map(|(_, a, _)| *a).collect();
    let notes: Vec<Option<&str>> = rows.iter().map(|(_, _, n)| *n).collect();
    let rb = RecordBatch::try_new(
        schema_id_amt_note(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(amts)),
            Arc::new(StringViewArray::from(notes)),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 200, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

fn count_fp_keys_in_store(store: &dyn StateStore, table_ord: u32, vnode_count: u32) -> usize {
    let prefix = table_ord.to_be_bytes();
    let mut total = 0usize;
    for v in 0..vnode_count {
        let mut cursor = None;
        loop {
            let page = store
                .scan_prefix_page(
                    v as u16,
                    FINGERPRINT_OPERATOR_ID,
                    &prefix,
                    cursor.as_deref(),
                    1024,
                    4 * 1024 * 1024,
                )
                .unwrap();
            total += page.items.len();
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
    }
    total
}

// =========================================================================
// Mock Streaming Sink + CDC Stream for P0 #2
// =========================================================================

type EvolvableRowsMap = Arc<Mutex<BTreeMap<i64, (i64, Option<String>)>>>;

struct EvolvableMemSink {
    spec: TableSpec,
    rows: EvolvableRowsMap,
    staged_overwrite: bool,
    staged_upserts: Vec<(i64, i64, Option<String>)>,
    staged_deletes: Vec<i64>,
}

impl EvolvableMemSink {
    fn new(spec: TableSpec, rows: EvolvableRowsMap) -> Self {
        Self {
            spec,
            rows,
            staged_overwrite: false,
            staged_upserts: Vec::new(),
            staged_deletes: Vec::new(),
        }
    }
}

impl SinkSchemaAdmin for EvolvableMemSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        match plan {
            TableSchemaPlan::CreateTable { schema, pk_columns } => {
                self.spec.schema = Arc::clone(schema);
                self.spec.pk_columns = pk_columns.clone();
            }
            TableSchemaPlan::Evolve(actions) => {
                self.spec.schema = apply_evolutions_to_schema(Some(&self.spec.schema), actions);
            }
            TableSchemaPlan::NoOp => {}
        }
        Ok(())
    }
}

impl TransactionalTableSink for EvolvableMemSink {
    fn table_id(&self) -> &TableId { &self.spec.id }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.staged_overwrite = mode == WriteMode::OverwriteTable;
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                let notes = batch.columns().get(2).and_then(|c| c.as_any().downcast_ref::<StringViewArray>());
                for r in 0..batch.num_rows() {
                    let note = notes.and_then(|n| (!n.is_null(r)).then(|| n.value(r).to_string()));
                    self.staged_upserts.push((ids.value(r), amts.value(r), note));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) | SinkWriteOp::DeleteExactRows(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged_deletes.push(ids.value(r));
                }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut guard = self.rows.lock().unwrap();
        if self.staged_overwrite {
            guard.clear();
        }
        for id in self.staged_deletes.drain(..) {
            guard.remove(&id);
        }
        let mut applied = 0u64;
        for (id, amt, note) in self.staged_upserts.drain(..) {
            guard.insert(id, (amt, note));
            applied += 1;
        }
        Ok(SinkReceipt {
            sink_kind: "evolvable_mem",
            epoch_or_version: 1,
            physical_rows_written: applied,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_overwrite = false;
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
}

struct ScriptedCdc {
    events: VecDeque<CdcEvent>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
}

#[test]
fn r4_p0_2a_live_schema_changed_and_async_ddl_invalidate_fingerprints_without_panic() {
    let dir = ScopedTempDir::new("r4_p0_2a_ddl");
    let fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
    let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let tid = TableId::new("public", "orders");
    let init_spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));

    let mut driver = MultiTableVoqDriver::new(
        401,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::clone(&fjall),
        ckpt_store,
    )
    .unwrap();
    driver
        .register_table_sink(
            init_spec.clone(),
            Box::new(EvolvableMemSink::new(init_spec.clone(), Arc::clone(&sink_rows))),
            WriteMode::Upsert,
        )
        .unwrap();
    let ord = driver.allocate_table_ordinal(&tid);
    let fp = TableFingerprintSession::open_or_init(
        dir.path(),
        ord,
        0,
        &init_spec,
        16,
        Some(Arc::clone(&fjall)),
        Vec::new(),
    )
    .unwrap();
    assert!(fp.is_enabled());
    driver.register_table_fingerprint(tid.clone(), fp);

    // 1. Commit initial 2-column batch -> populates t{ord}.bin, Fjall PK keys, and numeric checksums.
    let mut cdc = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 100 },
            CdcEvent::Data {
                xid: Some(1),
                table: tid.clone(),
                batch: ChangelogBatch::from_deltaring(make_amt_batch(&[(1, 100)])),
                cursor: OpaqueCursor::from_u64(11),
            },
            CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(12), commit_ts_ms: 100 },
        ]),
    };
    let rep1 = driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert_eq!(rep1.table_epochs_committed, 1);
    assert!(fingerprint_file_path(dir.path(), ord).exists());
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord, 16), 1);
    assert!(driver.checkpoint().table_numeric_checksums.contains_key(&tid.canonical_key()));

    // 2. Live online ADD COLUMN via CdcEvent::SchemaChanged + immediate 3-column batch!
    // Previously panicked inside VNodeFingerprintTracker::observe_keyed_upsert (`index out of bounds`).
    let evolved_spec = TableSpec::new(tid.clone(), schema_id_amt_note(), vec!["id".into()]);
    let mut cdc_ddl = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::SchemaChanged {
                xid: None,
                table: tid.clone(),
                new_spec: evolved_spec.clone(),
                cursor: OpaqueCursor::from_u64(20),
            },
            CdcEvent::Begin { xid: 2, cursor: OpaqueCursor::from_u64(21), commit_ts_ms: 200 },
            CdcEvent::Data {
                xid: Some(2),
                table: tid.clone(),
                batch: ChangelogBatch::from_deltaring(make_amt_note_batch(&[(2, 250, Some("added"))])),
                cursor: OpaqueCursor::from_u64(22),
            },
            CdcEvent::Commit { xid: 2, cursor: OpaqueCursor::from_u64(23), commit_ts_ms: 200 },
        ]),
    };
    let rep2 = driver.step_cdc_round(&mut cdc_ddl, 16).unwrap();
    let rep3 = driver.step_cdc_round(&mut cdc_ddl, 16).unwrap();
    assert_eq!(rep2.ddl_evolutions_applied + rep3.ddl_evolutions_applied, 1);
    assert_eq!(rep2.table_epochs_committed + rep3.table_epochs_committed, 1);
    assert!(rep2.newly_quarantined.is_empty() && rep3.newly_quarantined.is_empty());

    assert!(!fingerprint_file_path(dir.path(), ord).exists(), "SchemaChanged must purge stale t{{ord}}.bin");
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord, 16), 0, "SchemaChanged must purge Fjall PK keys");
    let reloaded = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(
        !reloaded.table_numeric_checksums.contains_key(&tid.canonical_key()),
        "SchemaChanged must clear stale persisted table_numeric_checksums"
    );
    let rows = sink_rows.lock().unwrap();
    assert_eq!(rows.get(&1), Some(&(100, None)));
    assert_eq!(rows.get(&2), Some(&(250, Some("added".into()))));
    drop(rows);

    // 3. Also verify pause_table_for_async_ddl + complete_async_ddl path invalidates fingerprints!
    let tid2 = TableId::new("public", "events");
    let spec2 = TableSpec::new(tid2.clone(), schema_id_amt(), vec!["id".into()]);
    let rows2 = Arc::new(Mutex::new(BTreeMap::new()));
    driver
        .register_table_sink(
            spec2.clone(),
            Box::new(EvolvableMemSink::new(spec2.clone(), Arc::clone(&rows2))),
            WriteMode::Upsert,
        )
        .unwrap();
    let ord2 = driver.allocate_table_ordinal(&tid2);
    let fp2 = TableFingerprintSession::open_or_init(
        dir.path(),
        ord2,
        0,
        &spec2,
        16,
        Some(Arc::clone(&fjall)),
        Vec::new(),
    )
    .unwrap();
    driver.register_table_fingerprint(tid2.clone(), fp2);
    let mut cdc2 = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 3, cursor: OpaqueCursor::from_u64(30), commit_ts_ms: 300 },
            CdcEvent::Data {
                xid: Some(3),
                table: tid2.clone(),
                batch: ChangelogBatch::from_deltaring(make_amt_batch(&[(10, 500)])),
                cursor: OpaqueCursor::from_u64(31),
            },
            CdcEvent::Commit { xid: 3, cursor: OpaqueCursor::from_u64(32), commit_ts_ms: 300 },
        ]),
    };
    driver.step_cdc_round(&mut cdc2, 16).unwrap();
    assert!(fingerprint_file_path(dir.path(), ord2).exists());
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord2, 16), 1);

    driver.pause_table_for_async_ddl(&tid2).unwrap();
    let evolved2 = TableSpec::new(tid2.clone(), schema_id_amt_note(), vec!["id".into()]);
    driver.complete_async_ddl(&tid2, evolved2).unwrap();
    assert!(!fingerprint_file_path(dir.path(), ord2).exists());
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord2, 16), 0);
    let reloaded2 = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(!reloaded2.table_numeric_checksums.contains_key(&tid2.canonical_key()));

    let mut cdc2_post = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 4, cursor: OpaqueCursor::from_u64(40), commit_ts_ms: 400 },
            CdcEvent::Data {
                xid: Some(4),
                table: tid2.clone(),
                batch: ChangelogBatch::from_deltaring(make_amt_note_batch(&[(11, 600, Some("async"))])),
                cursor: OpaqueCursor::from_u64(41),
            },
            CdcEvent::Commit { xid: 4, cursor: OpaqueCursor::from_u64(42), commit_ts_ms: 400 },
        ]),
    };
    let rep_post = driver.step_cdc_round(&mut cdc2_post, 16).unwrap();
    assert_eq!(rep_post.table_epochs_committed, 1);
    assert_eq!(rows2.lock().unwrap().get(&11), Some(&(600, Some("async".into()))));
}

#[test]
fn r4_p0_2b_truncated_clears_stale_fingerprints_fjall_and_checksums() {
    let dir = ScopedTempDir::new("r4_p0_2b_trunc");
    let fjall: Arc<dyn StateStore> =
        Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
    let ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let tid = TableId::new("public", "orders");
    let spec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let sink_rows = Arc::new(Mutex::new(BTreeMap::new()));

    let mut driver = MultiTableVoqDriver::new(
        402,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::clone(&fjall),
        ckpt_store,
    )
    .unwrap();
    driver
        .register_table_sink(
            spec.clone(),
            Box::new(EvolvableMemSink::new(spec.clone(), Arc::clone(&sink_rows))),
            WriteMode::Upsert,
        )
        .unwrap();
    let ord = driver.allocate_table_ordinal(&tid);
    let fp = TableFingerprintSession::open_or_init(
        dir.path(),
        ord,
        0,
        &spec,
        16,
        Some(Arc::clone(&fjall)),
        Vec::new(),
    )
    .unwrap();
    driver.register_table_fingerprint(tid.clone(), fp);

    let mut cdc = ScriptedCdc {
        events: VecDeque::from(vec![
            CdcEvent::Begin { xid: 1, cursor: OpaqueCursor::from_u64(10), commit_ts_ms: 100 },
            CdcEvent::Data {
                xid: Some(1),
                table: tid.clone(),
                batch: ChangelogBatch::from_deltaring(make_amt_batch(&[(1, 100), (2, 200)])),
                cursor: OpaqueCursor::from_u64(11),
            },
            CdcEvent::Commit { xid: 1, cursor: OpaqueCursor::from_u64(12), commit_ts_ms: 100 },
        ]),
    };
    driver.step_cdc_round(&mut cdc, 16).unwrap();
    assert!(fingerprint_file_path(dir.path(), ord).exists());
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord, 16), 2);
    assert_eq!(
        driver
            .checkpoint()
            .table_numeric_checksums
            .get(&tid.canonical_key())
            .and_then(|m| m.get("amount")),
        Some(&300_000_000)
    );

    // Emit TRUNCATE control event!
    let mut cdc_trunc = ScriptedCdc {
        events: VecDeque::from(vec![CdcEvent::Truncate {
            xid: None,
            tables: vec![tid.clone()],
            cursor: OpaqueCursor::from_u64(20),
        }]),
    };
    let rep = driver.step_cdc_round(&mut cdc_trunc, 16).unwrap();
    assert_eq!(rep.table_epochs_committed, 1);
    assert!(sink_rows.lock().unwrap().is_empty(), "Truncate must clear sink table rows");
    assert!(!fingerprint_file_path(dir.path(), ord).exists(), "Truncate must remove stale t{{ord}}.bin");
    assert_eq!(count_fp_keys_in_store(fjall.as_ref(), ord, 16), 0, "Truncate must purge Fjall PK keys");
    let reloaded = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    assert!(
        !reloaded.table_numeric_checksums.contains_key(&tid.canonical_key()),
        "Truncate must remove stale pre-truncate table_numeric_checksums"
    );
}

#[test]
fn r4_p0_2c_fingerprint_tracker_column_count_mismatch_returns_err_not_panic() {
    let base_schema = schema_id_amt();
    let wide_qb = make_amt_note_batch(&[(1, 100, Some("extra"))]);
    let narrow_rb = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from(vec![1i64]))],
    )
    .unwrap();
    let narrow_qb = DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 1),
        narrow_rb.clone(),
        None,
        None,
    )
    .unwrap();

    let mut stateless = VNodeFingerprintTracker::with_bucket_count(
        &base_schema,
        &["id".into()],
        16,
        FingerprintMode::StatelessFullImage,
    )
    .unwrap();
    assert!(matches!(stateless.observe_zset_batch(&wide_qb), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(stateless.observe_zset_batch(&narrow_qb), Err(ConnectorError::InvalidInput(_))));

    let mem: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let mut keyed = VNodeFingerprintTracker::with_bucket_count(
        &base_schema,
        &["id".into()],
        16,
        FingerprintMode::key_tracked_for_table(mem, 1),
    )
    .unwrap();
    assert!(matches!(keyed.observe_keyed_upsert(&wide_qb.payload), Err(ConnectorError::InvalidInput(_))));
    assert!(matches!(keyed.observe_keyed_upsert(&narrow_rb), Err(ConnectorError::InvalidInput(_))));
}

// =========================================================================
// P0 #3: Mixed-Case Columns & PKs on Case-Sensitive Sink under Hot Repair
// =========================================================================

fn schema_mixed_case() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("orderId", DataType::Int64, false),
        Field::new("userName", DataType::Utf8View, true),
        Field::new("createdAt", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
    ]))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MixedRow {
    user_name: Option<String>,
    created_at: i64,
    amount: Option<i64>,
}

fn make_mixed_batch(rows: &[(i64, MixedRow)]) -> DeltaBatch {
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let names: Vec<Option<&str>> = rows.iter().map(|(_, r)| r.user_name.as_deref()).collect();
    let created: Vec<i64> = rows.iter().map(|(_, r)| r.created_at).collect();
    let amts: Vec<Option<i64>> = rows.iter().map(|(_, r)| r.amount).collect();
    let rb = RecordBatch::try_new(
        schema_mixed_case(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringViewArray::from(names)),
            Arc::new(Int64Array::from(created)),
            Arc::new(Int64Array::from(amts)),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, rows.len() as u32),
        rb,
        None,
        None,
    )
    .unwrap()
}

struct MixedCaseMemSource {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, MixedRow>>>,
    enable_pk_lookup: bool,
    observed_pk_col_names: Arc<Mutex<Vec<String>>>,
}

impl SourceMetadata for MixedCaseMemSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for MixedCaseMemSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for MixedCaseMemSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let g = self.rows.lock().unwrap();
        if g.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let items: Vec<(i64, MixedRow)> = g.iter().map(|(&k, v)| (k, v.clone())).collect();
        Ok(Box::new(std::iter::once(Ok(make_mixed_batch(&items)))))
    }

    fn read_rows_by_pks(&mut self, spec: &TableSpec, pk_batch: &RecordBatch) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        if !self.enable_pk_lookup {
            return Ok(None);
        }
        let pk_name = pk_batch.schema().field(0).name().clone();
        self.observed_pk_col_names.lock().unwrap().push(pk_name.clone());
        if pk_name != spec.pk_columns[0] {
            return Err(ConnectorError::InvalidInput(format!(
                "case-sensitive PK mismatch: expected '{}', got '{pk_name}'",
                spec.pk_columns[0]
            )));
        }
        let g = self.rows.lock().unwrap();
        let mut found = Vec::new();
        let col = pk_batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("E-P1-4: Int64 PK must be cast to native Int64Array");
        for r in 0..pk_batch.num_rows() {
            let id = col.value(r);
            if let Some(row) = g.get(&id) {
                found.push((id, row.clone()));
            }
        }
        if found.is_empty() {
            Ok(Some(Vec::new()))
        } else {
            Ok(Some(vec![make_mixed_batch(&found)]))
        }
    }
}

struct MixedCaseSensitiveSink {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, MixedRow>>>,
    staged_upserts: Vec<(i64, MixedRow)>,
    staged_deletes: Vec<i64>,
}

impl SinkSchemaAdmin for MixedCaseSensitiveSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: true,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for MixedCaseSensitiveSink {
    fn table_id(&self) -> &TableId { &self.spec.id }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let s = batch.schema();
                let id_col = batch.column(s.index_of("orderId").unwrap()).as_any().downcast_ref::<Int64Array>().unwrap();
                let name_col = batch.column(s.index_of("userName").unwrap()).as_any().downcast_ref::<StringViewArray>().unwrap();
                let ts_col = batch.column(s.index_of("createdAt").unwrap()).as_any().downcast_ref::<Int64Array>().unwrap();
                let amt_col = batch.column(s.index_of("amount").unwrap()).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged_upserts.push((
                        id_col.value(r),
                        MixedRow {
                            user_name: (!name_col.is_null(r)).then(|| name_col.value(r).to_string()),
                            created_at: ts_col.value(r),
                            amount: (!amt_col.is_null(r)).then(|| amt_col.value(r)),
                        },
                    ));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) | SinkWriteOp::DeleteExactRows(keys) => {
                let idx = keys.schema().index_of("orderId").unwrap();
                let id_col = keys.column(idx).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged_deletes.push(id_col.value(r));
                }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let mut n = 0u64;
        for id in self.staged_deletes.drain(..) {
            g.remove(&id);
            n += 1;
        }
        for (id, row) in self.staged_upserts.drain(..) {
            g.insert(id, row);
            n += 1;
        }
        Ok(SinkReceipt {
            sink_kind: "mixed_cs",
            epoch_or_version: 1,
            physical_rows_written: n,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
}

struct MixedCaseHost {
    spec: TableSpec,
    src_rows: Arc<Mutex<BTreeMap<i64, MixedRow>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, MixedRow>>>,
    enable_pk_lookup: bool,
    observed_pk_col_names: Arc<Mutex<Vec<String>>>,
}

impl JobConnectorHost for MixedCaseHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MixedCaseMemSource {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.src_rows),
            enable_pk_lookup: self.enable_pk_lookup,
            observed_pk_col_names: Arc::clone(&self.observed_pk_col_names),
        }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(MixedCaseSensitiveSink {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            staged_upserts: Vec::new(),
            staged_deletes: Vec::new(),
        }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MixedCaseMemSource {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            enable_pk_lookup: self.enable_pk_lookup,
            observed_pk_col_names: Arc::clone(&self.observed_pk_col_names),
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

fn make_files_job_spec(name: &str, ckpt_dir: &std::path::Path, extra_yaml: &str) -> JobSpec {
    let ckpt_s = ckpt_dir.to_string_lossy().replace('\\', "/");
    let yaml = format!(
        "version: 1\nname: {name}\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n{extra_yaml}"
    );
    parse_job_yaml_expanded(&yaml).unwrap()
}

#[test]
fn r4_p0_3_hot_repair_preserves_mixed_case_columns_and_pks_on_case_sensitive_sink() {
    let dir = ScopedTempDir::new("r4_p0_3_mixed_case");
    let tid = TableId::new("public", "orders");
    let tspec = TableSpec::new(tid.clone(), schema_mixed_case(), vec!["orderId".into()]);
    let job_spec = make_files_job_spec(
        "r4_p0_3_mixed",
        dir.path(),
        "reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 16\n",
    );

    let r1 = MixedRow { user_name: Some("alice".into()), created_at: 1_700_000_001, amount: Some(150) };
    let r2 = MixedRow { user_name: Some("bob".into()), created_at: 1_700_000_002, amount: Some(250) };
    let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, r1.clone()), (2, r2.clone())])));

    // Seed Fjall KeyTracked index + sync_manifest.json at epoch 1.
    {
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut tracker = VNodeFingerprintTracker::with_bucket_count(
            &tspec.schema,
            &tspec.pk_columns,
            16,
            FingerprintMode::key_tracked_for_table(Arc::clone(&fjall), 1),
        )
        .unwrap();
        let init_qb = make_mixed_batch(&[(1, r1.clone()), (2, r2.clone())]);
        tracker.observe_keyed_upsert(&init_qb.payload).unwrap();
        let buckets = tracker.commit_epoch().unwrap().to_vec();
        let fp_bytes = encode_fingerprint_file(1, &buckets).unwrap();
        let fp_path = fingerprint_file_path(dir.path(), 1);
        fs::create_dir_all(fp_path.parent().unwrap()).unwrap();
        fs::write(&fp_path, fp_bytes).unwrap();

        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint {
            pipeline_id: job_spec.resolved_pipeline_id(),
            committed_epoch: 1,
            ..Default::default()
        };
        ckpt.allocate_table_ordinal(&tid.canonical_key());
        ckpt.table_epochs.insert(tid.canonical_key(), 1);
        ckpt_store.save(&ckpt).unwrap();
    }

    // Drift sink: mutate row 1, delete row 2, insert rogue row 99.
    let dst_rows = Arc::new(Mutex::new(BTreeMap::from([
        (1, MixedRow { user_name: Some("CORRUPT".into()), created_at: 1_700_000_001, amount: Some(999) }),
        (99, MixedRow { user_name: Some("rogue".into()), created_at: 1_700_000_099, amount: Some(1) }),
    ])));
    let observed_pks = Arc::new(Mutex::new(Vec::new()));
    let mut host = MixedCaseHost {
        spec: tspec.clone(),
        src_rows: Arc::clone(&src_rows),
        dst_rows: Arc::clone(&dst_rows),
        enable_pk_lookup: true,
        observed_pk_col_names: Arc::clone(&observed_pks),
    };

    let rep = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .unwrap();
    assert!(rep.all_matched, "repaired table must match cleanly: {rep:?}");
    assert!(rep.ledger_balanced);
    assert_eq!(rep.iron_ledger.aux_dlq_rows, 0, "mixed-case NOT NULL columns must produce ZERO DLQ");
    let repair = rep.tables[0].repair.as_ref().expect("repair summary");
    assert!(repair.used_indexed_fast_path, "expected KeyTracked fast path to run");
    assert!(repair.post_repair_drifted_vnodes.is_empty());
    assert!(
        observed_pks.lock().unwrap().iter().all(|n| n == "orderId"),
        "read_rows_by_pks must receive native/sink mixed-case PK 'orderId', got {:?}",
        *observed_pks.lock().unwrap()
    );

    let final_dst = dst_rows.lock().unwrap();
    assert_eq!(final_dst.len(), 2, "rogue row 99 must be deleted");
    assert_eq!(final_dst.get(&1), Some(&r1), "nullable userName must NOT be nulled on repair");
    assert_eq!(final_dst.get(&2), Some(&r2), "missing row 2 must be restored with exact userName/createdAt");
    assert!(!final_dst.contains_key(&99));
    drop(final_dst);

    // Also verify pure streaming fallback path (no Fjall fast path) on case-sensitive mixed-case sink!
    let dir2 = ScopedTempDir::new("r4_p0_3_mixed_fallback");
    let job_spec2 = make_files_job_spec("r4_p0_3_fb", dir2.path(), "");
    let dst_rows2 = Arc::new(Mutex::new(BTreeMap::from([
        (1, MixedRow { user_name: Some("WRONG".into()), created_at: 1_700_000_001, amount: Some(1) }),
        (77, MixedRow { user_name: Some("extra".into()), created_at: 1_700_000_077, amount: Some(7) }),
    ])));
    let mut host2 = MixedCaseHost {
        spec: tspec,
        src_rows: Arc::clone(&src_rows),
        dst_rows: Arc::clone(&dst_rows2),
        enable_pk_lookup: false,
        observed_pk_col_names: Arc::new(Mutex::new(Vec::new())),
    };
    let rep2 = run_job_reconcile(
        &job_spec2,
        &mut host2,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .unwrap();
    assert!(rep2.all_matched);
    assert_eq!(rep2.iron_ledger.aux_dlq_rows, 0);
    let final_dst2 = dst_rows2.lock().unwrap();
    assert_eq!(final_dst2.len(), 2);
    assert_eq!(final_dst2.get(&1), Some(&r1));
    assert_eq!(final_dst2.get(&2), Some(&r2));
}

// =========================================================================
// Shared Mock Source / Sink / Host for P1 #4 and P1 #5
// =========================================================================

struct SimpleAmtSource {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
}

impl SourceMetadata for SimpleAmtSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for SimpleAmtSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for SimpleAmtSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let g = self.rows.lock().unwrap();
        if g.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let pairs: Vec<(i64, i64)> = g.iter().map(|(&k, &v)| (k, v)).collect();
        Ok(Box::new(std::iter::once(Ok(make_amt_batch(&pairs)))))
    }
}

struct SimpleAmtSink {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    staged_upserts: Vec<(i64, i64)>,
    staged_deletes: Vec<i64>,
}

impl SinkSchemaAdmin for SimpleAmtSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::TwoPhase,
            accepts_ordered_op_stream: false,
            supports_upsert: true,
            supports_delete_by_key: true,
            supports_exact_keyless_delete: false,
            supports_partial_column_update: false,
            supports_partition_overwrite: false,
            supports_online_ddl: true,
            case_sensitive_identifiers: false,
        }
    }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(Some(self.spec.clone()))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> { Ok(()) }
}

impl TransactionalTableSink for SimpleAmtSink {
    fn table_id(&self) -> &TableId { &self.spec.id }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged_upserts.push((ids.value(r), amts.value(r)));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) | SinkWriteOp::DeleteExactRows(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged_deletes.push(ids.value(r));
                }
                Ok(keys.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let mut n = 0u64;
        for id in self.staged_deletes.drain(..) { g.remove(&id); n += 1; }
        for (id, amt) in self.staged_upserts.drain(..) { g.insert(id, amt); n += 1; }
        Ok(SinkReceipt {
            sink_kind: "simple_amt",
            epoch_or_version: 1,
            physical_rows_written: n,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
}

struct SimpleAmtHost {
    spec: TableSpec,
    src_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
}

impl JobConnectorHost for SimpleAmtHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(SimpleAmtSource { spec: self.spec.clone(), rows: Arc::clone(&self.src_rows) }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(SimpleAmtSink {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            staged_upserts: Vec::new(),
            staged_deletes: Vec::new(),
        }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(SimpleAmtSource { spec: self.spec.clone(), rows: Arc::clone(&self.dst_rows) }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[test]
fn r4_p1_4_readonly_reconcile_never_creates_checkpoint_dir_or_mutates_primary_manifest() {
    let base = ScopedTempDir::new("r4_p1_4_ro_mirror");
    let mirror_dir = base.path().join("mirror");
    let missing_primary_dir = base.path().join("primary_not_created");
    let stale_primary_dir = base.path().join("primary_stale");

    let tid = TableId::new("public", "ledger");
    let tspec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let mirror_s = mirror_dir.to_string_lossy().replace('\\', "/");

    let job_missing = make_files_job_spec(
        "r4_p1_4_job",
        &missing_primary_dir,
        &format!("  checkpoint_mirror:\n    dir: \"{mirror_s}\"\n"),
    );

    // Seed mirror with higher-epoch (epoch 5) valid manifest.
    let mut mirror_store = FsSyncCheckpointStore::new(&mirror_dir).unwrap();
    let mut m_ckpt = PersistedSyncCheckpoint {
        pipeline_id: job_missing.resolved_pipeline_id(),
        committed_epoch: 5,
        iron_ledger: SyncIronLedger {
            source_rows: 50,
            synthesized_rows: 0,
            sink_committed_rows: 50,
            filtered_rows: 0,
            aux_dlq_rows: 0,
        },
        ..Default::default()
    };
    m_ckpt.table_epochs.insert(tid.canonical_key(), 5);
    mirror_store.save(&m_ckpt).unwrap();

    let rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
    let mut host = SimpleAmtHost {
        spec: tspec,
        src_rows: Arc::clone(&rows),
        dst_rows: Arc::clone(&rows),
    };

    // Case 1: checkpoint_dir does not exist + mirror has epoch 5 -> MUST NOT create checkpoint_dir!
    let rep1 = run_job_reconcile(
        &job_missing,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .unwrap();
    assert!(rep1.all_matched);
    assert_eq!(rep1.iron_ledger.source_rows, 50, "read-only reconcile should read mirror ledger");
    assert!(!missing_primary_dir.exists(), "read-only reconcile MUST NEVER create checkpoint_dir");

    // Case 2: primary exists at lower epoch 2 + mirror has higher epoch 5 -> MUST NOT overwrite primary!
    let mut stale_store = FsSyncCheckpointStore::new(&stale_primary_dir).unwrap();
    let mut p_ckpt = PersistedSyncCheckpoint {
        pipeline_id: job_missing.resolved_pipeline_id(),
        committed_epoch: 2,
        iron_ledger: SyncIronLedger {
            source_rows: 20,
            synthesized_rows: 0,
            sink_committed_rows: 20,
            filtered_rows: 0,
            aux_dlq_rows: 0,
        },
        ..Default::default()
    };
    p_ckpt.table_epochs.insert(tid.canonical_key(), 2);
    stale_store.save(&p_ckpt).unwrap();
    let primary_manifest = stale_primary_dir.join("sync_manifest.json");
    let primary_bytes_before = fs::read(&primary_manifest).unwrap();

    let job_stale = make_files_job_spec(
        "r4_p1_4_job",
        &stale_primary_dir,
        &format!("  checkpoint_mirror:\n    dir: \"{mirror_s}\"\n"),
    );
    let rep2 = run_job_reconcile(
        &job_stale,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .unwrap();
    assert!(rep2.all_matched);
    assert_eq!(rep2.iron_ledger.source_rows, 50, "read-only reconcile must pick newer mirror epoch");
    assert_eq!(
        fs::read(&primary_manifest).unwrap(),
        primary_bytes_before,
        "read-only reconcile MUST NEVER overwrite primary sync_manifest.json"
    );

    // Case 3: primary is corrupt + mirror is valid -> read-only reconcile reads mirror WITHOUT mutating primary!
    let corrupt_bytes = b"{corrupt_primary_manifest".to_vec();
    fs::write(&primary_manifest, &corrupt_bytes).unwrap();
    let rep3 = run_job_reconcile(
        &job_stale,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: false, ..Default::default() },
    )
    .unwrap();
    assert!(rep3.all_matched);
    assert_eq!(rep3.iron_ledger.source_rows, 50);
    assert_eq!(
        fs::read(&primary_manifest).unwrap(),
        corrupt_bytes,
        "read-only reconcile MUST NEVER repair corrupt primary without --repair / daemon.lock"
    );
}

#[test]
fn r4_p1_5_checksum_columns_subset_works_in_checkpoint_mode_and_preserves_full_checksums_on_repair() {
    let dir = ScopedTempDir::new("r4_p1_5_csum");
    let tid = TableId::new("public", "ledger");
    let tspec = TableSpec::new(tid.clone(), schema_id_amt(), vec!["id".into()]);
    let job_spec = make_files_job_spec(
        "r4_p1_5_job",
        dir.path(),
        "reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: false\n  vnode_buckets: 16\n",
    );

    let src_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));

    // Seed checkpoint with persisted fingerprint AND full numeric checksums {id, amount}.
    let seed_qb = make_amt_batch(&[(1, 100), (2, 200)]);
    let mut tracker = VNodeFingerprintTracker::with_bucket_count(
        &tspec.schema,
        &tspec.pk_columns,
        16,
        FingerprintMode::StatelessFullImage,
    )
    .unwrap();
    tracker.observe_zset_batch(&seed_qb).unwrap();
    let buckets = tracker.commit_epoch().unwrap().to_vec();
    let fp_path = fingerprint_file_path(dir.path(), 1);
    fs::create_dir_all(fp_path.parent().unwrap()).unwrap();
    fs::write(&fp_path, encode_fingerprint_file(1, &buckets).unwrap()).unwrap();

    let mut full_sums = BTreeMap::new();
    accumulate_batch_column_checksums(&mut full_sums, &[], &seed_qb);
    assert_eq!(full_sums.get("id"), Some(&3_000_000));
    assert_eq!(full_sums.get("amount"), Some(&300_000_000));

    let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ckpt = PersistedSyncCheckpoint {
        pipeline_id: job_spec.resolved_pipeline_id(),
        committed_epoch: 1,
        ..Default::default()
    };
    ckpt.allocate_table_ordinal(&tid.canonical_key());
    ckpt.table_epochs.insert(tid.canonical_key(), 1);
    ckpt.table_numeric_checksums.insert(tid.canonical_key(), full_sums);
    ckpt_store.save(&ckpt).unwrap();

    let mut host = SimpleAmtHost {
        spec: tspec,
        src_rows: Arc::clone(&src_rows),
        dst_rows: Arc::clone(&dst_rows),
    };

    // 1. --mode checkpoint --checksum-columns amount (subset of {id, amount}) MUST match with zero false drift!
    let rep_sub = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Checkpoint,
            checksum_columns: vec!["amount".into()],
            repair: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rep_sub.all_matched, "subset --checksum-columns in checkpoint mode must not false-drift: {rep_sub:?}");
    assert_eq!(rep_sub.tables[0].mode_used, "checkpoint");
    assert_eq!(rep_sub.tables[0].column_checksums.len(), 1);
    assert_eq!(rep_sub.tables[0].column_checksums[0].column, "amount");
    assert_eq!(rep_sub.tables[0].column_checksums[0].diff_scaled_1e6, 0);

    // Also case-insensitive CLI column name ("AMOUNT").
    let rep_ci = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Checkpoint,
            checksum_columns: vec!["AMOUNT".into()],
            repair: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rep_ci.all_matched);

    // 2. Inject sink drift + run --repair --checksum-columns amount.
    dst_rows.lock().unwrap().insert(2, 999);
    let rep_repair = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            checksum_columns: vec!["amount".into()],
            repair: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rep_repair.all_matched, "repair with subset --checksum-columns must match: {rep_repair:?}");
    assert_eq!(rep_repair.tables[0].column_checksums.len(), 1);
    assert_eq!(rep_repair.tables[0].column_checksums[0].column, "amount");
    assert_eq!(rep_repair.tables[0].column_checksums[0].diff_scaled_1e6, 0);

    // Persisted table_numeric_checksums MUST still hold BOTH `id` AND `amount` (NOT truncated to `amount` only)!
    let after_ckpt = ckpt_store.load().unwrap().unwrap();
    let persisted = after_ckpt.table_numeric_checksums.get(&tid.canonical_key()).unwrap();
    assert_eq!(persisted.get("id"), Some(&3_000_000), "repair must preserve full spec checksum column `id`");
    assert_eq!(persisted.get("amount"), Some(&300_000_000), "repair must preserve `amount` checksum");

    // 3. Subsequent UNFILTERED --mode checkpoint MUST pass with both `id` and `amount` matched!
    let rep_full = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Checkpoint,
            checksum_columns: Vec::new(),
            repair: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rep_full.all_matched, "subsequent unfiltered --mode checkpoint must pass: {rep_full:?}");
    assert_eq!(rep_full.tables[0].mode_used, "checkpoint");
    assert_eq!(rep_full.tables[0].column_checksums.len(), 2);
    assert!(rep_full.tables[0].column_checksums.iter().all(|c| c.diff_scaled_1e6 == 0));

    // 4. Explicit spec.reconcile.checksum_columns: ["id", "amount"] + --repair --checksum-columns amount.
    let mut job_explicit = job_spec;
    job_explicit.reconcile.checksum_columns = vec!["id".into(), "amount".into()];
    dst_rows.lock().unwrap().insert(1, 777);
    let rep_explicit = run_job_reconcile(
        &job_explicit,
        &mut host,
        &ReconcileOptions {
            mode: ReconcileMode::Live,
            checksum_columns: vec!["amount".into()],
            repair: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(rep_explicit.all_matched);
    assert_eq!(rep_explicit.tables[0].column_checksums.len(), 1);
    let after_explicit = ckpt_store.load().unwrap().unwrap();
    let persisted_explicit = after_explicit.table_numeric_checksums.get(&tid.canonical_key()).unwrap();
    assert_eq!(persisted_explicit.get("id"), Some(&3_000_000));
    assert_eq!(persisted_explicit.get("amount"), Some(&300_000_000));
}
