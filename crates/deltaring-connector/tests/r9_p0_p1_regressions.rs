//! Round 9 P0/P1 Regression Tests (`#356` #1-#4) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{commit_changelog_epoch_with_stage, SyncRunnerConfig};
use deltaring_connector::{
    lower_epoch_batches_with_kinds, parse_job_yaml_expanded, recover_quarantined_table,
    request_online_table_recovery, BatchTransformStage, CdcEvent, ChangelogBatch, CommitGuarantee,
    ConnectorError, CursorFence, FsSyncCheckpointStore, JobConnectorHost, JobControlSignals,
    JobRunner, JobSpec, JobStatus, ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreparedToken, RowKind, SinkCapabilities, SinkConfig, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger, SyncPhase,
    TableId, TableSchemaPlan, TableSpec, TableSyncProgress, TableVoqState, TransactionalTableSink,
    TransformedEpoch, VoqConfig, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::{MemStateStore, ScopedTempDir, StateStore};

fn schema_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]))
}

fn schema_id_name_bio() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
        Field::new("bio", DataType::Utf8View, true),
    ]))
}

fn mk_id_name_db(
    pid: u32,
    ep: u64,
    rows: &[(i64, Option<&str>)],
    weights: Option<Vec<i32>>,
) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_name(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32),
        rb,
        None,
        weights.map(ScalarBuffer::from),
    )
    .unwrap()
}

fn mk_id_name_bio_cb(
    pid: u32,
    ep: u64,
    rows: &[(i64, Option<&str>, Option<&str>)],
    weights: Option<Vec<i32>>,
    kinds: Option<Vec<u8>>,
    mask: Option<Vec<bool>>,
) -> ChangelogBatch {
    let rb = RecordBatch::try_new(
        schema_id_name_bio(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.2).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    let db = DeltaBatch::try_new(
        FrameEnvelope::new_data(pid, 1, 0, ep, ep as i64, 1, rows.len() as u32),
        rb,
        None,
        weights.map(ScalarBuffer::from),
    )
    .unwrap();
    let mut cb = ChangelogBatch::from_deltaring(db);
    if let Some(ks) = kinds {
        cb = cb.with_row_kinds(ScalarBuffer::from(ks));
    }
    if let Some(m) = mask {
        cb = cb.with_changed_cols(m);
    }
    cb
}

fn extract_pks(rb: &RecordBatch) -> Vec<i64> {
    let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    (0..rb.num_rows()).map(|i| ids.value(i)).collect()
}

fn extract_id_names(rb: &RecordBatch) -> Vec<(i64, Option<String>)> {
    let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
    let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
    (0..rb.num_rows())
        .map(|i| (ids.value(i), (!names.is_null(i)).then(|| names.value(i).to_string())))
        .collect()
}

// =========================================================================
// Shared Mock Sink (supports Upsert + partial mask + DeleteByKey + Append)
// =========================================================================

enum StagedMockOp {
    Upsert { pk: i64, vals: Vec<Option<String>>, mask: Option<Vec<bool>> },
    Delete(i64),
    Append(Vec<Option<String>>),
}

struct KvMockSink {
    tid: TableId,
    caps: SinkCapabilities,
    spec: Arc<Mutex<Option<TableSpec>>>,
    rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
    appended: Arc<Mutex<Vec<Vec<Option<String>>>>>,
    staged: Vec<StagedMockOp>,
}

impl KvMockSink {
    fn new(
        tid: TableId,
        supports_partial: bool,
        rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
    ) -> Self {
        Self {
            tid,
            caps: SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                supports_partial_column_update: supports_partial,
                supports_exact_keyless_delete: false,
                accepts_ordered_op_stream: false,
                case_sensitive_identifiers: false,
            },
            spec: Arc::new(Mutex::new(None)),
            rows,
            appended: Arc::new(Mutex::new(Vec::new())),
            staged: Vec::new(),
        }
    }

    fn decode_row(batch: &RecordBatch, r: usize) -> Vec<Option<String>> {
        let mut vals = Vec::with_capacity(batch.num_columns());
        for c in 0..batch.num_columns() {
            let col = batch.column(c);
            let v = if col.is_null(r) {
                None
            } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                Some(a.value(r).to_string())
            } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                Some(a.value(r).to_string())
            } else {
                Some("?".into())
            };
            vals.push(v);
        }
        vals
    }
}

impl SinkSchemaAdmin for KvMockSink {
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn inspect_table(&mut self, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> {
        Ok(self.spec.lock().unwrap().clone())
    }
    fn apply_plan(&mut self, table: &TableId, plan: &TableSchemaPlan) -> Result<(), ConnectorError> {
        if let TableSchemaPlan::CreateTable { schema, pk_columns } = plan {
            *self.spec.lock().unwrap() =
                Some(TableSpec::new(table.clone(), Arc::clone(schema), pk_columns.clone()));
        }
        Ok(())
    }
}

impl TransactionalTableSink for KvMockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged.push(StagedMockOp::Delete(ids.value(r)));
                }
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, changed_cols_mask } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let mask = changed_cols_mask.map(|m| m.to_vec());
                for r in 0..batch.num_rows() {
                    self.staged.push(StagedMockOp::Upsert {
                        pk: ids.value(r),
                        vals: Self::decode_row(batch, r),
                        mask: mask.clone(),
                    });
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::Append(batch) => {
                for r in 0..batch.num_rows() {
                    let vals = Self::decode_row(batch, r);
                    if let Some(ids) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                        self.staged.push(StagedMockOp::Upsert {
                            pk: ids.value(r),
                            vals: vals.clone(),
                            mask: None,
                        });
                    }
                    self.staged.push(StagedMockOp::Append(vals));
                }
                Ok(batch.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, txn_label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(txn_label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        let mut app = self.appended.lock().unwrap();
        let n = self.staged.len() as u64;
        for op in self.staged.drain(..) {
            match op {
                StagedMockOp::Delete(pk) => {
                    g.remove(&pk);
                }
                StagedMockOp::Upsert { pk, vals, mask } => {
                    if let Some(m) = mask {
                        let entry = g.entry(pk).or_insert_with(|| vec![None; vals.len()]);
                        if entry.len() < vals.len() {
                            entry.resize(vals.len(), None);
                        }
                        for (i, v) in vals.into_iter().enumerate() {
                            if m.get(i).copied().unwrap_or(true) {
                                entry[i] = v;
                            }
                        }
                    } else {
                        g.insert(pk, vals);
                    }
                }
                StagedMockOp::Append(vals) => app.push(vals),
            }
        }
        Ok(SinkReceipt {
            sink_kind: "kv_mock",
            epoch_or_version: 1,
            physical_rows_written: n,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

// =========================================================================
// #356 P0 #1(a): compact_keyed_pk PK-changing / standalone UpdateBefore
// =========================================================================

#[test]
fn r9_p0_1a_compact_keyed_pk_tombstones_pk_change_and_standalone_update_before() {
    let caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtomicCas,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        supports_partial_column_update: false,
        supports_exact_keyless_delete: false,
        accepts_ordered_op_stream: false,
        case_sensitive_identifiers: false,
    };
    let pks = vec!["id".to_string()];

    // (i) Exact MySQL MINIMAL repro: [INSERT (1,'alice'), UpdateBefore(1,NULL), UpdateAfter(2,'bob')]
    let db1 = mk_id_name_db(
        901,
        1,
        &[(1, Some("alice")), (1, None), (2, Some("bob"))],
        Some(vec![1, -1, 1]),
    );
    let ks1 = [
        RowKind::Insert as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
    ];
    let out1 = lower_epoch_batches_with_kinds(&[(&db1, Some(&ks1))], &pks, &WriteMode::Upsert, caps)
        .unwrap();
    assert!(out1.ledger.is_balanced(), "ledger must balance: {:?}", out1.ledger);
    assert_eq!(
        extract_pks(out1.delete_key_batch.as_ref().expect("old PK=1 MUST be tombstoned")),
        vec![1]
    );
    assert_eq!(
        extract_id_names(out1.upsert_batch.as_ref().expect("new PK=2 MUST be upserted")),
        vec![(2, Some("bob".into()))],
        "zombie PK=1 MUST NOT be emitted alongside PK=2"
    );

    // (ii) Pre-existing sink row: UPDATE name='bob' WHERE id=1; UPDATE id=2, name='c' WHERE id=1
    let db2 = mk_id_name_db(
        901,
        2,
        &[(1, None), (1, Some("bob")), (1, None), (2, Some("c"))],
        Some(vec![-1, 1, -1, 1]),
    );
    let ks2 = [
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
    ];
    let out2 = lower_epoch_batches_with_kinds(&[(&db2, Some(&ks2))], &pks, &WriteMode::Upsert, caps)
        .unwrap();
    assert!(out2.ledger.is_balanced());
    assert_eq!(extract_pks(out2.delete_key_batch.as_ref().expect("PK=1 delete")), vec![1]);
    assert_eq!(
        extract_id_names(out2.upsert_batch.as_ref().expect("PK=2 upsert")),
        vec![(2, Some("c".into()))]
    );

    // (iii) Same-PK UpdateBefore zeros prior positive variant so earlier variant CANNOT resurrect
    // if a later exact retraction or PK-change UpdateBefore arrives in the same epoch.
    let db3_head = mk_id_name_db(
        901,
        3,
        &[(1, Some("alice")), (1, None), (1, Some("bob"))],
        Some(vec![1, -1, 1]),
    );
    let ks3_head = [
        RowKind::Insert as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
    ];
    let db3_tail = mk_id_name_db(901, 3, &[(1, Some("bob"))], Some(vec![-1]));
    let out3 = lower_epoch_batches_with_kinds(
        &[(&db3_head, Some(&ks3_head)), (&db3_tail, None)],
        &pks,
        &WriteMode::Upsert,
        caps,
    )
    .unwrap();
    assert!(out3.ledger.is_balanced());
    assert!(
        out3.upsert_batch.is_none(),
        "earlier variant (1,'alice') MUST NOT resurrect after same-PK UpdateBefore + retraction"
    );

    // (iv) Standalone trailing UpdateBefore (no following row) tombstones PK=1.
    let db4 = mk_id_name_db(901, 4, &[(1, Some("alice")), (1, None)], Some(vec![1, -1]));
    let ks4 = [RowKind::Insert as u8, RowKind::UpdateBefore as u8];
    let out4 = lower_epoch_batches_with_kinds(&[(&db4, Some(&ks4))], &pks, &WriteMode::Upsert, caps)
        .unwrap();
    assert!(out4.ledger.is_balanced());
    assert!(out4.upsert_batch.is_none());
    assert_eq!(extract_pks(out4.delete_key_batch.as_ref().expect("standalone tombstone")), vec![1]);

    // (v) PK change + later re-INSERT of old PK=1 in the SAME epoch -> Upsert(1,'reborn') + Upsert(2,'bob').
    let db5 = mk_id_name_db(
        901,
        5,
        &[(1, Some("alice")), (1, None), (2, Some("bob")), (1, Some("reborn"))],
        Some(vec![1, -1, 1, 1]),
    );
    let ks5 = [
        RowKind::Insert as u8,
        RowKind::UpdateBefore as u8,
        RowKind::UpdateAfter as u8,
        RowKind::Insert as u8,
    ];
    let out5 = lower_epoch_batches_with_kinds(&[(&db5, Some(&ks5))], &pks, &WriteMode::Upsert, caps)
        .unwrap();
    assert!(out5.ledger.is_balanced());
    assert!(out5.delete_key_batch.is_none());
    assert_eq!(
        extract_id_names(out5.upsert_batch.as_ref().unwrap()),
        vec![(1, Some("reborn".into())), (2, Some("bob".into()))]
    );
}

// =========================================================================
// #356 P0 #1(b): fold_partial_mask_epoch mixed partial + non-partial PK change
// =========================================================================

#[test]
fn r9_p0_1b_partial_fold_tombstones_non_partial_pk_change_and_preserves_multi_partial_merge() {
    let tid = TableId::new("public", "profiles");
    let spec = TableSpec::new(tid.clone(), schema_id_name_bio(), vec!["id".into()]);
    let rows = Arc::new(Mutex::new(BTreeMap::new()));
    let mut sink = KvMockSink::new(tid.clone(), true, Arc::clone(&rows));
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 902, ..Default::default() };
    let mut store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 902,
        table_ord: 1,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: Some(OpaqueCursor::from_u64(1)),
    };

    // Seed rows: (1, "alice", "orig-bio"), (10, "a0", "b0"), (20, "x0", "y0")
    let seed_cb = mk_id_name_bio_cb(
        902,
        1,
        &[
            (1, Some("alice"), Some("orig-bio")),
            (10, Some("a0"), Some("b0")),
            (20, Some("x0"), Some("y0")),
        ],
        None,
        Some(vec![RowKind::Insert as u8; 3]),
        None,
    );
    commit_changelog_epoch_with_stage(
        &[seed_cb], &spec, &mut sink, &mut ckpt, &mut store, WriteMode::Upsert, prog.clone(), &cfg, None,
    )
    .unwrap();

    // (i) Exact #356 (b) repro: partial UPDATE name='bob' WHERE id=1
    //     + full-column PK change UPDATE id=2, bio='new' WHERE id=1 (changed_cols_mask=None).
    let cb_partial_1 = mk_id_name_bio_cb(
        902,
        2,
        &[(1, None, None), (1, Some("bob"), None)],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        Some(vec![true, true, false]),
    );
    let cb_full_pk_change = mk_id_name_bio_cb(
        902,
        2,
        &[(1, Some("bob"), Some("orig-bio")), (2, Some("bob"), Some("new"))],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        None,
    );
    commit_changelog_epoch_with_stage(
        &[cb_partial_1, cb_full_pk_change],
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        prog.clone(),
        &cfg,
        None,
    )
    .unwrap();
    {
        let g = rows.lock().unwrap();
        assert!(
            !g.contains_key(&1),
            "PK=1 MUST be deleted on non-partial PK-change UpdateBefore; found zombie: {:?}",
            g.get(&1)
        );
        assert_eq!(
            g.get(&2).cloned(),
            Some(vec![Some("2".into()), Some("bob".into()), Some("new".into())])
        );
    }

    // (ii) Two consecutive partial updates on PK=10 MUST merge both masks (same-PK partial UpdateBefore
    //      with row_is_partial[r+1]==true must NOT wipe prior partial column updates!).
    let cb_p10_a = mk_id_name_bio_cb(
        902,
        3,
        &[(10, None, None), (10, Some("a1"), None)],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        Some(vec![true, true, false]),
    );
    let cb_p10_b = mk_id_name_bio_cb(
        902,
        3,
        &[(10, None, None), (10, None, Some("b1"))],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        Some(vec![true, false, true]),
    );
    commit_changelog_epoch_with_stage(
        &[cb_p10_a, cb_p10_b],
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        prog.clone(),
        &cfg,
        None,
    )
    .unwrap();
    assert_eq!(
        rows.lock().unwrap().get(&10).cloned(),
        Some(vec![Some("10".into()), Some("a1".into()), Some("b1".into())]),
        "multi-partial updates on same PK must preserve all updated columns"
    );

    // (iii) Partial update followed by full same-PK update (!row_is_partial[r+1]) followed by exact
    //       retraction MUST zero the earlier partial variant so it cannot resurrect!
    let cb_p20 = mk_id_name_bio_cb(
        902,
        4,
        &[(20, None, None), (20, Some("x1"), None)],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        Some(vec![true, true, false]),
    );
    let cb_full_20 = mk_id_name_bio_cb(
        902,
        4,
        &[(20, Some("x1"), Some("y0")), (20, Some("x2"), Some("y2"))],
        Some(vec![-1, 1]),
        Some(vec![RowKind::UpdateBefore as u8, RowKind::UpdateAfter as u8]),
        None,
    );
    let cb_retract_20 = mk_id_name_bio_cb(
        902,
        4,
        &[(20, Some("x2"), Some("y2"))],
        Some(vec![-1]),
        None,
        None,
    );
    commit_changelog_epoch_with_stage(
        &[cb_p20, cb_full_20, cb_retract_20],
        &spec,
        &mut sink,
        &mut ckpt,
        &mut store,
        WriteMode::Upsert,
        prog,
        &cfg,
        None,
    )
    .unwrap();
    assert_eq!(
        rows.lock().unwrap().get(&20).cloned(),
        Some(vec![Some("20".into()), Some("x0".into()), Some("y0".into())]),
        "earlier partial variant 'x1' MUST NOT resurrect after full same-PK UpdateBefore + retraction"
    );
    ckpt.iron_ledger.verify_conservation().unwrap();
}

// =========================================================================
// Shared Multi-Split Batch Source & Job Host Helpers for P0 #2, P1 #3, P1 #4
// =========================================================================

type RowCell = Option<String>;
type TableRowsMap = Arc<Mutex<BTreeMap<i64, Vec<RowCell>>>>;
type SinkRowsByTable = Arc<Mutex<BTreeMap<TableId, TableRowsMap>>>;
type SplitRows = Vec<(i64, RowCell)>;
type TableSplitsMap = BTreeMap<TableId, Vec<(String, SplitRows)>>;
type SplitReadHook = Arc<dyn Fn(&TableId, &str) + Send + Sync>;

struct MultiSplitBatchSource {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    caps: SourceCapabilities,
    read_log: Arc<Mutex<Vec<(TableId, String)>>>,
    fail_pin: bool,
    on_split_read: Option<SplitReadHook>,
}

impl SourceMetadata for MultiSplitBatchSource {
    fn capabilities(&self) -> SourceCapabilities { self.caps }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput(table.to_string()))
    }
}

impl SplitEnumerator for MultiSplitBatchSource {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let Some(list) = self.splits.get(&spec.id) else { return Ok(None); };
        let next_idx = match cursor {
            None => 0,
            Some(c) => {
                let s = std::str::from_utf8(&c.0).unwrap_or("0");
                s.parse::<usize>().unwrap_or(list.len())
            }
        };
        if next_idx >= list.len() {
            return Ok(None);
        }
        let split_name = list[next_idx].0.clone();
        let next_cur = SplitCursor((next_idx + 1).to_string().into_bytes());
        Ok(Some((
            SplitDesc {
                split_id: (next_idx + 1) as u64,
                payload: split_name.into_bytes(),
            },
            next_cur,
        )))
    }
}

impl SplitReader for MultiSplitBatchSource {
    fn pin_exported_snapshot(&mut self, _: &str) -> Result<(), ConnectorError> {
        if self.fail_pin {
            return Err(ConnectorError::Transport("injected pin_exported_snapshot failure".into()));
        }
        Ok(())
    }

    fn read_split(
        &mut self,
        spec: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let split_name = String::from_utf8_lossy(&split.payload).into_owned();
        self.read_log.lock().unwrap().push((spec.id.clone(), split_name.clone()));
        if let Some(ref hook) = self.on_split_read {
            hook(&spec.id, &split_name);
        }
        let rows = self
            .splits
            .get(&spec.id)
            .and_then(|v| v.iter().find(|(id, _)| id == &split_name))
            .map(|(_, r)| r.clone())
            .unwrap_or_default();
        let borrowed: Vec<(i64, Option<&str>)> =
            rows.iter().map(|(id, n)| (*id, n.as_deref())).collect();
        let db = mk_id_name_db(900, 1, &borrowed, None);
        Ok(Box::new(std::iter::once(Ok(db))))
    }
}

fn make_job_spec_yaml(
    dir: &ScopedTempDir,
    name: &str,
    pid: u32,
    read_mode: &str,
    write_mode: &str,
    include_expr: &str,
    snapshot_parallelism: usize,
) -> String {
    format!(
        "version: 1\nname: {name}\npipeline_id: {pid}\nread_mode: {read_mode}\nwrite_mode: {write_mode}\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [{include_expr}]\n\
         limits:\n  snapshot_parallelism: {snapshot_parallelism}\n  retry_initial_backoff_ms: 1\n  retry_max_backoff_ms: 5\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 2\n",
        dir.path().to_string_lossy().replace('\\', "/")
    )
}

// =========================================================================
// #356 P0 #2(a): CdcOnly restart & B2.3 auto-reconnect resume unfinished
//                EnumeratingSplits / ReconcilingSplit & missing post-fence
// =========================================================================

#[test]
fn r9_p0_2a_cdc_only_restart_and_reconnect_resumes_interrupted_backfill_and_missing_post_fence() {
    // --- Subcase (i): Cold restart in CdcOnly mode with EnumeratingSplits on t_recover,
    //     LiveStreaming on t_healthy, and NO progress entry on t_untouched. ---
    {
        let dir = ScopedTempDir::new("r9_p0_2a_restart");
        let t_healthy = TableId::new("public", "t_healthy");
        let t_recover = TableId::new("public", "t_recover");
        let t_untouched = TableId::new("public", "t_untouched");

        // Pre-seed checkpoint: t_recover finished split 1 of 3 (split_cursor="1"),
        // t_healthy is LiveStreaming at cursor 10, t_untouched has NO table_progress.
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 921, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            t_healthy.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt.state.table_progress.insert(
            t_recover.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: Some(SplitCursor(b"1".to_vec())),
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(
            &dir,
            "r9_p0_2a_restart",
            921,
            "cdc_only",
            "upsert",
            "\"public.t_healthy\", \"public.t_recover\", \"public.t_untouched\"",
            1,
        );
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);

        let mut specs = BTreeMap::new();
        for t in [&t_healthy, &t_recover, &t_untouched] {
            specs.insert(t.clone(), TableSpec::new(t.clone(), schema_id_name(), vec!["id".into()]));
        }
        let mut splits = BTreeMap::new();
        splits.insert(
            t_recover.clone(),
            vec![
                ("s1".into(), vec![(1, Some("r1".into())), (2, Some("r2".into()))]),
                ("s2".into(), vec![(3, Some("r3".into())), (4, Some("r4".into()))]),
                ("s3".into(), vec![(5, Some("r5".into())), (6, Some("r6".into()))]),
            ],
        );
        splits.insert(
            t_untouched.clone(),
            vec![("u1".into(), vec![(999, Some("must_not_backfill".into()))])],
        );

        let sink_rows: SinkRowsByTable =
            Arc::new(Mutex::new(BTreeMap::new()));
        // Pre-populate split 1 rows in t_recover sink (already committed prior to crash).
        let rec_rows = Arc::new(Mutex::new(BTreeMap::from([
            (1, vec![Some("1".into()), Some("r1".into())]),
            (2, vec![Some("2".into()), Some("r2".into())]),
        ])));
        sink_rows.lock().unwrap().insert(t_recover.clone(), Arc::clone(&rec_rows));
        let untouched_rows = Arc::new(Mutex::new(BTreeMap::new()));
        sink_rows.lock().unwrap().insert(t_untouched.clone(), Arc::clone(&untouched_rows));
        let healthy_rows = Arc::new(Mutex::new(BTreeMap::new()));
        sink_rows.lock().unwrap().insert(t_healthy.clone(), Arc::clone(&healthy_rows));

        let read_log = Arc::new(Mutex::new(Vec::new()));
        let cdc_events = VecDeque::from(vec![
            CdcEvent::Data {
                xid: None,
                table: t_recover.clone(),
                cursor: OpaqueCursor::from_u64(20),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(921, 9, &[(7, Some("live7"))], None)),
            },
            CdcEvent::Data {
                xid: None,
                table: t_healthy.clone(),
                cursor: OpaqueCursor::from_u64(21),
                batch: ChangelogBatch::from_deltaring(mk_id_name_db(921, 9, &[(100, Some("h100"))], None)),
            },
        ]);

        struct RestartCdc {
            events: VecDeque<CdcEvent>,
            signals: JobControlSignals,
            empty_polls: usize,
        }
        impl MultiplexedCdcStream for RestartCdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(15) })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                if let Some(ev) = self.events.pop_front() {
                    return Ok(Some(ev));
                }
                self.empty_polls += 1;
                if self.empty_polls >= 2 {
                    self.signals.request_shutdown();
                }
                Ok(None)
            }
            fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
        }

        struct RestartHost {
            specs: BTreeMap<TableId, TableSpec>,
            splits: TableSplitsMap,
            read_log: Arc<Mutex<Vec<(TableId, String)>>>,
            sink_rows: SinkRowsByTable,
            cdc_events: Mutex<Option<VecDeque<CdcEvent>>>,
            signals: JobControlSignals,
        }
        impl JobConnectorHost for RestartHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                Ok(Box::new(MultiSplitBatchSource {
                    specs: self.specs.clone(),
                    splits: self.splits.clone(),
                    caps: SourceCapabilities {
                        supports_cdc: true,
                        supports_exported_snapshot: false,
                        emits_full_before_image: true,
                        emits_unchanged_large_cols: true,
                    },
                    read_log: Arc::clone(&self.read_log),
                    fail_pin: false,
                    on_split_read: None,
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Ok(Box::new(RestartCdc {
                    events: self.cdc_events.lock().unwrap().take().unwrap_or_default(),
                    signals: self.signals.clone(),
                    empty_polls: 0,
                }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                let rows = self.sink_rows.lock().unwrap().entry(target.clone()).or_default().clone();
                Ok(Box::new(KvMockSink::new(target.clone(), true, rows)))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }

        let mut host = RestartHost {
            specs,
            splits,
            read_log: Arc::clone(&read_log),
            sink_rows: Arc::clone(&sink_rows),
            cdc_events: Mutex::new(Some(cdc_events)),
            signals: signals.clone(),
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        let rec_keys: Vec<i64> = rec_rows.lock().unwrap().keys().copied().collect();
        assert_eq!(
            rec_keys,
            vec![1, 2, 3, 4, 5, 6, 7],
            "CdcOnly restart MUST resume splits 2 & 3 before admitting live CDC row 7"
        );
        assert!(
            untouched_rows.lock().unwrap().is_empty(),
            "CdcOnly restart MUST NOT backfill untouched tables"
        );
        assert_eq!(healthy_rows.lock().unwrap().keys().copied().collect::<Vec<_>>(), vec![100]);
        let reads = read_log.lock().unwrap().clone();
        assert_eq!(
            reads,
            vec![(t_recover.clone(), "s2".to_string()), (t_recover.clone(), "s3".to_string())],
            "ONLY unfinished splits s2, s3 of t_recover should be read"
        );
        let final_ckpt = ckpt_store.load().unwrap().unwrap();
        assert_eq!(
            final_ckpt.state.table_progress[&t_recover.canonical_key()].phase,
            SyncPhase::LiveStreaming
        );
    }

    // --- Subcase (ii): B2.3 auto-reconnect during online recover-table in CdcOnly mode ---
    {
        let dir = ScopedTempDir::new("r9_p0_2a_reconnect");
        let t_rec = TableId::new("public", "t_rec");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 922, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            t_rec.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "prior err".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r9_p0_2a_reconnect", 922, "cdc_only", "upsert", "\"public.t_rec\"", 1);
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(Some(dir.path().to_path_buf()));
        request_online_table_recovery(dir.path(), "public.t_rec").unwrap();

        let rec_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let rec_rows_for_cdc = Arc::clone(&rec_rows);
        let disconnected_once = Arc::new(AtomicBool::new(false));
        let cdc_opens = Arc::new(AtomicUsize::new(0));

        struct ReconnectCdc {
            attempt: usize,
            rec_rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            disconnected_once: Arc<AtomicBool>,
            signals: JobControlSignals,
            sent_live: bool,
            idle: usize,
            t_rec: TableId,
        }
        impl MultiplexedCdcStream for ReconnectCdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::ExportedSnapshot {
                    snapshot_id: format!("snap_{}", self.attempt),
                    cursor: OpaqueCursor::from_u64(10 + self.attempt as u64),
                })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                // On attempt 1, wait until split 1 (2 rows) commits, then inject transient disconnect!
                if self.attempt == 1 {
                    if self.rec_rows.lock().unwrap().len() >= 2
                        && !self.disconnected_once.swap(true, Ordering::AcqRel)
                    {
                        return Err(ConnectorError::Transport("simulated transient CDC disconnect".into()));
                    }
                    return Ok(None);
                }
                if !self.sent_live {
                    self.sent_live = true;
                    return Ok(Some(CdcEvent::Data {
                        xid: None,
                        table: self.t_rec.clone(),
                        cursor: OpaqueCursor::from_u64(30),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(922, 9, &[(7, Some("live7"))], None)),
                    }));
                }
                self.idle += 1;
                if self.idle >= 2 {
                    self.signals.request_shutdown();
                }
                Ok(None)
            }
            fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
        }

        struct ReconnectHost {
            spec_tbl: TableSpec,
            splits: TableSplitsMap,
            rec_rows: TableRowsMap,
            disconnected_once: Arc<AtomicBool>,
            cdc_opens: Arc<AtomicUsize>,
            signals: JobControlSignals,
            read_log: Arc<Mutex<Vec<(TableId, String)>>>,
        }
        impl JobConnectorHost for ReconnectHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                let disc = Arc::clone(&self.disconnected_once);
                let attempt = self.cdc_opens.load(Ordering::Acquire);
                // On first attempt, block right before split 2 until CDC disconnects so split 1 is persisted alone!
                let hook: Option<SplitReadHook> = if attempt == 1 {
                    Some(Arc::new(move |_: &TableId, sid: &str| {
                        if sid == "s2" {
                            for _ in 0..200 {
                                if disc.load(Ordering::Acquire) {
                                    break;
                                }
                                std::thread::sleep(Duration::from_millis(2));
                            }
                        }
                    }))
                } else {
                    None
                };
                Ok(Box::new(MultiSplitBatchSource {
                    specs: BTreeMap::from([(self.spec_tbl.id.clone(), self.spec_tbl.clone())]),
                    splits: self.splits.clone(),
                    caps: SourceCapabilities {
                        supports_cdc: true,
                        supports_exported_snapshot: true,
                        emits_full_before_image: true,
                        emits_unchanged_large_cols: true,
                    },
                    read_log: Arc::clone(&self.read_log),
                    fail_pin: false,
                    on_split_read: hook,
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                let attempt = self.cdc_opens.fetch_add(1, Ordering::AcqRel) + 1;
                Ok(Box::new(ReconnectCdc {
                    attempt,
                    rec_rows: Arc::clone(&self.rec_rows),
                    disconnected_once: Arc::clone(&self.disconnected_once),
                    signals: self.signals.clone(),
                    sent_live: false,
                    idle: 0,
                    t_rec: self.spec_tbl.id.clone(),
                }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                Ok(Box::new(KvMockSink::new(target.clone(), true, Arc::clone(&self.rec_rows))))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }

        let splits = BTreeMap::from([(
            t_rec.clone(),
            vec![
                ("s1".into(), vec![(1, Some("r1".into())), (2, Some("r2".into()))]),
                ("s2".into(), vec![(3, Some("r3".into())), (4, Some("r4".into()))]),
                ("s3".into(), vec![(5, Some("r5".into())), (6, Some("r6".into()))]),
            ],
        )]);
        let mut host = ReconnectHost {
            spec_tbl: TableSpec::new(t_rec.clone(), schema_id_name(), vec!["id".into()]),
            splits,
            rec_rows: rec_rows_for_cdc,
            disconnected_once: Arc::clone(&disconnected_once),
            cdc_opens: Arc::clone(&cdc_opens),
            signals: signals.clone(),
            read_log: Arc::new(Mutex::new(Vec::new())),
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert!(
            cdc_opens.load(Ordering::Acquire) >= 2,
            "B2.3 auto-reconnect MUST have triggered at least once"
        );
        let keys: Vec<i64> = rec_rows.lock().unwrap().keys().copied().collect();
        assert_eq!(
            keys,
            vec![1, 2, 3, 4, 5, 6, 7],
            "B2.3 auto-reconnect in CdcOnly MUST resume remaining splits 2..3 instead of dropping them"
        );
    }

    // --- Subcase (iii): CdcOnly restart with CatchingUpToFence + high_fence: None ---
    {
        let dir = ScopedTempDir::new("r9_p0_2a_missing_hf");
        let t_rec = TableId::new("public", "t_hf");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 923, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            t_rec.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::CatchingUpToFence,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r9_p0_2a_missing_hf", 923, "cdc_only", "upsert", "\"public.t_hf\"", 1);
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let rows = Arc::new(Mutex::new(BTreeMap::new()));

        struct MissingHfCdc { signals: JobControlSignals }
        impl MultiplexedCdcStream for MissingHfCdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(25) })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                self.signals.request_shutdown();
                Ok(None)
            }
            fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
        }
        struct MissingHfHost {
            spec_tbl: TableSpec,
            rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            signals: JobControlSignals,
        }
        impl JobConnectorHost for MissingHfHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                Ok(Box::new(MultiSplitBatchSource {
                    specs: BTreeMap::from([(self.spec_tbl.id.clone(), self.spec_tbl.clone())]),
                    splits: BTreeMap::new(),
                    caps: SourceCapabilities {
                        supports_cdc: true,
                        supports_exported_snapshot: false,
                        emits_full_before_image: true,
                        emits_unchanged_large_cols: true,
                    },
                    read_log: Arc::new(Mutex::new(Vec::new())),
                    fail_pin: false,
                    on_split_read: None,
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Ok(Box::new(MissingHfCdc { signals: self.signals.clone() }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                Ok(Box::new(KvMockSink::new(target.clone(), true, Arc::clone(&self.rows))))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }
        let mut host = MissingHfHost {
            spec_tbl: TableSpec::new(t_rec.clone(), schema_id_name(), vec!["id".into()]),
            rows,
            signals: signals.clone(),
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        let reloaded = ckpt_store.load().unwrap().unwrap();
        let prog = &reloaded.state.table_progress[&t_rec.canonical_key()];
        assert_eq!(prog.phase, SyncPhase::CatchingUpToFence);
        assert_eq!(
            prog.high_fence,
            Some(OpaqueCursor::from_u64(25)),
            "CdcOnly restart MUST populate missing high_fence for CatchingUpToFence"
        );
    }
}

// =========================================================================
// #356 P0 #2(b): MultiTableVoqDriver refuses/re-quarantines unfinished backfill
// =========================================================================

#[test]
fn r9_p0_2b_voq_driver_refuses_live_cdc_admission_for_unfinished_backfill_phases() {
    let t_enum = TableId::new("public", "t_enum");
    let t_recon = TableId::new("public", "t_recon");
    let t_ok = TableId::new("public", "t_ok");

    let mut store = MemorySyncCheckpointStore::default();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 924, ..Default::default() };
    ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
    ckpt.state.table_progress.insert(
        t_enum.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::EnumeratingSplits,
            split_cursor: Some(SplitCursor(b"1".to_vec())),
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        },
    );
    ckpt.state.table_progress.insert(
        t_recon.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::ReconcilingSplit,
            split_cursor: Some(SplitCursor(b"2".to_vec())),
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        },
    );
    ckpt.state.table_progress.insert(
        t_ok.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(10)),
        },
    );
    store.save(&ckpt).unwrap();

    let state: Arc<dyn StateStore> = Arc::new(MemStateStore::new());
    let caps = SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    };
    let mut driver = MultiTableVoqDriver::new(924, caps, VoqConfig::default(), state, store).unwrap();

    let rows_enum = Arc::new(Mutex::new(BTreeMap::new()));
    let rows_recon = Arc::new(Mutex::new(BTreeMap::new()));
    let rows_ok = Arc::new(Mutex::new(BTreeMap::new()));

    for (tid, r) in [
        (&t_enum, Arc::clone(&rows_enum)),
        (&t_recon, Arc::clone(&rows_recon)),
        (&t_ok, Arc::clone(&rows_ok)),
    ] {
        driver
            .register_table_sink(
                TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]),
                Box::new(KvMockSink::new(tid.clone(), true, r)),
                WriteMode::Upsert,
            )
            .unwrap();
    }

    assert!(
        matches!(driver.table_voq_state(&t_enum), Some(TableVoqState::Quarantined { .. })),
        "EnumeratingSplits table MUST be re-quarantined instead of ActiveInMemory"
    );
    assert!(
        matches!(driver.table_voq_state(&t_recon), Some(TableVoqState::Quarantined { .. })),
        "ReconcilingSplit table MUST be re-quarantined instead of ActiveInMemory"
    );
    assert_eq!(driver.table_voq_state(&t_ok), Some(&TableVoqState::ActiveInMemory));

    struct VecCdc(VecDeque<CdcEvent>);
    impl MultiplexedCdcStream for VecCdc {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) })
        }
        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(self.0.pop_front()) }
        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    }
    let mut cdc = VecCdc(VecDeque::from(vec![
        CdcEvent::Data {
            xid: None,
            table: t_enum.clone(),
            cursor: OpaqueCursor::from_u64(20),
            batch: ChangelogBatch::from_deltaring(mk_id_name_db(924, 1, &[(1, Some("bad"))], None)),
        },
        CdcEvent::Data {
            xid: None,
            table: t_recon.clone(),
            cursor: OpaqueCursor::from_u64(21),
            batch: ChangelogBatch::from_deltaring(mk_id_name_db(924, 1, &[(2, Some("bad"))], None)),
        },
        CdcEvent::Data {
            xid: None,
            table: t_ok.clone(),
            cursor: OpaqueCursor::from_u64(22),
            batch: ChangelogBatch::from_deltaring(mk_id_name_db(924, 1, &[(3, Some("good"))], None)),
        },
    ]));
    driver.step_cdc_round(&mut cdc, 16).unwrap();

    assert!(rows_enum.lock().unwrap().is_empty(), "live CDC MUST NOT write to unfinished EnumeratingSplits table");
    assert!(rows_recon.lock().unwrap().is_empty(), "live CDC MUST NOT write to unfinished ReconcilingSplit table");
    assert_eq!(rows_ok.lock().unwrap().keys().copied().collect::<Vec<_>>(), vec![3]);
    assert!(matches!(
        driver.checkpoint().state.table_progress[&t_enum.canonical_key()].phase,
        SyncPhase::Quarantined { .. }
    ));
    assert!(matches!(
        driver.checkpoint().state.table_progress[&t_recon.canonical_key()].phase,
        SyncPhase::Quarantined { .. }
    ));
}

// =========================================================================
// #356 P1 #3: start_background_table_backfill opens/pins before VOQ mutation
//             so failure NEVER wedges global_min_cursor or blocks retries
// =========================================================================

#[test]
fn r9_p1_3_background_backfill_open_or_pin_failure_does_not_wedge_voq_or_global_min_cursor() {
    // --- (a) SIGHUP table add in SnapshotThenCdc with worker open / pin failure ---
    {
        let dir = ScopedTempDir::new("r9_p1_3_sighup");
        let t_ok = TableId::new("public", "t_ok");
        let t_new = TableId::new("public", "t_new");
        let yaml_path = dir.path().join("job.yaml");
        let yaml_v1 = make_job_spec_yaml(&dir, "r9_p1_3_sighup", 931, "snapshot_then_cdc", "upsert", "\"public.t_ok\"", 2);
        let yaml_v2 = make_job_spec_yaml(
            &dir, "r9_p1_3_sighup", 931, "snapshot_then_cdc", "upsert", "\"public.t_ok\", \"public.t_new\"", 2,
        );
        fs::write(&yaml_path, &yaml_v1).unwrap();
        let spec: JobSpec = parse_job_yaml_expanded(&yaml_v1).unwrap();
        let signals = JobControlSignals::new(None);

        let fail_worker_open = Arc::new(AtomicBool::new(true));
        let acked = Arc::new(Mutex::new(Vec::<OpaqueCursor>::new()));
        let rows_map: SinkRowsByTable =
            Arc::new(Mutex::new(BTreeMap::new()));
        let new_rows = Arc::new(Mutex::new(BTreeMap::new()));
        rows_map.lock().unwrap().insert(t_new.clone(), Arc::clone(&new_rows));

        struct P13Cdc {
            step: usize,
            yaml_path: PathBuf,
            yaml_v2: String,
            t_ok: TableId,
            fail_worker_open: Arc<AtomicBool>,
            acked: Arc<Mutex<Vec<OpaqueCursor>>>,
            new_rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            signals: JobControlSignals,
        }
        impl MultiplexedCdcStream for P13Cdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::ExportedSnapshot {
                    snapshot_id: "snap_p13".into(),
                    cursor: OpaqueCursor::from_u64(10),
                })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                self.step += 1;
                match self.step {
                    1 => Ok(Some(CdcEvent::Data {
                        xid: None,
                        table: self.t_ok.clone(),
                        cursor: OpaqueCursor::from_u64(10),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(931, 1, &[(1, Some("a"))], None)),
                    })),
                    2 => {
                        // Trigger SIGHUP #1 while worker open fails!
                        fs::write(&self.yaml_path, &self.yaml_v2)?;
                        self.signals.request_reload();
                        Ok(None)
                    }
                    3 => Ok(Some(CdcEvent::Data {
                        // Must advance global_min_cursor past low_fence=10 to 30!
                        xid: None,
                        table: self.t_ok.clone(),
                        cursor: OpaqueCursor::from_u64(30),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(931, 2, &[(2, Some("b"))], None)),
                    })),
                    4 => Ok(None), // end ingest loop so round flushes Data(30) and acks cursor 30
                    5 => {
                        assert!(
                            self.acked.lock().unwrap().contains(&OpaqueCursor::from_u64(30)),
                            "global_min_cursor MUST advance to 30 after failed SIGHUP backfill open, acked={:?}",
                            self.acked.lock().unwrap()
                        );
                        // Allow worker open to succeed and trigger SIGHUP #2 retry!
                        self.fail_worker_open.store(false, Ordering::Release);
                        self.signals.request_reload();
                        Ok(None)
                    }
                    _ => {
                        let finished = self.new_rows.lock().unwrap().contains_key(&50)
                            && self.yaml_path.parent().and_then(|d| fs::read_to_string(d.join("status.json")).ok())
                                .and_then(|raw| serde_json::from_str::<JobStatus>(&raw).ok())
                                .is_some_and(|st| st.backfilling_tables.is_empty() && st.active_tables.contains(&"public.t_new".to_string()));
                        if finished || self.step > 400 {
                            self.signals.request_shutdown();
                        }
                        Ok(None)
                    }
                }
            }
            fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
                self.acked.lock().unwrap().push(cursor.clone());
                Ok(())
            }
        }

        struct P13Host {
            specs: BTreeMap<TableId, TableSpec>,
            splits: TableSplitsMap,
            rows_map: SinkRowsByTable,
            fail_worker_open: Arc<AtomicBool>,
            open_calls_during_fail: AtomicUsize,
            yaml_path: PathBuf,
            yaml_v2: String,
            acked: Arc<Mutex<Vec<OpaqueCursor>>>,
            new_rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            signals: JobControlSignals,
            t_ok: TableId,
        }
        impl JobConnectorHost for P13Host {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                // Initial startup opens 1 source (discovery) + 2 parallel workers for t_ok;
                // SIGHUP #1 opens 1 discovery source + enumerator + workers -> fail on 2nd worker!
                if self.fail_worker_open.load(Ordering::Acquire) {
                    let n = self.open_calls_during_fail.fetch_add(1, Ordering::AcqRel);
                    // Calls 0..=2 are initial startup (discovery + 2 workers for t_ok);
                    // Call 3 is SIGHUP discovery; Call 4 is enumerator; Call 5 is worker 1 -> FAIL!
                    if n >= 5 {
                        return Err(ConnectorError::Transport("simulated max_connections on worker open".into()));
                    }
                }
                Ok(Box::new(MultiSplitBatchSource {
                    specs: self.specs.clone(),
                    splits: self.splits.clone(),
                    caps: SourceCapabilities {
                        supports_cdc: true,
                        supports_exported_snapshot: true,
                        emits_full_before_image: true,
                        emits_unchanged_large_cols: true,
                    },
                    read_log: Arc::new(Mutex::new(Vec::new())),
                    fail_pin: false,
                    on_split_read: None,
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Ok(Box::new(P13Cdc {
                    step: 0,
                    yaml_path: self.yaml_path.clone(),
                    yaml_v2: self.yaml_v2.clone(),
                    t_ok: self.t_ok.clone(),
                    fail_worker_open: Arc::clone(&self.fail_worker_open),
                    acked: Arc::clone(&self.acked),
                    new_rows: Arc::clone(&self.new_rows),
                    signals: self.signals.clone(),
                }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                let rows = self.rows_map.lock().unwrap().entry(target.clone()).or_default().clone();
                Ok(Box::new(KvMockSink::new(target.clone(), true, rows)))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }

        let specs = BTreeMap::from([
            (t_ok.clone(), TableSpec::new(t_ok.clone(), schema_id_name(), vec!["id".into()])),
            (t_new.clone(), TableSpec::new(t_new.clone(), schema_id_name(), vec!["id".into()])),
        ]);
        let splits = BTreeMap::from([
            (t_ok.clone(), vec![("ok1".into(), vec![(1, Some("init".into()))])]),
            (t_new.clone(), vec![("n1".into(), vec![(50, Some("new50".into()))])]),
        ]);
        let mut host = P13Host {
            specs,
            splits,
            rows_map,
            fail_worker_open,
            open_calls_during_fail: AtomicUsize::new(0),
            yaml_path: yaml_path.clone(),
            yaml_v2,
            acked: Arc::clone(&acked),
            new_rows: Arc::clone(&new_rows),
            signals: signals.clone(),
            t_ok: t_ok.clone(),
        };
        JobRunner::run(&spec, Some(&yaml_path), &mut host, &signals).unwrap();

        assert!(
            new_rows.lock().unwrap().contains_key(&50),
            "SIGHUP #2 retry MUST succeed and backfill t_new once worker open recovers"
        );
        let st: JobStatus =
            serde_json::from_str(&fs::read_to_string(dir.path().join("status.json")).unwrap()).unwrap();
        assert!(st.backfilling_tables.is_empty(), "t_new must not stay wedged in backfilling_tables");
        assert!(st.active_tables.contains(&"public.t_new".to_string()));
    }

    // --- (b) --online recover-table with pin_exported_snapshot failure ---
    {
        let dir = ScopedTempDir::new("r9_p1_3_online_recover");
        let t_ok = TableId::new("public", "t_ok");
        let t_q = TableId::new("public", "t_q");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 932, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            t_ok.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt.state.table_progress.insert(
            t_q.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "old fault".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(5)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(
            &dir, "r9_p1_3_online_recover", 932, "cdc_only", "upsert", "\"public.t_ok\", \"public.t_q\"", 2,
        );
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(Some(dir.path().to_path_buf()));

        let fail_pin = Arc::new(AtomicBool::new(true));
        let acked = Arc::new(Mutex::new(Vec::<OpaqueCursor>::new()));
        let q_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let rows_map: SinkRowsByTable =
            Arc::new(Mutex::new(BTreeMap::from([(t_q.clone(), Arc::clone(&q_rows))])));

        struct OnlineRecCdc {
            step: usize,
            dir: PathBuf,
            t_ok: TableId,
            fail_pin: Arc<AtomicBool>,
            acked: Arc<Mutex<Vec<OpaqueCursor>>>,
            q_rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            signals: JobControlSignals,
        }
        impl MultiplexedCdcStream for OnlineRecCdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::ExportedSnapshot {
                    snapshot_id: "snap_rec".into(),
                    cursor: OpaqueCursor::from_u64(10),
                })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                self.step += 1;
                match self.step {
                    1 => {
                        // First --online recover-table while pin_exported_snapshot fails!
                        request_online_table_recovery(&self.dir, "public.t_q")?;
                        Ok(None)
                    }
                    2 => Ok(Some(CdcEvent::Data {
                        // Healthy sibling MUST still advance global_min_cursor to 40!
                        xid: None,
                        table: self.t_ok.clone(),
                        cursor: OpaqueCursor::from_u64(40),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(932, 1, &[(1, Some("ok40"))], None)),
                    })),
                    3 => Ok(None), // end ingest loop so round flushes Data(40) and acks cursor 40
                    4 => {
                        assert!(
                            self.acked.lock().unwrap().contains(&OpaqueCursor::from_u64(40)),
                            "global_min_cursor MUST advance to 40 after failed pin_exported_snapshot, acked={:?}",
                            self.acked.lock().unwrap()
                        );
                        // Verify t_q remained quarantined so retry is NOT blocked!
                        let st: JobStatus =
                            serde_json::from_str(&fs::read_to_string(self.dir.join("status.json"))?).unwrap();
                        assert!(st.last_reload_error.is_some(), "failed pin must record last_reload_error");
                        assert!(st.backfilling_tables.is_empty(), "t_q MUST NOT be wedged in Backfilling");
                        assert!(
                            st.quarantined_tables.contains(&"public.t_q".to_string()),
                            "t_q MUST stay in quarantined_tables for retry"
                        );
                        self.fail_pin.store(false, Ordering::Release);
                        request_online_table_recovery(&self.dir, "public.t_q")?;
                        Ok(None)
                    }
                    _ => {
                        let finished = self.q_rows.lock().unwrap().contains_key(&77)
                            && fs::read_to_string(self.dir.join("status.json"))
                                .ok()
                                .and_then(|raw| serde_json::from_str::<JobStatus>(&raw).ok())
                                .is_some_and(|st| st.backfilling_tables.is_empty() && st.quarantined_tables.is_empty());
                        if finished || self.step > 400 {
                            self.signals.request_shutdown();
                        }
                        Ok(None)
                    }
                }
            }
            fn ack_cursor(&mut self, cursor: &OpaqueCursor) -> Result<(), ConnectorError> {
                self.acked.lock().unwrap().push(cursor.clone());
                Ok(())
            }
        }

        struct OnlineRecHost {
            specs: BTreeMap<TableId, TableSpec>,
            splits: TableSplitsMap,
            rows_map: SinkRowsByTable,
            fail_pin: Arc<AtomicBool>,
            dir: PathBuf,
            t_ok: TableId,
            acked: Arc<Mutex<Vec<OpaqueCursor>>>,
            q_rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
            signals: JobControlSignals,
        }
        impl JobConnectorHost for OnlineRecHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                Ok(Box::new(MultiSplitBatchSource {
                    specs: self.specs.clone(),
                    splits: self.splits.clone(),
                    caps: SourceCapabilities {
                        supports_cdc: true,
                        supports_exported_snapshot: true,
                        emits_full_before_image: true,
                        emits_unchanged_large_cols: true,
                    },
                    read_log: Arc::new(Mutex::new(Vec::new())),
                    fail_pin: self.fail_pin.load(Ordering::Acquire),
                    on_split_read: None,
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Ok(Box::new(OnlineRecCdc {
                    step: 0,
                    dir: self.dir.clone(),
                    t_ok: self.t_ok.clone(),
                    fail_pin: Arc::clone(&self.fail_pin),
                    acked: Arc::clone(&self.acked),
                    q_rows: Arc::clone(&self.q_rows),
                    signals: self.signals.clone(),
                }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                let rows = self.rows_map.lock().unwrap().entry(target.clone()).or_default().clone();
                Ok(Box::new(KvMockSink::new(target.clone(), true, rows)))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }

        let specs = BTreeMap::from([
            (t_ok.clone(), TableSpec::new(t_ok.clone(), schema_id_name(), vec!["id".into()])),
            (t_q.clone(), TableSpec::new(t_q.clone(), schema_id_name(), vec!["id".into()])),
        ]);
        let splits = BTreeMap::from([(t_q.clone(), vec![("q1".into(), vec![(77, Some("rec77".into()))])])]);
        let mut host = OnlineRecHost {
            specs,
            splits,
            rows_map,
            fail_pin,
            dir: dir.path().to_path_buf(),
            t_ok,
            acked,
            q_rows: Arc::clone(&q_rows),
            signals: signals.clone(),
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert!(
            q_rows.lock().unwrap().contains_key(&77),
            "retry of --online recover-table MUST succeed once pin_exported_snapshot succeeds"
        );
    }
}

// =========================================================================
// #356 P1 #4: Offline recover_quarantined_table overlap guard & single fence
// =========================================================================

struct StatefulMockTransform;

impl BatchTransformStage for StatefulMockTransform {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        Ok(source_spec.clone())
    }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn transform_and_stage_epoch(
        &mut self,
        _: &TableId,
        _: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let rows: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
        Ok(TransformedEpoch {
            batches: batches.to_vec(),
            ring_ledger: SyncIronLedger {
                source_rows: rows,
                sink_committed_rows: rows,
                ..Default::default()
            },
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { true }
}

#[test]
fn r9_p1_4_offline_recover_table_enforces_non_exported_snapshot_guard_and_skips_second_fence() {
    struct RecoverCdc {
        fences: VecDeque<CursorFence>,
        fence_calls: Arc<AtomicUsize>,
    }
    impl MultiplexedCdcStream for RecoverCdc {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            self.fence_calls.fetch_add(1, Ordering::AcqRel);
            Ok(self
                .fences
                .pop_front()
                .unwrap_or(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(999) }))
        }
        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(None) }
        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    }

    struct RecoverHost {
        spec_tbl: TableSpec,
        splits: TableSplitsMap,
        exported_snapshot: bool,
        fences: Vec<CursorFence>,
        fence_calls: Arc<AtomicUsize>,
        stateful_transform: bool,
        rows: Arc<Mutex<BTreeMap<i64, Vec<Option<String>>>>>,
    }
    impl JobConnectorHost for RecoverHost {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(MultiSplitBatchSource {
                specs: BTreeMap::from([(self.spec_tbl.id.clone(), self.spec_tbl.clone())]),
                splits: self.splits.clone(),
                caps: SourceCapabilities {
                    supports_cdc: true,
                    supports_exported_snapshot: self.exported_snapshot,
                    emits_full_before_image: true,
                    emits_unchanged_large_cols: true,
                },
                read_log: Arc::new(Mutex::new(Vec::new())),
                fail_pin: false,
                on_split_read: None,
            }))
        }
        fn open_cdc_stream(
            &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
        ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Ok(Box::new(RecoverCdc {
                fences: VecDeque::from(self.fences.clone()),
                fence_calls: Arc::clone(&self.fence_calls),
            }))
        }
        fn open_table_sink(
            &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
        ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            Ok(Box::new(KvMockSink::new(target.clone(), true, Arc::clone(&self.rows))))
        }
        fn build_table_transform(
            &mut self, _: &JobSpec, _: &TableSpec, _: u32,
        ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            if self.stateful_transform {
                Ok(Some(Box::new(StatefulMockTransform)))
            } else {
                Ok(None)
            }
        }
    }

    let tid = TableId::new("public", "orders");
    let seed_quarantined = |dir: &ScopedTempDir, pid: u32| {
        let mut store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: pid, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(5));
        ckpt.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "needs recovery".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(5)),
            },
        );
        store.save(&ckpt).unwrap();
        store
    };

    // (a), (b), (c): Non-exported snapshot MUST reject Append, keyless, and stateful transform
    // with PreflightRejected BEFORE mutating sync_manifest.json!
    let reject_cases: [(&str, u32, &str, Vec<String>, bool); 3] = [
        ("append", 941, "append", vec!["id".into()], false),
        ("keyless", 942, "upsert", Vec::new(), false),
        ("stateful", 943, "upsert", vec!["id".into()], true),
    ];
    for (label, pid, wmode, pks, stateful) in reject_cases {
        let dir = ScopedTempDir::new(&format!("r9_p1_4_rej_{label}"));
        let store = seed_quarantined(&dir, pid);
        let mut yaml = make_job_spec_yaml(&dir, &format!("r9_p1_4_{label}"), pid, "snapshot_then_cdc", wmode, "\"public.orders\"", 1);
        if stateful {
            yaml.push_str("transform:\n  sql: \"SELECT id, name FROM orders\"\n");
        }
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let fence_calls = Arc::new(AtomicUsize::new(0));
        let mut host = RecoverHost {
            spec_tbl: TableSpec::new(tid.clone(), schema_id_name(), pks),
            splits: BTreeMap::from([(tid.clone(), vec![("s1".into(), vec![(1, Some("v1".into()))])])]),
            exported_snapshot: false,
            fences: vec![
                CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) },
                CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(20) },
            ],
            fence_calls: Arc::clone(&fence_calls),
            stateful_transform: stateful,
            rows: Arc::clone(&rows),
        };
        let err = recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None))
            .unwrap_err();
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "case '{label}' MUST fail with PreflightRejected, got: {err:?}"
        );
        assert!(rows.lock().unwrap().is_empty(), "case '{label}' MUST NOT write to sink");
        let after = store.load().unwrap().unwrap();
        assert!(
            matches!(after.state.table_progress[&tid.canonical_key()].phase, SyncPhase::Quarantined { .. }),
            "case '{label}' MUST NOT clear Quarantined progress in sync_manifest.json"
        );
    }

    // (d) ExportedSnapshot on Append + stateful SUCCEEDS, skips second fence_cursor() call,
    //     and finishes directly in LiveStreaming with high_fence == low_fence.
    {
        let dir = ScopedTempDir::new("r9_p1_4_exported_ok");
        let store = seed_quarantined(&dir, 944);
        let mut yaml = make_job_spec_yaml(&dir, "r9_p1_4_exported", 944, "snapshot_then_cdc", "append", "\"public.orders\"", 1);
        yaml.push_str("transform:\n  sql: \"SELECT id, name FROM orders\"\n");
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let fence_calls = Arc::new(AtomicUsize::new(0));
        let mut host = RecoverHost {
            spec_tbl: TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]),
            splits: BTreeMap::from([(tid.clone(), vec![("s1".into(), vec![(1, Some("v1".into()))])])]),
            exported_snapshot: true,
            fences: vec![
                CursorFence::ExportedSnapshot {
                    snapshot_id: "pg_snap_944".into(),
                    cursor: OpaqueCursor::from_u64(10),
                },
                CursorFence::ExportedSnapshot {
                    snapshot_id: "pg_snap_should_not_be_called".into(),
                    cursor: OpaqueCursor::from_u64(99),
                },
            ],
            fence_calls: Arc::clone(&fence_calls),
            stateful_transform: true,
            rows: Arc::clone(&rows),
        };
        let rep = recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None))
            .unwrap();
        assert!(rep.ledger_balanced);
        assert_eq!(
            fence_calls.load(Ordering::Acquire),
            1,
            "exported snapshot recovery MUST skip second cdc.fence_cursor() call"
        );
        let after = store.load().unwrap().unwrap();
        let prog = &after.state.table_progress[&tid.canonical_key()];
        assert_eq!(prog.phase, SyncPhase::LiveStreaming);
        assert_eq!(prog.committed_cursor, Some(OpaqueCursor::from_u64(10)));
        assert_eq!(prog.high_fence, Some(OpaqueCursor::from_u64(10)));
    }

    // (e) Non-exported snapshot on keyed stateless Upsert SUCCEEDS, calls fence_cursor() twice,
    //     and records CatchingUpToFence (committed=10, high_fence=25).
    {
        let dir = ScopedTempDir::new("r9_p1_4_upsert_ok");
        let store = seed_quarantined(&dir, 945);
        let yaml = make_job_spec_yaml(&dir, "r9_p1_4_upsert", 945, "snapshot_then_cdc", "upsert", "\"public.orders\"", 1);
        let spec: JobSpec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let fence_calls = Arc::new(AtomicUsize::new(0));
        let mut host = RecoverHost {
            spec_tbl: TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]),
            splits: BTreeMap::from([(tid.clone(), vec![("s1".into(), vec![(1, Some("v1".into()))])])]),
            exported_snapshot: false,
            fences: vec![
                CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) },
                CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(25) },
            ],
            fence_calls: Arc::clone(&fence_calls),
            stateful_transform: false,
            rows: Arc::clone(&rows),
        };
        let rep = recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None))
            .unwrap();
        assert!(rep.ledger_balanced);
        assert_eq!(fence_calls.load(Ordering::Acquire), 2);
        let after = store.load().unwrap().unwrap();
        let prog = &after.state.table_progress[&tid.canonical_key()];
        assert_eq!(prog.phase, SyncPhase::CatchingUpToFence);
        assert_eq!(prog.committed_cursor, Some(OpaqueCursor::from_u64(10)));
        assert_eq!(prog.high_fence, Some(OpaqueCursor::from_u64(25)));
    }
}
