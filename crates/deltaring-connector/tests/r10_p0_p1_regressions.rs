//! Round 10 P0/P1 Regression Tests (`#375` #1-#4) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    run_table_snapshot_sync_with_options, SnapshotRunOptions, SyncRunnerConfig,
};
use deltaring_connector::{
    parse_job_yaml_expanded, recover_quarantined_table, request_online_table_recovery,
    run_job_dry_run, BatchTransformStage, CdcEvent, ChangelogBatch, CommitGuarantee,
    ConnectorError, CursorFence, DryRunOptions, FsSyncCheckpointStore, JobConnectorHost,
    JobControlSignals, JobRunner, JobSpec, JobStatus, ManagedBatchSource, ManagedTableSink,
    MemorySyncCheckpointStore, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    PersistedSyncCheckpoint, PreparedToken, ReadMode, SinkCapabilities, SinkConfig, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger, SyncPhase,
    TableId, TableSchemaPlan, TableSpec, TableSyncProgress, TransactionalTableSink,
    TransformedEpoch, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::ScopedTempDir;

type RowCell = Option<String>;
type TableRowsMap = Arc<Mutex<BTreeMap<i64, Vec<RowCell>>>>;
type AppendedLog = Arc<Mutex<Vec<Vec<RowCell>>>>;
type SplitRows = Vec<(i64, RowCell)>;
type TableSplitsMap = BTreeMap<TableId, Vec<(String, SplitRows)>>;
type SplitReadHook = Arc<dyn Fn(&TableId, &str) + Send + Sync>;

fn schema_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]))
}

fn schema_name_only() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8View, true)]))
}

fn mk_id_name_db(pid: u32, ep: u64, rows: &[(i64, Option<&str>)]) -> DeltaBatch {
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
        None,
    )
    .unwrap()
}

fn make_job_spec_yaml(
    dir: &ScopedTempDir,
    name: &str,
    pid: u32,
    read_mode: &str,
    write_mode: &str,
    include_expr: &str,
    table_parallelism: usize,
) -> String {
    format!(
        "version: 1\nname: {name}\npipeline_id: {pid}\nread_mode: {read_mode}\nwrite_mode: {write_mode}\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         tables:\n  include: [{include_expr}]\n\
         limits:\n  table_parallelism: {table_parallelism}\n  retry_initial_backoff_ms: 1\n  retry_max_backoff_ms: 5\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 2\n",
        dir.path().to_string_lossy().replace('\\', "/")
    )
}

// =========================================================================
// Shared Mock Sink / Source / Transform Helpers
// =========================================================================

enum StagedOp {
    Upsert { pk: i64, vals: Vec<RowCell> },
    Delete(i64),
    Append(Vec<RowCell>),
    Overwrite,
}

struct MockSink {
    tid: TableId,
    caps: SinkCapabilities,
    spec: Arc<Mutex<Option<TableSpec>>>,
    rows: TableRowsMap,
    appended: AppendedLog,
    staged: Vec<StagedOp>,
}

impl MockSink {
    fn new(tid: TableId, keyless_delete: bool, rows: TableRowsMap, appended: AppendedLog) -> Self {
        Self {
            tid,
            caps: SinkCapabilities {
                commit_guarantee: CommitGuarantee::AtomicCas,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_partition_overwrite: false,
                supports_online_ddl: true,
                supports_partial_column_update: false,
                supports_exact_keyless_delete: keyless_delete,
                accepts_ordered_op_stream: false,
                case_sensitive_identifiers: false,
            },
            spec: Arc::new(Mutex::new(None)),
            rows,
            appended,
            staged: Vec::new(),
        }
    }

    fn decode_row(batch: &RecordBatch, r: usize) -> Vec<RowCell> {
        (0..batch.num_columns())
            .map(|c| {
                let col = batch.column(c);
                if col.is_null(r) {
                    None
                } else if let Some(a) = col.as_any().downcast_ref::<Int64Array>() {
                    Some(a.value(r).to_string())
                } else if let Some(a) = col.as_any().downcast_ref::<StringViewArray>() {
                    Some(a.value(r).to_string())
                } else {
                    Some("?".into())
                }
            })
            .collect()
    }
}

impl SinkSchemaAdmin for MockSink {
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

impl TransactionalTableSink for MockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { self.caps }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        if mode == WriteMode::OverwriteTable {
            self.staged.push(StagedOp::Overwrite);
        }
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::DeleteByKey(keys) => {
                let ids = keys.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..keys.num_rows() {
                    self.staged.push(StagedOp::Delete(ids.value(r)));
                }
                Ok(keys.num_rows() as u64)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged.push(StagedOp::Upsert {
                        pk: ids.value(r),
                        vals: Self::decode_row(batch, r),
                    });
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::Append(batch) => {
                for r in 0..batch.num_rows() {
                    let vals = Self::decode_row(batch, r);
                    if let Some(ids) = batch.column(0).as_any().downcast_ref::<Int64Array>() {
                        self.staged.push(StagedOp::Upsert { pk: ids.value(r), vals: vals.clone() });
                    }
                    self.staged.push(StagedOp::Append(vals));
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
        let mut n = 0u64;
        for op in self.staged.drain(..) {
            match op {
                StagedOp::Overwrite => {
                    g.clear();
                    app.clear();
                }
                StagedOp::Delete(pk) => {
                    g.remove(&pk);
                    n += 1;
                }
                StagedOp::Upsert { pk, vals } => {
                    g.insert(pk, vals);
                    n += 1;
                }
                StagedOp::Append(vals) => {
                    app.push(vals);
                    n += 1;
                }
            }
        }
        Ok(SinkReceipt {
            sink_kind: "r10_mock",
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

struct MockBatchSource {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    caps: SourceCapabilities,
    read_log: Arc<Mutex<Vec<(TableId, String)>>>,
    pinned_snaps: Arc<Mutex<Vec<String>>>,
    on_split_read: Option<SplitReadHook>,
}

impl SourceMetadata for MockBatchSource {
    fn capabilities(&self) -> SourceCapabilities { self.caps }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput(table.to_string()))
    }
}

impl SplitEnumerator for MockBatchSource {
    fn next_split(
        &mut self,
        spec: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let Some(list) = self.splits.get(&spec.id) else { return Ok(None); };
        let idx = match cursor {
            None => 0,
            Some(c) => std::str::from_utf8(&c.0).unwrap_or("0").parse::<usize>().unwrap_or(list.len()),
        };
        if idx >= list.len() {
            return Ok(None);
        }
        let split_name = list[idx].0.clone();
        Ok(Some((
            SplitDesc { split_id: (idx + 1) as u64, payload: split_name.into_bytes() },
            SplitCursor((idx + 1).to_string().into_bytes()),
        )))
    }
}

impl SplitReader for MockBatchSource {
    fn pin_exported_snapshot(&mut self, snapshot_id: &str) -> Result<(), ConnectorError> {
        self.pinned_snaps.lock().unwrap().push(snapshot_id.to_string());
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
            .and_then(|v| v.iter().find(|(s, _)| s == &split_name))
            .map(|(_, r)| r.clone())
            .unwrap_or_default();
        let borrowed: Vec<(i64, Option<&str>)> =
            rows.iter().map(|(id, n)| (*id, n.as_deref())).collect();
        Ok(Box::new(std::iter::once(Ok(mk_id_name_db(1000, 1, &borrowed)))))
    }
}

/// Mock transform stage that can be stateful (`is_stateful = true`) OR strip PK columns
/// (`strip_pk = true`, simulating stateless SQL `SELECT name FROM orders`).
struct CountingTransformStage {
    stateful: bool,
    strip_pk: bool,
    seen_rows: Arc<AtomicUsize>,
}

impl BatchTransformStage for CountingTransformStage {
    fn output_table_spec(&mut self, source_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        if self.strip_pk {
            Ok(TableSpec::new(source_spec.id.clone(), schema_name_only(), Vec::new()))
        } else {
            Ok(source_spec.clone())
        }
    }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn is_stateful(&self) -> bool { self.stateful }
    fn transform_and_stage_epoch(
        &mut self,
        _: &TableId,
        epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        let mut total = 0u64;
        let mut out_batches = Vec::with_capacity(batches.len());
        for cb in batches {
            let n = cb.batch.num_rows();
            total += n as u64;
            if self.strip_pk {
                let name_col = Arc::clone(cb.batch.payload.column(1));
                let rb = RecordBatch::try_new(schema_name_only(), vec![name_col]).unwrap();
                let db = DeltaBatch::try_new(
                    FrameEnvelope::new_data(1000, 1, 0, epoch_id, epoch_id as i64, 1, n as u32),
                    rb,
                    None,
                    cb.batch.z_weights.clone(),
                )
                .unwrap();
                out_batches.push(ChangelogBatch::from_deltaring(db));
            } else {
                out_batches.push(cb.clone());
            }
        }
        self.seen_rows.fetch_add(total as usize, Ordering::AcqRel);
        Ok(TransformedEpoch {
            batches: out_batches,
            ring_ledger: SyncIronLedger {
                source_rows: total,
                synthesized_rows: 0,
                sink_committed_rows: total,
                filtered_rows: 0,
                aux_dlq_rows: 0,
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
}

struct ScriptedCdc {
    fences: VecDeque<CursorFence>,
    events: VecDeque<CdcEvent>,
    signals: JobControlSignals,
    idle_polls: usize,
    on_first_poll: Option<Box<dyn FnOnce() + Send>>,
}

impl MultiplexedCdcStream for ScriptedCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(self
            .fences
            .pop_front()
            .unwrap_or(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(999) }))
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if let Some(cb) = self.on_first_poll.take() {
            cb();
        }
        if let Some(ev) = self.events.pop_front() {
            return Ok(Some(ev));
        }
        self.idle_polls += 1;
        if self.idle_polls >= 2 {
            self.signals.request_shutdown();
        }
        Ok(None)
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

struct FlexibleHost {
    specs: BTreeMap<TableId, TableSpec>,
    splits: TableSplitsMap,
    source_caps: SourceCapabilities,
    keyless_delete_sink: bool,
    sink_rows: Arc<Mutex<BTreeMap<TableId, TableRowsMap>>>,
    sink_appended: Arc<Mutex<BTreeMap<TableId, AppendedLog>>>,
    read_log: Arc<Mutex<Vec<(TableId, String)>>>,
    pinned_snaps: Arc<Mutex<Vec<String>>>,
    seen_resume_cursors: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    fences: Mutex<VecDeque<CursorFence>>,
    events: Mutex<VecDeque<CdcEvent>>,
    signals: JobControlSignals,
    on_split_read: Option<SplitReadHook>,
    on_first_cdc_poll: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    transform_stateful: bool,
    transform_strip_pk: bool,
    transform_seen_rows: Arc<AtomicUsize>,
    enable_transform: bool,
}

impl JobConnectorHost for FlexibleHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MockBatchSource {
            specs: self.specs.clone(),
            splits: self.splits.clone(),
            caps: self.source_caps,
            read_log: Arc::clone(&self.read_log),
            pinned_snaps: Arc::clone(&self.pinned_snaps),
            on_split_read: self.on_split_read.clone(),
        }))
    }
    fn open_cdc_stream(
        &mut self,
        _: &SourceConfig,
        _: u32,
        _: &[TableSpec],
        resume_cursor: Option<&OpaqueCursor>,
        _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        self.seen_resume_cursors.lock().unwrap().push(resume_cursor.cloned());
        Ok(Box::new(ScriptedCdc {
            fences: std::mem::take(&mut *self.fences.lock().unwrap()),
            events: std::mem::take(&mut *self.events.lock().unwrap()),
            signals: self.signals.clone(),
            idle_polls: 0,
            on_first_poll: self.on_first_cdc_poll.lock().unwrap().take(),
        }))
    }
    fn open_table_sink(
        &mut self,
        _: &SinkConfig,
        target: &TableId,
        _: &[String],
        _: u32,
    ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        let rows = self.sink_rows.lock().unwrap().entry(target.clone()).or_default().clone();
        let app = self.sink_appended.lock().unwrap().entry(target.clone()).or_default().clone();
        Ok(Box::new(MockSink::new(target.clone(), self.keyless_delete_sink, rows, app)))
    }
    fn build_table_transform(
        &mut self,
        _: &JobSpec,
        _: &TableSpec,
        _: u32,
    ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        if self.enable_transform {
            Ok(Some(Box::new(CountingTransformStage {
                stateful: self.transform_stateful,
                strip_pk: self.transform_strip_pk,
                seen_rows: Arc::clone(&self.transform_seen_rows),
            })))
        } else {
            Ok(None)
        }
    }
}

fn exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

fn non_exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: false,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

// =========================================================================
// #375 P0 #1 (Repro A): Single-table CdcOnly 0-split ExportedSnapshot resume
// MUST stamp fence_cur so VOQ skips (old_cur, fence_cur] without duplicating
// Append / stateful rows.
// =========================================================================

#[test]
fn r10_p0_1a_exported_snapshot_cdc_only_0_split_resume_prevents_append_and_stateful_duplication() {
    for (label, write_mode, stateful) in [("append", "append", false), ("stateful_upsert", "upsert", true)] {
        let dir = ScopedTempDir::new(&format!("r10_p0_1a_{label}"));
        let t1 = TableId::new("public", "t1");

        // Pre-seed checkpoint as if `begin_table_backfill` ran at LSN 200 with 0 splits committed.
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1001, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(200));
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(200)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r10_p0_1a", 1001, "cdc_only", write_mode, "\"public.t1\"", 1);
        if stateful {
            yaml.push_str("transform:\n  table: public.t1\n  sql: \"SELECT id, name FROM t1\"\n");
        }
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let t1_app = Arc::new(Mutex::new(Vec::new()));
        let t1_rows = Arc::new(Mutex::new(BTreeMap::new()));
        let seen_rows = Arc::new(AtomicUsize::new(0));
        let seen_resume = Arc::new(Mutex::new(Vec::new()));

        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]))]),
            splits: BTreeMap::from([(
                t1.clone(),
                vec![(
                    "s1".into(),
                    // snap_300 already includes the row committed at LSN 250!
                    vec![(1, Some("init1".into())), (2, Some("lsn250".into()))],
                )],
            )]),
            source_caps: exported_caps(),
            keyless_delete_sink: false,
            sink_rows: Arc::new(Mutex::new(BTreeMap::from([(t1.clone(), Arc::clone(&t1_rows))]))),
            sink_appended: Arc::new(Mutex::new(BTreeMap::from([(t1.clone(), Arc::clone(&t1_app))]))),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::clone(&seen_resume),
            fences: Mutex::new(VecDeque::from([CursorFence::ExportedSnapshot {
                snapshot_id: "snap_300".into(),
                cursor: OpaqueCursor::from_u64(300),
            }])),
            events: Mutex::new(VecDeque::from([
                // Replayed CDC event at LSN 250 inside (200, 300] -> MUST be skipped by VOQ!
                CdcEvent::Data {
                    xid: None,
                    table: t1.clone(),
                    cursor: OpaqueCursor::from_u64(250),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1001, 2, &[(2, Some("lsn250"))])),
                },
                // Live CDC event at LSN 350 > 300 -> MUST be applied ONCE!
                CdcEvent::Data {
                    xid: None,
                    table: t1.clone(),
                    cursor: OpaqueCursor::from_u64(350),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1001, 3, &[(3, Some("lsn350"))])),
                },
            ])),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: stateful,
            transform_strip_pk: false,
            transform_seen_rows: Arc::clone(&seen_rows),
            enable_transform: stateful,
        };

        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert_eq!(seen_resume.lock().unwrap()[0], Some(OpaqueCursor::from_u64(200)));
        if write_mode == "append" {
            let app = t1_app.lock().unwrap().clone();
            assert_eq!(
                app,
                vec![
                    vec![Some("1".into()), Some("init1".into())],
                    vec![Some("2".into()), Some("lsn250".into())],
                    vec![Some("3".into()), Some("lsn350".into())],
                ],
                "Repro A ({label}): LSN 250 MUST NOT duplicate into Append sink"
            );
        } else {
            assert_eq!(
                seen_rows.load(Ordering::Acquire),
                3,
                "Repro A ({label}): stateful transform MUST see exact 3 rows (2 from snap_300 + 1 at LSN 350), never double-counting LSN 250"
            );
            assert_eq!(t1_rows.lock().unwrap().keys().copied().collect::<Vec<_>>(), vec![1, 2, 3]);
        }
        let final_ckpt = ckpt_store.load().unwrap().unwrap();
        assert_eq!(final_ckpt.state.table_progress[&t1.canonical_key()].phase, SyncPhase::LiveStreaming);
        assert_eq!(
            final_ckpt.state.table_progress[&t1.canonical_key()].committed_cursor,
            Some(OpaqueCursor::from_u64(350))
        );
        final_ckpt.iron_ledger.verify_conservation().unwrap();
    }
}

// =========================================================================
// #375 P0 #1 (Repro B): Multi-table SnapshotThenCdc ExportedSnapshot restart
// (i) 0-split pending t2 stamps fence_cur=200 while global_min_cursor stays 100
// (ii) split-resumed t2 with fence_cur != prior_table_low_fence rejects
//      Append/keyless/stateful and enters CatchingUpToFence for keyed Upsert.
// =========================================================================

#[test]
fn r10_p0_1b_exported_snapshot_multi_table_restart_and_two_snapshot_split_guard() {
    // --- Subcase (i): t1 done at LSN 100, t2 0-split pending, Append mode ---
    for tbl_par in [1usize, 2usize] {
        let dir = ScopedTempDir::new(&format!("r10_p0_1b_zero_split_p{tbl_par}"));
        let t1 = TableId::new("public", "t1");
        let t2 = TableId::new("public", "t2");

        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1002, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::LiveStreaming,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: Some(OpaqueCursor::from_u64(100)),
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(
            &dir, "r10_p0_1b_i", 1002, "snapshot_then_cdc", "append", "\"public.t1\", \"public.t2\"", tbl_par,
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let t1_app = Arc::new(Mutex::new(Vec::new()));
        let t2_app = Arc::new(Mutex::new(Vec::new()));
        let seen_resume = Arc::new(Mutex::new(Vec::new()));

        let mut host = FlexibleHost {
            specs: BTreeMap::from([
                (t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()])),
                (t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), vec!["id".into()])),
            ]),
            splits: BTreeMap::from([(
                t2.clone(),
                vec![("s1".into(), vec![(10, Some("t2_init".into())), (11, Some("t2_lsn150".into()))])],
            )]),
            source_caps: exported_caps(),
            keyless_delete_sink: false,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::from([
                (t1.clone(), Arc::clone(&t1_app)),
                (t2.clone(), Arc::clone(&t2_app)),
            ]))),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::clone(&seen_resume),
            fences: Mutex::new(VecDeque::from([CursorFence::ExportedSnapshot {
                snapshot_id: "snap_200".into(),
                cursor: OpaqueCursor::from_u64(200),
            }])),
            events: Mutex::new(VecDeque::from([
                // t1 event at LSN 120 > 100 -> MUST be applied to t1!
                CdcEvent::Data {
                    xid: None,
                    table: t1.clone(),
                    cursor: OpaqueCursor::from_u64(120),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1002, 2, &[(2, Some("t1_lsn120"))])),
                },
                // t2 event at LSN 150 <= 200 -> already in snap_200, MUST be skipped!
                CdcEvent::Data {
                    xid: None,
                    table: t2.clone(),
                    cursor: OpaqueCursor::from_u64(150),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1002, 3, &[(11, Some("t2_lsn150"))])),
                },
                // t2 event at LSN 250 > 200 -> MUST be applied!
                CdcEvent::Data {
                    xid: None,
                    table: t2.clone(),
                    cursor: OpaqueCursor::from_u64(250),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1002, 4, &[(12, Some("t2_lsn250"))])),
                },
            ])),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: false,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: false,
        };

        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert_eq!(seen_resume.lock().unwrap()[0], Some(OpaqueCursor::from_u64(100)));
        assert_eq!(
            *t1_app.lock().unwrap(),
            vec![vec![Some("2".into()), Some("t1_lsn120".into())]],
            "t1 MUST still receive LSN 120 because global_min_cursor stayed at 100"
        );
        assert_eq!(
            *t2_app.lock().unwrap(),
            vec![
                vec![Some("10".into()), Some("t2_init".into())],
                vec![Some("11".into()), Some("t2_lsn150".into())],
                vec![Some("12".into()), Some("t2_lsn250".into())],
            ],
            "t2 MUST skip replayed LSN 150 and NEVER duplicate snap_200 rows"
        );
    }

    // --- Subcase (ii): Mid-split t2 (split_cursor=Some("1"), committed_cursor=Some(100))
    //     resumed at snap_200 (cursor=200): rejects Append / keyless / stateful, and enters
    //     CatchingUpToFence { high_fence: Some(200) } for keyed stateless Upsert. ---
    for (case_name, write_mode, pk_cols, stateful, strip_pk) in [
        ("append", "append", vec!["id".to_string()], false, false),
        ("keyless_source", "upsert", Vec::new(), false, false),
        ("keyless_output", "upsert", vec!["id".to_string()], false, true),
        ("stateful", "upsert", vec!["id".to_string()], true, false),
    ] {
        let dir = ScopedTempDir::new(&format!("r10_p0_1b_reject_{case_name}"));
        let t2 = TableId::new("public", "t2");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1003, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
        ckpt.state.table_progress.insert(
            t2.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: Some(SplitCursor(b"1".to_vec())),
                inflight_splits: Vec::new(),
                high_fence: Some(OpaqueCursor::from_u64(100)),
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r10_p0_1b_rej", 1003, "snapshot_then_cdc", write_mode, "\"public.t2\"", 1);
        if stateful || strip_pk {
            yaml.push_str("transform:\n  table: public.t2\n  sql: \"SELECT name FROM t2\"\n");
        }
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), pk_cols))]),
            splits: BTreeMap::from([(
                t2.clone(),
                vec![
                    ("s1".into(), vec![(1, Some("r1".into()))]),
                    ("s2".into(), vec![(2, Some("r2".into()))]),
                ],
            )]),
            source_caps: exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::ExportedSnapshot {
                snapshot_id: "snap_200".into(),
                cursor: OpaqueCursor::from_u64(200),
            }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: stateful,
            transform_strip_pk: strip_pk,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: stateful || strip_pk,
        };
        let err = JobRunner::run(&spec, None, &mut host, &signals)
            .expect_err(&format!("two-snapshot split resume MUST reject {case_name}"));
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "expected PreflightRejected for {case_name}, got {err}"
        );
    }

    // Keyed stateless Upsert mid-split resume across snap_100 -> snap_200 MUST enter
    // CatchingUpToFence { committed_cursor: Some(100), high_fence: Some(200) } and replay (100, 200]!
    {
        let dir = ScopedTempDir::new("r10_p0_1b_upsert_catchup");
        let t2 = TableId::new("public", "t2");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1004, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
        ckpt.state.table_progress.insert(
            t2.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: Some(SplitCursor(b"1".to_vec())),
                inflight_splits: Vec::new(),
                high_fence: Some(OpaqueCursor::from_u64(100)),
                committed_cursor: Some(OpaqueCursor::from_u64(100)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r10_p0_1b_up", 1004, "snapshot_then_cdc", "upsert", "\"public.t2\"", 1);
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let t2_rows = Arc::new(Mutex::new(BTreeMap::from([(1, vec![Some("1".into()), Some("s1_at_100".into())])])));
        let observed_post_backfill_prog: Arc<Mutex<Option<TableSyncProgress>>> = Arc::new(Mutex::new(None));
        let ckpt_dir_obs = dir.path().to_path_buf();
        let obs_clone = Arc::clone(&observed_post_backfill_prog);
        let t2_key = t2.canonical_key();

        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t2.clone(), TableSpec::new(t2.clone(), schema_id_name(), vec!["id".into()]))]),
            splits: BTreeMap::from([(
                t2.clone(),
                vec![
                    ("s1".into(), vec![(1, Some("s1_at_100".into()))]),
                    ("s2".into(), vec![(2, Some("s2_at_200".into()))]),
                ],
            )]),
            source_caps: exported_caps(),
            keyless_delete_sink: false,
            sink_rows: Arc::new(Mutex::new(BTreeMap::from([(t2.clone(), Arc::clone(&t2_rows))]))),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::ExportedSnapshot {
                snapshot_id: "snap_200".into(),
                cursor: OpaqueCursor::from_u64(200),
            }])),
            events: Mutex::new(VecDeque::from([
                // Mutation to split-1 key id=1 at LSN 150 -> MUST be applied during CatchingUpToFence!
                CdcEvent::Data {
                    xid: None,
                    table: t2.clone(),
                    cursor: OpaqueCursor::from_u64(150),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1004, 2, &[(1, Some("s1_updated_150"))])),
                },
                // Live event at LSN 220 >= high_fence(200) -> transitions to LiveStreaming!
                CdcEvent::Data {
                    xid: None,
                    table: t2.clone(),
                    cursor: OpaqueCursor::from_u64(220),
                    batch: ChangelogBatch::from_deltaring(mk_id_name_db(1004, 3, &[(3, Some("live_220"))])),
                },
            ])),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(Some(Box::new(move || {
                let st = FsSyncCheckpointStore::new(&ckpt_dir_obs).unwrap();
                let ck = st.load().unwrap().unwrap();
                *obs_clone.lock().unwrap() = ck.state.table_progress.get(&t2_key).cloned();
            }))),
            transform_stateful: false,
            transform_strip_pk: false,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: false,
        };

        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        let post_bf = observed_post_backfill_prog.lock().unwrap().clone().expect("post-backfill progress");
        assert_eq!(post_bf.phase, SyncPhase::CatchingUpToFence);
        assert_eq!(post_bf.committed_cursor, Some(OpaqueCursor::from_u64(100)));
        assert_eq!(post_bf.high_fence, Some(OpaqueCursor::from_u64(200)));

        let rows = t2_rows.lock().unwrap();
        assert_eq!(rows.get(&1), Some(&vec![Some("1".into()), Some("s1_updated_150".into())]));
        assert_eq!(rows.get(&2), Some(&vec![Some("2".into()), Some("s2_at_200".into())]));
        assert_eq!(rows.get(&3), Some(&vec![Some("3".into()), Some("live_220".into())]));
        let final_ckpt = ckpt_store.load().unwrap().unwrap();
        assert_eq!(final_ckpt.state.table_progress[&t2.canonical_key()].phase, SyncPhase::LiveStreaming);
    }
}

// =========================================================================
// #375 P0 #2: transform.join_route rejected outside read_mode=cdc_only (and in dry_run)
// =========================================================================

struct PanicHost;

impl JobConnectorHost for PanicHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        panic!("join_route rejection MUST happen before opening batch source");
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        panic!("join_route rejection MUST happen before opening cdc stream");
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        panic!("join_route rejection MUST happen before opening sink");
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        panic!("join_route rejection MUST happen before building transform");
    }
}

#[test]
fn r10_p0_2_join_route_rejected_outside_cdc_only_and_dry_run() {
    let dir = ScopedTempDir::new("r10_p0_2_join_route");
    let mk_join_yaml = |read_mode: &str| {
        format!(
            "version: 1\nname: r10_join_{read_mode}\nread_mode: {read_mode}\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
             transform:\n  sql: \"SELECT o.id, u.name FROM orders o JOIN users u ON o.id = u.id\"\n  join_route:\n    tables: [\"public.orders\", \"public.users\"]\n    target_table: public.joined_out\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.join("out").to_string_lossy().replace('\\', "/"),
            dir.join("ckpt").to_string_lossy().replace('\\', "/"),
        )
    };

    for bad_mode in ["snapshot_then_cdc", "full_snapshot", "incremental_batch"] {
        let err = parse_job_yaml_expanded(&mk_join_yaml(bad_mode))
            .expect_err(&format!("join_route MUST be rejected for read_mode={bad_mode}"));
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "expected PreflightRejected for {bad_mode}, got {err}"
        );
    }

    // Valid cdc_only spec MUST pass validate(), but dry-run MUST reject before opening sources,
    // and mutating read_mode directly MUST still be caught by JobRunner::run / validate().
    let mut valid_spec = parse_job_yaml_expanded(&mk_join_yaml("cdc_only"))
        .expect("cdc_only + join_route MUST validate");
    let mut host = PanicHost;
    let dry_err = run_job_dry_run(&valid_spec, &mut host, &DryRunOptions::default())
        .expect_err("dry-run MUST reject join_route upfront");
    assert!(matches!(dry_err, ConnectorError::PreflightRejected(_)), "got {dry_err}");

    valid_spec.read_mode = deltaring_connector::JobReadMode::SnapshotThenCdc;
    let run_err = JobRunner::run(&valid_spec, None, &mut host, &JobControlSignals::new(None))
        .expect_err("JobRunner::run MUST reject snapshot_then_cdc + join_route");
    assert!(matches!(run_err, ConnectorError::PreflightRejected(_)), "got {run_err}");
}

// =========================================================================
// #375 P1 #3: Offline recover_quarantined_table persists low_fence on mid-snapshot
// interruption when global_min_cursor == None, preventing CDC loss on restart.
// =========================================================================

#[test]
fn r10_p1_3_offline_recover_persists_low_fence_on_mid_snapshot_interruption_when_global_none() {
    for read_mode in ["cdc_only", "snapshot_then_cdc"] {
        let dir = ScopedTempDir::new(&format!("r10_p1_3_{read_mode}"));
        let t1 = TableId::new("public", "orders");

        // Pre-seed checkpoint with global_min_cursor == None and quarantined table (e.g. startup C2 quarantine).
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1031, ..Default::default() };
        ckpt.state.global_min_cursor = None;
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "startup C2 pause".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let yaml = make_job_spec_yaml(&dir, "r10_p1_3", 1031, read_mode, "upsert", "\"public.orders\"", 1);
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(BTreeMap::new()));
        let read_log = Arc::new(Mutex::new(Vec::new()));

        // Phase 1: Run offline recover-table, interrupt right AFTER split 1 commits (before split 2).
        {
            let rec_signals = JobControlSignals::new(None);
            let sig_hook = rec_signals.clone();
            let mut host = FlexibleHost {
                specs: BTreeMap::from([(t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]))]),
                splits: BTreeMap::from([(
                    t1.clone(),
                    vec![
                        ("s1".into(), vec![(1, Some("s1_old".into())), (2, Some("s1_k2".into()))]),
                        ("s2".into(), vec![(3, Some("s2_k3".into())), (4, Some("s2_k4".into()))]),
                    ],
                )]),
                source_caps: non_exported_caps(),
                keyless_delete_sink: false,
                sink_rows: Arc::new(Mutex::new(BTreeMap::from([(t1.clone(), Arc::clone(&rows))]))),
                sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
                read_log: Arc::clone(&read_log),
                pinned_snaps: Arc::new(Mutex::new(Vec::new())),
                seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
                fences: Mutex::new(VecDeque::from([CursorFence::DrainedWatermark {
                    cursor: OpaqueCursor::from_u64(100),
                }])),
                events: Mutex::new(VecDeque::new()),
                signals: rec_signals.clone(),
                on_split_read: Some(Arc::new(move |_, s| {
                    if s == "s1" {
                        // Signal shutdown while s1 is read -> s1 commits, then loop stops before s2!
                        sig_hook.request_shutdown();
                    }
                })),
                on_first_cdc_poll: Mutex::new(None),
                transform_stateful: false,
                transform_strip_pk: false,
                transform_seen_rows: Arc::new(AtomicUsize::new(0)),
                enable_transform: false,
            };
            let err = recover_quarantined_table(&spec, &mut host, "public.orders", false, &rec_signals)
                .expect_err("interrupted recover-table MUST return Transport error");
            assert!(matches!(err, ConnectorError::Transport(_)), "got {err}");
        }

        // Verify persisted checkpoint retained low_fence=100 in BOTH global_min_cursor & table_progress!
        let mid_ckpt = ckpt_store.load().unwrap().unwrap();
        assert_eq!(
            mid_ckpt.state.global_min_cursor,
            Some(OpaqueCursor::from_u64(100)),
            "{read_mode}: global_min_cursor MUST preserve low_fence=100 on mid-snapshot interruption"
        );
        let mid_prog = &mid_ckpt.state.table_progress[&t1.canonical_key()];
        assert_eq!(mid_prog.phase, SyncPhase::EnumeratingSplits);
        assert_eq!(mid_prog.split_cursor, Some(SplitCursor(b"1".to_vec())));
        assert_eq!(
            mid_prog.committed_cursor,
            Some(OpaqueCursor::from_u64(100)),
            "{read_mode}: split commit MUST persist low_fence=100 in TableSyncProgress.committed_cursor"
        );

        // Phase 2: Restart daemon; CDC opens at 100, resumes s2 (skipping s1), and replays LSN 150
        // mutation to split-1 key id=1 without losing it!
        {
            let run_signals = JobControlSignals::new(None);
            let seen_resume = Arc::new(Mutex::new(Vec::new()));
            read_log.lock().unwrap().clear();
            let mut host = FlexibleHost {
                specs: BTreeMap::from([(t1.clone(), TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]))]),
                splits: BTreeMap::from([(
                    t1.clone(),
                    vec![
                        ("s1".into(), vec![(1, Some("s1_old".into())), (2, Some("s1_k2".into()))]),
                        ("s2".into(), vec![(3, Some("s2_k3".into())), (4, Some("s2_k4".into()))]),
                    ],
                )]),
                source_caps: non_exported_caps(),
                keyless_delete_sink: false,
                sink_rows: Arc::new(Mutex::new(BTreeMap::from([(t1.clone(), Arc::clone(&rows))]))),
                sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
                read_log: Arc::clone(&read_log),
                pinned_snaps: Arc::new(Mutex::new(Vec::new())),
                seen_resume_cursors: Arc::clone(&seen_resume),
                fences: Mutex::new(VecDeque::from([
                    CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(200) },
                    CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(200) },
                ])),
                events: Mutex::new(VecDeque::from([
                    CdcEvent::Data {
                        xid: None,
                        table: t1.clone(),
                        cursor: OpaqueCursor::from_u64(150),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(1031, 5, &[(1, Some("s1_updated_at_150"))])),
                    },
                    CdcEvent::Data {
                        xid: None,
                        table: t1.clone(),
                        cursor: OpaqueCursor::from_u64(250),
                        batch: ChangelogBatch::from_deltaring(mk_id_name_db(1031, 6, &[(5, Some("live_250"))])),
                    },
                ])),
                signals: run_signals.clone(),
                on_split_read: None,
                on_first_cdc_poll: Mutex::new(None),
                transform_stateful: false,
                transform_strip_pk: false,
                transform_seen_rows: Arc::new(AtomicUsize::new(0)),
                enable_transform: false,
            };
            JobRunner::run(&spec, None, &mut host, &run_signals).unwrap();

            assert_eq!(seen_resume.lock().unwrap()[0], Some(OpaqueCursor::from_u64(100)));
            assert_eq!(*read_log.lock().unwrap(), vec![(t1.clone(), "s2".to_string())]);
            let g = rows.lock().unwrap();
            assert_eq!(
                g.get(&1),
                Some(&vec![Some("1".into()), Some("s1_updated_at_150".into())]),
                "{read_mode}: LSN 150 update to split-1 key MUST NOT be dropped after recover-table interruption"
            );
            assert_eq!(g.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4, 5]);
        }
    }

    // Parallel split flush (snapshot_runner::flush_parallel_batch) MUST also persist low_fence
    // into TableSyncProgress.committed_cursor during EnumeratingSplits!
    {
        let t1 = TableId::new("public", "par_orders");
        let spec_t1 = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);
        let splits = BTreeMap::from([(
            t1.clone(),
            vec![
                ("s1".into(), vec![(1, Some("a".into()))]),
                ("s2".into(), vec![(2, Some("b".into()))]),
                ("s3".into(), vec![(3, Some("c".into()))]),
            ],
        )]);
        let mk_src = |hook: Option<SplitReadHook>| -> Box<dyn ManagedBatchSource> {
            Box::new(MockBatchSource {
                specs: BTreeMap::from([(t1.clone(), spec_t1.clone())]),
                splits: splits.clone(),
                caps: non_exported_caps(),
                read_log: Arc::new(Mutex::new(Vec::new())),
                pinned_snaps: Arc::new(Mutex::new(Vec::new())),
                on_split_read: hook,
            })
        };
        let mut main_src = MockBatchSource {
            specs: BTreeMap::from([(t1.clone(), spec_t1.clone())]),
            splits: splits.clone(),
            caps: non_exported_caps(),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            on_split_read: None,
        };
        let mut sink = MockSink::new(
            t1.clone(),
            false,
            Arc::new(Mutex::new(BTreeMap::new())),
            Arc::new(Mutex::new(Vec::new())),
        );
        struct StopOnCommittedCkptStore {
            inner: MemorySyncCheckpointStore,
            table_key: String,
            stop_flag: Arc<std::sync::atomic::AtomicBool>,
        }
        impl SyncCheckpointStore for StopOnCommittedCkptStore {
            fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
                self.inner.load()
            }
            fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
                self.inner.save(ckpt)?;
                if ckpt.state.table_progress.contains_key(&self.table_key) {
                    self.stop_flag.store(true, Ordering::Release);
                }
                Ok(())
            }
        }
        let stop_ref = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut ckpt_store = StopOnCommittedCkptStore {
            inner: MemorySyncCheckpointStore::default(),
            table_key: t1.canonical_key(),
            stop_flag: Arc::clone(&stop_ref),
        };
        let cfg = SyncRunnerConfig {
            pipeline_id: 1039,
            table_ord: 1,
            read_mode: ReadMode::SnapshotThenCdc,
            write_mode: WriteMode::Upsert,
            low_fence: Some(OpaqueCursor::from_u64(77)),
            ..Default::default()
        };
        let workers = vec![mk_src(None), mk_src(None)];
        let (_, interrupted) = run_table_snapshot_sync_with_options(
            &mut main_src,
            &t1,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions {
                stop_flag: Some(stop_ref.as_ref()),
                parallel_workers: workers,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(interrupted, "parallel split path MUST interrupt after persisting split progress");
        let ck = ckpt_store.load().unwrap().unwrap();
        let prog = &ck.state.table_progress[&t1.canonical_key()];
        assert_eq!(prog.phase, SyncPhase::EnumeratingSplits);
        assert_eq!(
            prog.committed_cursor,
            Some(OpaqueCursor::from_u64(77)),
            "parallel split path (interrupted={interrupted}) MUST persist low_fence=77"
        );
    }
}

// =========================================================================
// #375 P1 #4: Non-exported-snapshot overlap guards MUST check post-transform
// eff_spec.pk_columns in all 4 sites (snapshot_runner, job_stream_backfill,
// recover, and job_stream_ops background/SIGHUP backfill).
// =========================================================================

#[test]
fn r10_p1_4_non_exported_overlap_guards_reject_keyless_post_transform_output_in_all_4_sites() {
    let t1 = TableId::new("public", "orders");
    let keyed_src_spec = TableSpec::new(t1.clone(), schema_id_name(), vec!["id".into()]);

    // Site 1: snapshot_runner::run_table_snapshot_sync_with_options directly
    {
        let mut src = MockBatchSource {
            specs: BTreeMap::from([(t1.clone(), keyed_src_spec.clone())]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
            caps: non_exported_caps(),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            on_split_read: None,
        };
        let mut sink = MockSink::new(t1.clone(), true, Arc::new(Mutex::new(BTreeMap::new())), Arc::new(Mutex::new(Vec::new())));
        let mut ckpt_store = MemorySyncCheckpointStore::default();
        let mut tr = CountingTransformStage { stateful: false, strip_pk: true, seen_rows: Arc::new(AtomicUsize::new(0)) };
        let cfg = SyncRunnerConfig {
            pipeline_id: 1041,
            table_ord: 1,
            read_mode: ReadMode::SnapshotThenCdc,
            write_mode: WriteMode::Upsert,
            low_fence: Some(OpaqueCursor::from_u64(10)),
            ..Default::default()
        };
        let err = run_table_snapshot_sync_with_options(
            &mut src,
            &t1,
            &mut sink,
            &mut ckpt_store,
            None,
            &cfg,
            SnapshotRunOptions { transform: Some(&mut tr), ..Default::default() },
        )
        .expect_err("snapshot_runner MUST reject keyless post-transform output with overlap");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
    }

    // Site 2: job_stream_backfill via JobRunner::run (SnapshotThenCdc + DrainedWatermark)
    {
        let dir = ScopedTempDir::new("r10_p1_4_backfill");
        let mut yaml = make_job_spec_yaml(&dir, "r10_p1_4_bf", 1042, "snapshot_then_cdc", "upsert", "\"public.orders\"", 1);
        yaml.push_str("transform:\n  table: public.orders\n  sql: \"SELECT name FROM orders\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t1.clone(), keyed_src_spec.clone())]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
            source_caps: non_exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: true,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: true,
        };
        let err = JobRunner::run(&spec, None, &mut host, &signals)
            .expect_err("job_stream_backfill MUST reject keyless post-transform output without exported snapshot");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
    }

    // Site 3: recover_quarantined_table (SnapshotThenCdc + DrainedWatermark)
    {
        let dir = ScopedTempDir::new("r10_p1_4_recover");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1043, ..Default::default() };
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r10_p1_4_rec", 1043, "snapshot_then_cdc", "upsert", "\"public.orders\"", 1);
        yaml.push_str("transform:\n  table: public.orders\n  sql: \"SELECT name FROM orders\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t1.clone(), keyed_src_spec.clone())]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
            source_caps: non_exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(10) }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: true,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: true,
        };
        let err = recover_quarantined_table(&spec, &mut host, "public.orders", false, &signals)
            .expect_err("recover_quarantined_table MUST reject keyless post-transform output without exported snapshot");
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "got {err}");
    }

    // Site 4: job_stream_ops::start_background_table_backfill (online recover-table, DrainedWatermark)
    {
        let dir = ScopedTempDir::new("r10_p1_4_online_ops");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1044, ..Default::default() };
        ckpt.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ckpt.state.table_progress.insert(
            t1.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "test".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(10)),
            },
        );
        ckpt_store.save(&ckpt).unwrap();

        let mut yaml = make_job_spec_yaml(&dir, "r10_p1_4_ops", 1044, "cdc_only", "upsert", "\"public.orders\"", 1);
        yaml.push_str("transform:\n  table: public.orders\n  sql: \"SELECT name FROM orders\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(Some(dir.path().to_path_buf()));
        request_online_table_recovery(dir.path(), "public.orders").unwrap();
        let read_log = Arc::new(Mutex::new(Vec::new()));

        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t1.clone(), keyed_src_spec.clone())]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
            source_caps: non_exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::clone(&read_log),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(20) }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: true,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: true,
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();

        assert!(
            read_log.lock().unwrap().is_empty(),
            "start_background_table_backfill MUST reject keyless post-transform output without reading splits"
        );
        let status: JobStatus =
            serde_json::from_slice(&fs::read(dir.path().join("status.json")).unwrap()).unwrap();
        assert!(
            status
                .last_reload_error
                .as_deref()
                .is_some_and(|e| e.contains("keyed stateless Upsert")),
            "expected PreflightRejected error in status.last_reload_error, got {:?}",
            status.last_reload_error
        );
    }

    // Site 4b: job_stream_ops::reload_table_filter (SIGHUP add in SnapshotThenCdc, DrainedWatermark)
    {
        let dir = ScopedTempDir::new("r10_p1_4_sighup_ops");
        let t_ok = TableId::new("public", "healthy");
        let t_ok_spec = TableSpec::new(t_ok.clone(), schema_id_name(), vec!["id".into()]);
        let yaml_path = dir.path().join("job.yaml");
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 1046, ..Default::default() };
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
        ckpt_store.save(&ckpt).unwrap();
        let v1_priv = format!(
            "{}transform:\n  privacy:\n    new_column_policy: allow\n",
            make_job_spec_yaml(&dir, "r10_p1_4_sighup", 1046, "snapshot_then_cdc", "upsert", "\"public.healthy\"", 1)
        );
        let v2_priv = format!(
            "{}transform:\n  privacy:\n    new_column_policy: allow\n",
            make_job_spec_yaml(
                &dir, "r10_p1_4_sighup", 1046, "snapshot_then_cdc", "upsert", "\"public.healthy\", \"public.orders\"", 1
            )
        );
        fs::write(&yaml_path, &v2_priv).unwrap();
        let spec = parse_job_yaml_expanded(&v1_priv).unwrap();
        let signals = JobControlSignals::new(None);
        signals.request_reload();
        let read_log = Arc::new(Mutex::new(Vec::new()));
        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t_ok, t_ok_spec), (t1.clone(), keyed_src_spec.clone())]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("a".into()))])])]),
            source_caps: non_exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::new())),
            read_log: Arc::clone(&read_log),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(20) }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: true,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: true,
        };
        JobRunner::run(&spec, Some(&yaml_path), &mut host, &signals).unwrap();
        assert!(read_log.lock().unwrap().is_empty(), "SIGHUP add MUST NOT read splits when post-transform output is keyless");
        let status: JobStatus =
            serde_json::from_slice(&fs::read(dir.path().join("status.json")).unwrap()).unwrap();
        assert!(
            status.last_reload_error.as_deref().is_some_and(|e| e.contains("keyed stateless Upsert")),
            "expected SIGHUP add rejection in status.last_reload_error, got {:?}",
            status.last_reload_error
        );
    }

    // Positive control: Same keyless post-transform projection WITH ExportedSnapshot (0-split) SUCCEEDS!
    {
        let dir = ScopedTempDir::new("r10_p1_4_exported_ok");
        let mut yaml = make_job_spec_yaml(&dir, "r10_p1_4_ok", 1045, "snapshot_then_cdc", "upsert", "\"public.orders\"", 1);
        yaml.push_str("transform:\n  table: public.orders\n  sql: \"SELECT name FROM orders\"\n");
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let signals = JobControlSignals::new(None);
        let app = Arc::new(Mutex::new(Vec::new()));
        let mut host = FlexibleHost {
            specs: BTreeMap::from([(t1.clone(), keyed_src_spec)]),
            splits: BTreeMap::from([(t1.clone(), vec![("s1".into(), vec![(1, Some("alice".into()))])])]),
            source_caps: exported_caps(),
            keyless_delete_sink: true,
            sink_rows: Arc::new(Mutex::new(BTreeMap::new())),
            sink_appended: Arc::new(Mutex::new(BTreeMap::from([(t1.clone(), Arc::clone(&app))]))),
            read_log: Arc::new(Mutex::new(Vec::new())),
            pinned_snaps: Arc::new(Mutex::new(Vec::new())),
            seen_resume_cursors: Arc::new(Mutex::new(Vec::new())),
            fences: Mutex::new(VecDeque::from([CursorFence::ExportedSnapshot {
                snapshot_id: "snap_ok".into(),
                cursor: OpaqueCursor::from_u64(10),
            }])),
            events: Mutex::new(VecDeque::new()),
            signals: signals.clone(),
            on_split_read: None,
            on_first_cdc_poll: Mutex::new(None),
            transform_stateful: false,
            transform_strip_pk: true,
            transform_seen_rows: Arc::new(AtomicUsize::new(0)),
            enable_transform: true,
        };
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();
        assert_eq!(*app.lock().unwrap(), vec![vec![Some("alice".into())]]);
    }
}
