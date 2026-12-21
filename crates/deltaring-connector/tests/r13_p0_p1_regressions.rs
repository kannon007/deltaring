//! Round 13 P0/P1 Regression Tests (`#436` P0-1, P0-2, P0-5, P1-1, P1-2 + `#434` P1-6)
//! for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    run_table_snapshot_sync_with_options, SnapshotRunOptions, SyncFaultHook, SyncRunnerConfig,
};
use deltaring_connector::{
    parse_job_yaml_expanded, preflight_validate_pipeline, recover_quarantined_table, redact_secrets,
    request_online_table_recovery, run_job_dry_run, sink_capabilities_for_config,
    validate_stream_format, BatchTransformStage, CdcEvent, ColumnSpec,
    CommitGuarantee, ConnectorError, CursorFence, DryRunOptions, FsSyncCheckpointStore,
    JobConnectorHost, JobControlSignals, JobRunner, JobSpec, JobStatus, ManagedBatchSource,
    ManagedTableSink, MemorySyncCheckpointStore, MultiTableVoqDriver, MultiplexedCdcStream,
    NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint, PreparedToken, ReadMode,
    RingTransformStage, SinkCapabilities, SinkConfig, SinkReceipt, SinkSchemaAdmin, SinkWriteOp,
    SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor, SplitDesc, SplitEnumerator,
    SplitReader, StreamFormatConfig, SyncCheckpointStore, SyncPhase, TableId, TableSchemaPlan,
    TableSpec, TableSyncProgress, TransactionalTableSink, VoqConfig, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::DeterministicRingRuntime;
use deltaring_state::{MemStateStore, ScopedTempDir};

fn schema_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8View, true),
    ]))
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

fn exported_caps() -> SourceCapabilities {
    SourceCapabilities {
        supports_cdc: true,
        supports_exported_snapshot: true,
        emits_full_before_image: true,
        emits_unchanged_large_cols: true,
    }
}

fn make_job_yaml(
    dir: &ScopedTempDir,
    name: &str,
    pid: u32,
    read_mode: &str,
    write_mode: &str,
    include_expr: &str,
    sink_yaml: &str,
) -> String {
    format!(
        "version: 1\nname: {name}\npipeline_id: {pid}\nread_mode: {read_mode}\nwrite_mode: {write_mode}\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
         sink:\n{sink_yaml}\
         tables:\n  include: [{include_expr}]\n\
         limits:\n  table_parallelism: 1\n  retry_initial_backoff_ms: 1\n  retry_max_backoff_ms: 5\n\
         state:\n  checkpoint_dir: \"{}\"\n  poll_interval_ms: 2\n",
        dir.path().to_string_lossy().replace('\\', "/")
    )
}

type RecordedRows = Arc<Mutex<Vec<(i64, Option<String>)>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
enum RecordedOp {
    OverwriteTable(usize),
    Append(usize),
    Upsert(usize),
}

struct CapEnforcingSink {
    tid: TableId,
    caps: Arc<Mutex<SinkCapabilities>>,
    rows: RecordedRows,
    ops: Arc<Mutex<Vec<RecordedOp>>>,
    staged_rows: Vec<(i64, Option<String>)>,
    staged_mode: WriteMode,
    staged_written: usize,
    staged_upsert: bool,
    spec: Arc<Mutex<Option<TableSpec>>>,
}

impl CapEnforcingSink {
    fn new(
        tid: TableId,
        caps: SinkCapabilities,
        rows: RecordedRows,
        ops: Arc<Mutex<Vec<RecordedOp>>>,
    ) -> Self {
        Self::new_dynamic(tid, Arc::new(Mutex::new(caps)), rows, ops)
    }

    fn new_dynamic(
        tid: TableId,
        caps: Arc<Mutex<SinkCapabilities>>,
        rows: RecordedRows,
        ops: Arc<Mutex<Vec<RecordedOp>>>,
    ) -> Self {
        Self {
            tid,
            caps,
            rows,
            ops,
            staged_rows: Vec::new(),
            staged_mode: WriteMode::Append,
            staged_written: 0,
            staged_upsert: false,
            spec: Arc::new(Mutex::new(None)),
        }
    }

    fn extract_rows(rb: &RecordBatch) -> Vec<(i64, Option<String>)> {
        let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let names = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        (0..rb.num_rows())
            .map(|r| (ids.value(r), (!names.is_null(r)).then(|| names.value(r).to_string())))
            .collect()
    }
}

impl SinkSchemaAdmin for CapEnforcingSink {
    fn capabilities(&self) -> SinkCapabilities { *self.caps.lock().unwrap() }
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

impl TransactionalTableSink for CapEnforcingSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { *self.caps.lock().unwrap() }
    fn begin_epoch(&mut self, _: &str, _: u64, mode: WriteMode) -> Result<(), ConnectorError> {
        self.staged_rows.clear();
        self.staged_mode = mode;
        self.staged_written = 0;
        self.staged_upsert = false;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        match op {
            SinkWriteOp::Append(rb) => {
                let rs = Self::extract_rows(rb);
                let n = rs.len();
                self.staged_written += n;
                self.staged_rows.extend(rs);
                Ok(n as u64)
            }
            SinkWriteOp::Upsert { batch, .. } => {
                if !self.caps.lock().unwrap().supports_upsert {
                    return Err(ConnectorError::InvalidInput(
                        "sink does not support SinkWriteOp::Upsert".into(),
                    ));
                }
                let rs = Self::extract_rows(batch);
                let n = rs.len();
                self.staged_written += n;
                self.staged_upsert = true;
                self.staged_rows.extend(rs);
                Ok(n as u64)
            }
            SinkWriteOp::DeleteByKey(_)
            | SinkWriteOp::DeleteExactRows(_)
            | SinkWriteOp::OverwritePartition { .. } => {
                Err(ConnectorError::InvalidInput("unsupported op in mock".into()))
            }
            SinkWriteOp::OrderedChangelog(cb) => Ok(cb.batch.num_rows() as u64),
        }
    }
    fn prepare_epoch(&mut self, label: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(label.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut r = self.rows.lock().unwrap();
        let rec = if self.staged_mode == WriteMode::OverwriteTable {
            r.clear();
            RecordedOp::OverwriteTable(self.staged_written)
        } else if self.staged_upsert {
            RecordedOp::Upsert(self.staged_written)
        } else {
            RecordedOp::Append(self.staged_written)
        };
        let written = self.staged_written as u64;
        r.extend(self.staged_rows.drain(..));
        self.ops.lock().unwrap().push(rec);
        self.staged_written = 0;
        self.staged_upsert = false;
        Ok(SinkReceipt {
            sink_kind: "mock",
            epoch_or_version: 1,
            physical_rows_written: written,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_rows.clear();
        self.staged_written = 0;
        self.staged_upsert = false;
        Ok(())
    }
}

type SplitData = Vec<(String, Vec<(i64, Option<String>)>)>;

struct MultiSplitSource {
    specs: BTreeMap<TableId, TableSpec>,
    splits: BTreeMap<TableId, SplitData>,
    caps: SourceCapabilities,
    fail_on_split_0: Arc<AtomicBool>,
}

impl SourceMetadata for MultiSplitSource {
    fn capabilities(&self) -> SourceCapabilities { self.caps }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(self.specs.keys().cloned().collect())
    }
    fn table_spec(&mut self, table: &TableId) -> Result<TableSpec, ConnectorError> {
        self.specs.get(table).cloned().ok_or_else(|| ConnectorError::InvalidInput("missing table".into()))
    }
}

impl SplitEnumerator for MultiSplitSource {
    fn next_split(
        &mut self,
        table: &TableSpec,
        cursor: Option<&SplitCursor>,
        _: usize,
    ) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        let list = self.splits.get(&table.id).cloned().unwrap_or_default();
        let next_idx = match cursor {
            None => 0,
            Some(c) => std::str::from_utf8(&c.0).unwrap().parse::<usize>().unwrap() + 1,
        };
        if next_idx >= list.len() {
            return Ok(None);
        }
        if next_idx == 0 && self.fail_on_split_0.load(Ordering::Acquire) {
            return Err(ConnectorError::Protocol("simulated crash before split 0 commit".into()));
        }
        Ok(Some((
            SplitDesc { split_id: (next_idx + 1) as u64, payload: next_idx.to_string().into_bytes() },
            SplitCursor(next_idx.to_string().into_bytes()),
        )))
    }
}

impl SplitReader for MultiSplitSource {
    fn read_split<'a>(
        &'a mut self,
        table: &TableSpec,
        split: &SplitDesc,
    ) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + 'a>, ConnectorError> {
        let idx: usize = std::str::from_utf8(&split.payload).unwrap().parse().unwrap();
        let rows = self.splits.get(&table.id).map(|v| v[idx].1.clone()).unwrap_or_default();
        let refs: Vec<(i64, Option<&str>)> = rows.iter().map(|(id, n)| (*id, n.as_deref())).collect();
        let db = mk_id_name_db(1301, split.split_id, &refs);
        Ok(Box::new(std::iter::once(Ok(db))))
    }
}

// =========================================================================
// R13 P0-1: Keyed sink with supports_upsert=false uses Append on split 1+
// =========================================================================
#[test]
fn r13_p0_1_keyed_non_upsert_sink_uses_append_on_split_1_for_overwrite_and_recover() {
    let tid = TableId::new("public", "events");
    let tspec = TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]);
    let splits = BTreeMap::from([(
        tid.clone(),
        vec![
            ("s0".into(), vec![(1, Some("a".into()))]),
            ("s1".into(), vec![(2, Some("b".into()))]),
            ("s2".into(), vec![(3, Some("c".into()))]),
        ],
    )]);

    let non_upsert_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtomicCas,
        accepts_ordered_op_stream: false,
        supports_upsert: false,
        supports_delete_by_key: false,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };

    // (a) FullSnapshot with WriteMode::OverwriteTable on keyed supports_upsert=false sink:
    //     split 0 -> OverwriteTable, splits 1 & 2 -> Append (NEVER Upsert!).
    let rows = Arc::new(Mutex::new(vec![(999, Some("stale".into()))]));
    let ops = Arc::new(Mutex::new(Vec::new()));
    let mut src = MultiSplitSource {
        specs: BTreeMap::from([(tid.clone(), tspec.clone())]),
        splits: splits.clone(),
        caps: exported_caps(),
        fail_on_split_0: Arc::new(AtomicBool::new(false)),
    };
    let mut sink = CapEnforcingSink::new(tid.clone(), non_upsert_caps, Arc::clone(&rows), Arc::clone(&ops));
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let cfg = SyncRunnerConfig {
        pipeline_id: 1301,
        table_ord: 1,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::OverwriteTable,
        ..Default::default()
    };
    let (rep, inter) = run_table_snapshot_sync_with_options(
        &mut src, &tid, &mut sink, &mut ckpt_store, None, &cfg, SnapshotRunOptions::default(),
    )
    .expect("keyed non-upsert sink must NOT fail on split 1 with Upsert");
    assert!(!inter);
    assert_eq!(rep.splits_committed, 3);
    assert_eq!(
        *ops.lock().unwrap(),
        vec![RecordedOp::OverwriteTable(1), RecordedOp::Append(1), RecordedOp::Append(1)]
    );
    assert_eq!(
        *rows.lock().unwrap(),
        vec![(1, Some("a".into())), (2, Some("b".into())), (3, Some("c".into()))]
    );

    // (b) Contrast: keyed sink WITH supports_upsert=true STILL uses Upsert on split 1+!
    let upsert_caps = SinkCapabilities { supports_upsert: true, ..non_upsert_caps };
    let rows_u = Arc::new(Mutex::new(vec![(999, Some("stale".into()))]));
    let ops_u = Arc::new(Mutex::new(Vec::new()));
    let mut sink_u = CapEnforcingSink::new(tid.clone(), upsert_caps, Arc::clone(&rows_u), Arc::clone(&ops_u));
    let mut ckpt_u = MemorySyncCheckpointStore::default();
    run_table_snapshot_sync_with_options(
        &mut src, &tid, &mut sink_u, &mut ckpt_u, None, &cfg, SnapshotRunOptions::default(),
    )
    .unwrap();
    assert_eq!(
        *ops_u.lock().unwrap(),
        vec![RecordedOp::OverwriteTable(1), RecordedOp::Upsert(1), RecordedOp::Upsert(1)]
    );

    // (c) Offline recover_quarantined_table on keyed supports_upsert=false sink under write_mode=append
    let dir = ScopedTempDir::new("r13_p0_1_offline_rec");
    let mut fs_ckpt = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let mut ck = PersistedSyncCheckpoint { pipeline_id: 1302, ..Default::default() };
    ck.state.table_progress.insert(
        tid.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::Quarantined { reason: "old fault".into() },
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: None,
        },
    );
    fs_ckpt.save(&ck).unwrap();
    let yaml = make_job_yaml(
        &dir, "r13_p0_1_rec", 1302, "full_snapshot", "append", "\"public.events\"",
        "  kind: files\n  format: parquet\n  path: /tmp/out\n",
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let rec_rows = Arc::new(Mutex::new(vec![(888, Some("stale".into()))]));
    let rec_ops = Arc::new(Mutex::new(Vec::new()));
    struct StaticHost {
        specs: BTreeMap<TableId, TableSpec>,
        splits: BTreeMap<TableId, SplitData>,
        caps: SinkCapabilities,
        rows: RecordedRows,
        ops: Arc<Mutex<Vec<RecordedOp>>>,
        fail_s0: Arc<AtomicBool>,
    }
    impl JobConnectorHost for StaticHost {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(MultiSplitSource {
                specs: self.specs.clone(),
                splits: self.splits.clone(),
                caps: exported_caps(),
                fail_on_split_0: Arc::clone(&self.fail_s0),
            }))
        }
        fn open_cdc_stream(
            &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
        ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Err(ConnectorError::InvalidInput("unused".into()))
        }
        fn open_table_sink(
            &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
        ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            Ok(Box::new(CapEnforcingSink::new(
                target.clone(), self.caps, Arc::clone(&self.rows), Arc::clone(&self.ops),
            )))
        }
        fn build_table_transform(
            &mut self, _: &JobSpec, _: &TableSpec, _: u32,
        ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            Ok(None)
        }
    }
    let mut host = StaticHost {
        specs: BTreeMap::from([(tid.clone(), tspec)]),
        splits,
        caps: non_upsert_caps,
        rows: Arc::clone(&rec_rows),
        ops: Arc::clone(&rec_ops),
        fail_s0: Arc::new(AtomicBool::new(false)),
    };
    let signals = JobControlSignals::new(None);
    let r = recover_quarantined_table(&spec, &mut host, "public.events", false, &signals).unwrap();
    assert_eq!(r.splits_committed, 3);
    assert_eq!(
        *rec_ops.lock().unwrap(),
        vec![RecordedOp::OverwriteTable(1), RecordedOp::Append(1), RecordedOp::Append(1)]
    );
    assert_eq!(rec_rows.lock().unwrap().len(), 3);
}

// =========================================================================
// R13 P0-2: Durable overwrite_first_split_tables across crash before split 0
// =========================================================================
#[test]
fn r13_p0_2_recover_persists_overwrite_on_first_split_across_crash_before_split_0() {
    let tid = TableId::new("public", "orders");
    let tspec = TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]);
    let sink_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtomicCas,
        accepts_ordered_op_stream: false,
        supports_upsert: false,
        supports_delete_by_key: false,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };

    // --- (a) Offline recover-table on batch FullSnapshot + write_mode=append crashes before split 0 ---
    {
        let dir = ScopedTempDir::new("r13_p0_2_batch_crash");
        let mut fs_ckpt = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 1310, ..Default::default() };
        ck.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "prior err".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        fs_ckpt.save(&ck).unwrap();
        let yaml = make_job_yaml(
            &dir, "r13_p0_2_batch", 1310, "full_snapshot", "append", "\"public.orders\"",
            "  kind: files\n  format: parquet\n  path: /tmp/out\n",
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(vec![(1, Some("stale_1".into())), (2, Some("stale_2".into()))]));
        let ops = Arc::new(Mutex::new(Vec::new()));
        let fail_s0 = Arc::new(AtomicBool::new(true));
        struct BatchHost {
            tspec: TableSpec,
            splits: SplitData,
            caps: SinkCapabilities,
            rows: RecordedRows,
            ops: Arc<Mutex<Vec<RecordedOp>>>,
            fail_s0: Arc<AtomicBool>,
        }
        impl JobConnectorHost for BatchHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                Ok(Box::new(MultiSplitSource {
                    specs: BTreeMap::from([(self.tspec.id.clone(), self.tspec.clone())]),
                    splits: BTreeMap::from([(self.tspec.id.clone(), self.splits.clone())]),
                    caps: exported_caps(),
                    fail_on_split_0: Arc::clone(&self.fail_s0),
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Err(ConnectorError::InvalidInput("unused".into()))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                Ok(Box::new(CapEnforcingSink::new(
                    target.clone(), self.caps, Arc::clone(&self.rows), Arc::clone(&self.ops),
                )))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }
        let mut host = BatchHost {
            tspec: tspec.clone(),
            splits: vec![
                ("s0".into(), vec![(1, Some("fresh_1".into()))]),
                ("s1".into(), vec![(2, Some("fresh_2".into()))]),
            ],
            caps: sink_caps,
            rows: Arc::clone(&rows),
            ops: Arc::clone(&ops),
            fail_s0: Arc::clone(&fail_s0),
        };
        let signals = JobControlSignals::new(None);
        assert!(recover_quarantined_table(&spec, &mut host, "public.orders", false, &signals).is_err());

        // Checkpoint MUST durably persist overwrite_first_split_tables AND EnumeratingSplits!
        let after_crash = fs_ckpt.load().unwrap().unwrap();
        assert!(
            after_crash.state.overwrite_first_split_tables.contains(&tid.canonical_key()),
            "overwrite_first_split_tables must be persisted before split 0"
        );
        assert_eq!(
            after_crash.state.table_progress.get(&tid.canonical_key()).map(|p| &p.phase),
            Some(&SyncPhase::EnumeratingSplits)
        );

        // Subsequent `deltaring run` (configured with write_mode=append!) MUST overwrite split 0,
        // NOT duplicate stale rows, and clear overwrite_first_split_tables once split 0 commits.
        fail_s0.store(false, Ordering::Release);
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();
        assert_eq!(
            *ops.lock().unwrap(),
            vec![RecordedOp::OverwriteTable(1), RecordedOp::Append(1)]
        );
        assert_eq!(
            *rows.lock().unwrap(),
            vec![(1, Some("fresh_1".into())), (2, Some("fresh_2".into()))],
            "stale rows MUST be wiped on split 0 instead of 2x duplicated"
        );
        let after_run = fs_ckpt.load().unwrap().unwrap();
        assert!(
            !after_run.state.overwrite_first_split_tables.contains(&tid.canonical_key()),
            "overwrite_first_split_tables MUST be cleared after split 0 commits"
        );

        // Also verify empty-table finalization honors persisted overwrite_first_split_tables!
        let mut ck_empty = after_run;
        ck_empty.state.overwrite_first_split_tables.insert(tid.canonical_key());
        ck_empty.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::EnumeratingSplits,
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: None,
            },
        );
        fs_ckpt.save(&ck_empty).unwrap();
        host.splits.clear();
        ops.lock().unwrap().clear();
        JobRunner::run(&spec, None, &mut host, &signals).unwrap();
        assert_eq!(*ops.lock().unwrap(), vec![RecordedOp::OverwriteTable(0)]);
        assert!(rows.lock().unwrap().is_empty(), "empty recovered table must wipe stale sink rows");
        assert!(
            !fs_ckpt.load().unwrap().unwrap().state.overwrite_first_split_tables.contains(&tid.canonical_key())
        );
    }

    // --- (b) --online recover-table on write_mode=append crashes before split 0, then restarts ---
    {
        let dir = ScopedTempDir::new("r13_p0_2_online_crash");
        let mut fs_ckpt = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ck = PersistedSyncCheckpoint { pipeline_id: 1311, ..Default::default() };
        ck.state.global_min_cursor = Some(OpaqueCursor::from_u64(10));
        ck.state.table_progress.insert(
            tid.canonical_key(),
            TableSyncProgress {
                phase: SyncPhase::Quarantined { reason: "old fault".into() },
                split_cursor: None,
                inflight_splits: Vec::new(),
                high_fence: None,
                committed_cursor: Some(OpaqueCursor::from_u64(5)),
            },
        );
        fs_ckpt.save(&ck).unwrap();
        let yaml = make_job_yaml(
            &dir, "r13_p0_2_online", 1311, "cdc_only", "append", "\"public.orders\"",
            "  kind: files\n  format: parquet\n  path: /tmp/out\n",
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let rows = Arc::new(Mutex::new(vec![(1, Some("stale_1".into()))]));
        let ops = Arc::new(Mutex::new(Vec::new()));
        let fail_s0 = Arc::new(AtomicBool::new(true));
        let signals1 = JobControlSignals::new(Some(dir.path().to_path_buf()));

        struct OnlineCrashCdc {
            step: usize,
            dir: PathBuf,
            signals: JobControlSignals,
            trigger_recover: bool,
        }
        impl MultiplexedCdcStream for OnlineCrashCdc {
            fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
                Ok(CursorFence::ExportedSnapshot {
                    snapshot_id: "snap_1311".into(),
                    cursor: OpaqueCursor::from_u64(20),
                })
            }
            fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
                self.step += 1;
                if self.trigger_recover {
                    if self.step == 1 {
                        request_online_table_recovery(&self.dir, "public.orders")?;
                    } else if self.step >= 8 {
                        // Crash/stop right after begin_table_backfill persisted EnumeratingSplits!
                        self.signals.request_shutdown();
                    }
                } else {
                    self.signals.request_shutdown();
                }
                Ok(None)
            }
            fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
        }
        struct OnlineHost {
            tspec: TableSpec,
            splits: SplitData,
            caps: SinkCapabilities,
            rows: RecordedRows,
            ops: Arc<Mutex<Vec<RecordedOp>>>,
            fail_s0: Arc<AtomicBool>,
            dir: PathBuf,
            signals: JobControlSignals,
            trigger_recover: bool,
            block_s0_forever: Arc<AtomicBool>,
        }
        struct BlockingFirstSplitSource {
            inner: MultiSplitSource,
            block_s0: Arc<AtomicBool>,
        }
        impl SourceMetadata for BlockingFirstSplitSource {
            fn capabilities(&self) -> SourceCapabilities { self.inner.capabilities() }
            fn list_tables(&mut self, f: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
                self.inner.list_tables(f)
            }
            fn table_spec(&mut self, t: &TableId) -> Result<TableSpec, ConnectorError> {
                self.inner.table_spec(t)
            }
        }
        impl SplitEnumerator for BlockingFirstSplitSource {
            fn next_split(&mut self, t: &TableSpec, c: Option<&SplitCursor>, r: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
                if c.is_none() && self.block_s0.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(80));
                    return Err(ConnectorError::Transport("shutdown before split 0".into()));
                }
                self.inner.next_split(t, c, r)
            }
        }
        impl SplitReader for BlockingFirstSplitSource {
            fn read_split<'a>(&'a mut self, t: &TableSpec, s: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + 'a>, ConnectorError> {
                self.inner.read_split(t, s)
            }
        }
        impl JobConnectorHost for OnlineHost {
            fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
                Ok(Box::new(BlockingFirstSplitSource {
                    inner: MultiSplitSource {
                        specs: BTreeMap::from([(self.tspec.id.clone(), self.tspec.clone())]),
                        splits: BTreeMap::from([(self.tspec.id.clone(), self.splits.clone())]),
                        caps: exported_caps(),
                        fail_on_split_0: Arc::clone(&self.fail_s0),
                    },
                    block_s0: Arc::clone(&self.block_s0_forever),
                }))
            }
            fn open_cdc_stream(
                &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
            ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
                Ok(Box::new(OnlineCrashCdc {
                    step: 0,
                    dir: self.dir.clone(),
                    signals: self.signals.clone(),
                    trigger_recover: self.trigger_recover,
                }))
            }
            fn open_table_sink(
                &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
            ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
                Ok(Box::new(CapEnforcingSink::new(
                    target.clone(), self.caps, Arc::clone(&self.rows), Arc::clone(&self.ops),
                )))
            }
            fn build_table_transform(
                &mut self, _: &JobSpec, _: &TableSpec, _: u32,
            ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
                Ok(None)
            }
        }
        let block_s0 = Arc::new(AtomicBool::new(true));
        let mut host1 = OnlineHost {
            tspec: tspec.clone(),
            splits: vec![
                ("s0".into(), vec![(1, Some("fresh_1".into()))]),
                ("s1".into(), vec![(2, Some("fresh_2".into()))]),
            ],
            caps: sink_caps,
            rows: Arc::clone(&rows),
            ops: Arc::clone(&ops),
            fail_s0: Arc::new(AtomicBool::new(false)),
            dir: dir.path().to_path_buf(),
            signals: signals1.clone(),
            trigger_recover: true,
            block_s0_forever: Arc::clone(&block_s0),
        };
        JobRunner::run(&spec, None, &mut host1, &signals1).unwrap();

        // Shutdown happened BEFORE split 0 committed; overwrite_first_split_tables MUST be persisted!
        let ck_mid = fs_ckpt.load().unwrap().unwrap();
        assert!(
            ck_mid.state.overwrite_first_split_tables.contains(&tid.canonical_key()),
            "begin_table_backfill_with_recovery MUST durably persist overwrite_first_split_tables"
        );
        assert_eq!(
            ck_mid.state.table_progress.get(&tid.canonical_key()).map(|p| (&p.phase, &p.split_cursor)),
            Some((&SyncPhase::EnumeratingSplits, &None))
        );

        // Restart `deltaring run` (job_stream -> cdc_resume_tables -> job_stream_backfill -> snapshot_runner):
        // MUST execute split 0 with OverwriteTable (wiping stale_1), split 1 with Append, and clear flag!
        block_s0.store(false, Ordering::Release);
        let signals2 = JobControlSignals::new(Some(dir.path().to_path_buf()));
        let mut host2 = OnlineHost {
            tspec,
            splits: vec![
                ("s0".into(), vec![(1, Some("fresh_1".into()))]),
                ("s1".into(), vec![(2, Some("fresh_2".into()))]),
            ],
            caps: sink_caps,
            rows: Arc::clone(&rows),
            ops: Arc::clone(&ops),
            fail_s0,
            dir: dir.path().to_path_buf(),
            signals: signals2.clone(),
            trigger_recover: false,
            block_s0_forever: block_s0,
        };
        host2.fail_s0.store(false, Ordering::Release);
        JobRunner::run(&spec, None, &mut host2, &signals2).unwrap();
        assert_eq!(
            *ops.lock().unwrap(),
            vec![RecordedOp::OverwriteTable(1), RecordedOp::Append(1)]
        );
        assert_eq!(
            *rows.lock().unwrap(),
            vec![(1, Some("fresh_1".into())), (2, Some("fresh_2".into()))]
        );
        let ck_done = fs_ckpt.load().unwrap().unwrap();
        assert!(!ck_done.state.overwrite_first_split_tables.contains(&tid.canonical_key()));
        let st: JobStatus = serde_json::from_str(&fs::read_to_string(dir.path().join("status.json")).unwrap()).unwrap();
        assert!(st.backfilling_tables.is_empty());
    }
}

// =========================================================================
// R13 P0-5: URI userinfo redaction + M3 Debug & JobSpec::secret_values()
// =========================================================================
#[test]
fn r13_p0_5_uri_userinfo_redaction_and_m3_debug_and_secret_values() {
    let raw_tok = ["ephem", "m3", "tok", "77"].join("_");
    let enc_pw = format!("{raw_tok}%40secret");
    let dec_pw = format!("{raw_tok}@secret");

    // 1) redact_secrets redacts URI userinfo even with empty secrets slice, plus IPv6 & multiple URIs
    let msg = format!(
        "failed mongodb+srv://app_user:{enc_pw}@cluster0.example.net/app_db and oracle://u:{raw_tok}@[::1]:1521/orcl"
    );
    let scrubbed_empty = redact_secrets(&msg, &[]);
    assert!(!scrubbed_empty.contains(&raw_tok), "URI password leaked: {scrubbed_empty}");
    assert!(scrubbed_empty.contains("mongodb+srv://app_user:***@cluster0.example.net/app_db"));
    assert!(scrubbed_empty.contains("oracle://u:***@[::1]:1521/orcl"));

    // Non-auth URL containing '@' in query must NOT be mangled
    let benign = "http://127.0.0.1:8080/api?email=alice@example.com";
    assert_eq!(redact_secrets(benign, &[]), benign);

    // 2) JobSpec::secret_values() collects embedded URI passwords for Mongo, Oracle, and MSSQL,
    //    and Debug output redacts host/uri across all 6 M3 configs!
    let dir = ScopedTempDir::new("r13_p0_5_m3");
    let ckpt_s = dir.path().to_string_lossy().replace('\\', "/");
    let sink_pw = format!("{raw_tok}_sink");
    let mongo_yaml = format!(
        "version: 1\nname: r13_p0_5_mongo\nread_mode: full_snapshot\nwrite_mode: append\n\
         source:\n  kind: mongodb\n  host: \"mongodb+srv://app_user:{enc_pw}@cluster0.example.net/app_db\"\n  database: app_db\n\
         sink:\n  kind: mongodb\n  host: \"mongodb://sink_u:{sink_pw}@127.0.0.1:27017/dst_db\"\n  database: dst_db\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
    );
    let mspec = parse_job_yaml_expanded(&mongo_yaml).unwrap();
    let m_secrets = mspec.secret_values();
    assert!(m_secrets.contains(&enc_pw.as_str()), "missing mongo source URI secret: {m_secrets:?}");
    assert!(m_secrets.contains(&sink_pw.as_str()), "missing mongo sink URI secret: {m_secrets:?}");
    // Percent-decoded form MUST also be scrubbed when echoed outside a URI!
    let decoded_err = redact_secrets(&format!("driver auth failed for '{dec_pw}'"), &m_secrets);
    assert!(!decoded_err.contains(&raw_tok), "percent-decoded secret leaked: {decoded_err}");
    let mdbg = format!("{mspec:?}");
    assert!(!mdbg.contains(&raw_tok), "Mongo Debug leaked URI secret: {mdbg}");
    assert!(mdbg.contains("mongodb+srv://app_user:***@cluster0.example.net/app_db"));

    let ms_pw = format!("{raw_tok}_ms");
    let ora_mssql_yaml = format!(
        "version: 1\nname: r13_p0_5_ora_mssql\nread_mode: full_snapshot\nwrite_mode: append\n\
         source:\n  kind: oracle\n  uri: \"oracle://ora_u:{enc_pw}@ora.internal:1521/orcl\"\n\
         sink:\n  kind: mssql\n  uri: \"mssql://sa:{ms_pw}@mssql.internal:1433/db\"\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
    );
    let ospec = parse_job_yaml_expanded(&ora_mssql_yaml).unwrap();
    let o_secrets = ospec.secret_values();
    assert!(o_secrets.contains(&enc_pw.as_str()), "missing oracle URI secret");
    assert!(o_secrets.contains(&ms_pw.as_str()), "missing mssql URI secret");
    let odbg = format!("{ospec:?}");
    assert!(!odbg.contains(&raw_tok), "Oracle/MSSQL Debug leaked URI secret: {odbg}");
    assert!(odbg.contains("oracle://ora_u:***@ora.internal:1521/orcl"));
    assert!(odbg.contains("mssql://sa:***@mssql.internal:1433/db"));
}

// =========================================================================
// R13 P1-1: MultiTableVoqDriver propagates require_exact_once across all paths
// =========================================================================
#[test]
fn r13_p1_1_voq_driver_propagates_require_exact_once_across_all_paths() {
    let tier3_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtLeastOnce,
        accepts_ordered_op_stream: false,
        supports_upsert: false,
        supports_delete_by_key: false,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };

    let tid = TableId::new("public", "keyless_t");
    let keyless_spec = TableSpec::new(tid.clone(), schema_id_name(), Vec::new());

    // (a) Direct register_table_sink with require_exact_once(true) rejects keyless Append on AtLeastOnce
    let mut driver = MultiTableVoqDriver::new(
        1320,
        exported_caps(),
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        MemorySyncCheckpointStore::default(),
    )
    .unwrap()
    .with_require_exact_once(true);
    let sink = Box::new(CapEnforcingSink::new(
        tid.clone(), tier3_caps, Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())),
    ));
    let err = driver.register_table_sink(keyless_spec.clone(), sink, WriteMode::Append).unwrap_err();
    assert!(
        matches!(err, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
        "expected require_exact_once rejection on register_table_sink, got {err:?}"
    );

    // (b) register_routed_join_tables rejects keyless output on AtLeastOnce + Append + require_exact_once(true)
    let left_id = TableId::new("public", "l_tbl");
    let right_id = TableId::new("public", "r_tbl");
    let join_sink_id = TableId::new("public", "joined_out");
    let left_spec = TableSpec::new(left_id, schema_id_name(), Vec::new());
    let right_spec = TableSpec::new(right_id, schema_id_name(), Vec::new());
    let join_stage = Box::new(RingTransformStage::new(
        1320, 1, false, DeterministicRingRuntime::new(None, Vec::new(), None), None,
    ));
    let join_sink = Box::new(CapEnforcingSink::new(
        join_sink_id, tier3_caps, Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())),
    ));
    let err_join = driver
        .register_routed_join_tables(left_spec, right_spec, join_sink, WriteMode::Append, join_stage)
        .unwrap_err();
    assert!(
        matches!(err_join, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
        "expected require_exact_once rejection on register_routed_join_tables, got {err_join:?}"
    );

    // (c) Live DDL SchemaChanged dropping PK (dynamic PG/MySQL SingleTxnLedger IdempotentReplay -> AtLeastOnce)
    //     under require_exact_once(true) is rejected!
    let keyed_id = TableId::new("public", "evol_t");
    let keyed_spec = TableSpec::new(keyed_id.clone(), schema_id_name(), vec!["id".into()]);
    let keyed_caps = SinkCapabilities { commit_guarantee: CommitGuarantee::IdempotentReplay, ..tier3_caps };
    let evol_caps = Arc::new(Mutex::new(keyed_caps));
    let evol_sink = Box::new(CapEnforcingSink::new_dynamic(
        keyed_id.clone(), Arc::clone(&evol_caps), Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())),
    ));
    driver.register_table_sink(keyed_spec, evol_sink, WriteMode::Append).unwrap();
    // Simulate PG/MySQL dynamic capability downgrade when PK is dropped on sink:
    *evol_caps.lock().unwrap() = tier3_caps;
    let dropped_pk_spec = TableSpec::new(keyed_id.clone(), schema_id_name(), Vec::new());
    let err_ddl = driver.complete_async_ddl(&keyed_id, dropped_pk_spec.clone()).unwrap_err();
    assert!(
        matches!(err_ddl, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
        "expected require_exact_once rejection on live DDL, got {err_ddl:?}"
    );

    // (d) prepare_table_for_online_recovery also enforces require_exact_once(true)
    let err_rec = driver.prepare_table_for_online_recovery(dropped_pk_spec, None).unwrap_err();
    assert!(
        matches!(err_rec, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
        "expected require_exact_once rejection on online recovery, got {err_rec:?}"
    );

    // (e) End-to-end JobRunner::run in cdc_only with require_exact_once: true wires into MultiTableVoqDriver!
    let dir = ScopedTempDir::new("r13_p1_1_job_stream");
    let yaml = make_job_yaml(
        &dir, "r13_p1_1_cdc", 1321, "cdc_only", "append", "\"public.keyless_t\"",
        "  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  commit_mode: single_txn_ledger\n  require_exact_once: true\n",
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    struct Tier3Host {
        tspec: TableSpec,
        caps: SinkCapabilities,
    }
    struct EmptyCdc;
    impl MultiplexedCdcStream for EmptyCdc {
        fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
            Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(1) })
        }
        fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> { Ok(None) }
        fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
    }
    impl JobConnectorHost for Tier3Host {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(MultiSplitSource {
                specs: BTreeMap::from([(self.tspec.id.clone(), self.tspec.clone())]),
                splits: BTreeMap::new(),
                caps: exported_caps(),
                fail_on_split_0: Arc::new(AtomicBool::new(false)),
            }))
        }
        fn open_cdc_stream(
            &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
        ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Ok(Box::new(EmptyCdc))
        }
        fn open_table_sink(
            &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
        ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            Ok(Box::new(CapEnforcingSink::new(
                target.clone(), self.caps, Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())),
            )))
        }
        fn build_table_transform(
            &mut self, _: &JobSpec, _: &TableSpec, _: u32,
        ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            Ok(None)
        }
    }
    let mut host = Tier3Host { tspec: keyless_spec, caps: tier3_caps };
    let err_run = JobRunner::run(&spec, None, &mut host, &JobControlSignals::new(None)).unwrap_err();
    assert!(
        matches!(err_run, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
        "JobRunner::run cdc_only MUST reject keyless Tier-3 sink under require_exact_once=true, got {err_run:?}"
    );
}

// =========================================================================
// R13 P1-2: sink_capabilities_for_config (Iceberg & Kafka) + dry_run inspect_sink
// =========================================================================
#[test]
fn r13_p1_2_sink_capabilities_for_config_and_dry_run_inspect_sink() {
    let dir = ScopedTempDir::new("r13_p1_2_caps");
    let ckpt_s = dir.path().to_string_lossy().replace('\\', "/");

    // 1) Iceberg offline caps: supports_exact_keyless_delete=false, supports_partition_overwrite=false
    let ice_yaml = format!(
        "version: 1\nname: r13_p1_2_ice\nread_mode: full_snapshot\nwrite_mode: append\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: iceberg\n  path: /tmp/wh\n  table_name: events\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
    );
    let ice_spec = parse_job_yaml_expanded(&ice_yaml).unwrap();
    for has_pk in [false, true] {
        let c = sink_capabilities_for_config(&ice_spec.sink, has_pk);
        assert!(!c.supports_exact_keyless_delete, "Iceberg must not advertise supports_exact_keyless_delete");
        assert!(!c.supports_partition_overwrite, "Iceberg must not advertise supports_partition_overwrite");
        assert_eq!(c.supports_upsert, has_pk);
        assert_eq!(c.supports_delete_by_key, has_pk);
    }

    // 2) Kafka offline caps: 4 CDC flags gated strictly on CdcJson | ArrowIpc
    let mk_kafka_caps = |fmt_yaml: &str, extra_sink: &str| {
        let y = format!(
            "version: 1\nname: r13_p1_2_k\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: kafka\n  brokers: [\"127.0.0.1:9092\"]\n  topic: t1\n{extra_sink}  format:\n{fmt_yaml}\
             state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
        );
        let sp = parse_job_yaml_expanded(&y).unwrap();
        sink_capabilities_for_config(&sp.sink, true)
    };
    let c_cdc = mk_kafka_caps("    type: cdc_json\n    columns:\n      - { name: id, data_type: i64 }\n", "");
    assert!(c_cdc.accepts_ordered_op_stream && c_cdc.supports_upsert && c_cdc.supports_delete_by_key && c_cdc.supports_exact_keyless_delete);
    let c_ipc = mk_kafka_caps("    type: arrow_ipc\n", "");
    assert!(c_ipc.accepts_ordered_op_stream && c_ipc.supports_upsert && c_ipc.supports_delete_by_key && c_ipc.supports_exact_keyless_delete);

    for (non_cdc_fmt, extra) in [
        ("    type: raw\n", ""),
        ("    type: jsonl\n    columns:\n      - { name: id, data_type: i64 }\n", ""),
        ("    type: csv\n    columns:\n      - { name: id, data_type: i64 }\n", ""),
        ("    type: schema_registry\n", "  schema_registry:\n    urls: [\"http://127.0.0.1:8081\"]\n"),
    ] {
        let c = mk_kafka_caps(non_cdc_fmt, extra);
        assert!(!c.accepts_ordered_op_stream, "non-CDC format must not advertise accepts_ordered_op_stream");
        assert!(!c.supports_upsert, "non-CDC format must not advertise supports_upsert");
        assert!(!c.supports_delete_by_key, "non-CDC format must not advertise supports_delete_by_key");
        assert!(!c.supports_exact_keyless_delete, "non-CDC format must not advertise supports_exact_keyless_delete");
    }

    // 3) dry_run with Kafka+jsonl+upsert MUST fail offline, while --inspect-sink MUST honor live sk.capabilities()!
    let tid = TableId::new("public", "orders");
    let tspec = TableSpec::new(tid.clone(), schema_id_name(), vec!["id".into()]);
    let k_upsert_yaml = format!(
        "version: 1\nname: r13_p1_2_dry\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: kafka\n  brokers: [\"127.0.0.1:9092\"]\n  topic: orders\n  format:\n    type: jsonl\n    columns:\n      - {{ name: id, data_type: i64 }}\n      - {{ name: name, data_type: string }}\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
    );
    let dry_spec = parse_job_yaml_expanded(&k_upsert_yaml).unwrap();
    struct DryHost {
        tspec: TableSpec,
        live_caps: SinkCapabilities,
        opened_sink_count: AtomicUsize,
    }
    impl JobConnectorHost for DryHost {
        fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
            Ok(Box::new(MultiSplitSource {
                specs: BTreeMap::from([(self.tspec.id.clone(), self.tspec.clone())]),
                splits: BTreeMap::from([(self.tspec.id.clone(), vec![("s0".into(), vec![(1, Some("a".into()))])])]),
                caps: exported_caps(),
                fail_on_split_0: Arc::new(AtomicBool::new(false)),
            }))
        }
        fn open_cdc_stream(
            &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
        ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
            Err(ConnectorError::InvalidInput("unused".into()))
        }
        fn open_table_sink(
            &mut self, _: &SinkConfig, target: &TableId, _: &[String], _: u32,
        ) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
            self.opened_sink_count.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(CapEnforcingSink::new(
                target.clone(), self.live_caps, Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())),
            )))
        }
        fn build_table_transform(
            &mut self, _: &JobSpec, _: &TableSpec, _: u32,
        ) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
            Ok(None)
        }
    }
    let live_cdc_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::IdempotentReplay,
        accepts_ordered_op_stream: true,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: true,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    let mut host = DryHost {
        tspec,
        live_caps: live_cdc_caps,
        opened_sink_count: AtomicUsize::new(0),
    };
    // Offline preflight with sink_capabilities_for_config MUST reject Iceberg OverwritePartition,
    // keyless Iceberg CDC upsert, and keyless Kafka+jsonl CDC upsert!
    let keyless_spec = TableSpec::new(TableId::new("public", "kless"), schema_id_name(), Vec::new());
    let ice_caps_kless = sink_capabilities_for_config(&ice_spec.sink, false);
    assert!(preflight_validate_pipeline(
        exported_caps(), ice_caps_kless, &keyless_spec, &WriteMode::OverwritePartition("2026-01".into()), false, false,
    ).is_err());
    assert!(preflight_validate_pipeline(
        exported_caps(), ice_caps_kless, &keyless_spec, &WriteMode::Upsert, true, false,
    ).is_err());
    let jsonl_caps = mk_kafka_caps("    type: jsonl\n    columns:\n      - { name: id, data_type: i64 }\n", "");
    assert!(preflight_validate_pipeline(
        exported_caps(), jsonl_caps, &keyless_spec, &WriteMode::Upsert, true, false,
    ).is_err());

    // Offline (inspect_sink=false): Kafka+jsonl has accepts_ordered_op_stream=false -> MUST NOT lower via OrderedOpStream!
    let rep_off = run_job_dry_run(&dry_spec, &mut host, &DryRunOptions { limit: 10, table_filter: None, inspect_sink: false })
        .unwrap();
    assert_eq!(host.opened_sink_count.load(Ordering::Relaxed), 0);
    assert_ne!(rep_off.tables[0].lowering_path, "OrderedOpStream");

    // Live (--inspect-sink): uses live sk.capabilities() (accepts_ordered_op_stream=true) -> lowers via OrderedOpStream!
    let rep = run_job_dry_run(&dry_spec, &mut host, &DryRunOptions { limit: 10, table_filter: None, inspect_sink: true })
        .expect("inspect_sink=true MUST use live SinkSchemaAdmin::capabilities(&*sk)");
    assert_eq!(host.opened_sink_count.load(Ordering::Relaxed), 1);
    assert_eq!(rep.tables[0].lowering_path, "OrderedOpStream");
}

// =========================================================================
// #434 P1-6: kafka_spec::de_ascii_byte rejects non-ASCII numeric u8 (128..=255)
// =========================================================================
#[test]
fn r13_p1_6_kafka_csv_rejects_non_ascii_numeric_delimiter_and_quote() {
    let dir = ScopedTempDir::new("r13_p1_6_csv");
    let ckpt_s = dir.path().to_string_lossy().replace('\\', "/");
    let mk_yaml = |delim_line: &str, quote_line: &str| {
        format!(
            "version: 1\nname: r13_p1_6_csv\nread_mode: cdc_only\nwrite_mode: append\n\
             source:\n  kind: kafka\n  brokers: [\"127.0.0.1:9092\"]\n  topics: [\"t1\"]\n  format:\n    type: csv\n    {delim_line}\n    {quote_line}\n    columns:\n      - {{ name: id, data_type: i64 }}\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
        )
    };

    // Numeric 169 (0xA9) delimiter MUST be rejected at YAML parse time
    let err_delim = parse_job_yaml_expanded(&mk_yaml("delimiter: 169", "quote: 34")).unwrap_err();
    assert!(matches!(err_delim, ConnectorError::InvalidInput(_)), "got {err_delim:?}");

    // Numeric 195 (0xC3) quote MUST be rejected at YAML parse time
    let err_quote = parse_job_yaml_expanded(&mk_yaml("delimiter: 44", "quote: 195")).unwrap_err();
    assert!(matches!(err_quote, ConnectorError::InvalidInput(_)), "got {err_quote:?}");

    // Valid ASCII numeric 9 (\t) and 34 (") MUST still succeed
    let ok_spec = parse_job_yaml_expanded(&mk_yaml("delimiter: 9", "quote: 34")).unwrap();
    assert!(matches!(
        ok_spec.source,
        SourceConfig::Kafka { format: StreamFormatConfig::Csv { delimiter: 9, quote: 34, .. }, .. }
    ));

    // Direct Rust construction with non-ASCII byte MUST also be rejected by validate_stream_format
    let bad_fmt = StreamFormatConfig::Csv {
        delimiter: 0xA9,
        has_header: false,
        quote: b'"',
        columns: vec![ColumnSpec::new("id", "i64", false)],
    };
    assert!(validate_stream_format(&bad_fmt).is_err());

    // Keep SyncFaultHook imported usage clean (check default)
    assert_eq!(SyncFaultHook::default(), SyncFaultHook::None);
}
