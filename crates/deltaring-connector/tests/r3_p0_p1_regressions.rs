//! Round 3 P0 & P1 Regression Tests (`#245` #1, #2, #4, #5, #6, #7, #8a, #9) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    fingerprint_delta_path, fingerprint_file_path, fingerprint_staged_path,
    read_fingerprint_file_readonly, reconcile_staged_fingerprint_file,
};
use deltaring_connector::{
    acquire_daemon_lock, decode_fingerprint_file, encode_fingerprint_file, encode_key_delta,
    parse_job_yaml_expanded, recover_quarantined_table, run_job_reconcile, run_shadow_diff,
    BatchTransformStage, CdcEvent, ChangelogBatch, CommitGuarantee, ConnectorError, CursorFence,
    FsSyncCheckpointStore, InFlightEpochFence, IpcSidecarBridge, JobConnectorHost,
    JobControlSignals, JobSpec, ManagedBatchSource, ManagedTableSink, MemorySyncCheckpointStore,
    MultiTableVoqDriver, MultiplexedCdcStream, NamespaceFilter, NewColumnGuardConfig,
    NewColumnPolicy, OpaqueCursor, PersistedSyncCheckpoint, PendingSinkCommit, PreparedToken,
    ReconcileMode, ReconcileOptions, ShadowDiffOptions, SidecarCdcWire, SidecarControlReq,
    SidecarControlResp, SidecarError, SidecarFrame, SidecarTransport, SinkCapabilities, SinkConfig,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata,
    SplitCursor, SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger,
    SyncPhase, TableFingerprintSession, TableId, TableSchemaPlan, TableSpec, TableSyncProgress,
    TransactionalTableSink, TransformedEpoch, VoqConfig, WriteMode, FINGERPRINT_OPERATOR_ID,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::{FjallStateStore, MemStateStore, ScopedTempDir, StateStore};

fn schema_id_amt() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]))
}

fn schema_id_val() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
    ]))
}

fn schema_id_val_ssn() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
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
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, rows.len() as u32), rb, None, None).unwrap()
}

fn make_val_batch(ids: &[i64], vals: &[&str]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        schema_id_val(),
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(StringViewArray::from(vals.to_vec())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, ids.len() as u32), rb, None, None).unwrap()
}

// =========================================================================
// Shared Mock Source / Sink / Stage / CDC Helpers
// =========================================================================

struct MemAmtSource {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
}

impl SourceMetadata for MemAmtSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for MemAmtSource {
    fn next_split(&mut self, _: &TableSpec, cur: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cur.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 1, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for MemAmtSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let map = self.rows.lock().unwrap();
        if map.is_empty() {
            return Ok(Box::new(std::iter::empty()));
        }
        let pairs: Vec<(i64, i64)> = map.iter().map(|(&k, &v)| (k, v)).collect();
        Ok(Box::new(std::iter::once(Ok(make_amt_batch(&pairs)))))
    }
}

struct MemAmtSink {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    staged_upserts: Vec<(i64, i64)>,
    staged_deletes: Vec<i64>,
    drop_deletes: bool,
}

impl SinkSchemaAdmin for MemAmtSink {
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

impl TransactionalTableSink for MemAmtSink {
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
            SinkWriteOp::DeleteByKey(batch) | SinkWriteOp::DeleteExactRows(batch) => {
                let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged_deletes.push(ids.value(r));
                }
                Ok(batch.num_rows() as u64)
            }
            _ => Ok(0),
        }
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(lbl.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut map = self.rows.lock().unwrap();
        let mut n = 0u64;
        if !self.drop_deletes {
            for id in self.staged_deletes.drain(..) {
                map.remove(&id);
                n += 1;
            }
        } else {
            self.staged_deletes.clear();
        }
        for (id, amt) in self.staged_upserts.drain(..) {
            map.insert(id, amt);
            n += 1;
        }
        Ok(SinkReceipt { sink_kind: "mem_amt", epoch_or_version: 1, physical_rows_written: n, skipped_duplicate: false })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_upserts.clear();
        self.staged_deletes.clear();
        Ok(())
    }
}

struct AmtHost {
    spec: TableSpec,
    src_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, i64>>>,
    drop_deletes: bool,
}

impl JobConnectorHost for AmtHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemAmtSource { spec: self.spec.clone(), rows: Arc::clone(&self.src_rows) }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(MemAmtSink {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            staged_upserts: Vec::new(),
            staged_deletes: Vec::new(),
            drop_deletes: self.drop_deletes,
        }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MemAmtSource { spec: self.spec.clone(), rows: Arc::clone(&self.dst_rows) }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(None)
    }
}

#[derive(Default)]
struct JoinSinkState {
    committed_labels: Vec<String>,
    dedup_seen: BTreeSet<String>,
    committed_rows: Vec<(i64, String)>,
    pending_token: Option<(String, Vec<(i64, String)>)>,
    w2_commits: usize,
}

struct JoinSink {
    tid: TableId,
    spec: TableSpec,
    guarantee: CommitGuarantee,
    st: Arc<Mutex<JoinSinkState>>,
}

impl SinkSchemaAdmin for JoinSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: self.guarantee,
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

impl TransactionalTableSink for JoinSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, lbl: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.st.lock().unwrap().pending_token = Some((lbl.to_string(), Vec::new()));
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let mut g = self.st.lock().unwrap();
        if let SinkWriteOp::Upsert { batch, .. } | SinkWriteOp::Append(batch) = op {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            if let Some((_, ref mut rows)) = g.pending_token {
                for r in 0..batch.num_rows() {
                    rows.push((ids.value(r), vals.value(r).to_string()));
                }
            }
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(lbl.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, tok: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let lbl = String::from_utf8_lossy(&tok.0).to_string();
        let mut g = self.st.lock().unwrap();
        g.committed_labels.push(lbl.clone());
        let dup = !g.dedup_seen.insert(lbl.clone());
        let rows = g.pending_token.take().map(|(_, r)| r).unwrap_or_default();
        let written = if dup { 0 } else {
            let n = rows.len() as u64;
            g.committed_rows.extend(rows);
            n
        };
        if rows_is_w2_probe(&lbl) {
            g.w2_commits += 1;
        }
        Ok(SinkReceipt { sink_kind: "join_mock", epoch_or_version: g.committed_labels.len() as u64, physical_rows_written: written, skipped_duplicate: dup })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.st.lock().unwrap().pending_token = None;
        Ok(())
    }
}

fn rows_is_w2_probe(lbl: &str) -> bool {
    lbl.contains("w2_probe")
}

struct RecordingStage {
    seen_sources: Arc<Mutex<Vec<TableId>>>,
    masked_cols: Arc<Mutex<Vec<String>>>,
    stateful: bool,
    fail_upgrade_once: Arc<AtomicBool>,
    base_epoch: u64,
}

impl BatchTransformStage for RecordingStage {
    fn output_table_spec(&mut self, input_spec: &TableSpec) -> Result<TableSpec, ConnectorError> {
        Ok(TableSpec::new(input_spec.id.clone(), schema_id_val(), vec!["id".into()]))
    }
    fn is_stateful(&self) -> bool { self.stateful }
    fn reconcile_on_startup(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn checkpoint_committed_epoch(&self) -> Result<u64, ConnectorError> { Ok(self.base_epoch) }
    fn preflight_upgrade_compat(&self) -> Result<(), ConnectorError> {
        if self.fail_upgrade_once.swap(false, Ordering::SeqCst) {
            return Err(ConnectorError::PreflightRejected("incompatible state layout".into()));
        }
        Ok(())
    }
    fn register_fail_closed_mask_columns(&mut self, cols: &[String]) -> Result<(), ConnectorError> {
        self.masked_cols.lock().unwrap().extend(cols.iter().cloned());
        Ok(())
    }
    fn transform_and_stage_epoch(
        &mut self,
        table_id: &TableId,
        _epoch_id: u64,
        batches: &[ChangelogBatch],
    ) -> Result<TransformedEpoch, ConnectorError> {
        self.seen_sources.lock().unwrap().push(table_id.clone());
        let rows: u64 = batches.iter().map(|b| b.batch.num_rows() as u64).sum();
        Ok(TransformedEpoch {
            batches: batches.to_vec(),
            dlq_batches: Vec::new(),
            dlq_codes: Vec::new(),
            dlq_columns: Vec::new(),
            dlq_stages: Vec::new(),
            ring_ledger: SyncIronLedger {
                source_rows: rows,
                synthesized_rows: 0,
                sink_committed_rows: rows,
                filtered_rows: 0,
                aux_dlq_rows: 0,
            },
            staged_ring: None,
        })
    }
    fn publish_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
    fn abort_staged_epoch(&mut self, _: StagedRingEpoch) -> Result<(), ConnectorError> { Ok(()) }
}

struct VecCdcStream {
    events: VecDeque<CdcEvent>,
}

impl MultiplexedCdcStream for VecCdcStream {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(0) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        Ok(self.events.pop_front())
    }
    fn ack_cursor(&mut self, _: &OpaqueCursor) -> Result<(), ConnectorError> { Ok(()) }
}

// =========================================================================
// P0 #1: Shadow-diff clears state.checkpoint_mirror on base, cand, and cold specs
// =========================================================================

struct MirrorCheckingShadowHost {
    src_spec: TableSpec,
    mirror_seen_count: Arc<AtomicUsize>,
    build_count: Arc<AtomicUsize>,
    fail_upgrade_once: Arc<AtomicBool>,
}

impl JobConnectorHost for MirrorCheckingShadowHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        let rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
        Ok(Box::new(MemAmtSource { spec: self.src_spec.clone(), rows }))
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Err(ConnectorError::InvalidInput("shadow-diff must never open prod sink".into()))
    }
    fn build_table_transform(&mut self, spec: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        self.build_count.fetch_add(1, Ordering::SeqCst);
        if spec.state.checkpoint_mirror.is_some() {
            self.mirror_seen_count.fetch_add(1, Ordering::SeqCst);
            return Err(ConnectorError::Protocol("shadow-diff leaked prod checkpoint_mirror into transform build".into()));
        }
        Ok(Some(Box::new(RecordingStage {
            seen_sources: Arc::new(Mutex::new(Vec::new())),
            masked_cols: Arc::new(Mutex::new(Vec::new())),
            stateful: true,
            fail_upgrade_once: Arc::clone(&self.fail_upgrade_once),
            base_epoch: 5,
        })))
    }
}

#[test]
fn r3_p0_1_shadow_diff_clears_checkpoint_mirror_on_base_cand_and_cold_specs() {
    let dir = ScopedTempDir::new("r3_p0_1_shadow_mirror");
    let mirror_dir = dir.join("prod_mirror");
    fs::create_dir_all(&mirror_dir).unwrap();
    let sentinel = mirror_dir.join("prod_sentinel.txt");
    fs::write(&sentinel, b"DO_NOT_TOUCH").unwrap();
    let sample_jsonl = dir.join("sample.jsonl");
    fs::write(&sample_jsonl, "{\"id\": 1, \"val\": \"a\"}\n").unwrap();

    let yaml = format!(
        "version: 1\nname: r3_shadow_mirror\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: \"{}\"\n  pk_columns: [\"id\"]\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         state:\n  checkpoint_dir: \"{}\"\n  checkpoint_mirror:\n    dir: \"{}\"\n",
        dir.join("in").to_string_lossy().replace('\\', "/"),
        dir.join("out").to_string_lossy().replace('\\', "/"),
        dir.join("ckpt").to_string_lossy().replace('\\', "/"),
        mirror_dir.to_string_lossy().replace('\\', "/"),
    );
    let base_spec = parse_job_yaml_expanded(&yaml).unwrap();
    let cand_spec = base_spec.clone();
    assert!(base_spec.state.checkpoint_mirror.is_some());

    let src_spec = TableSpec::new(TableId::new("default", "t"), schema_id_val(), vec!["id".into()]);
    let base_seen = Arc::new(AtomicUsize::new(0));
    let base_builds = Arc::new(AtomicUsize::new(0));
    let cand_seen = Arc::new(AtomicUsize::new(0));
    let cand_builds = Arc::new(AtomicUsize::new(0));
    let mut base_host = MirrorCheckingShadowHost {
        src_spec: src_spec.clone(),
        mirror_seen_count: Arc::clone(&base_seen),
        build_count: Arc::clone(&base_builds),
        fail_upgrade_once: Arc::new(AtomicBool::new(false)),
    };
    let mut cand_host = MirrorCheckingShadowHost {
        src_spec,
        mirror_seen_count: Arc::clone(&cand_seen),
        build_count: Arc::clone(&cand_builds),
        fail_upgrade_once: Arc::new(AtomicBool::new(true)), // triggers cold_spec rebuild!
    };
    let opts = ShadowDiffOptions {
        sample_source: Some(sample_jsonl),
        allow_cold_candidate: true,
        ..Default::default()
    };
    let report = run_shadow_diff(&base_spec, &cand_spec, &mut base_host, &mut cand_host, &opts).unwrap();
    assert!(report.candidate_cold_start, "candidate must have exercised cold_spec rebuild path");
    assert_eq!(base_builds.load(Ordering::SeqCst), 1);
    assert_eq!(cand_builds.load(Ordering::SeqCst), 2, "candidate must build once warm + once cold");
    assert_eq!(base_seen.load(Ordering::SeqCst), 0, "base_spec must clear checkpoint_mirror");
    assert_eq!(cand_seen.load(Ordering::SeqCst), 0, "cand_spec and cold_spec must clear checkpoint_mirror");
    assert_eq!(fs::read(&sentinel).unwrap(), b"DO_NOT_TOUCH");
    assert_eq!(fs::read_dir(&mirror_dir).unwrap().count(), 1, "prod mirror must have 0 new files");
}

// =========================================================================
// P0 #2: Read-only reconcile never mutates staged fingerprints or opens Fjall,
//        and reconcile_staged_fingerprint_file refuses delta drop when key_store=None
// =========================================================================

#[test]
fn r3_p0_2a_readonly_reconcile_never_mutates_staged_files_or_opens_fjall() {
    let dir = ScopedTempDir::new("r3_p0_2_ro_reconcile");
    let ckpt_dir = dir.join("ckpt");
    fs::create_dir_all(ckpt_dir.join("fingerprints")).unwrap();

    let tbl = TableId::new("public", "ledger");
    let spec_t = TableSpec::new(tbl.clone(), schema_id_amt(), vec!["id".into()]);
    let vnodes = 16u32;

    // Live daemon holds both daemon.lock AND FjallStateStore open!
    let _live_lock = acquire_daemon_lock(&ckpt_dir).unwrap();
    let live_fjall = Arc::new(FjallStateStore::open(ckpt_dir.join("fjall"), 4 * 1024 * 1024).unwrap());

    let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 7, committed_epoch: 1, ..Default::default() };
    let ord = ckpt.allocate_table_ordinal(&tbl.canonical_key());
    ckpt.table_epochs.insert(tbl.canonical_key(), 1);
    let mut fp_sess = TableFingerprintSession::open_or_init(
        &ckpt_dir, ord, 0, &spec_t, vnodes, Some(Arc::clone(&live_fjall) as Arc<dyn StateStore>), vec!["amount".into()],
    ).unwrap();
    let b1 = make_amt_batch(&[(1, 100), (2, 200)]);
    let mut sums = BTreeMap::new();
    fp_sess.stage_epoch_upsert_delete(1, &[&b1.payload], &[], &[&b1], &mut sums).unwrap();
    fp_sess.publish_staged().unwrap();
    ckpt.table_numeric_checksums.insert(tbl.canonical_key(), sums);
    ckpt_store.save(&ckpt).unwrap();

    // Now simulate live daemon actively staging epoch 2 (Window-1: manifest still at epoch 1)!
    let b2 = make_amt_batch(&[(3, 300)]);
    let mut sums2 = BTreeMap::new();
    fp_sess.stage_epoch_upsert_delete(2, &[&b2.payload], &[], &[&b2], &mut sums2).unwrap();
    let staged_p = fingerprint_staged_path(&ckpt_dir, ord);
    let delta_p = fingerprint_delta_path(&ckpt_dir, ord);
    let live_p = fingerprint_file_path(&ckpt_dir, ord);
    assert!(staged_p.exists() && delta_p.exists() && live_p.exists());
    let staged_before = fs::read(&staged_p).unwrap();
    let delta_before = fs::read(&delta_p).unwrap();
    let live_before = fs::read(&live_p).unwrap();

    // Run read-only reconcile (--mode checkpoint, repair=false) while live daemon holds Fjall & daemon.lock!
    let yaml = format!(
        "version: 1\nname: r3_ro_rec\npipeline_id: 7\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: {vnodes}\n  checksum_columns: [\"amount\"]\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.join("in").to_string_lossy().replace('\\', "/"),
        dir.join("out").to_string_lossy().replace('\\', "/"),
        ckpt_dir.to_string_lossy().replace('\\', "/"),
    );
    let job_spec = parse_job_yaml_expanded(&yaml).unwrap();
    let rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
    let mut host = AmtHost {
        spec: spec_t,
        src_rows: Arc::clone(&rows),
        dst_rows: Arc::clone(&rows),
        drop_deletes: false,
    };
    let rep = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Checkpoint, repair: false, ..Default::default() },
    ).unwrap();
    assert!(rep.all_matched, "read-only checkpoint reconcile must succeed cleanly");
    assert_eq!(rep.tables[0].mode_used, "checkpoint");

    // Verify ZERO mutation of live daemon's staged.bin, staged.delta, or live t1.bin!
    assert_eq!(fs::read(&staged_p).unwrap(), staged_before, "read-only reconcile MUST NOT touch staged.bin");
    assert_eq!(fs::read(&delta_p).unwrap(), delta_before, "read-only reconcile MUST NOT touch staged.delta");
    assert_eq!(fs::read(&live_p).unwrap(), live_before, "read-only reconcile MUST NOT touch live t1.bin");

    // Also verify read_fingerprint_file_readonly sees Window-2 staged epoch WITHOUT renaming/deleting!
    let w2 = read_fingerprint_file_readonly(&ckpt_dir, ord, 2).unwrap().unwrap();
    assert_eq!(w2.table_epoch, 2);
    assert!(staged_p.exists() && delta_p.exists(), "Window-2 readonly probe must NOT rename/unlink");
}

#[test]
fn r3_p0_2b_reconcile_staged_fingerprint_refuses_promotion_when_delta_exists_without_key_store() {
    let dir = ScopedTempDir::new("r3_p0_2b_delta_guard");
    let ckpt_dir = dir.path();
    fs::create_dir_all(ckpt_dir.join("fingerprints")).unwrap();

    let live_p = fingerprint_file_path(ckpt_dir, 1);
    let staged_p = fingerprint_staged_path(ckpt_dir, 1);
    let delta_p = fingerprint_delta_path(ckpt_dir, 1);
    fs::write(&live_p, encode_fingerprint_file(1, &[0u64; 8]).unwrap()).unwrap();
    fs::write(&staged_p, encode_fingerprint_file(2, &[42u64; 8]).unwrap()).unwrap();
    let delta_bytes = encode_key_delta(&vec![(0u16, b"pk1".to_vec(), Some(0xABCD))]);
    fs::write(&delta_p, &delta_bytes).unwrap();

    // Without key_store, MUST refuse to delete delta_p or promote staged_p!
    let err = reconcile_staged_fingerprint_file(ckpt_dir, 1, 2, None).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "expected PreflightRejected, got {err}");
    assert!(staged_p.exists(), "staged.bin must remain intact");
    assert!(delta_p.exists(), "staged.delta must NOT be deleted when key_store is None");
    assert_eq!(decode_fingerprint_file(&fs::read(&live_p).unwrap()).unwrap().table_epoch, 1);

    // With an open key_store, promotion applies the delta to Fjall and promotes cleanly!
    let store = MemStateStore::new();
    let promoted = reconcile_staged_fingerprint_file(ckpt_dir, 1, 2, Some(&store)).unwrap().unwrap();
    assert_eq!(promoted.table_epoch, 2);
    assert!(!staged_p.exists() && !delta_p.exists());
    let mut phys = 1u32.to_be_bytes().to_vec();
    phys.extend_from_slice(b"pk1");
    assert_eq!(store.get(0, FINGERPRINT_OPERATOR_ID, &phys).unwrap(), Some(0xABCDu64.to_le_bytes().to_vec()));
}

// =========================================================================
// P1 #4: Routed join legacy sink_key upgrade materializes both legs across restart
// =========================================================================

#[test]
fn r3_p1_4_routed_join_legacy_sink_key_materializes_both_legs_across_restart() {
    let dir = ScopedTempDir::new("r3_p1_4_legacy_routed");
    let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
    let left_id = TableId::new("public", "customers");
    let right_id = TableId::new("public", "orders");
    let sink_id = TableId::new("public", "joined_out");

    // Seed legacy checkpoint with ONLY shared sink_key progress at cursor 150 and global_min=100.
    let mut init = PersistedSyncCheckpoint { pipeline_id: 9, committed_epoch: 2, ..Default::default() };
    init.state.global_min_cursor = Some(OpaqueCursor::from_u64(100));
    init.state.table_progress.insert(
        sink_id.canonical_key(),
        TableSyncProgress {
            phase: SyncPhase::LiveStreaming,
            split_cursor: None,
            inflight_splits: Vec::new(),
            high_fence: None,
            committed_cursor: Some(OpaqueCursor::from_u64(150)),
        },
    );
    ckpt_store.save(&init).unwrap();

    let left_spec = TableSpec::new(left_id.clone(), schema_id_val(), vec!["id".into()]);
    let right_spec = TableSpec::new(right_id.clone(), schema_id_val(), vec!["id".into()]);
    let sink_spec = TableSpec::new(sink_id.clone(), schema_id_val(), vec!["id".into()]);
    let sink_st = Arc::new(Mutex::new(JoinSinkState::default()));

    // Restart 1: register routed join -> must materialize BOTH left_key and right_key and remove sink_key!
    {
        let mut drv = MultiTableVoqDriver::new(
            9, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()),
            FsSyncCheckpointStore::new(dir.path()).unwrap(),
        ).unwrap();
        drv.register_routed_join_tables(
            left_spec.clone(),
            right_spec.clone(),
            Box::new(JoinSink { tid: sink_id.clone(), spec: sink_spec.clone(), guarantee: CommitGuarantee::TwoPhase, st: Arc::clone(&sink_st) }),
            WriteMode::Upsert,
            Box::new(RecordingStage {
                seen_sources: Arc::new(Mutex::new(Vec::new())),
                masked_cols: Arc::new(Mutex::new(Vec::new())),
                stateful: true,
                fail_upgrade_once: Arc::new(AtomicBool::new(false)),
                base_epoch: 0,
            }),
        ).unwrap();

        let saved = ckpt_store.load().unwrap().unwrap();
        assert!(!saved.state.table_progress.contains_key(&sink_id.canonical_key()), "legacy sink_key must be removed");
        assert_eq!(saved.state.table_progress[&left_id.canonical_key()].committed_cursor, Some(OpaqueCursor::from_u64(150)));
        assert_eq!(saved.state.table_progress[&right_id.canonical_key()].committed_cursor, Some(OpaqueCursor::from_u64(150)));

        // Commit ONLY on left at cursor 160; right remains idle!
        let mut cdc = VecCdcStream {
            events: VecDeque::from([CdcEvent::Data {
                xid: None,
                table: left_id.clone(),
                cursor: OpaqueCursor::from_u64(160),
                batch: ChangelogBatch::from_deltaring(make_val_batch(&[1], &["c1"])),
            }]),
        };
        let rep = drv.step_cdc_round(&mut cdc, 8).unwrap();
        assert_eq!(rep.table_epochs_committed, 1);
    }

    // Restart 2: left=160, right MUST STILL be 150 (NOT None!), so right event at cur 130 is skipped!
    let seen_r2 = Arc::new(Mutex::new(Vec::new()));
    let mut drv2 = MultiTableVoqDriver::new(
        9, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()),
        FsSyncCheckpointStore::new(dir.path()).unwrap(),
    ).unwrap();
    drv2.register_routed_join_tables(
        left_spec,
        right_spec,
        Box::new(JoinSink { tid: sink_id.clone(), spec: sink_spec, guarantee: CommitGuarantee::TwoPhase, st: Arc::clone(&sink_st) }),
        WriteMode::Upsert,
        Box::new(RecordingStage {
            seen_sources: Arc::clone(&seen_r2),
            masked_cols: Arc::new(Mutex::new(Vec::new())),
            stateful: true,
            fail_upgrade_once: Arc::new(AtomicBool::new(false)),
            base_epoch: 0,
        }),
    ).unwrap();
    let mut cdc2 = VecCdcStream {
        events: VecDeque::from([CdcEvent::Data {
            xid: None,
            table: right_id.clone(),
            cursor: OpaqueCursor::from_u64(130),
            batch: ChangelogBatch::from_deltaring(make_val_batch(&[99], &["dup_replay"])),
        }]),
    };
    let rep2 = drv2.step_cdc_round(&mut cdc2, 8).unwrap();
    assert_eq!(rep2.table_epochs_committed, 0, "replayed right event (130 <= 150) must be deduplicated");
    assert!(seen_r2.lock().unwrap().is_empty(), "join transform must NOT receive replayed right rows");
}

// =========================================================================
// P1 #5: Routed join complete_async_ddl enforces C2 guard & W2 drain
// =========================================================================

#[test]
fn r3_p1_5_routed_join_complete_async_ddl_enforces_c2_guard_and_w2_drain() {
    let left_id = TableId::new("public", "customers");
    let right_id = TableId::new("public", "orders");
    let sink_id = TableId::new("public", "joined_out");
    let left_spec = TableSpec::new(left_id.clone(), schema_id_val(), vec!["id".into()]);
    let right_spec = TableSpec::new(right_id.clone(), schema_id_val(), vec!["id".into()]);
    let sink_spec = TableSpec::new(sink_id.clone(), schema_id_val(), vec!["id".into()]);

    // Subcase A: PauseTable rejects undeclared column AND drains pending W2 token first!
    {
        let sink_st = Arc::new(Mutex::new(JoinSinkState::default()));
        let mut ckpt_store = MemorySyncCheckpointStore::default();
        let mut init = PersistedSyncCheckpoint { pipeline_id: 11, committed_epoch: 1, ..Default::default() };
        init.state.pending_sink_tokens.push(PendingSinkCommit {
            table: sink_id.clone(),
            epoch_id: 1,
            txn_label: "w2_probe_e1".into(),
            token_bytes: b"w2_probe_e1".to_vec(),
        });
        ckpt_store.save(&init).unwrap();

        let mut declared = BTreeMap::new();
        declared.insert("public.customers".into(), vec!["id".into(), "val".into()]);
        let mut drv = MultiTableVoqDriver::new(
            11, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), ckpt_store,
        )
        .unwrap()
        .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::PauseTable, declared_columns: declared });
        drv.register_routed_join_tables(
            left_spec.clone(),
            right_spec.clone(),
            Box::new(JoinSink { tid: sink_id.clone(), spec: sink_spec.clone(), guarantee: CommitGuarantee::TwoPhase, st: Arc::clone(&sink_st) }),
            WriteMode::Upsert,
            Box::new(RecordingStage {
                seen_sources: Arc::new(Mutex::new(Vec::new())),
                masked_cols: Arc::new(Mutex::new(Vec::new())),
                stateful: true,
                fail_upgrade_once: Arc::new(AtomicBool::new(false)),
                base_epoch: 0,
            }),
        ).unwrap();

        drv.pause_table_for_async_ddl(&left_id).unwrap();
        let evolved = TableSpec::new(left_id.clone(), schema_id_val_ssn(), vec!["id".into()]);
        let err = drv.complete_async_ddl(&left_id, evolved).unwrap_err();
        assert!(matches!(err, ConnectorError::PreflightRejected(_)), "routed complete_async_ddl must enforce PauseTable, got {err}");
        assert!(drv.checkpoint().state.pending_sink_tokens.is_empty(), "pending W2 token must be drained");
        assert_eq!(sink_st.lock().unwrap().w2_commits, 1);
    }

    // Subcase B: MaskDefault registers undeclared column on routed transform before finish_async_ddl!
    {
        let sink_st = Arc::new(Mutex::new(JoinSinkState::default()));
        let masked_cols = Arc::new(Mutex::new(Vec::new()));
        let mut declared = BTreeMap::new();
        declared.insert("public.customers".into(), vec!["id".into(), "val".into()]);
        let mut drv = MultiTableVoqDriver::new(
            12, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()),
            MemorySyncCheckpointStore::default(),
        )
        .unwrap()
        .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::MaskDefault, declared_columns: declared });
        drv.register_routed_join_tables(
            left_spec,
            right_spec,
            Box::new(JoinSink { tid: sink_id, spec: sink_spec, guarantee: CommitGuarantee::TwoPhase, st: sink_st }),
            WriteMode::Upsert,
            Box::new(RecordingStage {
                seen_sources: Arc::new(Mutex::new(Vec::new())),
                masked_cols: Arc::clone(&masked_cols),
                stateful: true,
                fail_upgrade_once: Arc::new(AtomicBool::new(false)),
                base_epoch: 0,
            }),
        ).unwrap();
        drv.pause_table_for_async_ddl(&left_id).unwrap();
        let evolved = TableSpec::new(left_id.clone(), schema_id_val_ssn(), vec!["id".into()]);
        drv.complete_async_ddl(&left_id, evolved).unwrap();
        assert_eq!(*masked_cols.lock().unwrap(), vec!["ssn".to_string()]);
    }
}

// =========================================================================
// P1 #6: Offline recover_quarantined_table rejects transform.join_route upfront
// =========================================================================

struct PanicIfCalledHost;

impl JobConnectorHost for PanicIfCalledHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        panic!("recover_quarantined_table must reject join_route before opening source");
    }
    fn open_cdc_stream(&mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        panic!("recover_quarantined_table must reject join_route before opening cdc");
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        panic!("recover_quarantined_table must reject join_route before opening sink");
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        panic!("recover_quarantined_table must reject join_route before building transform");
    }
}

#[test]
fn r3_p1_6_offline_recover_rejects_join_route_upfront() {
    let dir = ScopedTempDir::new("r3_p1_6_recover_join");
    let yaml = format!(
        "version: 1\nname: r3_join_recover\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: dr_slot\n  publication: dr_pub\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         transform:\n  sql: \"SELECT l.id, r.val FROM customers l JOIN orders r ON l.id = r.id\"\n  join_route:\n    tables: [\"public.customers\", \"public.orders\"]\n    target_table: public.joined_out\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.join("out").to_string_lossy().replace('\\', "/"),
        dir.join("ckpt").to_string_lossy().replace('\\', "/"),
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let mut host = PanicIfCalledHost;
    let err = recover_quarantined_table(&spec, &mut host, "public.orders", false, &JobControlSignals::new(None)).unwrap_err();
    assert!(matches!(err, ConnectorError::PreflightRejected(_)), "expected PreflightRejected, got {err}");
}

// =========================================================================
// P1 #7: Non-2PC routed join fence owner prevents sibling theft & scopes quarantine removal
// =========================================================================

struct FailSave2CheckpointStore {
    inner: FsSyncCheckpointStore,
    fail_when_fence_cleared: Arc<AtomicBool>,
}

impl SyncCheckpointStore for FailSave2CheckpointStore {
    fn load(&self) -> Result<Option<PersistedSyncCheckpoint>, ConnectorError> {
        self.inner.load()
    }
    fn save(&mut self, ckpt: &PersistedSyncCheckpoint) -> Result<(), ConnectorError> {
        if self.fail_when_fence_cleared.load(Ordering::SeqCst)
            && ckpt.committed_epoch > 0
            && ckpt.state.inflight_epoch_fences.is_empty()
        {
            self.fail_when_fence_cleared.store(false, Ordering::SeqCst);
            return Err(ConnectorError::Transport("injected crash before save2".into()));
        }
        self.inner.save(ckpt)
    }
}

fn assert_routed_non2pc_fence_owner_isolation(table_parallelism: usize) {
    let dir = ScopedTempDir::new("r3_p1_7_fence_owner");
    let customers = TableId::new("public", "customers"); // sorts BEFORE orders!
    let orders = TableId::new("public", "orders");
    let sink_id = TableId::new("public", "joined_out");
    let sink_key = sink_id.canonical_key();
    let cust_spec = TableSpec::new(customers.clone(), schema_id_val(), vec!["id".into()]);
    let ord_spec = TableSpec::new(orders.clone(), schema_id_val(), vec!["id".into()]);
    let sink_spec = TableSpec::new(sink_id.clone(), schema_id_val(), vec!["id".into()]);
    let sink_st = Arc::new(Mutex::new(JoinSinkState::default()));

    // Phase 1: Real `orders` commit crashes right AFTER `sink.commit_epoch` (epoch 1, cur 150)
    // and BEFORE `save2`, persisting `inflight_epoch_fences["joined_out"]` owned by `orders`!
    {
        let store = FailSave2CheckpointStore {
            inner: FsSyncCheckpointStore::new(dir.path()).unwrap(),
            fail_when_fence_cleared: Arc::new(AtomicBool::new(true)),
        };
        let mut drv0 = MultiTableVoqDriver::new(
            21, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), store,
        )
        .unwrap()
        .with_bubble_transient_disconnects(true);
        drv0.register_routed_join_tables(
            cust_spec.clone(),
            ord_spec.clone(),
            Box::new(JoinSink { tid: sink_id.clone(), spec: sink_spec.clone(), guarantee: CommitGuarantee::IdempotentReplay, st: Arc::clone(&sink_st) }),
            WriteMode::Upsert,
            Box::new(RecordingStage {
                seen_sources: Arc::new(Mutex::new(Vec::new())),
                masked_cols: Arc::new(Mutex::new(Vec::new())),
                stateful: true,
                fail_upgrade_once: Arc::new(AtomicBool::new(false)),
                base_epoch: 0,
            }),
        ).unwrap();
        let mut cdc0 = VecCdcStream {
            events: VecDeque::from([CdcEvent::Data {
                xid: None,
                table: orders.clone(),
                cursor: OpaqueCursor::from_u64(150),
                batch: ChangelogBatch::from_deltaring(make_val_batch(&[20], &["ord_row"])),
            }]),
        };
        let err = drv0.step_cdc_round(&mut cdc0, 8).unwrap_err();
        assert!(err.to_string().contains("save2"));
    }

    let persisted = FsSyncCheckpointStore::new(dir.path()).unwrap().load().unwrap().unwrap();
    let ord = persisted.state.table_ordinals[&sink_key];
    let orders_e1_label = deltaring_connector::deterministic_txn_label(21, ord, 1);
    assert_eq!(persisted.inflight_fence_owner(&sink_id), Some(&orders), "fence owner must persist in sync_manifest.json");
    assert_eq!(sink_st.lock().unwrap().committed_labels, vec![orders_e1_label.clone()]);

    // Phase 2: Restart! Test both serial (1) and parallel (2) drivers.
    let mut drv = MultiTableVoqDriver::new(
        21, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()),
        FsSyncCheckpointStore::new(dir.path()).unwrap(),
    )
    .unwrap()
    .with_table_parallelism(table_parallelism);
    drv.register_routed_join_tables(
        cust_spec,
        ord_spec,
        Box::new(JoinSink { tid: sink_id.clone(), spec: sink_spec, guarantee: CommitGuarantee::IdempotentReplay, st: Arc::clone(&sink_st) }),
        WriteMode::Upsert,
        Box::new(RecordingStage {
            seen_sources: Arc::new(Mutex::new(Vec::new())),
            masked_cols: Arc::new(Mutex::new(Vec::new())),
            stateful: true,
            fail_upgrade_once: Arc::new(AtomicBool::new(false)),
            base_epoch: 0,
        }),
    ).unwrap();

    // Round 1: ONLY sibling `customers` receives events while `orders` still owns the fence!
    let mut cdc1 = VecCdcStream {
        events: VecDeque::from([CdcEvent::Data {
            xid: None,
            table: customers.clone(),
            cursor: OpaqueCursor::from_u64(120),
            batch: ChangelogBatch::from_deltaring(make_val_batch(&[10], &["cust_row"])),
        }]),
    };
    let rep1 = drv.step_cdc_round(&mut cdc1, 8).unwrap();
    assert_eq!(rep1.table_epochs_committed, 0, "sibling customers MUST defer while orders owns fence");
    assert_eq!(drv.checkpoint().inflight_fence_owner(&sink_id), Some(&orders));
    assert_eq!(sink_st.lock().unwrap().committed_labels.len(), 1);

    // Round 2: `orders` replays its exact fenced event (cur 150) -> clears fence using EXACT SAME
    // `orders_e1_label` (deduped by sink!), then immediately unblocks deferred `customers` at epoch 2!
    let mut cdc2 = VecCdcStream {
        events: VecDeque::from([CdcEvent::Data {
            xid: None,
            table: orders.clone(),
            cursor: OpaqueCursor::from_u64(150),
            batch: ChangelogBatch::from_deltaring(make_val_batch(&[20], &["ord_row"])),
        }]),
    };
    let rep2 = drv.step_cdc_round(&mut cdc2, 8).unwrap();
    assert_eq!(rep2.table_epochs_committed, 2, "orders must replay epoch 1 then unblock customers at epoch 2");
    assert!(drv.checkpoint().state.inflight_epoch_fences.is_empty());
    assert!(drv.checkpoint().state.inflight_fence_owners.is_empty());
    let g = sink_st.lock().unwrap();
    assert_eq!(g.committed_labels[1], orders_e1_label, "orders replay must reuse exact epoch 1 label");
    assert_eq!(
        g.committed_rows,
        vec![(20, "ord_row".into()), (10, "cust_row".into())],
        "orders replay was deduped (no duplicate row); customers committed once"
    );
}

#[test]
fn r3_p1_7a_routed_join_non2pc_fence_owner_prevents_sibling_theft_serial_and_parallel() {
    assert_routed_non2pc_fence_owner_isolation(1);
    assert_routed_non2pc_fence_owner_isolation(2);
}

#[test]
fn r3_p1_7b_routed_join_persist_quarantine_scoped_to_fence_owner() {
    let customers = TableId::new("public", "customers");
    let orders = TableId::new("public", "orders");
    let sink_id = TableId::new("public", "joined_out");
    let sink_key = sink_id.canonical_key();

    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let mut init = PersistedSyncCheckpoint { pipeline_id: 22, committed_epoch: 0, ..Default::default() };
    let ord = init.allocate_table_ordinal(&sink_key);
    init.state.inflight_epoch_fences.insert(
        sink_key.clone(),
        InFlightEpochFence {
            table: sink_id.clone(),
            epoch_id: 1,
            txn_label: deltaring_connector::deterministic_txn_label(22, ord, 1),
            attempt: 0,
            payload_hash: 0x5678,
            upper_cursor: Some(OpaqueCursor::from_u64(150)),
            split_desc: None,
            split_descs: Vec::new(),
            split_cursor: None,
        },
    );
    init.state.inflight_fence_owners.insert(sink_key.clone(), orders.clone());
    ckpt_store.save(&init).unwrap();

    let mut declared = BTreeMap::new();
    declared.insert("public.customers".into(), vec!["id".into(), "val".into()]);
    declared.insert("public.orders".into(), vec!["id".into(), "val".into()]);
    let sink_st = Arc::new(Mutex::new(JoinSinkState::default()));
    let mut drv = MultiTableVoqDriver::new(
        22, SourceCapabilities::default(), VoqConfig::default(), Arc::new(MemStateStore::new()), ckpt_store,
    )
    .unwrap()
    .with_new_column_guard(NewColumnGuardConfig { policy: NewColumnPolicy::PauseTable, declared_columns: declared });
    drv.register_routed_join_tables(
        TableSpec::new(customers.clone(), schema_id_val(), vec!["id".into()]),
        TableSpec::new(orders.clone(), schema_id_val(), vec!["id".into()]),
        Box::new(JoinSink {
            tid: sink_id.clone(),
            spec: TableSpec::new(sink_id.clone(), schema_id_val(), vec!["id".into()]),
            guarantee: CommitGuarantee::IdempotentReplay,
            st: sink_st,
        }),
        WriteMode::Upsert,
        Box::new(RecordingStage {
            seen_sources: Arc::new(Mutex::new(Vec::new())),
            masked_cols: Arc::new(Mutex::new(Vec::new())),
            stateful: true,
            fail_upgrade_once: Arc::new(AtomicBool::new(false)),
            base_epoch: 0,
        }),
    ).unwrap();

    // Wait: customers is deferred while orders owns fence; use spill quarantine or explicit quarantine
    // on orders vs customers! First verify quarantining `orders` (owner) clears the fence:
    // Before that, trigger `orders` non-owner check by quarantining `customers` via SchemaChanged
    // only after checking direct owner protection: wait — since customers is deferred in flush,
    // test via VOQ spill overflow (max_table_mem_bytes = 1) or verify orders SchemaChanged clears fence!
    let mut cdc_ord = VecCdcStream {
        events: VecDeque::from([CdcEvent::SchemaChanged {
            xid: None,
            table: orders.clone(),
            new_spec: TableSpec::new(orders.clone(), schema_id_val_ssn(), vec!["id".into()]),
            cursor: OpaqueCursor::from_u64(150),
        }]),
    };
    let rep_ord = drv.step_cdc_round(&mut cdc_ord, 8).unwrap();
    assert_eq!(rep_ord.newly_quarantined, vec![orders.clone()]);
    assert!(drv.checkpoint().state.inflight_epoch_fences.is_empty(), "quarantining fence owner must clear its fence");
    assert!(drv.checkpoint().state.inflight_fence_owners.is_empty());

    // Now test the sibling-quarantine protection via spill quarantine (unpersisted spill quarantine calls persist_quarantine)!
    let mut ckpt_store2 = MemorySyncCheckpointStore::default();
    let mut init2 = PersistedSyncCheckpoint { pipeline_id: 23, committed_epoch: 0, ..Default::default() };
    let ord2 = init2.allocate_table_ordinal(&sink_key);
    init2.state.inflight_epoch_fences.insert(
        sink_key.clone(),
        InFlightEpochFence {
            table: sink_id.clone(),
            epoch_id: 1,
            txn_label: deltaring_connector::deterministic_txn_label(23, ord2, 1),
            attempt: 0,
            payload_hash: 0x9999,
            upper_cursor: Some(OpaqueCursor::from_u64(150)),
            split_desc: None,
            split_descs: Vec::new(),
            split_cursor: None,
        },
    );
    init2.state.inflight_fence_owners.insert(sink_key.clone(), orders.clone());
    ckpt_store2.save(&init2).unwrap();

    let mut drv2 = MultiTableVoqDriver::new(
        23,
        SourceCapabilities::default(),
        VoqConfig::default(),
        Arc::new(MemStateStore::new()),
        ckpt_store2,
    )
    .unwrap()
    .with_max_backfill_spill_bytes(1);
    drv2.register_routed_join_tables(
        TableSpec::new(customers.clone(), schema_id_val(), vec!["id".into()]),
        TableSpec::new(orders.clone(), schema_id_val(), vec!["id".into()]),
        Box::new(JoinSink {
            tid: sink_id.clone(),
            spec: TableSpec::new(sink_id.clone(), schema_id_val(), vec!["id".into()]),
            guarantee: CommitGuarantee::IdempotentReplay,
            st: Arc::new(Mutex::new(JoinSinkState::default())),
        }),
        WriteMode::Upsert,
        Box::new(RecordingStage {
            seen_sources: Arc::new(Mutex::new(Vec::new())),
            masked_cols: Arc::new(Mutex::new(Vec::new())),
            stateful: true,
            fail_upgrade_once: Arc::new(AtomicBool::new(false)),
            base_epoch: 0,
        }),
    ).unwrap();
    drv2.begin_table_backfill(&customers, OpaqueCursor::from_u64(100)).unwrap();
    let mut cdc_cust_spill = VecCdcStream {
        events: VecDeque::from([
            CdcEvent::Data {
                xid: None,
                table: customers.clone(),
                cursor: OpaqueCursor::from_u64(120),
                batch: ChangelogBatch::from_deltaring(make_val_batch(&[1, 2], &["a", "b"])),
            },
            CdcEvent::Data {
                xid: None,
                table: customers.clone(),
                cursor: OpaqueCursor::from_u64(121),
                batch: ChangelogBatch::from_deltaring(make_val_batch(&[3, 4], &["c", "d"])),
            },
        ]),
    };
    let rep_c = drv2.step_cdc_round(&mut cdc_cust_spill, 8).unwrap();
    assert_eq!(rep_c.newly_quarantined, vec![customers.clone()], "sibling customers must quarantine on spill overflow");
    assert!(
        drv2.checkpoint().inflight_fence_for(&sink_id).is_some(),
        "quarantining non-owner sibling customers MUST NOT clear orders's inflight fence!"
    );
    assert_eq!(drv2.checkpoint().inflight_fence_owner(&sink_id), Some(&orders));
}

// =========================================================================
// P1 #8a: Sidecar ack_cursor must NOT advance across open txns when committed_cdc_cursor is None
// =========================================================================

struct ScriptedSidecarTransport {
    spawn_idx: usize,
    seen_after_cursors: Arc<Mutex<Vec<Option<OpaqueCursor>>>>,
    pending_resp: VecDeque<Result<Option<SidecarFrame>, SidecarError>>,
}

impl SidecarTransport for ScriptedSidecarTransport {
    fn write_frame(&mut self, frame: &SidecarFrame) -> Result<(), SidecarError> {
        if let SidecarFrame::Control(bytes) = frame {
            if let Ok(req) = serde_json::from_slice::<SidecarControlReq>(bytes) {
                match req {
                    SidecarControlReq::NextCdcEvent { after_cursor } => {
                        self.seen_after_cursors.lock().unwrap().push(after_cursor);
                        if self.spawn_idx == 0 {
                            let step = self.seen_after_cursors.lock().unwrap().len();
                            match step {
                                1 => {
                                    let r = SidecarControlResp::Cdc(SidecarCdcWire::Begin {
                                        xid: 7, cursor: OpaqueCursor::from_u64(100), ts_ms: 1,
                                    });
                                    self.pending_resp.push_back(Ok(Some(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()))));
                                }
                                2 => {
                                    let r = SidecarControlResp::Cdc(SidecarCdcWire::Data {
                                        xid: Some(7), table: TableId::new("public", "t"),
                                        cursor: OpaqueCursor::from_u64(105), row_kinds: None, changed_cols_mask: None,
                                    });
                                    self.pending_resp.push_back(Ok(Some(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()))));
                                    self.pending_resp.push_back(Ok(Some(SidecarFrame::Batch(make_val_batch(&[1], &["x"])))));
                                }
                                _ => {
                                    self.pending_resp.push_back(Ok(None)); // crash (UnexpectedEof)!
                                }
                            }
                        } else {
                            let r = SidecarControlResp::Cdc(SidecarCdcWire::None);
                            self.pending_resp.push_back(Ok(Some(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()))));
                        }
                    }
                    SidecarControlReq::AckCursor { .. } => {
                        let r = SidecarControlResp::Unit;
                        self.pending_resp.push_back(Ok(Some(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()))));
                    }
                    _ => {
                        let r = SidecarControlResp::Unit;
                        self.pending_resp.push_back(Ok(Some(SidecarFrame::Control(serde_json::to_vec(&r).unwrap()))));
                    }
                }
            }
        }
        Ok(())
    }
    fn flush(&mut self) -> Result<(), SidecarError> { Ok(()) }
    fn read_frame(&mut self) -> Result<Option<SidecarFrame>, SidecarError> {
        self.pending_resp.pop_front().unwrap_or(Ok(None))
    }
    fn terminate(&mut self) {}
}

#[test]
fn r3_p1_8a_sidecar_ack_cursor_does_not_advance_across_open_txn_when_none() {
    let seen_cursors = Arc::new(Mutex::new(Vec::new()));
    let spawns = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&seen_cursors);
    let sp = Arc::clone(&spawns);
    let mut bridge = IpcSidecarBridge::new(
        Box::new(move || {
            let idx = sp.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(ScriptedSidecarTransport {
                spawn_idx: idx,
                seen_after_cursors: Arc::clone(&sc),
                pending_resp: VecDeque::new(),
            }))
        }),
        "mock_sidecar",
        TableId::new("public", "t"),
        SourceCapabilities::default(),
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
        },
    );

    // 1. Fresh bridge (`committed_cdc_cursor == None`) receives Begin(xid=7) + Data(xid=7, cur=105).
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Begin { xid: 7, .. })));
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Data { xid: Some(7), .. })));

    // 2. Call ack_cursor(105) while xid=7 is STILL OPEN and committed_cdc_cursor is None!
    bridge.ack_cursor(&OpaqueCursor::from_u64(105)).unwrap();

    // 3. Crash sidecar -> synthetic Abort(7) -> respawned NextCdcEvent MUST pass after_cursor=None (NOT Some(105))!
    assert!(matches!(bridge.next_event().unwrap(), Some(CdcEvent::Abort { xid: 7 })));
    assert!(bridge.next_event().unwrap().is_none());

    let log = seen_cursors.lock().unwrap();
    assert_eq!(log.last().unwrap(), &None, "ack_cursor must NOT advance committed_cdc_cursor across open txn when None");
}

// =========================================================================
// P1 #9: Stale table_numeric_checksums cleared when repair empties table or invalidates fingerprints
// =========================================================================

#[test]
fn r3_p1_9a_reconcile_repair_emptying_table_clears_stale_numeric_checksums() {
    let dir = ScopedTempDir::new("r3_p1_9a_empty_repair");
    let ckpt_dir = dir.join("ckpt");
    fs::create_dir_all(ckpt_dir.join("fingerprints")).unwrap();

    let tbl = TableId::new("public", "balances");
    let spec_t = TableSpec::new(tbl.clone(), schema_id_amt(), vec!["id".into()]);
    let vnodes = 16u32;

    // Seed epoch 1 with 2 rows + non-zero table_numeric_checksums + aligned t1.bin.
    let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 31, committed_epoch: 1, ..Default::default() };
    let ord = ckpt.allocate_table_ordinal(&tbl.canonical_key());
    ckpt.table_epochs.insert(tbl.canonical_key(), 1);
    let mut fp_sess = TableFingerprintSession::open_or_init(
        &ckpt_dir, ord, 0, &spec_t, vnodes, None, vec!["amount".into()],
    ).unwrap();
    let b1 = make_amt_batch(&[(1, 100), (2, 200)]);
    let mut sums = BTreeMap::new();
    fp_sess.stage_epoch_upsert_delete(1, &[&b1.payload], &[], &[&b1], &mut sums).unwrap();
    fp_sess.publish_staged().unwrap();
    assert_eq!(sums.get("amount"), Some(&300_000_000));
    ckpt.table_numeric_checksums.insert(tbl.canonical_key(), sums);
    ckpt_store.save(&ckpt).unwrap();

    // Now source is EMPTY (all rows deleted), while sink still has the 2 rogue rows!
    let src_rows = Arc::new(Mutex::new(BTreeMap::new()));
    let dst_rows = Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)])));
    let yaml = format!(
        "version: 1\nname: r3_empty_repair\npipeline_id: 31\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: false\n  vnode_buckets: {vnodes}\n  checksum_columns: [\"amount\"]\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.join("in").to_string_lossy().replace('\\', "/"),
        dir.join("out").to_string_lossy().replace('\\', "/"),
        ckpt_dir.to_string_lossy().replace('\\', "/"),
    );
    let job_spec = parse_job_yaml_expanded(&yaml).unwrap();
    let mut host = AmtHost {
        spec: spec_t,
        src_rows: Arc::clone(&src_rows),
        dst_rows: Arc::clone(&dst_rows),
        drop_deletes: false,
    };

    let rep = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    ).unwrap();
    assert!(rep.all_matched);
    assert!(dst_rows.lock().unwrap().is_empty());

    // Manifest MUST have removed stale table_numeric_checksums for the emptied table!
    let post_ckpt = ckpt_store.load().unwrap().unwrap();
    assert!(
        !post_ckpt.table_numeric_checksums.contains_key(&tbl.canonical_key()),
        "stale table_numeric_checksums must be removed when repair empties a table"
    );

    // Subsequent --mode checkpoint MUST report all_matched=true with ZERO false checksum drift!
    let ckpt_rep = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Checkpoint, repair: false, ..Default::default() },
    ).unwrap();
    assert!(ckpt_rep.all_matched, "follow-up checkpoint reconcile must report zero drift on emptied table");
    assert_eq!(ckpt_rep.tables[0].mode_used, "checkpoint");
}

#[test]
fn r3_p1_9b_reconcile_repair_invalidation_clears_stale_numeric_checksums() {
    let dir = ScopedTempDir::new("r3_p1_9b_inv_repair");
    let ckpt_dir = dir.join("ckpt");
    fs::create_dir_all(ckpt_dir.join("fingerprints")).unwrap();

    let tbl = TableId::new("public", "balances");
    let spec_t = TableSpec::new(tbl.clone(), schema_id_amt(), vec!["id".into()]);
    let vnodes = 16u32;

    let mut ckpt_store = FsSyncCheckpointStore::new(&ckpt_dir).unwrap();
    let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 32, committed_epoch: 1, ..Default::default() };
    let ord = ckpt.allocate_table_ordinal(&tbl.canonical_key());
    ckpt.table_epochs.insert(tbl.canonical_key(), 1);
    fs::write(fingerprint_file_path(&ckpt_dir, ord), encode_fingerprint_file(1, &[0u64; 16]).unwrap()).unwrap();
    ckpt.table_numeric_checksums.insert(tbl.canonical_key(), BTreeMap::from([("amount".into(), 999_000_000)]));
    ckpt_store.save(&ckpt).unwrap();

    let yaml = format!(
        "version: 1\nname: r3_inv_repair\npipeline_id: 32\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         sink:\n  kind: files\n  format: parquet\n  path: \"{}\"\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: false\n  vnode_buckets: {vnodes}\n  checksum_columns: [\"amount\"]\n\
         state:\n  checkpoint_dir: \"{}\"\n",
        dir.join("in").to_string_lossy().replace('\\', "/"),
        dir.join("out").to_string_lossy().replace('\\', "/"),
        ckpt_dir.to_string_lossy().replace('\\', "/"),
    );
    let job_spec = parse_job_yaml_expanded(&yaml).unwrap();

    // Case 1: Partial repair (sink drops deletes so post_drifted remains non-empty) invalidates fingerprints
    //         AND must clear stale table_numeric_checksums!
    let mut host_partial = AmtHost {
        spec: spec_t.clone(),
        src_rows: Arc::new(Mutex::new(BTreeMap::from([(1, 100)]))),
        dst_rows: Arc::new(Mutex::new(BTreeMap::from([(1, 100), (2, 200)]))),
        drop_deletes: true,
    };
    let rep_p = run_job_reconcile(
        &job_spec,
        &mut host_partial,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    ).unwrap();
    assert!(!rep_p.all_matched);
    assert!(!fingerprint_file_path(&ckpt_dir, ord).exists());
    assert!(
        !ckpt_store.load().unwrap().unwrap().table_numeric_checksums.contains_key(&tbl.canonical_key()),
        "partial repair invalidation must clear stale table_numeric_checksums"
    );

    // Case 2: Mismatched vnode_buckets clears fingerprint files in sync_repaired_table_fingerprints
    //         AND must clear stale table_numeric_checksums!
    let mut ck2 = ckpt_store.load().unwrap().unwrap();
    ck2.table_numeric_checksums.insert(tbl.canonical_key(), BTreeMap::from([("amount".into(), 888_000_000)]));
    ckpt_store.save(&ck2).unwrap();
    let mut host_mismatch = AmtHost {
        spec: spec_t,
        src_rows: Arc::new(Mutex::new(BTreeMap::from([(1, 100)]))),
        dst_rows: Arc::new(Mutex::new(BTreeMap::from([(1, 999)]))),
        drop_deletes: false,
    };
    let rep_m = run_job_reconcile(
        &job_spec,
        &mut host_mismatch,
        &ReconcileOptions { mode: ReconcileMode::Live, vnode_buckets: Some(8), repair: true, ..Default::default() },
    ).unwrap();
    assert!(rep_m.all_matched);
    assert!(!fingerprint_file_path(&ckpt_dir, ord).exists());
    assert!(
        !ckpt_store.load().unwrap().unwrap().table_numeric_checksums.contains_key(&tbl.canonical_key()),
        "vnode-mismatch fingerprint clear must also clear stale table_numeric_checksums"
    );
}
