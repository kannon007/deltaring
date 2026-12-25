//! Cross-Crate Capability Negotiation & Anti-Tailoring Integration Suite.
//!
//! Verifies:
//! 1. `ClickHouseSink::prefers_standard_arrow_wire() == true`, `align_sink_table_schema` standard
//!    `Utf8`/`Binary` wire alignment without double-cast, and `batch_needs_clickhouse_view_cast == false`.
//! 2. Composite PK `(tenant_id, order_id)` + wide 30%-NULL + dirty rows preserving exact 5-term
//!    Iron Ledger conservation and bit-identical `VNodeFingerprintTracker` output across
//!    `Utf8`/`Binary` vs `Utf8View`/`BinaryView`.
//! 3. `lowering_compact` deterministic fast path parity for standard `Utf8` & `Binary` single PKs.

#![forbid(unsafe_code)]

use std::sync::Arc;

use arrow_array::{
    BinaryArray, BinaryViewArray, Float64Array, Int64Array, RecordBatch, StringArray,
    StringViewArray,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::runner::{
    align_batch_to_sink_spec_with_meta, align_sink_table_schema, commit_changelog_epoch,
    run_table_snapshot_sync_with_options, MemorySyncCheckpointStore, SnapshotRunOptions,
    SyncRunnerConfig,
};
use deltaring_connector::{
    lower_epoch_batches_with_kinds, ChangelogBatch, CommitGuarantee, ConnectorError,
    FingerprintMode, NamespaceFilter, PreparedToken, ReadMode, RowKind, SinkCapabilities,
    SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncPhase, TableId, TableSchemaPlan, TableSpec,
    TableSyncProgress, TransactionalTableSink, VNodeFingerprintTracker, WriteMode,
};
use deltaring_connectors::clickhouse::stream_ingest::batch_needs_clickhouse_view_cast;
use deltaring_connectors::clickhouse::{
    ClickHouseClientConfig, ClickHouseEngine, ClickHouseHttpClient, ClickHouseSink,
};
use deltaring_connectors::lakehouse::{
    compact_iceberg_table, IcebergCompactionConfig, LocalFsBackend, SyncIcebergV2Committer,
    SyncIcebergV2Source, SyncObjectBackend,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;

struct StandardWireMockSink {
    tid: TableId,
    spec: TableSpec,
    prefer_std: bool,
    seen_batches: Vec<RecordBatch>,
    staged_rows: u64,
}

impl SinkSchemaAdmin for StandardWireMockSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
            accepts_ordered_op_stream: true,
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
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for StandardWireMockSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged_rows = 0;
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let rb = match op {
            SinkWriteOp::OrderedChangelog(cb) => cb.batch.payload.clone(),
            SinkWriteOp::Upsert { batch, .. }
            | SinkWriteOp::Append(batch)
            | SinkWriteOp::DeleteByKey(batch)
            | SinkWriteOp::DeleteExactRows(batch)
            | SinkWriteOp::OverwritePartition { batch, .. } => batch.clone(),
        };
        let n = rb.num_rows() as u64;
        self.staged_rows += n;
        self.seen_batches.push(rb);
        Ok(n)
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let ep = u64::from_le_bytes(token.0[..8].try_into().unwrap());
        Ok(SinkReceipt {
            sink_kind: "std_wire_mock",
            epoch_or_version: ep,
            physical_rows_written: self.staged_rows,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged_rows = 0;
        Ok(())
    }
    fn prefers_standard_arrow_wire(&self) -> bool { self.prefer_std }
}

struct CompositeWideSource {
    spec: TableSpec,
    prefer_std_wire: bool,
    emitted: bool,
}

impl SourceMetadata for CompositeWideSource {
    fn capabilities(&self) -> SourceCapabilities {
        SourceCapabilities { supports_cdc: false, supports_exported_snapshot: true, ..Default::default() }
    }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for CompositeWideSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cursor.is_some() || self.emitted { return Ok(None); }
        self.emitted = true;
        Ok(Some((SplitDesc { split_id: 1, payload: b"s1".to_vec() }, SplitCursor(b"done".to_vec()))))
    }
}

impl SplitReader for CompositeWideSource {
    fn set_prefer_standard_arrow_wire(&mut self, prefer: bool) { self.prefer_std_wire = prefer; }

    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        // 100 rows: composite PK (tenant_id, order_id), ~30% nullable cols, 4 dirty rows (2 NaN + 2 NULL NOT-NULL).
        let n = 100usize;
        let tenants: Vec<String> = (0..n).map(|i| format!("tenant_{}", i % 7)).collect();
        let orders: Vec<i64> = (0..n).map(|i| 10_000 + i as i64).collect();
        let notes: Vec<Option<String>> = (0..n).map(|i| (i % 3 != 0).then(|| format!("note_{i}_payload_abcdef"))).collect();
        let payloads: Vec<Option<Vec<u8>>> = (0..n).map(|i| (i % 3 != 1).then(|| format!("bin_{i}").into_bytes())).collect();
        let scores: Vec<Option<f64>> = (0..n).map(|i| {
            if i == 10 || i == 20 { Some(f64::NAN) }
            else if i == 30 || i == 40 { None } // violates NOT NULL score
            else { Some((i as f64) * 1.25) }
        }).collect();

        let (schema, cols): (Arc<Schema>, Vec<arrow_array::ArrayRef>) = if self.prefer_std_wire {
            (
                Arc::new(Schema::new(vec![
                    Field::new("tenant_id", DataType::Utf8, false),
                    Field::new("order_id", DataType::Int64, false),
                    Field::new("note", DataType::Utf8, true),
                    Field::new("raw_bin", DataType::Binary, true),
                    Field::new("score", DataType::Float64, true),
                ])),
                vec![
                    Arc::new(StringArray::from(tenants)),
                    Arc::new(Int64Array::from(orders)),
                    Arc::new(StringArray::from(notes)),
                    Arc::new(BinaryArray::from_opt_vec(payloads.iter().map(|o| o.as_deref()).collect())),
                    Arc::new(Float64Array::from(scores)),
                ],
            )
        } else {
            (
                Arc::new(Schema::new(vec![
                    Field::new("tenant_id", DataType::Utf8View, false),
                    Field::new("order_id", DataType::Int64, false),
                    Field::new("note", DataType::Utf8View, true),
                    Field::new("raw_bin", DataType::BinaryView, true),
                    Field::new("score", DataType::Float64, true),
                ])),
                vec![
                    Arc::new(StringViewArray::from(tenants)),
                    Arc::new(Int64Array::from(orders)),
                    Arc::new(StringViewArray::from(notes)),
                    Arc::new(BinaryViewArray::from_iter(payloads.iter().map(|o| o.as_deref()))),
                    Arc::new(Float64Array::from(scores)),
                ],
            )
        };
        let rb = RecordBatch::try_new(schema, cols)?;
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 1_000, 1, n as u32);
        let qb = DeltaBatch::try_new_preserving_schema(env, rb, None, None)?;
        Ok(Box::new(std::iter::once(Ok(qb))))
    }
}

#[test]
fn clickhouse_sink_advertises_standard_arrow_wire_and_aligns_without_view_recast() {
    let ch_cfg = ClickHouseClientConfig::new(vec!["http://127.0.0.1:8123".into()], "analytics");
    let ch_cli = ClickHouseHttpClient::new(ch_cfg).expect("ch client");
    let ch_sink = ClickHouseSink::new(
        ch_cli,
        TableId::new("analytics", "wide_orders"),
        vec!["tenant_id".into(), "order_id".into()],
        ClickHouseEngine::ReplacingMergeTree {
            version_column: "_version".into(),
            is_deleted_column: "_is_deleted".into(),
        },
    );
    assert!(ch_sink.prefers_standard_arrow_wire(), "ClickHouseSink must advertise standard Arrow wire");

    // Verify end-to-end zero-cast wire negotiation + composite PK + 30% NULL + dirty rows + 5-term Iron Ledger!
    let tid = TableId::new("analytics", "wide_orders");
    let view_schema = Arc::new(Schema::new(vec![
        Field::new("tenant_id", DataType::Utf8View, false),
        Field::new("order_id", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, true),
        Field::new("raw_bin", DataType::BinaryView, true),
        Field::new("score", DataType::Float64, false),
    ]));
    let spec = TableSpec::new(tid.clone(), view_schema, vec!["tenant_id".into(), "order_id".into()]);
    let mut source = CompositeWideSource { spec: spec.clone(), prefer_std_wire: false, emitted: false };
    let mut sink = StandardWireMockSink { tid: tid.clone(), spec: spec.clone(), prefer_std: true, seen_batches: Vec::new(), staged_rows: 0 };

    // Verify align_sink_table_schema normalizes Utf8View/BinaryView -> Utf8/Binary for standard-wire sinks
    let cfg = SyncRunnerConfig {
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };
    let (aligned_spec, _) = align_sink_table_schema(source.capabilities(), &spec, &mut sink, &cfg).expect("align");
    assert_eq!(aligned_spec.schema.field(0).data_type(), &DataType::Utf8);
    assert_eq!(aligned_spec.schema.field(2).data_type(), &DataType::Utf8);
    assert_eq!(aligned_spec.schema.field(3).data_type(), &DataType::Binary);

    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let (report, interrupted) = run_table_snapshot_sync_with_options(
        &mut source,
        &tid,
        &mut sink,
        &mut ckpt_store,
        None,
        &cfg,
        SnapshotRunOptions::default(),
    )
    .expect("snapshot sync");
    assert!(!interrupted);
    assert!(source.prefer_std_wire, "runner must negotiate standard Arrow wire with source");
    assert_eq!(sink.seen_batches.len(), 1);
    let delivered = &sink.seen_batches[0];
    assert!(
        !batch_needs_clickhouse_view_cast(delivered),
        "delivered batch must require ZERO ClickHouse Utf8View/BinaryView cast"
    );
    // 100 source rows: 2 NaN + 2 NULL on NOT-NULL `score` = 4 DLQ, 96 committed!
    assert_eq!(report.iron_ledger.source_rows, 100);
    assert_eq!(report.iron_ledger.aux_dlq_rows, 4);
    assert_eq!(report.iron_ledger.sink_committed_rows, 96);
    assert_eq!(
        report.iron_ledger.source_rows + report.iron_ledger.synthesized_rows,
        report.iron_ledger.sink_committed_rows + report.iron_ledger.filtered_rows + report.iron_ledger.aux_dlq_rows,
        "5-term Iron Ledger must balance exactly"
    );

    // Verify bit-identical fingerprint parity between Utf8/Binary batch and Utf8View/BinaryView batch!
    let pks = vec!["tenant_id".to_string(), "order_id".to_string()];
    let mut fp_std = VNodeFingerprintTracker::new(&aligned_spec.schema, &pks, 64, FingerprintMode::StatelessFullImage).expect("fp std new");
    let mut fp_view = VNodeFingerprintTracker::new(&spec.schema, &pks, 64, FingerprintMode::StatelessFullImage).expect("fp view new");
    let clean_std = {
        let mut s2 = CompositeWideSource { spec: spec.clone(), prefer_std_wire: true, emitted: false };
        let qb = s2.read_split(&spec, &SplitDesc { split_id: 1, payload: vec![] }).unwrap().next().unwrap().unwrap();
        align_batch_to_sink_spec_with_meta(&qb, &aligned_spec, None, true).unwrap().0
    };
    let clean_view = {
        let mut s2 = CompositeWideSource { spec: spec.clone(), prefer_std_wire: false, emitted: false };
        let qb = s2.read_split(&spec, &SplitDesc { split_id: 1, payload: vec![] }).unwrap().next().unwrap().unwrap();
        align_batch_to_sink_spec_with_meta(&qb, &spec, None, true).unwrap().0
    };
    fp_std.observe_zset_batch(&clean_std).expect("fp std");
    fp_view.observe_zset_batch(&clean_view).expect("fp view");
    assert_eq!(fp_std.buckets(), fp_view.buckets(), "Utf8 and Utf8View must fingerprint bit-identically");
}

#[test]
fn lowering_compact_standard_utf8_and_binary_single_pks_match_view_fast_path() {
    let caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };
    let rb_std = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["b", "a", "b", "c"])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    ).unwrap();
    let rb_view = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringViewArray::from(vec!["b", "a", "b", "c"])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        ],
    ).unwrap();
    let weights = vec![1i32, 1, 1, -1];
    let kinds = vec![RowKind::Insert as u8, RowKind::Insert as u8, RowKind::UpdateAfter as u8, RowKind::Delete as u8];
    let mk_cb = |rb: RecordBatch| {
        let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 4);
        let qb = DeltaBatch::try_new_preserving_schema(env, rb, None, Some(ScalarBuffer::from(weights.clone()))).unwrap();
        ChangelogBatch { batch: qb, row_kinds: Some(ScalarBuffer::from(kinds.clone())), changed_cols_mask: None }
    };
    let cb_std = mk_cb(rb_std);
    let cb_view = mk_cb(rb_view);
    let out_std = lower_epoch_batches_with_kinds(
        &[(&cb_std.batch, Some(kinds.as_slice()))],
        &["k".into()],
        &WriteMode::Upsert,
        caps,
    ).expect("lower std");
    let out_view = lower_epoch_batches_with_kinds(
        &[(&cb_view.batch, Some(kinds.as_slice()))],
        &["k".into()],
        &WriteMode::Upsert,
        caps,
    ).expect("lower view");
    assert_eq!(out_std.ledger, out_view.ledger);
    let ups_std = out_std.upsert_batch.as_ref().unwrap();
    let ups_view = out_view.upsert_batch.as_ref().unwrap();
    assert_eq!(ups_std.num_rows(), 2);
    assert_eq!(ups_view.num_rows(), 2);
    let ks = ups_std.column(0).as_any().downcast_ref::<StringArray>().unwrap();
    let vs = ups_std.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!((ks.value(0), vs.value(0)), ("a", 20));
    assert_eq!((ks.value(1), vs.value(1)), ("b", 30));
    let del_std = out_std.delete_key_batch.as_ref().unwrap();
    assert_eq!(del_std.column(0).as_any().downcast_ref::<StringArray>().unwrap().value(0), "c");

    // Binary single PK
    let rb_bin = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("bk", DataType::Binary, false),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(BinaryArray::from_vec(vec![b"k2", b"k1"])),
            Arc::new(Int64Array::from(vec![2, 1])),
        ],
    ).unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, 2);
    let qb_bin = DeltaBatch::try_new_preserving_schema(env, rb_bin, None, None).unwrap();
    let out_bin = lower_epoch_batches_with_kinds(&[(&qb_bin, None)], &["bk".into()], &WriteMode::Upsert, caps).expect("lower bin");
    let ups_bin = out_bin.upsert_batch.as_ref().unwrap();
    assert_eq!(ups_bin.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(0), b"k1");
    assert_eq!(ups_bin.column(0).as_any().downcast_ref::<BinaryArray>().unwrap().value(1), b"k2");
}

#[test]
fn partial_column_upsert_on_standard_arrow_wire_sink_succeeds() {
    struct PartialStdSink {
        tid: TableId,
        spec: TableSpec,
        seen: Vec<RecordBatch>,
    }
    impl SinkSchemaAdmin for PartialStdSink {
        fn capabilities(&self) -> SinkCapabilities {
            SinkCapabilities {
                commit_guarantee: CommitGuarantee::TwoPhase,
                accepts_ordered_op_stream: false,
                supports_upsert: true,
                supports_delete_by_key: true,
                supports_exact_keyless_delete: false,
                supports_partial_column_update: true,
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
    impl TransactionalTableSink for PartialStdSink {
        fn table_id(&self) -> &TableId { &self.tid }
        fn capabilities(&self) -> SinkCapabilities { SinkSchemaAdmin::capabilities(self) }
        fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
        fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
            if let SinkWriteOp::Upsert { batch, .. } = op {
                self.seen.push(batch.clone());
                return Ok(batch.num_rows() as u64);
            }
            Ok(0)
        }
        fn prepare_epoch(&mut self, _: &str, ep: u64) -> Result<PreparedToken, ConnectorError> {
            Ok(PreparedToken(ep.to_le_bytes().to_vec()))
        }
        fn commit_epoch(&mut self, t: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
            Ok(SinkReceipt {
                sink_kind: "partial_std",
                epoch_or_version: u64::from_le_bytes(t.0[..8].try_into().unwrap()),
                physical_rows_written: self.seen.iter().map(|b| b.num_rows() as u64).sum(),
                skipped_duplicate: false,
            })
        }
        fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
        fn prefers_standard_arrow_wire(&self) -> bool { true }
    }

    let tid = TableId::new("public", "partial_std_tbl");
    let std_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, true),
        Field::new("raw", DataType::Binary, true),
    ]));
    let sink_spec = TableSpec::new(tid.clone(), Arc::clone(&std_schema), vec!["id".into()]);
    let mut sink = PartialStdSink { tid, spec: sink_spec.clone(), seen: Vec::new() };
    let rb = RecordBatch::try_new(
        std_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("alice"), Some("bob")])),
            Arc::new(BinaryArray::from_opt_vec(vec![None, None])),
        ],
    ).unwrap();
    let env = FrameEnvelope::new_data(1, 1, 0, 1, 100, 1, 2);
    let qb = DeltaBatch::try_new_preserving_schema(env, rb, None, None).unwrap();
    let cb = ChangelogBatch {
        batch: qb,
        row_kinds: None,
        changed_cols_mask: Some(vec![true, true, false]),
    };
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let mut ckpt = Default::default();
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    };
    let cfg = SyncRunnerConfig { write_mode: WriteMode::Upsert, ..Default::default() };
    let (_, dlqs) = commit_changelog_epoch(
        &[cb], &sink_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert, prog, &cfg,
    ).expect("partial-column upsert on standard Arrow sink must succeed");
    assert!(dlqs.is_empty());
    assert_eq!(sink.seen.len(), 1);
    assert_eq!(sink.seen[0].schema().field(1).data_type(), &DataType::Utf8);
    assert_eq!(sink.seen[0].schema().field(2).data_type(), &DataType::Binary);
}

#[test]
fn concurrent_iceberg_compaction_cas_conflict_never_deletes_winner_files() {
    let dir = ScopedTempDir::new("iceberg_concurrent_compact_p0");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]));
    let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&backend), "orders", Vec::new()).unwrap();
    for ep in 1..=4u64 {
        let base = (ep as i64 - 1) * 10;
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from((base..base + 10).collect::<Vec<_>>())),
                Arc::new(StringViewArray::from((base..base + 10).map(|i| format!("v_{i}")).collect::<Vec<_>>())),
            ],
        ).unwrap();
        committer.commit_append_batches(ep, 1_700_000_000_000 + (ep as i64) * 1000, &[rb]).unwrap();
    }

    // Two concurrent compactors starting at the exact same cur_v with max_cas_retries=0:
    // Winner commits v5; loser hits OptimisticLockConflict and rolls back its own uploaded files ONLY.
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let b = Arc::clone(&backend);
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let cfg = IcebergCompactionConfig {
                min_input_files: 2,
                max_cas_retries: 0,
                committed_at_ms: Some(1_700_000_010_000),
                ..Default::default()
            };
            bar.wait();
            compact_iceberg_table(&b, "orders", &cfg)
        }));
    }
    let r1 = handles.remove(0).join().unwrap();
    let r2 = handles.remove(0).join().unwrap();
    let oks = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
    assert!(oks >= 1, "at least one concurrent compactor must succeed: r1={r1:?}, r2={r2:?}");

    // Every committed file referenced by the winning snapshot MUST still exist and scan cleanly!
    let tid = TableId::new("iceberg", "orders");
    let mut src = SyncIcebergV2Source::open(Arc::clone(&backend), tid.clone()).expect("open after concurrent CAS conflict");
    let spec = src.table_spec(&tid).expect("table_spec after concurrent CAS conflict");
    let mut cur = None;
    let mut total_rows = 0usize;
    while let Some((split, next_cur)) = src.next_split(&spec, cur.as_ref(), 10_000).expect("next_split") {
        for b in src.read_split(&spec, &split).expect("read_split") {
            total_rows += b.expect("winner files must NOT be deleted by loser rollback").num_rows();
        }
        cur = Some(next_cur);
    }
    assert_eq!(total_rows, 40, "all 40 rows must remain intact after concurrent CAS conflict");
}
