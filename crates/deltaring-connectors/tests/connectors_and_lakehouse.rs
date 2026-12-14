//! Killer integration test suite for P4-M2 (T4.2):
//! Arrow IPC Sidecar, ADBC/Kafka Ports, Iceberg v2 (local & cloud CAS) & StarRocks 2PC.

use std::collections::HashMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date64Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMillisecondArray, TimestampNanosecondArray, UInt32Array,
    UInt64Array,
};
use arrow_buffer::{BooleanBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Encoding;
use parquet::file::metadata::ParquetMetaDataReader;
use deltaring_connectors::lakehouse::{encode_iceberg_decimal_unscaled, IcebergSortOrder};
use deltaring_connectors::{
    decode_manifest_file, decode_manifest_list, starrocks_txn_label, AdbcBatchIngress,
    AdbcPortConfig, AdbcPortError, BeginEpochOutcome, BeginTxnResponse, IcebergCommitRequest,
    KafkaPartitionCursor, KafkaPartitionIngestor, KafkaPortConfig, KafkaPortError, KafkaRecord,
    LakehouseError, LocalIcebergV2Committer, SidecarAck, SidecarError, SidecarFrame,
    SidecarFrameReader, SidecarFrameWriter, StarRocks2PcCommitter, StarRocksTransport,
    StarRocksTxnState, TableMetadataV2, PARQUET_FIELD_ID_KEY,
};
use deltaring_core::{
    assert_view_invariant, deterministic_hash64, frame_flags, CoreError, DlqEntry, DlqErrorCode,
    FrameEnvelope, FrameKind, DeltaBatch,
};
use deltaring_ring::{DeterministicRingRuntime, ParquetFloatEncoding};
use deltaring_state::ScopedTempDir;

#[test]
fn ipc_sidecar_full_roundtrip_and_corruption_guards() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("raw", DataType::BinaryView, true),
        Field::new("px", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringViewArray::from(vec![
                "AAPL_LONG_VIEW_BUFFER_0001",
                "MSFT_LONG_VIEW_BUFFER_0002",
                "NVDA",
            ])),
            Arc::new(arrow_array::BinaryViewArray::from(vec![
                Some(b"payload_alpha_long_bytes".as_slice()),
                None,
                Some(b"ok".as_slice()),
            ])),
            Arc::new(Float64Array::from(vec![185.5, 0.0, 912.25])),
        ],
    )
    .expect("batch");

    let mut env = FrameEnvelope::new_data(7, 42, 3, 11, 1_700_000_000_000, 2, 3);
    env.flags = frame_flags::BROADCAST_VNODE | frame_flags::PARTIAL_SLICE;
    let dlq_mask = BooleanBuffer::from(vec![false, true, false]);
    let z_weights = ScalarBuffer::from(vec![1i32, -1, 1]);
    let mut qb = DeltaBatch::try_new(env, batch, Some(dlq_mask), Some(z_weights)).expect("qb");
    qb.dlq_entries = vec![DlqEntry { row_offset: 1, code: DlqErrorCode::ParseError }];

    let mut ctrl_env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 7, 42, 0, 11, 1_700_000_000_500, 2);
    ctrl_env.flags = frame_flags::BROADCAST_VNODE;
    let ctrl = DeltaBatch::new_control(ctrl_env, Arc::clone(&schema));
    let ack = SidecarAck { epoch_id: 11, cursor_bytes: b"lsn=0/16B3748".to_vec() };

    let mut wire = Vec::new();
    {
        let mut w = SidecarFrameWriter::new(&mut wire);
        w.write_batch(&qb).expect("write data");
        w.write_batch(&ctrl).expect("write control");
        w.write_ack(&ack).expect("write ack");
        w.flush().expect("flush");
    }

    let mut r = SidecarFrameReader::new(Cursor::new(wire.as_slice()));
    let f1 = match r.read_frame().expect("f1").expect("some") {
        SidecarFrame::Batch(b) => b,
        other => panic!("expected batch, got {other:?}"),
    };
    assert_view_invariant(&f1.payload).expect("view invariant");
    assert_eq!(f1.envelope, qb.envelope);
    assert_eq!(f1.z_weights.as_ref().expect("z").as_ref(), &[1, -1, 1]);
    assert_eq!(f1.dlq_count(), 1);
    assert!(!f1.is_row_valid(1));
    assert_eq!(f1.dlq_entries, qb.dlq_entries);
    assert_eq!(f1.col_str_view("sym").expect("sym").value(0), "AAPL_LONG_VIEW_BUFFER_0001");

    let f2 = match r.read_frame().expect("f2").expect("some") {
        SidecarFrame::Batch(b) => b,
        other => panic!("expected control, got {other:?}"),
    };
    assert_eq!(f2.envelope, ctrl.envelope);
    assert_eq!(f2.num_rows(), 0);

    let f3 = match r.read_frame().expect("f3").expect("some") {
        SidecarFrame::Ack(a) => a,
        other => panic!("expected ack, got {other:?}"),
    };
    assert_eq!(f3, ack);
    assert!(r.read_frame().expect("eof").is_none());

    // Corrupted payload byte -> ChecksumMismatch
    let mut bad_csum = wire.clone();
    bad_csum[90] ^= 0xFF;
    let err = SidecarFrameReader::new(Cursor::new(bad_csum.as_slice()))
        .read_frame()
        .expect_err("must reject corrupted checksum");
    assert!(matches!(err, SidecarError::ChecksumMismatch { .. }));

    // Tight max_frame_bytes guard -> FrameTooLarge
    let err = SidecarFrameReader::with_max_frame_bytes(Cursor::new(wire.as_slice()), 64)
        .read_frame()
        .expect_err("must reject oversized frame");
    assert!(matches!(err, SidecarError::FrameTooLarge { .. }));

    // Cross-field tampering (flags_u8 mismatch with recomputed checksum) -> MalformedSection
    let mut single = Vec::new();
    SidecarFrameWriter::new(&mut single).write_batch(&qb).expect("single");
    let body_end = single.len() - 8;
    single[69] ^= frame_flags::PARTIAL_SLICE; // desync flags_u8 vs envelope.flags
    let recomputed = deterministic_hash64(&single[..body_end]);
    single[body_end..].copy_from_slice(&recomputed.to_le_bytes());
    let err = SidecarFrameReader::new(Cursor::new(single.as_slice()))
        .read_frame()
        .expect_err("must reject flags mismatch");
    assert!(matches!(err, SidecarError::MalformedSection(_)));
}

#[test]
fn adbc_port_normalizes_views_scatters_vnodes_isolates_null_pk_and_balances_ledger() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("tenant", DataType::Utf8, true),
        Field::new("blob", DataType::Binary, true),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])),
            Arc::new(StringArray::from(vec![Some("t1"), Some("t1"), None, Some("t2")])),
            Arc::new(BinaryArray::from(vec![
                Some(b"a".as_slice()),
                Some(b"b".as_slice()),
                Some(b"c".as_slice()),
                Some(b"d".as_slice()),
            ])),
        ],
    )
    .expect("b1");
    let empty = RecordBatch::new_empty(Arc::clone(&schema));

    // Multi-VNode path
    let mut ingress = AdbcBatchIngress::new(AdbcPortConfig {
        pipeline_id: 9,
        table_id: 100,
        schema_ver: 1,
        vnode_count: 16,
        pk_columns: vec!["id".into(), "tenant".into()],
    })
    .expect("ingress");

    let reader = RecordBatchIterator::new(vec![Ok(empty), Ok(b1.clone())], Arc::clone(&schema));
    let frames = ingress.ingest_reader(reader, 1, 5_000).expect("ingest");
    assert_eq!(ingress.ingested_rows(), 4);
    assert_eq!(ingress.dlq_rows(), 2);

    let mut total_rows = 0usize;
    let mut total_dlq = 0usize;
    let mut rt = DeterministicRingRuntime::new(None, vec![], None);
    for f in frames {
        assert_view_invariant(&f.payload).expect("view invariant");
        assert_eq!(f.dlq_entries.len(), f.dlq_count());
        total_rows += f.num_rows();
        total_dlq += f.dlq_count();
        rt.step_frame(f).expect("step data");
    }
    assert_eq!(total_rows, 4);
    assert_eq!(total_dlq, 2);

    let barrier = ingress.emit_epoch_barrier(Arc::clone(&schema), 1, 5_000);
    assert_eq!(barrier.envelope.flags, frame_flags::BROADCAST_VNODE);
    rt.step_frame(barrier).expect("step barrier");
    assert_eq!(rt.sealed_ledgers().len(), 1);
    let ledger = rt.sealed_ledgers()[0];
    assert!(ledger.is_balanced());
    assert_eq!(ledger.source_rows, 4);
    assert_eq!(ledger.sink_committed_rows, 2);
    assert_eq!(ledger.aux_dlq_rows, 2);

    // Single-VNode fast path must also attach dlq_entries!
    let mut single = AdbcBatchIngress::new(AdbcPortConfig {
        pipeline_id: 9,
        table_id: 100,
        schema_ver: 1,
        vnode_count: 1,
        pk_columns: vec!["id".into()],
    })
    .expect("single");
    let sf = single.ingest_batch(b1, 2, 6_000).expect("single ingest");
    assert_eq!(sf.len(), 1);
    assert_eq!(sf[0].dlq_count(), 1);
    assert_eq!(sf[0].dlq_entries, vec![DlqEntry { row_offset: 1, code: DlqErrorCode::ConstraintViolation }]);
}

#[test]
fn kafka_port_offset_zero_dedup_pipelined_epochs_null_key_dlq_and_crash_recovery() {
    let cfg = KafkaPortConfig {
        pipeline_id: 3,
        table_id: 77,
        schema_ver: 1,
        vnode_count: 8,
        require_non_null_key: true,
        initial_epoch_id: 1,
    };
    let mut ing = KafkaPartitionIngestor::new(cfg.clone(), KafkaPartitionCursor::default()).expect("ing");

    // Negative offset rejected atomically
    let neg_err = ing
        .ingest_records(&[KafkaRecord {
            topic: "orders".into(),
            partition: 0,
            offset: -1,
            timestamp_ms: 100,
            key: Some(b"k0".to_vec()),
            value: Some(b"v0".to_vec()),
        }])
        .expect_err("negative offset");
    assert!(matches!(neg_err, deltaring_connectors::KafkaPortError::InvalidOffset { .. }));

    // Epoch 1: offset == 0 accepted + NULL key routed to 1-bit DLQ
    let e1_recs = vec![
        KafkaRecord {
            topic: "orders".into(),
            partition: 0,
            offset: 0,
            timestamp_ms: 1_000,
            key: Some(b"k0".to_vec()),
            value: Some(b"v0".to_vec()),
        },
        KafkaRecord {
            topic: "orders".into(),
            partition: 0,
            offset: 1,
            timestamp_ms: 1_100,
            key: None,
            value: Some(b"v1_no_key".to_vec()),
        },
    ];
    let e1_frames = ing.ingest_records(&e1_recs).expect("e1");
    let mut rt = DeterministicRingRuntime::new(None, vec![], None);
    for f in e1_frames {
        assert_view_invariant(&f.payload).expect("view invariant");
        rt.step_frame(f).expect("step");
    }
    let hb = ing.emit_watermark_heartbeat(1_150);
    assert_eq!(hb.envelope.flags, frame_flags::BROADCAST_VNODE);
    rt.step_frame(hb).expect("hb");
    let b1 = ing.emit_epoch_barrier(None);
    assert_eq!(b1.envelope.flags, frame_flags::BROADCAST_VNODE);
    rt.step_frame(b1).expect("b1");

    // Pipeline Epoch 2 records BEFORE confirming Epoch 1 durable
    let e2_recs = vec![KafkaRecord {
        topic: "orders".into(),
        partition: 0,
        offset: 2,
        timestamp_ms: 2_000,
        key: Some(b"k2".to_vec()),
        value: Some(b"v2".to_vec()),
    }];
    let _ = ing.ingest_records(&e2_recs).expect("e2");
    assert_eq!(ing.confirm_epoch_durable(), Some(1));
    // Must ONLY confirm up to offset 1 (NOT pipelined offset 2!)
    assert_eq!(ing.cursor().confirmed_offset("orders", 0), Some(1));

    // Verify Iron Ledger balanced for Epoch 1 (2 source = 1 valid + 1 DLQ)
    let ledger = rt.sealed_ledgers()[0];
    assert!(ledger.is_balanced());
    assert_eq!(ledger.source_rows, 2);
    assert_eq!(ledger.sink_committed_rows, 1);
    assert_eq!(ledger.aux_dlq_rows, 1);

    // Serialize cursor to JSON & simulate crash-restart replay
    let json = serde_json::to_string(ing.cursor()).expect("cursor json");
    let restored_cursor: KafkaPartitionCursor = serde_json::from_str(&json).expect("restore");
    let mut restarted = KafkaPartitionIngestor::new(cfg, restored_cursor).expect("restarted");
    let replay = vec![e1_recs[0].clone(), e1_recs[1].clone(), e2_recs[0].clone()];
    let out = restarted.ingest_records(&replay).expect("replay");
    assert_eq!(restarted.skipped_replay_records(), 2);
    assert_eq!(restarted.ingested_records(), 1);
    assert_eq!(out.iter().map(|f| f.num_rows()).sum::<usize>(), 1);
}

#[test]
fn iceberg_v2_local_multi_epoch_alp_parquet_schema_evolution_and_cas_conflict() {
    let _tmp = ScopedTempDir::new("iceberg_local");
    let dir = _tmp.path().to_path_buf();
    let mut w1 = LocalIcebergV2Committer::open_or_create(&dir, "ticks").expect("open w1");

    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        s1,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringViewArray::from(vec!["AAPL", "MSFT", "NVDA"])),
            Arc::new(Float64Array::from(vec![185.25, 410.5, 920.75])),
        ],
    )
    .expect("b1");

    let r1 = w1
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_001_000, batches: &[b1] })
        .expect("commit e1");
    assert_eq!(r1.metadata_version, 1);
    assert_eq!(r1.added_records, 3);

    // Open a stale concurrent writer at v1 BEFORE w1 commits v2
    let mut stale_w2 = LocalIcebergV2Committer::open_or_create(&dir, "ticks").expect("open w2");
    assert_eq!(stale_w2.current_version(), 1);

    // Epoch 2 evolves schema with new column `fee` -> must preserve field IDs 1..=3 and assign 4
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("fee", DataType::Float64, true),
    ]));
    let b2 = RecordBatch::try_new(
        Arc::clone(&s2),
        vec![
            Arc::new(Int64Array::from(vec![4, 5])),
            Arc::new(StringViewArray::from(vec!["GOOG", "META"])),
            Arc::new(Float64Array::from(vec![175.0, 512.125])),
            Arc::new(Float64Array::from(vec![Some(0.05), None])),
        ],
    )
    .expect("b2");

    let r2 = w1
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_002_000, batches: &[b2] })
        .expect("commit e2");
    assert_eq!(r2.metadata_version, 2);

    // Stale writer attempts to commit v2 with different data -> OptimisticLockConflict!
    let b_stale = RecordBatch::try_new(
        s2,
        vec![
            Arc::new(Int64Array::from(vec![999])),
            Arc::new(StringViewArray::from(vec!["STALE"])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(Float64Array::from(vec![Some(0.0)])),
        ],
    )
    .expect("b_stale");
    let conflict = stale_w2
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_002_500, batches: &[b_stale] })
        .expect_err("must detect CAS conflict");
    assert!(matches!(conflict, LakehouseError::OptimisticLockConflict { expected_version: 1, next_version: 2 }));

    // Verify Iceberg v2 metadata JSON compliance (refs, metadata-log, properties) & schema evolution
    let meta_bytes = std::fs::read(dir.join(&r2.metadata_file_path)).expect("read meta");
    let meta: TableMetadataV2 = serde_json::from_slice(&meta_bytes).expect("parse meta");
    assert_eq!(meta.format_version, 2);
    assert_eq!(meta.default_spec_id, 0);
    assert_eq!(meta.last_partition_id, 999);
    assert_eq!(meta.partition_specs.len(), 1);
    assert_eq!(meta.last_column_id, 4);
    assert_eq!(meta.schemas.len(), 2);
    assert_eq!(meta.snapshots.len(), 2);
    assert_eq!(meta.snapshots[1].summary.get("total-records").map(String::as_str), Some("5"));
    assert_eq!(meta.refs.get("main").map(|r| (r.snapshot_id, r.ref_type.as_str())), Some((r2.snapshot_id, "branch")));
    assert_eq!(meta.metadata_log.len(), 1);
    assert_eq!(meta.metadata_log[0].timestamp_ms, 1_700_000_001_000);
    assert!(meta.metadata_log[0].metadata_file.ends_with("/metadata/v1.metadata.json"));

    // Verify real 3-layer Avro OCF Manifest List & Manifest File readback
    assert!(r2.manifest_file_path.ends_with("-m0.avro"));
    assert!(r2.manifest_list_path.ends_with(".avro"));
    let ml_bytes = std::fs::read(dir.join(&r2.manifest_list_path)).expect("read ml avro");
    assert_eq!(&ml_bytes[..4], b"Obj\x01");
    let ml_entries = decode_manifest_list(&ml_bytes).expect("decode ml avro");
    assert_eq!(ml_entries.len(), 2);
    let mf_bytes = std::fs::read(dir.join(&r2.manifest_file_path)).expect("read mf avro");
    assert_eq!(ml_entries[1].manifest_length, mf_bytes.len() as i64);
    assert_eq!(ml_entries[1].partitions, Some(Vec::new()));
    let (mf_hdr, mf_entries) = decode_manifest_file(&mf_bytes).expect("decode mf avro");
    assert_eq!(mf_hdr.get("partition-spec").map(Vec::as_slice), Some(b"[]".as_slice()));
    assert_eq!(mf_hdr.get("content").map(Vec::as_slice), Some(b"data".as_slice()));
    assert_eq!(mf_entries.len(), 1);
    assert_eq!(mf_entries[0].status, 1);
    assert_eq!(mf_entries[0].sequence_number, None);
    assert_eq!(mf_entries[0].file_sequence_number, None);
    assert_eq!(mf_entries[0].data_file.file_format, "PARQUET");
    assert_eq!(mf_entries[0].data_file.sort_order_id, Some(0));
    assert_eq!(mf_entries[0].data_file.null_value_counts.as_ref().unwrap().get(&4), Some(&1));

    // Verify winning writer's default ByteStreamSplit Parquet was NOT clobbered & preserves PARQUET:field_id
    let pq_bytes = std::fs::read(dir.join(&r2.data_file_path)).expect("read parquet");
    let pq_meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&pq_bytes))
        .expect("pq meta");
    let price_col = pq_meta
        .row_group(0)
        .columns()
        .iter()
        .find(|c| c.column_descr().name() == "price")
        .expect("price col");
    assert!(price_col.encodings().any(|e| e == Encoding::BYTE_STREAM_SPLIT));

    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(pq_bytes))
        .expect("reader builder")
        .build()
        .expect("reader");
    let arrow_schema = reader.schema();
    assert_eq!(arrow_schema.field_with_name("id").unwrap().metadata().get(PARQUET_FIELD_ID_KEY).map(String::as_str), Some("1"));
    assert_eq!(arrow_schema.field_with_name("fee").unwrap().metadata().get(PARQUET_FIELD_ID_KEY).map(String::as_str), Some("4"));
    let read_batches: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
    assert_eq!(read_batches.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    assert_eq!(
        read_batches[0].column_by_name("id").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0),
        4
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "lakehouse-cloud")]
#[tokio::test]
async fn iceberg_v2_cloud_open_or_create_and_put_mode_create_cas() {
    use object_store::memory::InMemory;
    use deltaring_connectors::CloudIcebergV2Committer;

    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let loc = "s3://deltaring-test/warehouse/ticks";

    // Reject fake object:// scheme and schemeless URIs
    assert!(matches!(
        CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "warehouse/ticks", "ticks", "object://warehouse/ticks").await,
        Err(LakehouseError::InvalidInput(_))
    ));
    assert!(matches!(
        CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "warehouse/ticks", "ticks", "warehouse/ticks").await,
        Err(LakehouseError::InvalidInput(_))
    ));

    let mut c1 = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "warehouse/ticks", "ticks", loc)
        .await
        .expect("open c1");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Float64Array::from(vec![10.5, 20.5]))],
    )
    .expect("b1");

    let r1 = c1
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_001_000, batches: std::slice::from_ref(&b1) })
        .await
        .expect("cloud e1");
    assert_eq!(r1.metadata_version, 1);

    // Reopen two writers at v1 to test resume + PutMode::Create CAS conflict
    let mut resumed = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "warehouse/ticks", "ticks", loc)
        .await
        .expect("resumed");
    let mut stale = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "warehouse/ticks", "ticks", loc)
        .await
        .expect("stale");
    assert_eq!(resumed.current_version(), 1);
    assert_eq!(resumed.current_metadata().unwrap().snapshots.len(), 1);

    let r2 = resumed
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_002_000, batches: std::slice::from_ref(&b1) })
        .await
        .expect("cloud e2");
    assert_eq!(r2.metadata_version, 2);
    // Identical batch across epochs MUST produce distinct manifest file paths (no collision!)
    assert_ne!(r1.manifest_file_path, r2.manifest_file_path);
    assert_eq!(resumed.current_metadata().unwrap().snapshots.len(), 2);

    let conflict = stale
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_002_500, batches: &[b1] })
        .await
        .expect_err("cloud CAS conflict");
    assert!(matches!(conflict, LakehouseError::OptimisticLockConflict { expected_version: 1, next_version: 2 }));
}

#[derive(Default)]
struct MockStarRocks {
    next_txn: i64,
    begin_calls: usize,
    txns: HashMap<String, (i64, StarRocksTxnState)>,
    fail_load_once: bool,
    fail_commit_once: bool,
    fail_abort_once: bool,
    aborted_labels: Vec<String>,
}

impl StarRocksTransport for MockStarRocks {
    fn begin(&mut self, label: &str) -> Result<BeginTxnResponse, LakehouseError> {
        self.begin_calls += 1;
        if let Some(&(id, state)) = self.txns.get(label) {
            return match state {
                StarRocksTxnState::Committed => Ok(BeginTxnResponse::AlreadyCommitted),
                StarRocksTxnState::Prepared | StarRocksTxnState::PreCommitted => {
                    Ok(BeginTxnResponse::ExistingUncommitted { txn_id: id })
                }
                _ => {
                    self.next_txn += 1;
                    self.txns.insert(label.into(), (self.next_txn, StarRocksTxnState::Prepared));
                    Ok(BeginTxnResponse::Started { txn_id: self.next_txn })
                }
            };
        }
        self.next_txn += 1;
        self.txns.insert(label.into(), (self.next_txn, StarRocksTxnState::Prepared));
        Ok(BeginTxnResponse::Started { txn_id: self.next_txn })
    }
    fn load(&mut self, _label: &str, _txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
        if self.fail_load_once {
            self.fail_load_once = false;
            return Err(LakehouseError::Transport("transient load failure".into()));
        }
        Ok(batch.num_rows() as u64)
    }
    fn pre_commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        self.txns.insert(label.into(), (txn_id, StarRocksTxnState::PreCommitted));
        Ok(())
    }
    fn commit(&mut self, label: &str, txn_id: i64) -> Result<(), LakehouseError> {
        if self.fail_commit_once {
            self.fail_commit_once = false;
            return Err(LakehouseError::Transport("transient commit RPC timeout".into()));
        }
        self.txns.insert(label.into(), (txn_id, StarRocksTxnState::Committed));
        Ok(())
    }
    fn abort(&mut self, label: &str, txn_id: Option<i64>) -> Result<(), LakehouseError> {
        if self.fail_abort_once {
            self.fail_abort_once = false;
            return Err(LakehouseError::Transport("transient abort failure".into()));
        }
        self.aborted_labels.push(label.into());
        self.txns.insert(label.into(), (txn_id.unwrap_or(0), StarRocksTxnState::Aborted));
        Ok(())
    }
}

#[test]
fn starrocks_2pc_lifecycle_crash_abort_retry_and_idempotency() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))]).expect("b");

    let mut sr = StarRocks2PcCommitter::new(7, MockStarRocks::default());
    assert_eq!(starrocks_txn_label(7, 1, 1), "deltaring_p7_t1_e1");

    // 1. Happy path PreCommit -> Commit
    let r1 = sr.commit_epoch_batches(1, std::slice::from_ref(&batch)).expect("e1");
    assert_eq!(r1.label, "deltaring_p7_t1_e1");
    assert_eq!(r1.rows_loaded, 3);
    assert!(!r1.skipped_duplicate);
    assert_eq!(sr.state(), StarRocksTxnState::Committed);

    // 2. Duplicate label -> idempotent AlreadyCommitted skip
    let r1_dup = sr.commit_epoch_batches(1, std::slice::from_ref(&batch)).expect("e1 dup");
    assert!(r1_dup.skipped_duplicate);
    assert_eq!(sr.skipped_duplicate_epochs(), 1);

    // 3. Load error -> auto-aborts to Aborted (never wedged in Prepared)
    sr.transport_mut().fail_load_once = true;
    let err = sr.commit_epoch_batches(2, std::slice::from_ref(&batch)).expect_err("load err");
    assert!(matches!(err, LakehouseError::Transport(_)));
    assert_eq!(sr.state(), StarRocksTxnState::Aborted);

    // 4. Commit error after PreCommitted -> stays PreCommitted (no blind abort) and retry succeeds
    sr.transport_mut().fail_commit_once = true;
    let err = sr.commit_epoch_batches(2, std::slice::from_ref(&batch)).expect_err("commit err");
    assert!(matches!(err, LakehouseError::Transport(_)));
    assert_eq!(sr.state(), StarRocksTxnState::PreCommitted);
    sr.commit().expect("retry commit succeeds");
    assert_eq!(sr.state(), StarRocksTxnState::Committed);

    // 5. Crash recovery: stranded uncommitted label auto-aborted on begin_epoch + recover_uncommitted_labels
    sr.transport_mut()
        .txns
        .insert("deltaring_p7_t1_e3".into(), (99, StarRocksTxnState::Prepared));
    assert!(matches!(sr.begin_epoch(3).expect("recover e3"), BeginEpochOutcome::Started { .. }));
    assert!(sr.transport().aborted_labels.contains(&"deltaring_p7_t1_e3".to_string()));
    sr.abort().expect("abort e3");

    let recovered = sr
        .recover_uncommitted_labels(&["deltaring_p7_t1_e99".into()])
        .expect("recover stranded");
    assert_eq!(recovered, 1);
    assert_eq!(sr.state(), StarRocksTxnState::Idle);
}

#[test]
fn iceberg_v2_local_cumulative_manifests_sort_orders_and_hint_recovery() {
    let _tmp = ScopedTempDir::new("iceberg_local_cum");
    let dir = _tmp.path().to_path_buf();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let mk_batch = |id: i64, px: f64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![id])), Arc::new(Float64Array::from(vec![px]))],
        )
        .expect("batch")
    };

    let mut w = LocalIcebergV2Committer::open_or_create(&dir, "ticks").expect("open");
    let r1 = w.commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1000, batches: &[mk_batch(1, 1.5)] }).expect("v1");
    let r2 = w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2000, batches: &[mk_batch(2, 2.5)] }).expect("v2");
    let r3 = w.commit_epoch(&IcebergCommitRequest { epoch_id: 3, committed_at_ms: 3000, batches: &[mk_batch(3, 3.5)] }).expect("v3");
    assert_eq!((r1.metadata_version, r2.metadata_version, r3.metadata_version), (1, 2, 3));

    let m3 = decode_manifest_list(&std::fs::read(dir.join(&r3.manifest_list_path)).expect("read m3")).expect("parse m3");
    assert_eq!(m3.len(), 3);
    let meta3 = w.current_metadata().expect("meta3");
    assert_eq!(meta3.default_sort_order_id, 0);
    assert_eq!(meta3.sort_orders, vec![IcebergSortOrder { order_id: 0, fields: Vec::new() }]);

    // Stale version-hint.text -> must probe forward to v3 and preserve 3 active manifests
    let hint_path = dir.join("metadata").join("version-hint.text");
    std::fs::write(&hint_path, "1\n").expect("stale hint");
    let mut recovered = LocalIcebergV2Committer::open_or_create(&dir, "ticks").expect("reopen stale");
    assert_eq!(recovered.current_version(), 3);
    let r4 = recovered.commit_epoch(&IcebergCommitRequest { epoch_id: 4, committed_at_ms: 4000, batches: &[mk_batch(4, 4.5)] }).expect("v4");
    assert_eq!(r4.metadata_version, 4);
    let m4 = decode_manifest_list(&std::fs::read(dir.join(&r4.manifest_list_path)).expect("read m4")).expect("parse m4");
    assert_eq!(m4.len(), 4);

    // Missing version-hint.text -> must probe from v1..=v4 and commit v5 with 5 manifests
    std::fs::remove_file(&hint_path).expect("remove hint");
    let mut no_hint = LocalIcebergV2Committer::open_or_create(&dir, "ticks").expect("reopen missing");
    assert_eq!(no_hint.current_version(), 4);
    let r5 = no_hint.commit_epoch(&IcebergCommitRequest { epoch_id: 5, committed_at_ms: 5000, batches: &[mk_batch(5, 5.5)] }).expect("v5");
    assert_eq!(r5.metadata_version, 5);
    let m5 = decode_manifest_list(&std::fs::read(dir.join(&r5.manifest_list_path)).expect("read m5")).expect("parse m5");
    assert_eq!(m5.len(), 5);

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "lakehouse-cloud")]
#[tokio::test]
async fn iceberg_v2_cloud_cumulative_manifests_sort_orders_and_hint_recovery() {
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use deltaring_connectors::CloudIcebergV2Committer;

    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Float64, false),
    ]));
    let mk_batch = |id: i64, px: f64| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![id])), Arc::new(Float64Array::from(vec![px]))],
        )
        .expect("batch")
    };

    let loc = "s3://deltaring-test/wh/ticks";
    let mut c = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "wh/ticks", "ticks", loc).await.expect("open");
    c.commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1000, batches: &[mk_batch(1, 1.0)] }).await.expect("v1");
    c.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2000, batches: &[mk_batch(2, 2.0)] }).await.expect("v2");
    let r3 = c.commit_epoch(&IcebergCommitRequest { epoch_id: 3, committed_at_ms: 3000, batches: &[mk_batch(3, 3.0)] }).await.expect("v3");
    assert_eq!(r3.metadata_version, 3);
    assert_eq!(c.current_metadata().unwrap().default_sort_order_id, 0);
    assert_eq!(c.current_metadata().unwrap().sort_orders, vec![IcebergSortOrder { order_id: 0, fields: Vec::new() }]);

    let m3_path = ObjectPath::parse(format!("wh/ticks/{}", r3.manifest_list_path)).expect("m3 path");
    let m3_bytes = store.get(&m3_path).await.expect("get m3").bytes().await.expect("bytes");
    let m3 = decode_manifest_list(&m3_bytes).expect("parse m3");
    assert_eq!(m3.len(), 3);

    // Stale hint -> probe forward to v3
    let hint_path = ObjectPath::parse("wh/ticks/metadata/version-hint.text").expect("hint");
    store.put(&hint_path, PutPayload::from("1\n")).await.expect("stale hint");
    let recovered = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "wh/ticks", "ticks", loc).await.expect("stale reopen");
    assert_eq!(recovered.current_version(), 3);

    // Missing hint -> probe forward to v3 and commit v4 with 4 cumulative manifests
    store.delete(&hint_path).await.expect("del hint");
    let mut no_hint = CloudIcebergV2Committer::open_or_create(Arc::clone(&store), "wh/ticks", "ticks", loc).await.expect("missing reopen");
    assert_eq!(no_hint.current_version(), 3);
    let r4 = no_hint.commit_epoch(&IcebergCommitRequest { epoch_id: 4, committed_at_ms: 4000, batches: &[mk_batch(4, 4.0)] }).await.expect("v4");
    assert_eq!(r4.metadata_version, 4);
    let m4_path = ObjectPath::parse(format!("wh/ticks/{}", r4.manifest_list_path)).expect("m4 path");
    let m4_bytes = store.get(&m4_path).await.expect("get m4").bytes().await.expect("bytes");
    let m4 = decode_manifest_list(&m4_bytes).expect("parse m4");
    assert_eq!(m4.len(), 4);
}

#[test]
fn kafka_port_unsealed_confirm_returns_none_and_out_of_order_is_atomic() {
    let cfg = KafkaPortConfig {
        pipeline_id: 4,
        table_id: 88,
        schema_ver: 1,
        vnode_count: 4,
        require_non_null_key: false,
        initial_epoch_id: 1,
    };
    let mk = |offset: i64, ts: i64| KafkaRecord {
        topic: "t".into(),
        partition: 0,
        offset,
        timestamp_ms: ts,
        key: Some(b"k".to_vec()),
        value: Some(b"v".to_vec()),
    };

    let mut ing = KafkaPartitionIngestor::new(cfg, KafkaPartitionCursor::default()).expect("ing");
    ing.ingest_records(&[mk(0, 100), mk(1, 110)]).expect("e1");
    // Unsealed epoch must NOT advance confirmed_offsets
    assert_eq!(ing.confirm_epoch_durable(), None);
    assert_eq!(ing.cursor().confirmed_offset("t", 0), None);

    // Seal epoch 1 and confirm durable -> confirmed_offset == 1
    let _ = ing.emit_epoch_barrier(None);
    assert_eq!(ing.confirm_epoch_durable(), Some(1));
    assert_eq!(ing.cursor().confirmed_offset("t", 0), Some(1));

    // Ingest offset 3 (unconfirmed)
    ing.ingest_records(&[mk(3, 200)]).expect("o3");
    assert_eq!(ing.ingested_records(), 3);

    // Out-of-order batch [4, 2] must fail atomically with ZERO state mutation
    let err = ing.ingest_records(&[mk(4, 300), mk(2, 310)]).expect_err("ooo");
    assert!(matches!(err, KafkaPortError::OutOfOrderOffset { offset: 2, highest_seen: 4, .. }));
    assert_eq!(ing.ingested_records(), 3);
    assert_eq!(ing.skipped_replay_records(), 0);
    assert_eq!(ing.max_watermark_ts(), Some(200));

    // Replay of confirmed offsets (<= 1) mixed with valid next offset (4) succeeds
    let frames = ing.ingest_records(&[mk(0, 100), mk(1, 110), mk(4, 300)]).expect("replay + o4");
    assert_eq!(ing.skipped_replay_records(), 2);
    assert_eq!(ing.ingested_records(), 4);
    assert_eq!(frames.iter().map(|f| f.num_rows()).sum::<usize>(), 1);
}

#[test]
fn starrocks_zero_row_skips_rpc_and_double_failure_unwedges_state() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let empty = RecordBatch::new_empty(Arc::clone(&schema));
    let non_empty = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![10, 20]))]).expect("b");

    let mut sr = StarRocks2PcCommitter::new(9, MockStarRocks::default());
    // 0-row epoch skips transport RPCs completely
    let r0 = sr.commit_epoch_batches(1, &[empty]).expect("empty epoch");
    assert_eq!(r0.rows_loaded, 0);
    assert!(!r0.skipped_duplicate);
    assert_eq!(sr.transport().begin_calls, 0);

    // Double failure (load fails + abort fails) must force reset to Aborted so retry succeeds
    sr.transport_mut().fail_load_once = true;
    sr.transport_mut().fail_abort_once = true;
    let err = sr.commit_epoch_batches(2, std::slice::from_ref(&non_empty)).expect_err("double fail");
    assert!(matches!(err, LakehouseError::Transport(_)));
    assert_eq!(sr.state(), StarRocksTxnState::Aborted);
    assert_eq!(sr.active_txn_id(), None);
    assert_eq!(sr.active_label(), None);

    // Retry begin_epoch succeeds (auto-aborts stranded remote txn on ExistingUncommitted)
    assert!(matches!(sr.begin_epoch(2).expect("retry begin"), BeginEpochOutcome::Started { .. }));
}

#[test]
fn adbc_schema_drift_guard_and_sidecar_control_frame_rejection() {
    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let s2 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringArray::from(vec!["a"]))],
    )
    .expect("b1");
    let b2 = RecordBatch::try_new(
        Arc::clone(&s2),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(StringArray::from(vec!["b"])),
            Arc::new(Float64Array::from(vec![9.5])),
        ],
    )
    .expect("b2");

    let mut ing = AdbcBatchIngress::new(AdbcPortConfig {
        pipeline_id: 1,
        table_id: 2,
        schema_ver: 1,
        vnode_count: 4,
        pk_columns: vec!["id".into()],
    })
    .expect("ing");
    ing.ingest_batch(b1, 1, 100).expect("s1 ok");
    let drift_err = ing.ingest_batch(b2.clone(), 1, 110).expect_err("drift rejected");
    assert!(matches!(drift_err, AdbcPortError::InvalidConfig(_)));

    ing.reset_schema(2);
    let out = ing.ingest_batch(b2, 2, 120).expect("s2 ok after reset");
    assert_eq!(out[0].envelope.schema_ver, 2);

    // Sidecar writer rejects malformed non-empty control frame BEFORE writing any bytes
    let ctrl_env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 1, 2, 0, 1, 100, 1);
    let mut bad_ctrl = DeltaBatch::new_control(ctrl_env, Arc::clone(&s1));
    bad_ctrl.dlq_entries.push(DlqEntry { row_offset: 0, code: DlqErrorCode::ParseError });
    let mut wire = Vec::new();
    let err = SidecarFrameWriter::new(&mut wire).write_batch(&bad_ctrl).expect_err("reject bad ctrl");
    assert!(matches!(err, SidecarError::MalformedSection(_)));
    assert!(wire.is_empty());
}

#[test]
fn iceberg_type_conflict_starrocks_precommitted_retry_and_kafka_watermark_monotonicity() {
    // 1. Iceberg v2 rejects incompatible column type mutation + emits file:/// + total-data-files
    let _tmp = ScopedTempDir::new("iceberg_type_lock");
    let mut committer = LocalIcebergV2Committer::open_or_create(_tmp.path(), "orders").expect("open");
    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Utf8View, false),
    ]));
    let b1 = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["AAPL"]))],
    )
    .expect("b1");
    committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1000, batches: &[b1] })
        .expect("v1");
    let meta = committer.current_metadata().expect("meta");
    assert!(meta.location.starts_with("file:///"), "expected RFC 8089 file:/// URI, got {}", meta.location);
    assert_eq!(meta.snapshots[0].summary.get("total-data-files").map(String::as_str), Some("1"));

    let s_bad = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("sym", DataType::Float64, false),
    ]));
    let b_bad = RecordBatch::try_new(
        Arc::clone(&s_bad),
        vec![Arc::new(Int64Array::from(vec![2])), Arc::new(Float64Array::from(vec![42.0]))],
    )
    .expect("b_bad");
    let conflict = committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2000, batches: &[b_bad] })
        .expect_err("type mutation must fail");
    assert!(matches!(conflict, LakehouseError::Core(CoreError::SchemaConflict { .. })));

    // 2. StarRocks PreCommitted retry calls commit() directly without re-running begin/load/pre_commit
    #[derive(Default)]
    struct RetryMockTransport {
        begin_calls: usize,
        load_calls: usize,
        pre_commit_calls: usize,
        commit_calls: usize,
        fail_first_commit: bool,
    }
    impl StarRocksTransport for RetryMockTransport {
        fn begin(&mut self, _label: &str) -> Result<BeginTxnResponse, LakehouseError> {
            self.begin_calls += 1;
            Ok(BeginTxnResponse::Started { txn_id: 77 })
        }
        fn load(&mut self, _label: &str, _txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
            self.load_calls += 1;
            Ok(batch.num_rows() as u64)
        }
        fn pre_commit(&mut self, _label: &str, _txn_id: i64) -> Result<(), LakehouseError> {
            self.pre_commit_calls += 1;
            Ok(())
        }
        fn commit(&mut self, _label: &str, _txn_id: i64) -> Result<(), LakehouseError> {
            self.commit_calls += 1;
            if self.fail_first_commit {
                self.fail_first_commit = false;
                return Err(LakehouseError::Transport("transient commit error".into()));
            }
            Ok(())
        }
        fn abort(&mut self, _label: &str, _txn_id: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }
    let mut sr = StarRocks2PcCommitter::new(1, RetryMockTransport { fail_first_commit: true, ..Default::default() });
    let batch = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![Arc::new(Int64Array::from(vec![10, 20])), Arc::new(StringViewArray::from(vec!["A", "B"]))],
    )
    .expect("sr batch");
    let err = sr.commit_epoch_batches(5, std::slice::from_ref(&batch)).expect_err("commit fails once");
    assert!(matches!(err, LakehouseError::Transport(_)));
    assert_eq!(sr.state(), StarRocksTxnState::PreCommitted);
    let receipt = sr.commit_epoch_batches(5, std::slice::from_ref(&batch)).expect("retry commit succeeds");
    assert_eq!(sr.state(), StarRocksTxnState::Committed);
    assert_eq!(receipt.txn_id, Some(77));
    assert_eq!(receipt.rows_loaded, 2);
    assert_eq!((sr.transport().begin_calls, sr.transport().load_calls, sr.transport().pre_commit_calls, sr.transport().commit_calls), (1, 1, 1, 2));

    // 3. Kafka watermark monotonicity across heartbeat and epoch barrier
    let mut kafka = KafkaPartitionIngestor::new(
        KafkaPortConfig { pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, require_non_null_key: false, initial_epoch_id: 1 },
        KafkaPartitionCursor::default(),
    )
    .expect("kafka");
    kafka
        .ingest_records(&[KafkaRecord {
            topic: "ticks".into(),
            partition: 0,
            offset: 0,
            timestamp_ms: 5_000,
            key: Some(b"k1".to_vec()),
            value: Some(b"v1".to_vec()),
        }])
        .expect("ingest");
    let hb_low = kafka.emit_watermark_heartbeat(3_000);
    assert_eq!(hb_low.envelope.watermark_ts, 5_000);
    let hb_high = kafka.emit_watermark_heartbeat(7_000);
    assert_eq!(hb_high.envelope.watermark_ts, 7_000);
    assert_eq!(kafka.max_watermark_ts(), Some(7_000));
    let bar = kafka.emit_epoch_barrier(Some(6_000));
    assert_eq!(bar.envelope.watermark_ts, 7_000);
}

#[test]
fn iceberg_v2_type_normalization_nan_bounds_decimal_and_float_encoding_switch() {
    let _tmp = ScopedTempDir::new("iceberg_norm_stats");
    let dir = _tmp.path().to_path_buf();
    let mut w = LocalIcebergV2Committer::open_or_create(&dir, "norm_tbl")
        .expect("open")
        .with_float_encoding(ParquetFloatEncoding::Alp);
    assert_eq!(w.float_encoding(), ParquetFloatEncoding::Alp);

    let schema = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, false),
        Field::new("small_i", DataType::Int16, false),
        Field::new("u32_id", DataType::UInt32, false),
        Field::new("trade_dt", DataType::Date64, false),
        Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, Some("America/New_York".into())), false),
        Field::new("price", DataType::Float64, true),
        Field::new("all_nan_f32", DataType::Float32, true),
        Field::new("amount", DataType::Decimal128(10, 2), false),
        Field::new("sym", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(Int16Array::from(vec![-5, 10, 3])),
            Arc::new(UInt32Array::from(vec![10, 20, 30])),
            Arc::new(Date64Array::from(vec![0, 86_400_000, 172_800_000])),
            Arc::new(
                TimestampMillisecondArray::from(vec![1_700_000_000_000, 1_700_000_001_000, 1_700_000_002_000])
                    .with_timezone("America/New_York"),
            ),
            Arc::new(Float64Array::from(vec![Some(f64::NAN), Some(-0.0), Some(0.0)])),
            Arc::new(Float32Array::from(vec![Some(f32::NAN), None, Some(f32::NAN)])),
            Arc::new(Decimal128Array::from(vec![-129, 0, 128]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(StringArray::from(vec!["NVDA", "AAPL", "MSFT"])),
        ],
    )
    .expect("batch");

    let r1 = w
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_000_000, batches: &[batch] })
        .expect("commit normalized");

    // Verify ALP float encoding switch took effect
    let pq_bytes = std::fs::read(dir.join(&r1.data_file_path)).expect("read pq");
    let pq_meta = ParquetMetaDataReader::new().parse_and_finish(&Bytes::copy_from_slice(&pq_bytes)).expect("pq meta");
    let price_col = pq_meta.row_group(0).columns().iter().find(|c| c.column_descr().name() == "price").unwrap();
    assert!(price_col.encodings().any(|e| e == Encoding::ALP));

    // Verify Manifest File stats & Iceberg Appendix D bounds
    let mf_bytes = std::fs::read(dir.join(&r1.manifest_file_path)).expect("read mf");
    let (_, entries) = decode_manifest_file(&mf_bytes).expect("decode mf");
    let df = &entries[0].data_file;
    let nans = df.nan_value_counts.as_ref().expect("nan_value_counts");
    assert_eq!(nans.get(&6), Some(&1)); // price: 1 NaN
    assert_eq!(nans.get(&7), Some(&2)); // all_nan_f32: 2 NaNs
    assert!(!nans.contains_key(&1)); // non-float omitted

    let lo = df.lower_bounds.as_ref().expect("lower_bounds");
    let hi = df.upper_bounds.as_ref().expect("upper_bounds");
    assert_eq!(lo.get(&6), Some(&(-0.0_f64).to_le_bytes().to_vec())); // -0.0 < +0.0, NaN excluded
    assert_eq!(hi.get(&6), Some(&(0.0_f64).to_le_bytes().to_vec()));
    assert!(!lo.contains_key(&7) && !hi.contains_key(&7)); // all-NaN/null column omitted from bounds
    assert_eq!(lo.get(&8), Some(&encode_iceberg_decimal_unscaled(-129)));
    assert_eq!(hi.get(&8), Some(&encode_iceberg_decimal_unscaled(128)));
    assert_eq!(lo.get(&9), Some(&b"AAPL".to_vec()));
    assert_eq!(hi.get(&9), Some(&b"NVDA".to_vec()));
    assert!(df.split_offsets.as_ref().is_some_and(|s| !s.is_empty()));
    assert_eq!(df.column_sizes.as_ref().unwrap().len(), 9);

    // Reject unsupported types (UInt64, Timestamp(Nanosecond))
    let bad_u64 = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("u", DataType::UInt64, false)])),
        vec![Arc::new(UInt64Array::from(vec![1u64]))],
    )
    .unwrap();
    assert!(matches!(
        w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2, batches: &[bad_u64] }),
        Err(LakehouseError::InvalidInput(_))
    ));
    let bad_ns = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("t", DataType::Timestamp(TimeUnit::Nanosecond, None), false)])),
        vec![Arc::new(TimestampNanosecondArray::from(vec![1i64]))],
    )
    .unwrap();
    assert!(matches!(
        w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2, batches: &[bad_ns] }),
        Err(LakehouseError::InvalidInput(_))
    ));

    // Brand-new non-nullable column added on v2 MUST become required: false for Iceberg v2 schema evolution
    let s_evolved = Arc::new(Schema::new(vec![
        Field::new("flag", DataType::Boolean, false),
        Field::new("new_col", DataType::Int16, false),
    ]));
    let b_evolved = RecordBatch::try_new(
        s_evolved,
        vec![Arc::new(BooleanArray::from(vec![false])), Arc::new(Int16Array::from(vec![7]))],
    )
    .unwrap();
    w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_010_000, batches: &[b_evolved] })
        .expect("commit evolved");
    let meta = w.current_metadata().unwrap();
    let latest_schema = meta.schemas.last().unwrap();
    let new_field = latest_schema.fields.iter().find(|f| f.name == "new_col").unwrap();
    assert!(!new_field.required, "new column added in v2 evolution must be optional (required=false)");
    assert_eq!(new_field.field_type, "int");
}

#[test]
fn iceberg_v2_time64_roundtrip_time32_normalization_and_invalid_time_rejections() {
    let _tmp = ScopedTempDir::new("iceberg_time_v2");
    let dir = _tmp.path().to_path_buf();
    let mut w = LocalIcebergV2Committer::open_or_create(&dir, "times_tbl").expect("open");

    let schema = Arc::new(Schema::new(vec![
        Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("t_s", DataType::Time32(TimeUnit::Second), false),
        Field::new("t_ms", DataType::Time32(TimeUnit::Millisecond), false),
    ]));
    let max_us = 86_399_999_999i64;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Time64MicrosecondArray::from(vec![Some(0), None, Some(max_us)])),
            Arc::new(Time32SecondArray::from(vec![1, 3600, 86_399])),
            Arc::new(Time32MillisecondArray::from(vec![500, 1_500, 86_399_999])),
        ],
    )
    .expect("batch");

    let r1 = w
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_000_000, batches: &[batch] })
        .expect("commit time64");

    let meta = w.current_metadata().unwrap();
    let fields = &meta.schemas[0].fields;
    assert_eq!(fields[0].field_type, "time");
    assert_eq!(fields[1].field_type, "time");
    assert_eq!(fields[2].field_type, "time");

    let mf_bytes = std::fs::read(dir.join(&r1.manifest_file_path)).expect("read mf");
    let (_, entries) = decode_manifest_file(&mf_bytes).expect("decode mf");
    let df = &entries[0].data_file;
    let lo = df.lower_bounds.as_ref().expect("lower_bounds");
    let hi = df.upper_bounds.as_ref().expect("upper_bounds");
    assert_eq!(lo.get(&1), Some(&0i64.to_le_bytes().to_vec()));
    assert_eq!(hi.get(&1), Some(&max_us.to_le_bytes().to_vec()));
    assert_eq!(lo.get(&2), Some(&1_000_000i64.to_le_bytes().to_vec()));
    assert_eq!(hi.get(&2), Some(&86_399_000_000i64.to_le_bytes().to_vec()));
    assert_eq!(lo.get(&3), Some(&500_000i64.to_le_bytes().to_vec()));
    assert_eq!(hi.get(&3), Some(&86_399_999_000i64.to_le_bytes().to_vec()));

    let pq_bytes = std::fs::read(dir.join(&r1.data_file_path)).expect("read pq");
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(pq_bytes)).unwrap().build().unwrap();
    let read_batches: Vec<RecordBatch> = reader.map(|r| r.unwrap()).collect();
    let t_us = read_batches[0].column(0).as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
    assert_eq!(t_us.value(0), 0);
    assert!(t_us.is_null(1));
    assert_eq!(t_us.value(2), max_us);

    // Reject Time64(Nanosecond) and out-of-range Time64(Microsecond) (24:00:00 and -1)
    let bad_ns = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("t", DataType::Time64(TimeUnit::Nanosecond), false)])),
        vec![Arc::new(Time64NanosecondArray::from(vec![1i64]))],
    ).unwrap();
    assert!(matches!(
        w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2, batches: &[bad_ns] }),
        Err(LakehouseError::InvalidInput(_))
    ));
    for bad_val in [86_400_000_000i64, -1] {
        let bad_24h = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("t_us", DataType::Time64(TimeUnit::Microsecond), true)])),
            vec![Arc::new(Time64MicrosecondArray::from(vec![Some(bad_val)]))],
        ).unwrap();
        assert!(matches!(
            w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 2, batches: &[bad_24h] }),
            Err(LakehouseError::InvalidInput(_))
        ));
    }
}

#[test]
fn iceberg_v2_decimal_widening_drop_readd_fresh_field_id_and_empty_table_ensure_schema() {
    let _tmp = ScopedTempDir::new("iceberg_ddl_evolve");
    let dir = _tmp.path().to_path_buf();
    let mut w = LocalIcebergV2Committer::open_or_create(&dir, "evolve_tbl").expect("open");

    // 1. Auto-create 0-row empty table via ensure_schema -> v1 with current_snapshot_id = None
    let s1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(10, 2), true),
        Field::new("legacy_tag", DataType::Utf8View, true),
    ]));
    let (v1, changed1) = w.ensure_schema(&s1, 1_700_000_001_000).expect("create empty v1");
    assert_eq!((v1, changed1), (1, true));
    assert_eq!(w.current_metadata().unwrap().current_snapshot_id, None);
    assert!(w.current_metadata().unwrap().snapshots.is_empty());

    // Idempotent no-op ensure_schema when unchanged
    let (v_same, changed_same) = w.ensure_schema(&s1, 1_700_000_002_000).expect("noop");
    assert_eq!((v_same, changed_same), (1, false));

    // Reopen empty table from disk cleanly
    let mut w = LocalIcebergV2Committer::open_or_create(&dir, "evolve_tbl").expect("reopen empty");
    assert_eq!(w.current_version(), 1);
    assert_eq!(w.current_metadata().unwrap().current_snapshot_id, None);

    // 2. First data commit on previously empty table -> v2, schema_id stays 0
    let b1 = RecordBatch::try_new(
        Arc::clone(&s1),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Decimal128Array::from(vec![Some(12_345)]).with_precision_and_scale(10, 2).unwrap()),
            Arc::new(StringViewArray::from(vec![Some("old_text_value")])),
        ],
    ).unwrap();
    let r2 = w.commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_003_000, batches: &[b1] }).expect("v2");
    assert_eq!(r2.metadata_version, 2);
    assert_eq!(r2.sequence_number, 1);
    let old_tag_id = w.current_metadata().unwrap().schemas[0].fields.iter().find(|f| f.name == "legacy_tag").unwrap().id;
    assert_eq!(old_tag_id, 3);

    // 3. Legal Decimal precision widening (10,2 -> 18,2) + DROP legacy_tag -> v3
    let s3 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(18, 2), true),
    ]));
    let b2 = RecordBatch::try_new(
        Arc::clone(&s3),
        vec![
            Arc::new(Int64Array::from(vec![2])),
            Arc::new(Decimal128Array::from(vec![Some(99_999_999_999_999)]).with_precision_and_scale(18, 2).unwrap()),
        ],
    ).unwrap();
    let r3 = w.commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_004_000, batches: &[b2] }).expect("v3 decimal widen + drop");
    assert_eq!(r3.metadata_version, 3);

    // Narrowing (18,2 -> 10,2) and scale change (18,2 -> 18,4) MUST fail with SchemaConflict
    let s_narrow = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(10, 2), true),
    ]);
    assert!(matches!(w.ensure_schema(&s_narrow, 5), Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))));
    let s_scale = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(18, 4), true),
    ]);
    assert!(matches!(w.ensure_schema(&s_scale, 5), Err(LakehouseError::Core(CoreError::SchemaConflict { .. }))));

    // 4. Re-ADD legacy_tag with DIFFERENT type (Int64) -> MUST get fresh field_id (4 != 3) and zero conflict!
    let s4 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amt", DataType::Decimal128(18, 2), true),
        Field::new("legacy_tag", DataType::Int64, true),
    ]));
    let (v4, changed4) = w.ensure_schema(&s4, 1_700_000_005_000).expect("re-add dropped col with new type");
    assert_eq!((v4, changed4), (4, true));
    let latest_s = w.current_metadata().unwrap().schemas.last().unwrap();
    let new_tag = latest_s.fields.iter().find(|f| f.name == "legacy_tag").unwrap();
    assert_eq!(new_tag.id, 4, "DROP+ADD must allocate fresh field_id to prevent resurrecting old Parquet values");
    assert_eq!(new_tag.field_type, "long");
    assert!(!new_tag.required);
}

#[test]
fn pluggable_lakehouse_table_sink_swaps_iceberg_starrocks_and_doris_identically() {
    use deltaring_connectors::{
        DropColumnPolicy, LakehouseTableSink, OlapDdlExecutor, OlapDialect, OlapTableSink,
    };

    struct RecordingDdl { stmts: Vec<String> }
    impl OlapDdlExecutor for RecordingDdl {
        fn execute_ddl(&mut self, sql: &str) -> Result<(), LakehouseError> {
            self.stmts.push(sql.to_string());
            Ok(())
        }
    }
    struct MemOlapTransport { next_txn: i64, committed_rows: u64, committed_batches: Vec<RecordBatch> }
    impl StarRocksTransport for MemOlapTransport {
        fn begin(&mut self, _label: &str) -> Result<BeginTxnResponse, LakehouseError> {
            self.next_txn += 1;
            Ok(BeginTxnResponse::Started { txn_id: self.next_txn })
        }
        fn load(&mut self, _label: &str, _txn_id: i64, batch: &RecordBatch) -> Result<u64, LakehouseError> {
            self.committed_batches.push(batch.clone());
            Ok(batch.num_rows() as u64)
        }
        fn pre_commit(&mut self, _label: &str, _txn_id: i64) -> Result<(), LakehouseError> { Ok(()) }
        fn commit(&mut self, _label: &str, _txn_id: i64) -> Result<(), LakehouseError> {
            self.committed_rows = self.committed_batches.iter().map(|b| b.num_rows() as u64).sum();
            Ok(())
        }
        fn abort(&mut self, _label: &str, _txn_id: Option<i64>) -> Result<(), LakehouseError> { Ok(()) }
    }

    // Generic orchestration function completely agnostic to Iceberg vs StarRocks vs Doris!
    fn run_multi_round_sync(sink: &mut dyn LakehouseTableSink) -> (u64, u64) {
        let pks = vec!["id".to_string()];
        let s1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int32, true),
            Field::new("amt", DataType::Decimal128(10, 2), true),
            Field::new("obsolete", DataType::Utf8View, true),
        ]));
        // Round 0: auto-create empty table
        assert!(sink.ensure_table_schema(&s1, &pks, 1_000).expect("auto create"));
        assert!(!sink.ensure_table_schema(&s1, &pks, 1_500).expect("idempotent"));

        // Round 1: initial data load
        let b1 = RecordBatch::try_new(
            Arc::clone(&s1),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(arrow_array::Int32Array::from(vec![Some(10), Some(20)])),
                Arc::new(Decimal128Array::from(vec![Some(100), Some(200)]).with_precision_and_scale(10, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("a"), Some("b")])),
            ],
        ).unwrap();
        let r1 = sink.write_epoch(1, 2_000, &[b1], &pks).expect("round 1");

        // Round 2: ADD region, widen qty (Int32->Int64) & amt (10,2->18,2), DROP obsolete
        let s2 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("qty", DataType::Int64, true),
            Field::new("amt", DataType::Decimal128(18, 2), true),
            Field::new("region", DataType::Utf8View, true),
        ]));
        let b2 = RecordBatch::try_new(
            Arc::clone(&s2),
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(Int64Array::from(vec![Some(5_000_000_000)])),
                Arc::new(Decimal128Array::from(vec![Some(9_999_999_999)]).with_precision_and_scale(18, 2).unwrap()),
                Arc::new(StringViewArray::from(vec![Some("APAC")])),
            ],
        ).unwrap();
        let r2 = sink.write_epoch(2, 3_000, &[b2], &pks).expect("round 2");
        assert!(r2.schema_changed);
        (r1.rows_written, r2.rows_written)
    }

    // 1. Iceberg v2 sink
    let _tmp = ScopedTempDir::new("swap_iceberg");
    let mut ice_sink = LocalIcebergV2Committer::open_or_create(_tmp.path(), "orders").unwrap();
    assert_eq!(ice_sink.sink_kind(), "iceberg-v2");
    assert_eq!(run_multi_round_sync(&mut ice_sink), (2, 1));
    assert_eq!(ice_sink.current_version(), 3); // v1 empty + v2 r1 + v3 r2

    // 2. StarRocks sink (PRIMARY KEY + KeepNullable default on dropped column)
    let mut sr_sink = OlapTableSink::new(
        OlapDialect::StarRocks, "analytics", "orders",
        StarRocks2PcCommitter::new(11, MemOlapTransport { next_txn: 0, committed_rows: 0, committed_batches: vec![] }),
        RecordingDdl { stmts: vec![] },
    );
    assert_eq!(sr_sink.sink_kind(), "starrocks");
    assert_eq!(run_multi_round_sync(&mut sr_sink), (2, 1));
    assert!(sr_sink.ddl().stmts[0].contains("PRIMARY KEY(`id`)"));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("MODIFY COLUMN `qty` BIGINT NULL")));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("MODIFY COLUMN `amt` DECIMAL(18, 2) NULL")));
    assert!(sr_sink.ddl().stmts.iter().any(|s| s.contains("ADD COLUMN `region` STRING NULL")));
    assert!(!sr_sink.ddl().stmts.iter().any(|s| s.contains("DROP COLUMN")));
    // KeepNullable pads `obsolete` with NULL on round 2 batch!
    assert_eq!(sr_sink.committer().transport().committed_batches[1].num_columns(), 5);

    // 3. Apache Doris sink (UNIQUE KEY + Merge-on-Write + Apply drop policy)
    let mut doris_sink = OlapTableSink::new(
        OlapDialect::Doris, "analytics", "orders",
        StarRocks2PcCommitter::new(12, MemOlapTransport { next_txn: 0, committed_rows: 0, committed_batches: vec![] }),
        RecordingDdl { stmts: vec![] },
    ).with_drop_policy(DropColumnPolicy::Apply);
    assert_eq!(doris_sink.sink_kind(), "doris");
    assert_eq!(run_multi_round_sync(&mut doris_sink), (2, 1));
    assert!(doris_sink.ddl().stmts[0].contains("UNIQUE KEY(`id`)"));
    assert!(doris_sink.ddl().stmts[0].contains("enable_unique_key_merge_on_write"));
    assert!(doris_sink.ddl().stmts.iter().any(|s| s.contains("DROP COLUMN `obsolete`")));
    assert_eq!(doris_sink.committer().transport().committed_batches[1].num_columns(), 4);

    // 4. Same pipeline_id across two different OLAP tables MUST produce distinct table_ord labels (`P0-7`),
    //    and Doris string key + UInt64 columns MUST render valid Doris SQL (`VARCHAR(1024)` + `DECIMAL(20, 0)`) (`P1-4`).
    let doris_items_sink = OlapTableSink::new(
        OlapDialect::Doris, "analytics", "order_items",
        StarRocks2PcCommitter::new(12, MemOlapTransport { next_txn: 0, committed_rows: 0, committed_batches: vec![] }),
        RecordingDdl { stmts: vec![] },
    );
    assert_ne!(doris_sink.committer().table_ord(), doris_items_sink.committer().table_ord());
    let doris_str_key_sql = deltaring_connectors::render_olap_create_table_sql(
        OlapDialect::Doris,
        "analytics",
        "str_keys",
        &Schema::new(vec![
            Field::new("str_pk", DataType::Utf8View, false),
            Field::new("u64_amt", DataType::UInt64, true),
        ]),
        &["str_pk".into()],
    )
    .unwrap();
    assert!(doris_str_key_sql.contains("`str_pk` VARCHAR(1024) NOT NULL"));
    assert!(doris_str_key_sql.contains("`u64_amt` DECIMAL(20, 0) NULL"));
}
