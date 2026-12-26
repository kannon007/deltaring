//! Round 14 P0/P1 Regression Tests (`#468` P0-1, P0-2, P1-2) for `deltaring-connector`.
//!
//! Strictly `#![forbid(unsafe_code)]`, deterministic, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array, Decimal128Array,
    Decimal256Array, FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, LargeBinaryArray, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray,
    Time64NanosecondArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow_buffer::i256;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use deltaring_connector::{
    arrow_cell_to_json, encode_fingerprint_file, fingerprint_file_path,
    json_payloads_to_typed_replay_batch, parse_job_yaml_expanded, preflight_validate_pipeline,
    record_batch_row_to_json, run_job_dry_run, run_job_reconcile, sink_capabilities_for_config,
    BatchTransformStage, ChangelogBatch, CommitGuarantee, ConnectorError, DryRunOptions,
    FingerprintMode, FsSyncCheckpointStore, JobConnectorHost, JobSpec, ManagedBatchSource,
    ManagedTableSink, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor, PersistedSyncCheckpoint,
    PreparedToken, ReconcileMode, ReconcileOptions, SinkCapabilities, SinkConfig, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SourceConfig, SourceMetadata, SplitCursor,
    SplitDesc, SplitEnumerator, SplitReader, SyncCheckpointStore, SyncIronLedger, TableId,
    TableSchemaPlan, TableSpec, TransactionalTableSink, TransformedEpoch, VNodeFingerprintTracker,
    WriteMode,
};
use deltaring_core::{DeltaBatch, DlqErrorCode, FrameEnvelope};
use deltaring_ring::StagedRingEpoch;
use deltaring_state::{FjallStateStore, ScopedTempDir, StateStore};

// =========================================================================
// R14 P0-1: Lossless arrow_cell_to_json + schema-typed json_payloads_to_typed_replay_batch
// =========================================================================
#[test]
fn r14_p0_1_dlq_codec_roundtrips_all_temporal_numeric_decimal_binary_types() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i8", DataType::Int8, true),
        Field::new("i16", DataType::Int16, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("u8", DataType::UInt8, true),
        Field::new("u16", DataType::UInt16, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("u64", DataType::UInt64, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("d128", DataType::Decimal128(12, 2), true),
        Field::new("d128_neg_scale", DataType::Decimal128(10, -2), true),
        Field::new("d256", DataType::Decimal256(50, 4), true),
        Field::new("s_utf8", DataType::Utf8, true),
        Field::new("s_lutf8", DataType::LargeUtf8, true),
        Field::new("s_view", DataType::Utf8View, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("lbin", DataType::LargeBinary, true),
        Field::new("bview", DataType::BinaryView, true),
        Field::new("fbin", DataType::FixedSizeBinary(4), true),
        Field::new("d32", DataType::Date32, true),
        Field::new("d64", DataType::Date64, true),
        Field::new("ts_s", DataType::Timestamp(TimeUnit::Second, None), true),
        Field::new("ts_ms", DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())), true),
        Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("ts_ns", DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())), true),
        Field::new("t32_s", DataType::Time32(TimeUnit::Second), true),
        Field::new("t32_ms", DataType::Time32(TimeUnit::Millisecond), true),
        Field::new("t64_us", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("t64_ns", DataType::Time64(TimeUnit::Nanosecond), true),
    ]));

    let d256_val = i256::from_string("12345678901234567890123456789012345678901234").unwrap();
    let src = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(BooleanArray::from(vec![Some(true), None])),
            Arc::new(Int8Array::from(vec![Some(-42), None])),
            Arc::new(Int16Array::from(vec![Some(-1234), None])),
            Arc::new(Int32Array::from(vec![Some(98765), None])),
            Arc::new(Int64Array::from(vec![Some(-9_000_000_000_123), None])),
            Arc::new(UInt8Array::from(vec![Some(250), None])),
            Arc::new(UInt16Array::from(vec![Some(65000), None])),
            Arc::new(UInt32Array::from(vec![Some(3_000_000_000), None])),
            Arc::new(UInt64Array::from(vec![Some(u64::MAX - 5), None])),
            Arc::new(Float32Array::from(vec![Some(1.5f32), None])),
            Arc::new(Float64Array::from(vec![Some(-123.456), None])),
            Arc::new(Decimal128Array::from(vec![Some(-123456), None]).with_precision_and_scale(12, 2).unwrap()),
            Arc::new(Decimal128Array::from(vec![Some(45), None]).with_precision_and_scale(10, -2).unwrap()),
            Arc::new(Decimal256Array::from(vec![Some(d256_val), None]).with_precision_and_scale(50, 4).unwrap()),
            Arc::new(StringArray::from(vec![Some("alpha"), None])),
            Arc::new(LargeStringArray::from(vec![Some("beta"), None])),
            Arc::new(StringViewArray::from(vec![Some("gamma"), None])),
            Arc::new(BinaryArray::from(vec![Some(&b"\x00\xff\x10"[..]), None])),
            Arc::new(LargeBinaryArray::from(vec![Some(&b"\xde\xad"[..]), None])),
            Arc::new(BinaryViewArray::from(vec![Some(&b"\xbe\xef"[..]), None])),
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size([Some(&b"\x01\x02\x03\x04"[..]), None].into_iter(), 4).unwrap()),
            Arc::new(Date32Array::from(vec![Some(19723), None])),
            Arc::new(Date64Array::from(vec![Some(1_704_067_200_000), None])),
            Arc::new(TimestampSecondArray::from(vec![Some(1_704_067_200), None])),
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_704_067_200_500), None]).with_timezone("UTC")),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(1_704_067_200_500_123), None])),
            Arc::new(TimestampNanosecondArray::from(vec![Some(1_704_067_200_500_123_456), None]).with_timezone("UTC")),
            Arc::new(Time32SecondArray::from(vec![Some(45296), None])),
            Arc::new(Time32MillisecondArray::from(vec![Some(45_296_789), None])),
            Arc::new(Time64MicrosecondArray::from(vec![Some(45_296_789_123), None])),
            Arc::new(Time64NanosecondArray::from(vec![Some(45_296_789_123_456), None])),
        ],
    )
    .unwrap();

    // Verify Time32/Time64 NEVER emit "<Time32(...)>" or "<Time64(...)>"!
    for ci in 27..=30 {
        let jv = arrow_cell_to_json(src.column(ci), 0);
        assert!(jv.is_i64(), "expected clean integer encoding for {:?}, got {jv}", src.schema().field(ci).data_type());
    }

    let json_rows: Vec<String> = (0..src.num_rows()).map(|r| record_batch_row_to_json(&src, r)).collect();
    let (decoded, dlq_mask, dlq_entries) = json_payloads_to_typed_replay_batch(&json_rows, &schema).unwrap();
    assert!(dlq_mask.is_none(), "expected zero DLQ bits on valid roundtrip, got {dlq_entries:?}");
    assert!(dlq_entries.is_empty());
    assert_eq!(decoded.schema(), src.schema());
    for ci in 0..src.num_columns() {
        assert_eq!(
            decoded.column(ci).as_ref(),
            src.column(ci).as_ref(),
            "column '{}' ({:?}) did not round-trip bit-identically",
            schema.field(ci).name(),
            schema.field(ci).data_type()
        );
    }
}

#[test]
fn r14_p0_1_typed_decoder_accepts_iso8601_and_epoch_and_isolates_parse_errors_to_dlq_mask() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("u8_col", DataType::UInt8, true),
        Field::new("d32", DataType::Date32, true),
        Field::new("d64", DataType::Date64, true),
        Field::new("ts_us", DataType::Timestamp(TimeUnit::Microsecond, None), true),
        Field::new("ts_utc", DataType::Timestamp(TimeUnit::Second, Some("UTC".into())), true),
        Field::new("t32_s", DataType::Time32(TimeUnit::Second), true),
        Field::new("t32_ms", DataType::Time32(TimeUnit::Millisecond), true),
        Field::new("t64_us", DataType::Time64(TimeUnit::Microsecond), true),
        Field::new("t64_ns", DataType::Time64(TimeUnit::Nanosecond), true),
        Field::new("fbin", DataType::FixedSizeBinary(4), true),
    ]));

    let rows = vec![
        // Row 0: ISO-8601 strings
        r#"{"id":1,"u8_col":12,"d32":"2024-01-01","d64":"2024-01-01","ts_us":"2024-01-01T12:34:56.123456","ts_utc":"2024-01-01T00:00:00Z","t32_s":"12:34:56","t32_ms":"12:34:56.789","t64_us":"12:34:56.789123","t64_ns":"12:34:56.789123456","fbin":"hex:01020304"}"#.to_string(),
        // Row 1: Legacy integer epochs (both raw JSON numbers AND numeric strings)
        r#"{"id":"2","u8_col":"255","d32":19723,"d64":"1704067200000","ts_us":1704112496123456,"ts_utc":1704067200,"t32_s":45296,"t32_ms":"45296789","t64_us":45296789123,"t64_ns":"45296789123456","fbin":"hex:0a0b0c0d"}"#.to_string(),
        // Row 2: Bad temporal string ("25:00:00") -> ParseError
        r#"{"id":3,"u8_col":1,"d32":"2024-01-01","d64":1704067200000,"ts_us":0,"ts_utc":0,"t32_s":"25:00:00","t32_ms":0,"t64_us":0,"t64_ns":0,"fbin":"hex:01020304"}"#.to_string(),
        // Row 3: UInt8 overflow (300) -> ParseError
        r#"{"id":4,"u8_col":300,"d32":19723,"d64":1704067200000,"ts_us":0,"ts_utc":0,"t32_s":0,"t32_ms":0,"t64_us":0,"t64_ns":0,"fbin":"hex:01020304"}"#.to_string(),
        // Row 4: FixedSizeBinary wrong length -> ParseError
        r#"{"id":5,"u8_col":1,"d32":19723,"d64":1704067200000,"ts_us":0,"ts_utc":0,"t32_s":0,"t32_ms":0,"t64_us":0,"t64_ns":0,"fbin":"hex:0102"}"#.to_string(),
        // Row 5: Malformed JSON line -> ParseError (does NOT abort batch!)
        "{broken_json".to_string(),
    ];

    let (rb, mask_opt, entries) = json_payloads_to_typed_replay_batch(&rows, &schema).unwrap();
    assert_eq!(rb.num_rows(), 6);
    let mask = mask_opt.expect("rows 2..=5 must set dlq_mask bits");
    assert!(!mask.value(0), "ISO-8601 row 0 must be clean");
    assert!(!mask.value(1), "integer-epoch row 1 must be clean");
    for bad_r in 2..=5 {
        assert!(mask.value(bad_r), "row {bad_r} must be flagged dirty");
        assert!(
            entries.iter().any(|e| e.row_offset == bad_r as u32 && e.code == DlqErrorCode::ParseError),
            "row {bad_r} missing ParseError entry: {entries:?}"
        );
    }

    // Row 0 (ISO-8601) and Row 1 (integer epochs) must decode to identical temporal ticks!
    let d32 = rb.column_by_name("d32").unwrap().as_any().downcast_ref::<Date32Array>().unwrap();
    assert_eq!(d32.value(0), 19723);
    assert_eq!(d32.value(1), 19723);
    let d64 = rb.column_by_name("d64").unwrap().as_any().downcast_ref::<Date64Array>().unwrap();
    assert_eq!(d64.value(0), 1_704_067_200_000);
    assert_eq!(d64.value(1), 1_704_067_200_000);
    let ts_us = rb.column_by_name("ts_us").unwrap().as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
    assert_eq!(ts_us.value(0), 1_704_112_496_123_456);
    assert_eq!(ts_us.value(1), 1_704_112_496_123_456);
    let ts_utc = rb.column_by_name("ts_utc").unwrap().as_any().downcast_ref::<TimestampSecondArray>().unwrap();
    assert_eq!(ts_utc.value(0), 1_704_067_200);
    assert_eq!(ts_utc.value(1), 1_704_067_200);
    let t32_s = rb.column_by_name("t32_s").unwrap().as_any().downcast_ref::<Time32SecondArray>().unwrap();
    assert_eq!(t32_s.value(0), 45296);
    assert_eq!(t32_s.value(1), 45296);
    let t32_ms = rb.column_by_name("t32_ms").unwrap().as_any().downcast_ref::<Time32MillisecondArray>().unwrap();
    assert_eq!(t32_ms.value(0), 45_296_789);
    assert_eq!(t32_ms.value(1), 45_296_789);
    let t64_us = rb.column_by_name("t64_us").unwrap().as_any().downcast_ref::<Time64MicrosecondArray>().unwrap();
    assert_eq!(t64_us.value(0), 45_296_789_123);
    assert_eq!(t64_us.value(1), 45_296_789_123);
    let t64_ns = rb.column_by_name("t64_ns").unwrap().as_any().downcast_ref::<Time64NanosecondArray>().unwrap();
    assert_eq!(t64_ns.value(0), 45_296_789_123_456);
    assert_eq!(t64_ns.value(1), 45_296_789_123_456);
}

// =========================================================================
// R14 P0-2: reconcile --repair skips KeyTracked fast path whenever transform.is_some()
//           so injective PK-mutating transforms NEVER wipe healthy sink rows!
// =========================================================================
fn pk_val_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Utf8View, false),
    ]))
}

fn make_pk_val_batch(rows: &[(i64, &str)]) -> DeltaBatch {
    let rb = RecordBatch::try_new(
        pk_val_schema(),
        vec![
            Arc::new(Int64Array::from(rows.iter().map(|r| r.0).collect::<Vec<_>>())),
            Arc::new(StringViewArray::from(rows.iter().map(|r| r.1).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    DeltaBatch::try_new(FrameEnvelope::new_data(1, 1, 0, 1, 0, 1, rows.len() as u32), rb, None, None).unwrap()
}

fn mask_pk(id: i64) -> i64 {
    id * 1_000_000 + 777
}

struct InjectivePkMaskStage;

impl BatchTransformStage for InjectivePkMaskStage {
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
        let mut out_batches = Vec::with_capacity(batches.len());
        let mut total = 0u64;
        for cb in batches {
            let rb = &cb.batch.payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let masked_ids = Int64Array::from_iter_values((0..rb.num_rows()).map(|r| mask_pk(ids.value(r))));
            let new_rb = RecordBatch::try_new(
                rb.schema(),
                vec![Arc::new(masked_ids), Arc::new(vals.clone())],
            )?;
            let db = DeltaBatch::try_new(cb.batch.envelope, new_rb, None, None)?;
            total += rb.num_rows() as u64;
            out_batches.push(ChangelogBatch::from_deltaring(db));
        }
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

struct MapBackedSource {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, String>>>,
    pk_lookup_calls: Arc<AtomicUsize>,
}

impl SourceMetadata for MapBackedSource {
    fn capabilities(&self) -> SourceCapabilities { SourceCapabilities::default() }
    fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![self.spec.id.clone()])
    }
    fn table_spec(&mut self, _: &TableId) -> Result<TableSpec, ConnectorError> {
        Ok(self.spec.clone())
    }
}

impl SplitEnumerator for MapBackedSource {
    fn next_split(&mut self, _: &TableSpec, cursor: Option<&SplitCursor>, _: usize) -> Result<Option<(SplitDesc, SplitCursor)>, ConnectorError> {
        if cursor.is_some() { return Ok(None); }
        Ok(Some((SplitDesc { split_id: 0, payload: Vec::new() }, SplitCursor(vec![1]))))
    }
}

impl SplitReader for MapBackedSource {
    fn read_split(&mut self, _: &TableSpec, _: &SplitDesc) -> Result<Box<dyn Iterator<Item = Result<DeltaBatch, ConnectorError>> + '_>, ConnectorError> {
        let snap: Vec<(i64, String)> = self.rows.lock().unwrap().iter().map(|(&k, v)| (k, v.clone())).collect();
        if snap.is_empty() { return Ok(Box::new(std::iter::empty())); }
        let refs: Vec<(i64, &str)> = snap.iter().map(|(k, v)| (*k, v.as_str())).collect();
        Ok(Box::new(std::iter::once(Ok(make_pk_val_batch(&refs)))))
    }
    fn read_rows_by_pks(&mut self, _: &TableSpec, pk_batch: &RecordBatch) -> Result<Option<Vec<DeltaBatch>>, ConnectorError> {
        self.pk_lookup_calls.fetch_add(1, Ordering::Relaxed);
        let ids = pk_batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let guard = self.rows.lock().unwrap();
        let matched: Vec<(i64, String)> = (0..ids.len())
            .filter_map(|r| guard.get(&ids.value(r)).map(|v| (ids.value(r), v.clone())))
            .collect();
        if matched.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let refs: Vec<(i64, &str)> = matched.iter().map(|(k, v)| (*k, v.as_str())).collect();
        Ok(Some(vec![make_pk_val_batch(&refs)]))
    }
}

struct RecordingMapSink {
    spec: TableSpec,
    rows: Arc<Mutex<BTreeMap<i64, String>>>,
    deleted_pks_ever: Arc<Mutex<Vec<i64>>>,
    staged_upserts: Vec<(i64, String)>,
    staged_deletes: Vec<i64>,
}

impl SinkSchemaAdmin for RecordingMapSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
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

impl TransactionalTableSink for RecordingMapSink {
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
                let vals = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..batch.num_rows() {
                    self.staged_upserts.push((ids.value(r), vals.value(r).to_string()));
                }
                Ok(batch.num_rows() as u64)
            }
            SinkWriteOp::DeleteByKey(keys) => {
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
        let mut del_log = self.deleted_pks_ever.lock().unwrap();
        for pk in self.staged_deletes.drain(..) {
            del_log.push(pk);
            g.remove(&pk);
        }
        let mut applied = 0u64;
        for (k, v) in self.staged_upserts.drain(..) {
            g.insert(k, v);
            applied += 1;
        }
        Ok(SinkReceipt {
            sink_kind: "mock",
            epoch_or_version: 1,
            physical_rows_written: applied,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> { Ok(()) }
}

struct PkTransformRepairHost {
    spec: TableSpec,
    src_rows: Arc<Mutex<BTreeMap<i64, String>>>,
    dst_rows: Arc<Mutex<BTreeMap<i64, String>>>,
    src_pk_lookups: Arc<AtomicUsize>,
    deleted_pks_ever: Arc<Mutex<Vec<i64>>>,
    with_transform: bool,
}

impl JobConnectorHost for PkTransformRepairHost {
    fn open_batch_source(&mut self, _: &SourceConfig, _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MapBackedSource {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.src_rows),
            pk_lookup_calls: Arc::clone(&self.src_pk_lookups),
        }))
    }
    fn open_cdc_stream(
        &mut self, _: &SourceConfig, _: u32, _: &[TableSpec], _: Option<&OpaqueCursor>, _: Duration,
    ) -> Result<Box<dyn MultiplexedCdcStream>, ConnectorError> {
        Err(ConnectorError::InvalidInput("unused".into()))
    }
    fn open_table_sink(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedTableSink>, ConnectorError> {
        Ok(Box::new(RecordingMapSink {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            deleted_pks_ever: Arc::clone(&self.deleted_pks_ever),
            staged_upserts: Vec::new(),
            staged_deletes: Vec::new(),
        }))
    }
    fn open_sink_as_batch_source(&mut self, _: &SinkConfig, _: &TableId, _: &[String], _: u32) -> Result<Box<dyn ManagedBatchSource>, ConnectorError> {
        Ok(Box::new(MapBackedSource {
            spec: self.spec.clone(),
            rows: Arc::clone(&self.dst_rows),
            pk_lookup_calls: Arc::new(AtomicUsize::new(0)),
        }))
    }
    fn build_table_transform(&mut self, _: &JobSpec, _: &TableSpec, _: u32) -> Result<Option<Box<dyn BatchTransformStage>>, ConnectorError> {
        Ok(self.with_transform.then(|| Box::new(InjectivePkMaskStage) as Box<dyn BatchTransformStage>))
    }
}

#[test]
fn r14_p0_2_reconcile_repair_skips_key_tracked_fast_path_when_transform_present_no_healthy_wipe() {
    let dir = ScopedTempDir::new("r14_p0_2_pk_mask_repair");
    let ckpt_s = dir.path().to_string_lossy().replace('\\', "/");
    let ephem_key = ["ephem", "r14", "p02", "0123456789abcdef"].join("_");
    let yaml = format!(
        "version: 1\nname: r14_p0_2_repair\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  privacy:\n    key: \"{ephem_key}\"\n    default_domain: pii\n\
         reconcile:\n  track_fingerprints: true\n  key_tracked_fingerprints: true\n  vnode_buckets: 1\n\
         state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
    );
    let job_spec = parse_job_yaml_expanded(&yaml).unwrap();
    let tid = TableId::new("public", "accounts");
    let tspec = TableSpec::new(tid.clone(), pk_val_schema(), vec!["id".into()]);

    // 20 rows all in vnode 0 (vnode_buckets = 1): source holds raw IDs 1..=20, sink holds masked IDs!
    let mut src_map = BTreeMap::new();
    let mut dst_map = BTreeMap::new();
    let mut masked_init = Vec::new();
    for id in 1..=20i64 {
        let val = format!("row_{id}");
        src_map.insert(id, val.clone());
        let mk = mask_pk(id);
        dst_map.insert(mk, if id == 1 { "DRIFTED_ROW_1".into() } else { val.clone() });
        masked_init.push((mk, val));
    }

    // Seed Fjall KeyTracked index with POST-TRANSFORM (masked) PKs + sync_manifest at epoch 1!
    {
        let fjall: Arc<dyn StateStore> =
            Arc::new(FjallStateStore::open(dir.path().join("fjall"), 8 * 1024 * 1024).unwrap());
        let mut tracker = VNodeFingerprintTracker::with_bucket_count(
            &tspec.schema,
            &tspec.pk_columns,
            1,
            FingerprintMode::key_tracked_for_table(Arc::clone(&fjall), 1),
        )
        .unwrap();
        let refs: Vec<(i64, &str)> = masked_init.iter().map(|(k, v)| (*k, v.as_str())).collect();
        tracker.observe_keyed_upsert(&make_pk_val_batch(&refs).payload).unwrap();
        let buckets = tracker.commit_epoch().unwrap().to_vec();
        let fp_path = fingerprint_file_path(dir.path(), 1);
        fs::create_dir_all(fp_path.parent().unwrap()).unwrap();
        fs::write(&fp_path, encode_fingerprint_file(1, &buckets).unwrap()).unwrap();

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

    let src_rows = Arc::new(Mutex::new(src_map));
    let dst_rows = Arc::new(Mutex::new(dst_map));
    let src_pk_lookups = Arc::new(AtomicUsize::new(0));
    let deleted_pks_ever = Arc::new(Mutex::new(Vec::new()));
    let mut host = PkTransformRepairHost {
        spec: tspec,
        src_rows: Arc::clone(&src_rows),
        dst_rows: Arc::clone(&dst_rows),
        src_pk_lookups: Arc::clone(&src_pk_lookups),
        deleted_pks_ever: Arc::clone(&deleted_pks_ever),
        with_transform: true,
    };

    let rep = run_job_reconcile(
        &job_spec,
        &mut host,
        &ReconcileOptions { mode: ReconcileMode::Live, repair: true, ..Default::default() },
    )
    .unwrap();
    assert!(rep.all_matched, "repair must converge to zero drift: {rep:?}");
    let repair = rep.tables[0].repair.as_ref().expect("repair summary");
    assert!(!repair.used_indexed_fast_path, "MUST skip KeyTracked fast path when transform.is_some()");
    assert_eq!(src_pk_lookups.load(Ordering::Relaxed), 0, "MUST NOT call source.read_rows_by_pks with masked PKs");
    assert_eq!(repair.deletes_applied, 0, "MUST NOT delete any healthy rows in drifted vnode");
    assert!(
        deleted_pks_ever.lock().unwrap().is_empty(),
        "ZERO DeleteByKey commits may wipe healthy sink rows: {:?}",
        *deleted_pks_ever.lock().unwrap()
    );
    assert_eq!(repair.upserts_applied, 1, "only the 1 drifted row should be upserted");
    assert!(repair.post_repair_drifted_vnodes.is_empty());
    assert_eq!(dst_rows.lock().unwrap().len(), 20);
    assert_eq!(dst_rows.lock().unwrap().get(&mask_pk(1)).map(String::as_str), Some("row_1"));
}

// =========================================================================
// R14 P1-2: preflight_validate_pipeline enforces require_exact_once on ALL
//           CommitGuarantee::AtLeastOnce sinks (including keyed + Upsert/OverwriteTable!)
// =========================================================================
#[test]
fn r14_p1_2_preflight_rejects_require_exact_once_on_all_at_least_once_sinks_even_when_keyed() {
    let keyed_spec = TableSpec::new(TableId::new("public", "orders"), pk_val_schema(), vec!["id".into()]);
    let keyless_spec = TableSpec::new(TableId::new("public", "events"), pk_val_schema(), Vec::new());
    let src_caps = SourceCapabilities::default();
    let at_least_once_caps = SinkCapabilities {
        commit_guarantee: CommitGuarantee::AtLeastOnce,
        accepts_ordered_op_stream: false,
        supports_upsert: true,
        supports_delete_by_key: true,
        supports_exact_keyless_delete: false,
        supports_partial_column_update: false,
        supports_partition_overwrite: false,
        supports_online_ddl: true,
        case_sensitive_identifiers: true,
    };

    // Keyed table + Append / Upsert / OverwriteTable on AtLeastOnce with require_exact_once=true MUST ALL reject!
    for mode in [WriteMode::Append, WriteMode::Upsert, WriteMode::OverwriteTable] {
        let err = preflight_validate_pipeline(src_caps, at_least_once_caps, &keyed_spec, &mode, false, true)
            .expect_err("keyed mode on AtLeastOnce with require_exact_once=true MUST reject");
        assert!(
            matches!(err, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")),
            "mode={mode:?}: got {err:?}"
        );
    }
    // Keyless OverwriteTable on AtLeastOnce with require_exact_once=true MUST also reject!
    let err_ov = preflight_validate_pipeline(src_caps, at_least_once_caps, &keyless_spec, &WriteMode::OverwriteTable, false, true)
        .expect_err("keyless OverwriteTable on AtLeastOnce with require_exact_once=true MUST reject");
    assert!(matches!(err_ov, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")));

    // require_exact_once=false MUST still pass!
    preflight_validate_pipeline(src_caps, at_least_once_caps, &keyed_spec, &WriteMode::Upsert, false, false).unwrap();

    // Real AtLeastOnce sink configs (Http without idempotency_header, BigQuery streaming_insert,
    // Redis stream, Sidecar supports_upsert=false) MUST reject keyed dry-run under require_exact_once=true,
    // while IdempotentReplay variants MUST pass!
    let dir = ScopedTempDir::new("r14_p1_2_sinks");
    let ckpt_s = dir.path().to_string_lossy().replace('\\', "/");
    let reject_sinks = [
        ("http_no_idem", "  kind: http\n  url: \"https://hooks.example.test/v1\"\n  idempotency_header: null\n  require_exact_once: true\n"),
        ("http_cdc_no_idem", "  kind: http\n  url: \"https://hooks.example.test/v1\"\n  body_format: cdc_json\n  idempotency_header: \"\"\n  require_exact_once: true\n"),
        ("bq_streaming", "  kind: bigquery\n  project_id: proj\n  dataset: ds\n  auth_mode: gce_metadata\n  write_strategy: streaming_insert\n  require_exact_once: true\n"),
        ("redis_stream", "  kind: redis\n  host: 127.0.0.1\n  port: 6379\n  data_type: stream\n  stream_key: events\n  require_exact_once: true\n"),
        ("sidecar_no_upsert", "  kind: sidecar\n  program: \"/bin/true\"\n  supports_upsert: false\n  require_exact_once: true\n"),
    ];
    for (label, sink_yaml) in reject_sinks {
        let yaml = format!(
            "version: 1\nname: r14_p1_2_{label}\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n{sink_yaml}\
             state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let caps = sink_capabilities_for_config(&spec.sink, true);
        assert_eq!(caps.commit_guarantee, CommitGuarantee::AtLeastOnce, "{label} must advertise AtLeastOnce");
        let mut host = PkTransformRepairHost {
            spec: keyed_spec.clone(),
            src_rows: Arc::new(Mutex::new(BTreeMap::from([(1, "a".into())]))),
            dst_rows: Arc::new(Mutex::new(BTreeMap::new())),
            src_pk_lookups: Arc::new(AtomicUsize::new(0)),
            deleted_pks_ever: Arc::new(Mutex::new(Vec::new())),
            with_transform: false,
        };
        let err = run_job_dry_run(&spec, &mut host, &DryRunOptions { limit: 10, table_filter: None, inspect_sink: false })
            .expect_err("dry-run MUST reject keyed AtLeastOnce sink under require_exact_once=true");
        assert!(matches!(err, ConnectorError::PreflightRejected(ref m) if m.contains("require_exact_once")), "{label}: got {err:?}");
    }

    // Positive controls: IdempotentReplay sinks with require_exact_once=true MUST succeed!
    let ok_sinks = [
        ("http_with_idem", "  kind: http\n  url: \"https://hooks.example.test/v1\"\n  idempotency_header: \"X-Idem-Key\"\n  require_exact_once: true\n"),
        ("bq_load_job", "  kind: bigquery\n  project_id: proj\n  dataset: ds\n  auth_mode: gce_metadata\n  write_strategy: load_job\n  require_exact_once: true\n"),
        ("redis_hash", "  kind: redis\n  host: 127.0.0.1\n  port: 6379\n  data_type: hash\n  require_exact_once: true\n"),
        ("sidecar_upsert", "  kind: sidecar\n  program: \"/bin/true\"\n  supports_upsert: true\n  require_exact_once: true\n"),
    ];
    for (label, sink_yaml) in ok_sinks {
        let yaml = format!(
            "version: 1\nname: r14_p1_2_ok_{label}\nread_mode: full_snapshot\nwrite_mode: append\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n{sink_yaml}\
             state:\n  checkpoint_dir: \"{ckpt_s}\"\n"
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let caps = sink_capabilities_for_config(&spec.sink, true);
        assert_ne!(caps.commit_guarantee, CommitGuarantee::AtLeastOnce, "{label} should be IdempotentReplay");
        preflight_validate_pipeline(src_caps, caps, &keyed_spec, &WriteMode::Append, false, true)
            .unwrap_or_else(|e| panic!("keyed {label} with IdempotentReplay MUST pass require_exact_once=true: {e}"));
    }
}
