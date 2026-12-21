//! Wave A3 Deterministic Offline Integration Tests (`wave_a_files_hive`):
//! 1. Standalone Arrow scalar Hive formatter (`format_hive_partition_value`, zero `formats` dep)
//!    across Int*, UInt*, Utf8/Utf8View, Date32, Timestamp, Bool, Decimal128, NULL sentinel,
//!    and URL-safe escaping (`/`, `=`, `%`, `:`, spaces, UTF-8) + `parse_hive_path_segments`.
//! 2. Hive-partitioned Parquet write (`zstd`/`snappy`/`none`), `exclude_partition_cols: true`,
//!    streaming rolling on `max_rows_per_file` & `max_bytes_per_file`, deterministic CAS keys,
//!    and `ObjectStoreFilesSource` readback with `infer_hive_partitions: true` (inferred & typed).
//! 3. Hive-partitioned JSONL write (zero-DOM) & rolling + streaming `ObjectStoreFilesSource`
//!    readback (`infer_hive_partitions: true`, `batch_size` chunking) + malformed JSONL `1-bit dlq_mask`.
//! 4. Hive-partitioned CSV write & rolling + `from_sink_config` reconcile readback recovering
//!    excluded partition columns automatically.
//! 5. `prepare_epoch` 4-way parallel partition upload concurrency verification, `abort_by_label`
//!    cleanup (in-process & crash-recovery token), idempotent duplicate replay protection,
//!    and atomic cleanup on mid-flight parallel worker upload failure.
//! 6. Exact 5-term `EpochIronLedger` conservation (`source + synthesized == committed + filtered + dlq`).

#![cfg(feature = "lakehouse")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{
    Array, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int16Array, Int32Array,
    Int64Array, Int8Array, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use bytes::Bytes;
#[cfg(feature = "formats")]
use deltaring_connector::FilesSourceConfig;
use deltaring_connector::{
    FilesCompressionSpec, FilesFormatSpec, FilesSinkConfig, SinkWriteOp,
    SourceMetadata, SplitEnumerator, SplitReader, TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::lakehouse::files_hive::{
    build_hive_partition_indices, format_hive_partition_value, parse_hive_path_segments,
    HIVE_DEFAULT_PARTITION,
};
use deltaring_connectors::lakehouse::files_writer::parquet_compression;
use deltaring_connectors::{
    LakehouseError, LocalFsBackend, ObjectMetaInfo, ObjectStoreFilesSink,
    ObjectStoreFilesSinkConfig, ObjectStoreFilesSource, ObjectStoreFilesSourceConfig,
    SyncObjectBackend,
};
use deltaring_core::days_from_civil;
#[cfg(feature = "formats")]
use deltaring_core::EpochIronLedger;
use deltaring_state::ScopedTempDir;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;

fn read_all_source_batches(src: &mut ObjectStoreFilesSource, tid: &TableId) -> Vec<deltaring_core::DeltaBatch> {
    let spec = src.table_spec(tid).expect("table_spec");
    let mut cur = None;
    let mut out = Vec::new();
    while let Some((sp, nc)) = src.next_split(&spec, cur.as_ref(), 4096).expect("next_split") {
        cur = Some(nc);
        for item in src.read_split(&spec, &sp).expect("read_split") {
            out.push(item.expect("delta batch"));
        }
    }
    out
}

#[test]
fn hive_scalar_formatter_all_types_null_and_url_escaping() {
    assert_eq!(format_hive_partition_value(&Int8Array::from(vec![Some(-7), None]), 0).unwrap(), "-7");
    assert_eq!(format_hive_partition_value(&Int8Array::from(vec![Some(-7), None]), 1).unwrap(), HIVE_DEFAULT_PARTITION);
    assert_eq!(format_hive_partition_value(&Int16Array::from(vec![-32000]), 0).unwrap(), "-32000");
    assert_eq!(format_hive_partition_value(&Int32Array::from(vec![42]), 0).unwrap(), "42");
    assert_eq!(format_hive_partition_value(&Int64Array::from(vec![-9_000_000_000i64]), 0).unwrap(), "-9000000000");
    assert_eq!(format_hive_partition_value(&UInt8Array::from(vec![255u8]), 0).unwrap(), "255");
    assert_eq!(format_hive_partition_value(&UInt16Array::from(vec![65535u16]), 0).unwrap(), "65535");
    assert_eq!(format_hive_partition_value(&UInt32Array::from(vec![123_456u32]), 0).unwrap(), "123456");
    assert_eq!(format_hive_partition_value(&UInt64Array::from(vec![u64::MAX]), 0).unwrap(), u64::MAX.to_string());
    assert_eq!(format_hive_partition_value(&BooleanArray::from(vec![true, false]), 0).unwrap(), "true");
    assert_eq!(format_hive_partition_value(&BooleanArray::from(vec![true, false]), 1).unwrap(), "false");

    let d_leap = days_from_civil(2024, 2, 29).unwrap();
    let d_modern = days_from_civil(2026, 12, 20).unwrap();
    let d_pre = days_from_civil(1969, 12, 31).unwrap();
    let dates = Date32Array::from(vec![Some(0), Some(d_leap), Some(d_modern), Some(d_pre), None]);
    assert_eq!(format_hive_partition_value(&dates, 0).unwrap(), "1970-01-01");
    assert_eq!(format_hive_partition_value(&dates, 1).unwrap(), "2024-02-29");
    assert_eq!(format_hive_partition_value(&dates, 2).unwrap(), "2026-12-20");
    assert_eq!(format_hive_partition_value(&dates, 3).unwrap(), "1969-12-31");
    assert_eq!(format_hive_partition_value(&dates, 4).unwrap(), HIVE_DEFAULT_PARTITION);

    let ts_s = TimestampSecondArray::from(vec![1_700_000_000i64]).with_timezone("UTC");
    let ts_ms = TimestampMillisecondArray::from(vec![1_700_000_000_123i64]);
    let ts_us = TimestampMicrosecondArray::from(vec![1_700_000_000_123_456i64]).with_timezone("UTC");
    let ts_ns = TimestampNanosecondArray::from(vec![1_700_000_000_000_000_789i64]);
    assert_eq!(format_hive_partition_value(&ts_s, 0).unwrap(), "2023-11-14T22%3A13%3A20Z");
    assert_eq!(format_hive_partition_value(&ts_ms, 0).unwrap(), "2023-11-14T22%3A13%3A20.123");
    assert_eq!(format_hive_partition_value(&ts_us, 0).unwrap(), "2023-11-14T22%3A13%3A20.123456Z");
    assert_eq!(format_hive_partition_value(&ts_ns, 0).unwrap(), "2023-11-14T22%3A13%3A20.000000789");

    let dec = Decimal128Array::from(vec![Some(12345i128), Some(-5i128), None])
        .with_precision_and_scale(10, 2)
        .unwrap();
    assert_eq!(format_hive_partition_value(&dec, 0).unwrap(), "123.45");
    assert_eq!(format_hive_partition_value(&dec, 1).unwrap(), "-0.05");
    assert_eq!(format_hive_partition_value(&dec, 2).unwrap(), HIVE_DEFAULT_PARTITION);

    // URL-safe escaping for `/`, `=`, `%`, spaces, and UTF-8 across Utf8 & Utf8View
    let special = "a/b=c%d e";
    let sv = StringViewArray::from(vec![Some(special), None]);
    let sa = StringArray::from(vec![Some(special)]);
    let enc = format_hive_partition_value(&sv, 0).unwrap();
    assert_eq!(enc, "a%2Fb%3Dc%25d%20e");
    assert_eq!(enc, format_hive_partition_value(&sa, 0).unwrap());
    assert!(!enc.contains('/') && !enc.contains('=') && !enc.contains(' '));
    assert_eq!(format_hive_partition_value(&sv, 1).unwrap(), HIVE_DEFAULT_PARTITION);

    let key = format!("exports/dt=2026-12-20/region={enc}/part_p1_t1_e000000000001_0000_0000.parquet");
    let segs = parse_hive_path_segments(&key);
    assert_eq!(segs, vec![("dt".into(), "2026-12-20".into()), ("region".into(), special.into())]);

    // Verify row-index grouping buckets preserve deterministic order without copying payloads
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(schema, vec![
        Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
        Arc::new(StringViewArray::from(vec![Some("us"), None, Some("us"), Some("a/b=c")])),
    ]).unwrap();
    let idx = build_hive_partition_indices(&rb, &["region".into()]).unwrap();
    assert_eq!(idx.get("region=__HIVE_DEFAULT_PARTITION__"), Some(&vec![1u32]));
    assert_eq!(idx.get("region=a%2Fb%3Dc"), Some(&vec![3u32]));
    assert_eq!(idx.get("region=us"), Some(&vec![0u32, 2u32]));
}

#[test]
fn hive_partitioned_parquet_all_compressions_exclude_cols_rolling_and_readback() {
    let d1 = days_from_civil(2026, 12, 20).unwrap();
    let d2 = days_from_civil(2026, 12, 21).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("dt", DataType::Date32, true),
        Field::new("region", DataType::Utf8View, true),
    ]));
    let tid = TableId::new("lake", "orders");

    for comp in [FilesCompressionSpec::Zstd, FilesCompressionSpec::Snappy, FilesCompressionSpec::None] {
        let dir = ScopedTempDir::new("wave_a3_pq");
        let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
        let sink_cfg = FilesSinkConfig {
            path: Some(dir.path().to_path_buf()),
            s3: None,
            prefix: "exports/orders".into(),
            format: FilesFormatSpec::Parquet,
            compression: comp,
            target_namespace: None,
            table_name: None,
            partition_by: vec!["dt".into(), "region".into()],
            exclude_partition_cols: true,
            max_rows_per_file: 3,
            max_bytes_per_file: 64 * 1024 * 1024,
            delimiter: None,
            write_header: true,
            null_literal: None,
            drop_column_policy: Default::default(),
            require_exact_once: false,
        };
        let mut sink = ObjectStoreFilesSink::from_sink_config(Arc::clone(&backend), &sink_cfg, &tid, 9).unwrap();

        // Stream 2 separate batches (zero concat_batches required!) across multiple partitions + NULL + escaped value
        let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(Float64Array::from(vec![10.5, 20.5, 30.5, 40.5])),
            Arc::new(Date32Array::from(vec![Some(d1), Some(d1), Some(d1), None])),
            Arc::new(StringViewArray::from(vec![Some("us"), Some("us"), Some("us"), Some("a/b=c%d")])),
        ]).unwrap();
        let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(Int64Array::from(vec![5, 6])),
            Arc::new(Float64Array::from(vec![50.5, 60.5])),
            Arc::new(Date32Array::from(vec![Some(d1), Some(d2)])),
            Arc::new(StringViewArray::from(vec![Some("us"), None])),
        ]).unwrap();

        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
        sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
        let tok = sink.prepare_epoch("e1", 1).unwrap();
        // Files must already be staged in object store during prepare_epoch!
        let staged_objs = backend.list_prefix("exports/orders").unwrap();
        assert_eq!(staged_objs.len(), 4, "expected 2 rolled files for (d1,us) + 1 for (NULL,a/b=c%d) + 1 for (d2,NULL)");

        let receipt = sink.commit_epoch(&tok).unwrap();
        assert_eq!(receipt.physical_rows_written, 6);
        assert!(!receipt.skipped_duplicate);
        assert_eq!(sink.last_written_keys().len(), 4);

        // Verify deterministic key pattern, physical compression codec, and excluded partition columns!
        let expected_codec = parquet_compression(comp);
        for key in sink.last_written_keys() {
            assert!(key.contains("part_p9_t") && key.contains("_e000000000001_") && key.ends_with(".parquet"), "bad key {key}");
            let raw = Bytes::from(backend.get(key).unwrap());
            let builder = ParquetRecordBatchReaderBuilder::try_new(raw).unwrap();
            let file_cols: Vec<&str> = builder.schema().fields().iter().map(|f| f.name().as_str()).collect();
            assert_eq!(file_cols, vec!["id", "amount"], "exclude_partition_cols must omit dt & region");
            let meta = builder.metadata();
            assert!(meta.num_row_groups() >= 1);
            let actual_comp = meta.row_group(0).column(0).compression();
            match (expected_codec, actual_comp) {
                (Compression::ZSTD(_), Compression::ZSTD(_))
                | (Compression::SNAPPY, Compression::SNAPPY)
                | (Compression::UNCOMPRESSED, Compression::UNCOMPRESSED) => {}
                (exp, got) => panic!("expected parquet compression {exp:?}, got {got:?}"),
            }
        }

        // Read back with infer_hive_partitions: true + typed explicit_schema (Date32 + Utf8View!)
        let mut src_typed = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
            table_id: tid.clone(), prefix: "exports/orders".into(), glob: None,
            format: FilesFormatSpec::Parquet, explicit_schema: Some(Arc::clone(&schema)),
            pk_columns: vec!["id".into()], delimiter: b',', has_header: true, null_literal: None,
            batch_size: 2, pipeline_id: 9,
        }).with_infer_hive_partitions(true);

        let mut rows: BTreeMap<i64, (f64, Option<i32>, Option<String>)> = BTreeMap::new();
        for db in read_all_source_batches(&mut src_typed, &tid) {
            let rb = &db.payload;
            let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let amts = rb.column(1).as_any().downcast_ref::<Float64Array>().unwrap();
            let dts = rb.column(2).as_any().downcast_ref::<Date32Array>().unwrap();
            let regs = rb.column(3).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                rows.insert(
                    ids.value(r),
                    (
                        amts.value(r),
                        (!dts.is_null(r)).then(|| dts.value(r)),
                        (!regs.is_null(r)).then(|| regs.value(r).to_string()),
                    ),
                );
            }
        }
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[&1], (10.5, Some(d1), Some("us".into())));
        assert_eq!(rows[&4], (40.5, None, Some("a/b=c%d".into())));
        assert_eq!(rows[&5], (50.5, Some(d1), Some("us".into())));
        assert_eq!(rows[&6], (60.5, Some(d2), None));

        // Also test from_sink_config (reconcile readback path) with inferred schema!
        let mut src_rec = ObjectStoreFilesSource::from_sink_config(
            Arc::clone(&backend), &sink_cfg, &tid, &["id".into()], 9,
        ).unwrap();
        let rec_spec = src_rec.table_spec(&tid).unwrap();
        let rec_cols: Vec<&str> = rec_spec.schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(rec_cols, vec!["id", "amount", "dt", "region"]);
        let rec_rows: usize = read_all_source_batches(&mut src_rec, &tid).iter().map(|b| b.num_rows()).sum();
        assert_eq!(rec_rows, 6);
    }

    // Verify byte-threshold rolling triggers cleanly without halving re-encode!
    let dir_b = ScopedTempDir::new("wave_a3_pq_bytes");
    let be_b: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir_b.path()).unwrap());
    let mut sink_b = ObjectStoreFilesSink::new(Arc::clone(&be_b), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "byte_roll".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec![], max_rows_per_file: 100_000, max_bytes_per_file: 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 3,
    }).with_compression(FilesCompressionSpec::None);
    let big_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8View, false),
    ]));
    let big_batch = RecordBatch::try_new(Arc::clone(&big_schema), vec![
        Arc::new(Int64Array::from((0..300i64).collect::<Vec<_>>())),
        Arc::new(StringViewArray::from((0..300).map(|i| format!("payload_row_{i:04}_abcdefghijklmnop")).collect::<Vec<_>>())),
    ]).unwrap();
    sink_b.begin_epoch("rb1", 1, WriteMode::Append).unwrap();
    sink_b.write_op(SinkWriteOp::Append(&big_batch)).unwrap();
    let tok_b = sink_b.prepare_epoch("rb1", 1).unwrap();
    let rec_b = sink_b.commit_epoch(&tok_b).unwrap();
    assert_eq!(rec_b.physical_rows_written, 300);
    assert!(sink_b.last_written_keys().len() >= 2, "expected byte-threshold rolling >= 2 parquet files");
}

#[test]
fn hive_partitioned_jsonl_write_zero_dom_and_rolling_independent_of_formats() {
    let dir = ScopedTempDir::new("wave_a3_jsonl_write");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("lake", "events_jsonl");
    let d1 = days_from_civil(2026, 12, 20).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("price", DataType::Decimal128(10, 2), true),
        Field::new("active", DataType::Boolean, false),
        Field::new("note", DataType::Utf8View, true),
        Field::new("dt", DataType::Date32, false),
        Field::new("region", DataType::Utf8View, true),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        Arc::new(Decimal128Array::from(vec![Some(1999), Some(-50), None, Some(4200)]).with_precision_and_scale(10, 2).unwrap()),
        Arc::new(BooleanArray::from(vec![true, false, true, false])),
        Arc::new(StringViewArray::from(vec![Some("hello \"world\"\nline2"), Some("ok"), None, Some("slash\\end")])),
        Arc::new(Date32Array::from(vec![d1, d1, d1, d1])),
        Arc::new(StringViewArray::from(vec![Some("us"), Some("us"), Some("us"), None])),
    ]).unwrap();

    let mut sink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "jsonl_out".into(), format: FilesFormatSpec::Jsonl,
        partition_by: vec!["dt".into(), "region".into()], max_rows_per_file: 2,
        max_bytes_per_file: 64 * 1024, delimiter: b',', write_header: true, null_literal: None, pipeline_id: 5,
    }).with_exclude_partition_cols(true);

    sink.begin_epoch("j1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("j1", 1).unwrap();
    let rec = sink.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 4);
    // (d1, __HIVE_DEFAULT_PARTITION__) -> 1 file, (d1, us) -> 2 rolled files (2 + 1 rows) = 3 files
    assert_eq!(sink.last_written_keys().len(), 3);

    // Validate every emitted JSONL line is strict RFC 8259 JSON and omits excluded partition columns!
    let mut parsed_ids = BTreeSet::new();
    for key in sink.last_written_keys() {
        assert!(key.ends_with(".jsonl"));
        let raw = backend.get(key).unwrap();
        for line in std::str::from_utf8(&raw).unwrap().lines() {
            let v: serde_json::Value = serde_json::from_str(line).expect("valid JSONL line");
            let obj = v.as_object().unwrap();
            assert!(!obj.contains_key("dt") && !obj.contains_key("region"), "excluded cols must be absent");
            parsed_ids.insert(obj["id"].as_i64().unwrap());
        }
    }
    assert_eq!(parsed_ids, BTreeSet::from([1, 2, 3, 4]));
}

#[cfg(feature = "formats")]
#[test]
fn hive_jsonl_and_csv_source_readback_dlq_mask_and_iron_ledger() {
    let dir = ScopedTempDir::new("wave_a3_jsonl_csv_dlq");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("lake", "mixed");
    let d1 = days_from_civil(2026, 12, 20).unwrap();

    // 1. Write Hive-partitioned JSONL with exclude_partition_cols: true, then read back via from_source_config
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
        Field::new("dt", DataType::Date32, true),
        Field::new("region", DataType::Utf8View, true),
    ]));
    let rb = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])),
        Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5, 4.5, 5.5])),
        Arc::new(Date32Array::from(vec![Some(d1), Some(d1), Some(d1), Some(d1), None])),
        Arc::new(StringViewArray::from(vec![Some("us"), Some("us"), Some("us"), Some("eu=1/2"), Some("ap")])),
    ]).unwrap();

    let mut jsink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "jdata".into(), format: FilesFormatSpec::Jsonl,
        partition_by: vec!["dt".into(), "region".into()], max_rows_per_file: 100,
        max_bytes_per_file: 64 * 1024, delimiter: b',', write_header: true, null_literal: None, pipeline_id: 2,
    }).with_exclude_partition_cols(true);
    jsink.begin_epoch("je1", 1, WriteMode::Append).unwrap();
    jsink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let jtok = jsink.prepare_epoch("je1", 1).unwrap();
    assert_eq!(jsink.commit_epoch(&jtok).unwrap().physical_rows_written, 5);

    let src_cfg = FilesSourceConfig {
        path: Some(dir.path().to_path_buf()),
        s3: None,
        prefix: "jdata".into(),
        glob: None,
        format: FilesFormatSpec::Jsonl,
        namespace: "lake".into(),
        table: "mixed".into(),
        schema: vec![],
        pk_columns: vec!["id".into()],
        delimiter: None,
        has_header: true,
        null_literal: None,
        infer_hive_partitions: true,
        batch_size: 2, // exercises chunked streaming across rows in a single file!
    };
    let mut jsrc = ObjectStoreFilesSource::from_source_config(Arc::clone(&backend), &src_cfg, 2).unwrap();
    let batches = read_all_source_batches(&mut jsrc, &tid);
    assert!(batches.len() >= 4, "expected chunked streaming batches (batch_size=2)");
    let mut seen_j = BTreeMap::new();
    for db in batches {
        let p = &db.payload;
        let ids = p.column(p.schema().index_of("id").unwrap()).as_any().downcast_ref::<Int64Array>().unwrap();
        let dts = p.column(p.schema().index_of("dt").unwrap()).as_any().downcast_ref::<StringViewArray>().unwrap();
        let regs = p.column(p.schema().index_of("region").unwrap()).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..p.num_rows() {
            seen_j.insert(
                ids.value(r),
                (
                    (!dts.is_null(r)).then(|| dts.value(r).to_string()),
                    (!regs.is_null(r)).then(|| regs.value(r).to_string()),
                ),
            );
        }
    }
    assert_eq!(seen_j.len(), 5);
    assert_eq!(seen_j[&4], (Some("2026-12-20".into()), Some("eu=1/2".into())));
    assert_eq!(seen_j[&5], (None, Some("ap".into())));

    // 2. Malformed JSONL with 1-bit dlq_mask isolation + 5-term Iron Ledger conservation!
    let mut dirty_payload = Vec::new();
    dirty_payload.extend_from_slice(b"{\"id\":10,\"amount\":10.0}\n");
    dirty_payload.extend_from_slice(b"{broken_json_syntax\n");
    dirty_payload.extend_from_slice(b"{\"id\":\"NOT_AN_INT\",\"amount\":20.0}\n");
    dirty_payload.extend_from_slice(&[0xFF, 0xFE, b'\n']); // invalid UTF-8 line!
    dirty_payload.extend_from_slice(b"[1,2,3]\n"); // non-object JSON!
    dirty_payload.extend_from_slice(b"{\"id\":30,\"amount\":30.5}\n");
    backend.put("dirty_jsonl/dt=2026-12-20/region=us/part_0.jsonl", &dirty_payload).unwrap();

    let mut dirty_src = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "dirty_jsonl".into(), glob: None, format: FilesFormatSpec::Jsonl,
        explicit_schema: Some(Arc::clone(&schema)), pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 4, pipeline_id: 2,
    }).with_infer_hive_partitions(true);

    let mut pq_sink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "clean_out".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["region".into()], max_rows_per_file: 100, max_bytes_per_file: 64 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 2,
    });
    pq_sink.begin_epoch("ledger_e1", 1, WriteMode::Append).unwrap();

    let mut ledger = EpochIronLedger::new(1);
    for db in read_all_source_batches(&mut dirty_src, &tid) {
        ledger.source_rows += db.num_rows() as u64;
        let (valid_rb, dlq_rb) = db.split_for_egress().unwrap();
        if let Some(d) = dlq_rb {
            ledger.aux_dlq_rows += d.num_rows() as u64;
        }
        if valid_rb.num_rows() > 0 {
            pq_sink.write_op(SinkWriteOp::Append(&valid_rb)).unwrap();
        }
    }
    let ltok = pq_sink.prepare_epoch("ledger_e1", 1).unwrap();
    let lrec = pq_sink.commit_epoch(&ltok).unwrap();
    ledger.sink_committed_rows = lrec.physical_rows_written;

    assert_eq!(ledger.source_rows, 6);
    assert_eq!(ledger.aux_dlq_rows, 4, "4 malformed JSONL lines must isolate via 1-bit dlq_mask");
    assert_eq!(ledger.sink_committed_rows, 2, "2 clean rows must commit to Parquet sink");
    assert!(ledger.verify().is_ok(), "5-term Iron Ledger must conserve exactly");

    // 3. Hive-partitioned CSV write (exclude_partition_cols + rolling + custom null_literal) -> reconcile readback!
    let csv_cfg = FilesSinkConfig {
        path: Some(dir.path().to_path_buf()), s3: None, prefix: "csv_hive".into(),
        format: FilesFormatSpec::Csv, compression: FilesCompressionSpec::None,
        target_namespace: None, table_name: None, partition_by: vec!["region".into()],
        exclude_partition_cols: true, max_rows_per_file: 2, max_bytes_per_file: 64 * 1024,
        delimiter: Some(",".into()), write_header: true, null_literal: Some("\\N".into()),
        drop_column_policy: Default::default(), require_exact_once: false,
    };
    let mut csink = ObjectStoreFilesSink::from_sink_config(Arc::clone(&backend), &csv_cfg, &tid, 2).unwrap();
    csink.begin_epoch("c1", 1, WriteMode::Append).unwrap();
    csink.write_op(SinkWriteOp::Append(&rb)).unwrap();
    let ctok = csink.prepare_epoch("c1", 1).unwrap();
    assert_eq!(csink.commit_epoch(&ctok).unwrap().physical_rows_written, 5);
    assert_eq!(csink.last_written_keys().len(), 4);

    let mut csrc = ObjectStoreFilesSource::from_sink_config(
        Arc::clone(&backend), &csv_cfg, &tid, &["id".into()], 2,
    ).unwrap();
    let cbatches = read_all_source_batches(&mut csrc, &tid);
    let mut csv_rows = 0usize;
    let mut regions_seen = BTreeSet::new();
    for db in cbatches {
        csv_rows += db.num_rows();
        assert_eq!(db.dlq_count(), 0);
        let rc = db.payload.column(db.payload.schema().index_of("region").unwrap())
            .as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..db.num_rows() { regions_seen.insert(rc.value(r).to_string()); }
    }
    assert_eq!(csv_rows, 5);
    assert_eq!(regions_seen, BTreeSet::from(["ap".into(), "eu=1/2".into(), "us".into()]));
}

#[derive(Debug)]
struct ConcurrencyAndFaultBackend {
    inner: Arc<LocalFsBackend>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    put_count: AtomicUsize,
    sleep_ms: u64,
    fail_on_put: Option<usize>,
    failed_once: AtomicBool,
}

impl SyncObjectBackend for ConcurrencyAndFaultBackend {
    fn root_uri(&self) -> &str { self.inner.root_uri() }
    fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> { self.inner.get(rel) }
    fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
    fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> { self.inner.head(rel) }
    fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
    fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
    fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
        let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        let _ = self.max_in_flight.fetch_max(cur, Ordering::SeqCst);
        if self.sleep_ms > 0 { std::thread::sleep(Duration::from_millis(self.sleep_ms)); }
        let idx = self.put_count.fetch_add(1, Ordering::SeqCst);
        let res = if self.fail_on_put == Some(idx) && !self.failed_once.swap(true, Ordering::SeqCst) {
            Err(LakehouseError::Transport("injected parallel upload failure".into()))
        } else {
            self.inner.put_if_absent(rel, bytes, ev, nv)
        };
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        res
    }
}

#[test]
fn prepare_epoch_parallel_upload_abort_cleanup_crash_recovery_and_worker_fault_rollback() {
    let dir = ScopedTempDir::new("wave_a3_parallel_abort");
    let local = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tracked = Arc::new(ConcurrencyAndFaultBackend {
        inner: Arc::clone(&local),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
        put_count: AtomicUsize::new(0),
        sleep_ms: 25,
        fail_on_put: None,
        failed_once: AtomicBool::new(false),
    });
    let backend: Arc<dyn SyncObjectBackend> = tracked.clone();

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("part", DataType::Utf8View, false),
    ]));
    // 8 distinct partitions -> exercises 4-way parallel worker pool!
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from((0..16i64).collect::<Vec<_>>())),
        Arc::new(StringViewArray::from((0..16).map(|i| format!("p{}", i % 8)).collect::<Vec<_>>())),
    ]).unwrap();
    let tid = TableId::new("lake", "par_test");
    let make_cfg = || ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "par".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["part".into()], max_rows_per_file: 100, max_bytes_per_file: 64 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 11,
    };

    // 1. Prepare uploads 8 partitions in parallel (<= 4 workers) BEFORE commit_epoch, then abort_by_label deletes ALL!
    let mut sink = ObjectStoreFilesSink::new(Arc::clone(&backend), make_cfg());
    sink.begin_epoch("p1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok1 = sink.prepare_epoch("p1", 1).unwrap();
    assert_eq!(local.list_prefix("par").unwrap().len(), 8, "all 8 partition files must upload in prepare_epoch");
    let peak = tracked.max_in_flight.load(Ordering::SeqCst);
    assert!((2..=4).contains(&peak), "expected 2..=4 concurrent partition upload workers, got {peak}");

    sink.abort_by_label("p1", Some(&tok1)).unwrap();
    assert!(local.list_prefix("par").unwrap().is_empty(), "abort_by_label must delete all staged uncommitted files");

    // 2. Crash-recovery abort_by_label: prepare on sink A, then abort on brand-new sink B with only PreparedToken!
    sink.begin_epoch("p1_crash", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_crash = sink.prepare_epoch("p1_crash", 1).unwrap();
    assert_eq!(local.list_prefix("par").unwrap().len(), 8);
    let mut recovered_sink = ObjectStoreFilesSink::new(Arc::clone(&backend), make_cfg());
    recovered_sink.abort_by_label("p1_crash", Some(&tok_crash)).unwrap();
    assert!(local.list_prefix("par").unwrap().is_empty(), "crash-recovery abort must delete staged files via token");

    // 3. Commit epoch 1 cleanly, then duplicate replay must skip AND aborting duplicate replay MUST NOT delete committed files!
    sink.begin_epoch("p1_ok", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_ok = sink.prepare_epoch("p1_ok", 1).unwrap();
    let rec_ok = sink.commit_epoch(&tok_ok).unwrap();
    assert_eq!(rec_ok.physical_rows_written, 16);
    assert!(!rec_ok.skipped_duplicate);
    assert_eq!(local.list_prefix("par").unwrap().len(), 8);

    // Replay epoch 1: prepare detects all 8 already exist -> aborting replay must leave all 8 committed files intact!
    sink.begin_epoch("p1_dup", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_dup = sink.prepare_epoch("p1_dup", 1).unwrap();
    sink.abort_by_label("p1_dup", Some(&tok_dup)).unwrap();
    assert_eq!(local.list_prefix("par").unwrap().len(), 8, "aborting duplicate replay must NEVER delete committed files");

    // Replay epoch 1 and commit -> skipped_duplicate == true, physical_rows_written == 0!
    sink.begin_epoch("p1_dup2", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok_dup2 = sink.prepare_epoch("p1_dup2", 1).unwrap();
    let rec_dup = sink.commit_epoch(&tok_dup2).unwrap();
    assert!(rec_dup.skipped_duplicate);
    assert_eq!(rec_dup.physical_rows_written, 0);

    // 4. Mid-flight parallel worker failure during prepare_epoch MUST delete all partially uploaded keys!
    let fault_be: Arc<dyn SyncObjectBackend> = Arc::new(ConcurrencyAndFaultBackend {
        inner: Arc::clone(&local),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
        put_count: AtomicUsize::new(0),
        sleep_ms: 5,
        fail_on_put: Some(3),
        failed_once: AtomicBool::new(false),
    });
    let mut fault_sink = ObjectStoreFilesSink::new(fault_be, ObjectStoreFilesSinkConfig {
        prefix: "fault_ep".into(),
        ..make_cfg()
    });
    fault_sink.begin_epoch("f1", 2, WriteMode::Append).unwrap();
    fault_sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let err = fault_sink.prepare_epoch("f1", 2).unwrap_err();
    assert!(err.to_string().contains("injected parallel upload failure"), "unexpected err: {err}");
    assert!(
        local.list_prefix("fault_ep").unwrap().is_empty(),
        "mid-flight parallel worker failure must clean up all partially uploaded files"
    );
}

#[test]
fn typed_hive_partition_roundtrip_timestamp_decimal_bool_int_on_windows_safe_paths() {
    let dir = ScopedTempDir::new("wave_a3_typed_hive");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("lake", "typed_hive");
    let ts_val = 1_766_217_974_123_456i64; // 2025-12-20T08:06:14.123456Z
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("yr", DataType::Int32, false),
        Field::new("ok", DataType::Boolean, false),
        Field::new("rate", DataType::Decimal128(10, 2), false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))), false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![100, 200])),
        Arc::new(Int32Array::from(vec![2026, 2026])),
        Arc::new(BooleanArray::from(vec![true, false])),
        Arc::new(Decimal128Array::from(vec![12345, -50]).with_precision_and_scale(10, 2).unwrap()),
        Arc::new(TimestampMicrosecondArray::from(vec![ts_val, ts_val]).with_timezone("UTC")),
    ]).unwrap();

    let mut sink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "typed".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["yr".into(), "ok".into(), "rate".into(), "ts".into()],
        max_rows_per_file: 100, max_bytes_per_file: 64 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 4,
    }).with_exclude_partition_cols(true);

    sink.begin_epoch("t1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
    let tok = sink.prepare_epoch("t1", 1).unwrap();
    assert_eq!(sink.commit_epoch(&tok).unwrap().physical_rows_written, 2);
    assert_eq!(sink.last_written_keys().len(), 2);

    let mut src = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "typed".into(), glob: None, format: FilesFormatSpec::Parquet,
        explicit_schema: Some(Arc::clone(&schema)), pk_columns: vec!["id".into()],
        delimiter: b',', has_header: true, null_literal: None, batch_size: 16, pipeline_id: 4,
    }).with_infer_hive_partitions(true);

    let mut got = BTreeMap::new();
    for db in read_all_source_batches(&mut src, &tid) {
        let p = &db.payload;
        let ids = p.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let yrs = p.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
        let oks = p.column(2).as_any().downcast_ref::<BooleanArray>().unwrap();
        let rates = p.column(3).as_any().downcast_ref::<Decimal128Array>().unwrap();
        let tss = p.column(4).as_any().downcast_ref::<TimestampMicrosecondArray>().unwrap();
        for r in 0..p.num_rows() {
            got.insert(ids.value(r), (yrs.value(r), oks.value(r), rates.value(r), tss.value(r)));
        }
    }
    assert_eq!(got.len(), 2);
    assert_eq!(got[&100], (2026, true, 12345, ts_val));
    assert_eq!(got[&200], (2026, false, -50, ts_val));
}

#[test]
fn files_source_hive_watermark_no_double_get_and_writer_zero_pre_head() {
    use std::sync::Mutex;

    #[derive(Debug)]
    struct SpyFsBackend {
        inner: LocalFsBackend,
        heads: Mutex<Vec<String>>,
        gets: Mutex<Vec<String>>,
        fail_put_once: AtomicBool,
    }

    impl SyncObjectBackend for SpyFsBackend {
        fn root_uri(&self) -> &str { self.inner.root_uri() }
        fn get(&self, rel: &str) -> Result<Vec<u8>, LakehouseError> {
            self.gets.lock().unwrap().push(rel.to_string());
            self.inner.get(rel)
        }
        fn get_if_exists(&self, rel: &str) -> Result<Option<Vec<u8>>, LakehouseError> { self.inner.get_if_exists(rel) }
        fn head(&self, rel: &str) -> Result<Option<ObjectMetaInfo>, LakehouseError> {
            self.heads.lock().unwrap().push(rel.to_string());
            self.inner.head(rel)
        }
        fn put(&self, rel: &str, bytes: &[u8]) -> Result<(), LakehouseError> { self.inner.put(rel, bytes) }
        fn put_if_absent(&self, rel: &str, bytes: &[u8], ev: u64, nv: u64) -> Result<(), LakehouseError> {
            if self.fail_put_once.swap(false, Ordering::SeqCst) {
                // Simulate ambiguous timeout AFTER object was written on server!
                self.inner.put(rel, bytes)?;
                return Err(LakehouseError::Transport("simulated PUT timeout after server write".into()));
            }
            self.inner.put_if_absent(rel, bytes, ev, nv)
        }
        fn delete(&self, rel: &str) -> Result<(), LakehouseError> { self.inner.delete(rel) }
        fn list_prefix(&self, prefix: &str) -> Result<Vec<ObjectMetaInfo>, LakehouseError> { self.inner.list_prefix(prefix) }
    }

    let dir = ScopedTempDir::new("p1_15_files_hive_wm");
    let spy = Arc::new(SpyFsBackend {
        inner: LocalFsBackend::open_or_create(dir.path()).unwrap(),
        heads: Mutex::new(Vec::new()),
        gets: Mutex::new(Vec::new()),
        fail_put_once: AtomicBool::new(false),
    });
    let backend: Arc<dyn SyncObjectBackend> = spy.clone();
    let tid = TableId::new("lake", "events_wm");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dt", DataType::Utf8View, false),
    ]));

    // 1. Writer does ZERO pre-HEAD calls before put_if_absent; on transient non-412 PUT error,
    //    proven-created sibling keys are rolled back while the ambiguous/unproven key is NOT deleted
    //    (preventing already-committed file deletion on crash-recovery replay!).
    let mut sink = ObjectStoreFilesSink::new(Arc::clone(&backend), ObjectStoreFilesSinkConfig {
        table_id: tid.clone(), prefix: "wh".into(), format: FilesFormatSpec::Parquet,
        partition_by: vec!["dt".into()], max_rows_per_file: 100, max_bytes_per_file: 64 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 1,
    });
    let b1 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![1, 2])),
        Arc::new(StringViewArray::from(vec!["2026-12-20", "2026-12-21"])),
    ]).unwrap();
    spy.fail_put_once.store(true, Ordering::SeqCst);
    sink.begin_epoch("ep_fail", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    assert!(sink.prepare_epoch("ep_fail", 1).is_err());
    // Ambiguous failed key may remain if it landed on server, while sibling Ok(()) partition was rolled back
    assert!(backend.list_prefix("wh").unwrap().len() <= 1);

    // Retry epoch 1 succeeds idempotently writing both dt=2026-12-20 and dt=2026-12-21 with ZERO HEAD calls!
    spy.heads.lock().unwrap().clear();
    sink.begin_epoch("ep1", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    let tok1 = sink.prepare_epoch("ep1", 1).unwrap();
    sink.commit_epoch(&tok1).unwrap();
    assert!(spy.heads.lock().unwrap().is_empty(), "files_writer must skip redundant pre-HEAD before CAS put_if_absent");
    let committed_keys: Vec<String> = backend.list_prefix("wh").unwrap().into_iter().map(|m| m.key).collect();
    assert_eq!(committed_keys.len(), 2);

    // Crash-recovery replay of ALREADY-COMMITTED epoch 1 hitting transient 503/timeout MUST NOT delete committed files!
    spy.fail_put_once.store(true, Ordering::SeqCst);
    sink.begin_epoch("ep1_replay", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
    assert!(sink.prepare_epoch("ep1_replay", 1).is_err());
    let keys_after_replay_err: Vec<String> = backend.list_prefix("wh").unwrap().into_iter().map(|m| m.key).collect();
    assert_eq!(
        keys_after_replay_err, committed_keys,
        "transient non-412 PUT error on replay MUST NEVER delete already-committed epoch files!"
    );

    // 2. Read epoch 1 with schema inference: file 0 MUST be fetched only ONCE across table_spec() + read_split()!
    spy.gets.lock().unwrap().clear();
    let mut src1 = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "wh".into(), glob: None, format: FilesFormatSpec::Parquet,
        explicit_schema: None, pk_columns: vec!["id".into()], delimiter: b',', has_header: true,
        null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    let rows1: Vec<i64> = read_all_source_batches(&mut src1, &tid)
        .into_iter()
        .flat_map(|db| db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
        .collect();
    assert_eq!(rows1.len(), 2);
    let gets = spy.gets.lock().unwrap().clone();
    assert_eq!(gets.len(), 2, "expected exactly 1 GET per file (no double download of file 0): {gets:?}");
    let hw1 = src1.incremental_high_water(&tid).unwrap().expect("hw1");

    // 3. Epoch 2 writes a new file into EARLIER partition dt=2026-12-20 AND brand-new earlier partition dt=2026-12-19!
    let b2 = RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![3, 4])),
        Arc::new(StringViewArray::from(vec!["2026-12-20", "2026-12-19"])),
    ]).unwrap();
    sink.begin_epoch("ep2", 2, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
    let tok2 = sink.prepare_epoch("ep2", 2).unwrap();
    sink.commit_epoch(&tok2).unwrap();

    let mut src2 = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "wh".into(), glob: None, format: FilesFormatSpec::Parquet,
        explicit_schema: None, pk_columns: vec!["id".into()], delimiter: b',', has_header: true,
        null_literal: None, batch_size: 16, pipeline_id: 1,
    });
    src2.configure_incremental_from(&tid, Some(&hw1)).unwrap();
    let mut rows2: Vec<i64> = read_all_source_batches(&mut src2, &tid)
        .into_iter()
        .flat_map(|db| db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
        .collect();
    rows2.sort_unstable();
    assert_eq!(rows2, vec![3, 4], "earlier Hive partitions (2026-12-19, 2026-12-20) must NOT be skipped by watermark!");
}

#[cfg(feature = "formats")]
#[test]
fn files_source_csv_no_header_generates_col_names_and_streams_chunks() {
    let dir = ScopedTempDir::new("p1_15_csv_no_hdr");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("raw", "csv_no_hdr");
    let mut csv = String::new();
    for i in 1..=10 {
        csv.push_str(&format!("{i},item_{i},val_{i}\n"));
    }
    backend.put("csv_data/batch.csv", csv.as_bytes()).unwrap();

    let mut src = ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
        table_id: tid.clone(), prefix: "csv_data".into(), glob: None, format: FilesFormatSpec::Csv,
        explicit_schema: None, pk_columns: Vec::new(), delimiter: b',', has_header: false,
        null_literal: None, batch_size: 3, pipeline_id: 1,
    });
    let spec = src.table_spec(&tid).unwrap();
    let cols: Vec<&str> = spec.schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(cols, vec!["col_0", "col_1", "col_2"], "has_header=false must generate col_0..col_N");

    let batches = read_all_source_batches(&mut src, &tid);
    let chunk_sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
    assert_eq!(chunk_sizes, vec![3, 3, 3, 1], "CSV must stream in batch_size=3 chunks without dropping row 0");
    let first_val = batches[0].payload.column(0).as_any().downcast_ref::<StringViewArray>().unwrap().value(0);
    assert_eq!(first_val, "1", "row 0 must be preserved as data, not consumed as header");
}

#[test]
fn files_incremental_cursor_legacy_v1_upgrade_no_stall_no_archive_replay_and_prefix_slash() {
    use deltaring_connector::OpaqueCursor;
    use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

    let dir = ScopedTempDir::new("r1_p0_1_v1_cursor");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("lake", "orders");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let write_pq = |key: &str, id: i64| {
        let rb = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from(vec![id]))]).unwrap();
        let (bytes, _) = export_batches_to_parquet_with_metadata(&[rb], ParquetFloatEncoding::Plain, false).unwrap().unwrap();
        backend.put(key, &bytes).unwrap();
    };

    // Historical archive + unrelated sibling prefix `orders_staging/` (must be ignored by `orders/`!)
    write_pq("orders/dt=2026-12-18/p0.parquet", 1);
    write_pq("orders/dt=2026-12-19/p0.parquet", 2);
    write_pq("orders_staging/dt=2026-12-25/p9.parquet", 999);

    let make_src = || {
        ObjectStoreFilesSource::new(Arc::clone(&backend), ObjectStoreFilesSourceConfig {
            table_id: tid.clone(), prefix: "orders/".into(), glob: None, format: FilesFormatSpec::Parquet,
            explicit_schema: Some(Arc::clone(&schema)), pk_columns: vec!["id".into()], delimiter: b',',
            has_header: true, null_literal: None, batch_size: 16, pipeline_id: 1,
        })
    };

    // 1. Load legacy v1 raw cursor ("orders/dt=2026-12-19/p0.parquet") on a 0-new-file poll
    let legacy_v1 = OpaqueCursor::opaque_token(b"orders/dt=2026-12-19/p0.parquet".to_vec());
    let mut s0 = make_src();
    s0.configure_incremental_from(&tid, Some(&legacy_v1)).unwrap();
    assert!(read_all_source_batches(&mut s0, &tid).is_empty(), "0 new files should emit 0 rows (and ignore orders_staging/)");
    let hw_after_empty = s0.incremental_high_water(&tid).unwrap().expect("cursor must persist across 0-file poll");

    // 2. New file arrives -> next run from hw_after_empty MUST NOT stall and MUST NOT replay archive!
    write_pq("orders/dt=2026-12-20/p0.parquet", 3);
    let mut s1 = make_src();
    s1.configure_incremental_from(&tid, Some(&hw_after_empty)).unwrap();
    let ids1: Vec<i64> = read_all_source_batches(&mut s1, &tid)
        .into_iter()
        .flat_map(|db| db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
        .collect();
    assert_eq!(ids1, vec![3], "v1->v2 upgrade after 0-file poll must ingest only new file id=3 without stall or archive replay");
    let hw_after_one = s1.incremental_high_water(&tid).unwrap().expect("hw_after_one");

    // 3. Subsequent poll with NO new files MUST NOT duplicate historical archive (<= old v1 key)!
    let mut s2 = make_src();
    s2.configure_incremental_from(&tid, Some(&hw_after_one)).unwrap();
    assert!(
        read_all_source_batches(&mut s2, &tid).is_empty(),
        "v1->v2 upgrade after 1+ file poll must NEVER re-ingest historical archive <= legacy_floor"
    );

    // 4. Late-arriving file > legacy_floor in earlier partition dt=2026-12-19/p1.parquet IS ingested!
    write_pq("orders/dt=2026-12-19/p1.parquet", 4);
    let mut s3 = make_src();
    s3.configure_incremental_from(&tid, Some(&hw_after_one)).unwrap();
    let ids3: Vec<i64> = read_all_source_batches(&mut s3, &tid)
        .into_iter()
        .flat_map(|db| db.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
        .collect();
    assert_eq!(ids3, vec![4]);
}

#[test]
fn p1_files_sink_rejects_overwrite_table_and_overwrite_partition() {
    use deltaring_connector::ConnectorError;

    let dir = ScopedTempDir::new("files_reject_ow");
    let backend: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(dir.path()).unwrap());
    let tid = TableId::new("lake", "events");
    let mut sink = ObjectStoreFilesSink::new(backend, ObjectStoreFilesSinkConfig {
        table_id: tid, prefix: "events".into(), format: FilesFormatSpec::Parquet,
        partition_by: Vec::new(), max_rows_per_file: 1000, max_bytes_per_file: 1024 * 1024,
        delimiter: b',', write_header: true, null_literal: None, pipeline_id: 1,
    });
    assert!(matches!(
        sink.begin_epoch("ow1", 1, WriteMode::OverwriteTable),
        Err(ConnectorError::PreflightRejected(_))
    ));
    assert!(matches!(
        sink.begin_epoch("ow2", 2, WriteMode::OverwritePartition("dt=2026-01-01".into())),
        Err(ConnectorError::PreflightRejected(_))
    ));
}


