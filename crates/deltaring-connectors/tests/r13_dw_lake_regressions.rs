//! Round 13 Regression Suite for Lakehouse & Dialects (2 P0 + 2 P1).
//!
//! Covers:
//! - P0-1: Iceberg `project_parquet_batch_by_field_id` never falling back to column-name match
//!   against a source Parquet column carrying a different `PARQUET:field_id` (`DROP+re-ADD`,
//!   re-typed `DROP+re-ADD`, `RENAME+ADD`, compaction, and legacy non-Iceberg Parquet fallback).
//! - P0-2: Iceberg `truncate[W]` / `bucket[N]` `<= 0` guards and saturating signed-int `MIN`
//!   truncation without debug panic or release positive wraparound.
//! - P1-1: `SyncIcebergTransactionalSink::try_prepare_initial_load_stream` falling back to
//!   `prepare_standard_epoch` when a batch omits or widens a DDL-created `NOT NULL` column.
//! - P1-2: `AdbcDialectSource` persisting `rowversion_low` (with legacy JSON `0` fallback) and
//!   honoring persisted `rowid_range` across restarts without `.with_rowid_splits(true)`.

#![forbid(unsafe_code)]

#[cfg(feature = "lakehouse")]
mod p0_1_p0_2_p1_1_lakehouse {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        ColumnEvolution, IcebergPartitionFieldSpec, SinkSchemaAdmin, SinkWriteOp, SourceMetadata,
        SplitEnumerator, SplitReader, TableId, TableSchemaPlan, TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::lakehouse::avro_ocf::{
        decode_manifest_list, encode_manifest_list, ManifestDataFile, ManifestEntryRecord,
        ManifestListEntry,
    };
    use deltaring_connectors::lakehouse::iceberg_backend::{
        load_latest_metadata_from_backend, SyncIcebergTransactionalSink, SyncIcebergV2Committer,
    };
    use deltaring_connectors::lakehouse::iceberg_backend_source::SyncIcebergV2Source;
    use deltaring_connectors::lakehouse::iceberg_compact::{
        compact_iceberg_table, IcebergCompactionConfig,
    };
    use deltaring_connectors::lakehouse::iceberg_model::{
        IcebergField, IcebergPartitionSpec, IcebergSchema, IcebergSnapshot,
        IcebergSnapshotLogEntry, TableMetadataV2,
    };
    use deltaring_connectors::lakehouse::iceberg_partition::{
        encode_partitioned_manifest_file, eval_partition_value, PartitionTransform, PartitionValue,
    };
    use deltaring_connectors::lakehouse::{LocalFsBackend, SyncObjectBackend};
    use deltaring_connectors::LakehouseError;
    use deltaring_ring::{export_batches_to_parquet_with_metadata, ParquetFloatEncoding};

    struct TmpDir(PathBuf);
    impl TmpDir {
        fn new(tag: &str) -> Self {
            let p = std::env::temp_dir().join(format!(
                "deltaring_r13_{tag}_{}_{}",
                std::process::id(),
                SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos()
            ));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
    }

    fn scan_all_batches(be: &Arc<dyn SyncObjectBackend>, tid: &TableId) -> Vec<RecordBatch> {
        let mut src = SyncIcebergV2Source::open(Arc::clone(be), tid.clone()).unwrap();
        let spec = src.table_spec(tid).unwrap();
        let (mut cur, mut out) = (None, Vec::new());
        while let Some((sp, next_c)) = src.next_split(&spec, cur.as_ref(), 100_000).unwrap() {
            for item in src.read_split(&spec, &sp).unwrap() {
                out.push(item.unwrap().payload);
            }
            cur = Some(next_c);
        }
        out
    }

    fn collect_id_opt_str(batches: &[RecordBatch]) -> Vec<(i64, Option<String>)> {
        let mut rows = Vec::new();
        for b in batches {
            let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let tags = b.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..b.num_rows() {
                rows.push((ids.value(r), (!tags.is_null(r)).then(|| tags.value(r).to_string())));
            }
        }
        rows.sort_by_key(|r| r.0);
        rows
    }

    #[test]
    fn p0_1_drop_and_readd_same_type_never_resurrects_on_read_or_compaction() {
        let dir = TmpDir::new("p0_1_same_type");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let tid = TableId::new("default", "t_same");
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_same", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), Vec::new(), committer);
        sink.set_commit_timestamp_ms(1_700_000_001_000);

        let sc1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, true),
        ]));
        let b1 = RecordBatch::try_new(
            Arc::clone(&sc1),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("old_v1"), Some("old_v2")])),
            ],
        ).unwrap();
        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
        let t1 = sink.prepare_epoch("e1", 1).unwrap();
        sink.commit_epoch(&t1).unwrap();

        // Explicit DDL: DROP tag (id=2) + re-ADD tag (fresh id=3, same Utf8View type)
        sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::DropColumn { name: "tag".into() }])).unwrap();
        sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
            field: Field::new("tag", DataType::Utf8View, true),
        }])).unwrap();
        let meta = sink.committer().current_metadata().unwrap();
        let act = meta.schemas.iter().find(|s| s.schema_id == meta.current_schema_id).unwrap();
        assert_eq!(act.fields.iter().find(|f| f.name == "tag").unwrap().id, 3);

        // Epoch 2 writes new tag under field_id=3
        let b2 = RecordBatch::try_new(
            sc1,
            vec![
                Arc::new(Int64Array::from(vec![3])),
                Arc::new(StringViewArray::from(vec![Some("new_v3")])),
            ],
        ).unwrap();
        sink.set_commit_timestamp_ms(1_700_000_002_000);
        sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
        let t2 = sink.prepare_epoch("e2", 2).unwrap();
        sink.commit_epoch(&t2).unwrap();

        let expected = vec![(1, None), (2, None), (3, Some("new_v3".into()))];
        assert_eq!(collect_id_opt_str(&scan_all_batches(&be, &tid)), expected, "read must NOT resurrect dropped tag");

        // Compaction must NOT bake old field_id=2 values into new field_id=3!
        let rep = compact_iceberg_table(&be, "t_same", &IcebergCompactionConfig {
            min_input_files: 1, committed_at_ms: Some(1_700_000_003_000), ..Default::default()
        }).unwrap();
        assert_eq!(rep.output_rows, 3);
        assert_eq!(collect_id_opt_str(&scan_all_batches(&be, &tid)), expected, "compaction must NOT resurrect dropped tag");
    }

    #[test]
    fn p0_1_drop_and_readd_retyped_column_never_crashes_or_casts() {
        let dir = TmpDir::new("p0_1_retype");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let tid = TableId::new("default", "t_retype");
        let committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_retype", Vec::new()).unwrap();
        let mut sink = SyncIcebergTransactionalSink::new(tid.clone(), Vec::new(), committer);
        sink.set_commit_timestamp_ms(1_700_000_001_000);

        let sc_str = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, true),
        ]));
        let b1 = RecordBatch::try_new(
            sc_str,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("not_an_int"), Some("999")])),
            ],
        ).unwrap();
        sink.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b1)).unwrap();
        let t1 = sink.prepare_epoch("e1", 1).unwrap();
        sink.commit_epoch(&t1).unwrap();

        // DROP tag(string, id=2) + ADD tag(long, id=3)
        sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::DropColumn { name: "tag".into() }])).unwrap();
        sink.apply_plan(&tid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::AddColumn {
            field: Field::new("tag", DataType::Int64, true),
        }])).unwrap();

        let sc_i64 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Int64, true),
        ]));
        let b2 = RecordBatch::try_new(
            sc_i64,
            vec![Arc::new(Int64Array::from(vec![3])), Arc::new(Int64Array::from(vec![Some(42)]))],
        ).unwrap();
        sink.set_commit_timestamp_ms(1_700_000_002_000);
        sink.begin_epoch("e2", 2, WriteMode::Append).unwrap();
        sink.write_op(SinkWriteOp::Append(&b2)).unwrap();
        let t2 = sink.prepare_epoch("e2", 2).unwrap();
        sink.commit_epoch(&t2).unwrap();

        let collect_i64 = |batches: &[RecordBatch]| {
            let mut rows = Vec::new();
            for b in batches {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let tags = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                for r in 0..b.num_rows() {
                    rows.push((ids.value(r), (!tags.is_null(r)).then(|| tags.value(r))));
                }
            }
            rows.sort_by_key(|r| r.0);
            rows
        };
        let expected = vec![(1, None), (2, None), (3, Some(42))];
        assert_eq!(collect_i64(&scan_all_batches(&be, &tid)), expected);

        let rep = compact_iceberg_table(&be, "t_retype", &IcebergCompactionConfig {
            min_input_files: 1, committed_at_ms: Some(1_700_000_003_000), ..Default::default()
        }).unwrap();
        assert_eq!(rep.output_rows, 3);
        assert_eq!(collect_i64(&scan_all_batches(&be, &tid)), expected);
    }

    #[test]
    fn p0_1_rename_plus_add_and_legacy_parquet_without_field_ids() {
        let dir = TmpDir::new("p0_1_rename");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let tid = TableId::new("default", "t_ren");
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_ren", Vec::new()).unwrap();

        // Epoch 1 writes [id(1), col_a(2)]
        let sc0 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("col_a", DataType::Utf8View, true),
        ]));
        let b1 = RecordBatch::try_new(
            sc0,
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec![Some("orig_a")]))],
        ).unwrap();
        committer.commit_append_batches(1, 1_700_000_001_000, &[b1]).unwrap();

        // Simulate Iceberg RENAME col_a(2)->col_b(2) + ADD col_a(3) in metadata v2
        let (v1, mut meta, _) = load_latest_metadata_from_backend(be.as_ref()).unwrap().unwrap();
        meta.schemas.push(IcebergSchema {
            schema_type: "struct".into(),
            schema_id: 1,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 2, name: "col_b".into(), required: false, field_type: "string".into() },
                IcebergField { id: 3, name: "col_a".into(), required: false, field_type: "string".into() },
            ],
        });
        meta.current_schema_id = 1;
        meta.last_column_id = 3;
        let v2 = v1 + 1;
        be.put(&format!("metadata/v{v2}.metadata.json"), &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        be.put("metadata/version-hint.text", format!("{v2}\n").as_bytes()).unwrap();

        // Epoch 2 writes [id(1), col_b(2), col_a(3)] under schema_id=1
        let mut committer2 = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_ren", Vec::new()).unwrap();
        let sc1 = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("col_b", DataType::Utf8View, true),
            Field::new("col_a", DataType::Utf8View, true),
        ]));
        let b2 = RecordBatch::try_new(
            sc1,
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringViewArray::from(vec![Some("b2")])),
                Arc::new(StringViewArray::from(vec![Some("a2")])),
            ],
        ).unwrap();
        committer2.commit_append_batches(2, 1_700_000_002_000, &[b2]).unwrap();

        let collect3 = |batches: &[RecordBatch]| {
            let mut rows = Vec::new();
            for b in batches {
                let ids = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let cb = b.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
                let ca = b.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
                for r in 0..b.num_rows() {
                    rows.push((
                        ids.value(r),
                        (!cb.is_null(r)).then(|| cb.value(r).to_string()),
                        (!ca.is_null(r)).then(|| ca.value(r).to_string()),
                    ));
                }
            }
            rows.sort_by_key(|r| r.0);
            rows
        };
        let expected = vec![
            (1, Some("orig_a".into()), None),
            (2, Some("b2".into()), Some("a2".into())),
        ];
        assert_eq!(collect3(&scan_all_batches(&be, &tid)), expected, "RENAME+ADD must NOT duplicate old col_a into new col_a(3)");

        compact_iceberg_table(&be, "t_ren", &IcebergCompactionConfig {
            min_input_files: 1, committed_at_ms: Some(1_700_000_003_000), ..Default::default()
        }).unwrap();
        assert_eq!(collect3(&scan_all_batches(&be, &tid)), expected);

        // Legacy non-Iceberg Parquet (zero PARQUET:field_id metadata) still matches by column name!
        let ldir = TmpDir::new("p0_1_legacy");
        let lbe: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&ldir.0).unwrap());
        let leg_sc = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, true),
        ]));
        let leg_b = RecordBatch::try_new(
            leg_sc,
            vec![Arc::new(Int64Array::from(vec![10])), Arc::new(StringViewArray::from(vec![Some("legacy_ok")]))],
        ).unwrap();
        let (pq_bytes, _) = export_batches_to_parquet_with_metadata(&[leg_b], ParquetFloatEncoding::Plain, true).unwrap().unwrap();
        lbe.put("data/legacy.parquet", &pq_bytes).unwrap();
        let loc = lbe.root_uri().trim_end_matches('/').to_string();
        let schema0 = IcebergSchema {
            schema_type: "struct".into(),
            schema_id: 0,
            fields: vec![
                IcebergField { id: 1, name: "id".into(), required: true, field_type: "long".into() },
                IcebergField { id: 2, name: "tag".into(), required: false, field_type: "string".into() },
            ],
        };
        let entry = ManifestEntryRecord {
            status: 1, snapshot_id: Some(1), sequence_number: Some(1), file_sequence_number: Some(1),
            data_file: ManifestDataFile {
                content: 0, file_path: format!("{loc}/data/legacy.parquet"), file_format: "PARQUET".into(),
                record_count: 1, file_size_in_bytes: pq_bytes.len() as i64,
                column_sizes: None, value_counts: None, null_value_counts: None, nan_value_counts: None,
                lower_bounds: None, upper_bounds: None, key_metadata: None, split_offsets: None,
                equality_ids: None, sort_order_id: Some(0),
            },
        };
        let mf = encode_partitioned_manifest_file(&[(entry, Vec::new())], &serde_json::to_string(&schema0).unwrap(), 0, 0, &[], b"data");
        lbe.put("metadata/m0.avro", &mf).unwrap();
        let ml = encode_manifest_list(&[ManifestListEntry {
            manifest_path: format!("{loc}/metadata/m0.avro"), manifest_length: mf.len() as i64,
            partition_spec_id: 0, content: 0, sequence_number: 1, min_sequence_number: 1, added_snapshot_id: 1,
            added_files_count: 1, existing_files_count: 0, deleted_files_count: 0,
            added_rows_count: 1, existing_rows_count: 0, deleted_rows_count: 0, partitions: Some(Vec::new()), key_metadata: None,
        }], 1, None, 1);
        lbe.put("metadata/ml0.avro", &ml).unwrap();
        let meta = TableMetadataV2 {
            format_version: 2, table_uuid: "00000000-0000-4000-8000-000000000001".into(), location: loc.clone(),
            last_sequence_number: 1, last_updated_ms: 1, last_column_id: 2, current_schema_id: 0, schemas: vec![schema0],
            default_spec_id: 0, partition_specs: vec![IcebergPartitionSpec { spec_id: 0, fields: Vec::new() }],
            last_partition_id: 999, default_sort_order_id: 0, sort_orders: Vec::new(), properties: Default::default(),
            current_snapshot_id: Some(1), refs: Default::default(),
            snapshots: vec![IcebergSnapshot {
                snapshot_id: 1, parent_snapshot_id: None, sequence_number: 1, timestamp_ms: 1,
                manifest_list: format!("{loc}/metadata/ml0.avro"), schema_id: 0,
                summary: [("operation".into(), "append".into())].into_iter().collect(),
            }],
            snapshot_log: vec![IcebergSnapshotLogEntry { timestamp_ms: 1, snapshot_id: 1 }],
            metadata_log: Vec::new(),
        };
        lbe.put("metadata/v1.metadata.json", &serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
        lbe.put("metadata/version-hint.text", b"1\n").unwrap();
        let ltid = TableId::new("default", "t_leg");
        assert_eq!(collect_id_opt_str(&scan_all_batches(&lbe, &ltid)), vec![(10, Some("legacy_ok".into()))]);
    }

    #[test]
    fn p0_2_truncate_min_int_monotonic_and_non_positive_param_guards() {
        let i32s = Int32Array::from(vec![
            Some(i32::MIN), Some(i32::MIN + 1), Some(i32::MIN + 7), Some(i32::MIN + 8),
            Some(-11), Some(-10), Some(-1), Some(0), Some(1), Some(9), Some(10), Some(i32::MAX), None,
        ]);
        for bad in [PartitionTransform::Truncate(0), PartitionTransform::Truncate(-10), PartitionTransform::Bucket(0), PartitionTransform::Bucket(-4)] {
            assert!(matches!(eval_partition_value(&i32s, 0, bad), Err(LakehouseError::InvalidInput(_))), "expected error for {bad:?}");
            assert!(matches!(eval_partition_value(&i32s, 12, bad), Err(LakehouseError::InvalidInput(_))), "expected error on null row for {bad:?}");
        }
        for w in [1, 10, 100, 1000, i32::MAX] {
            let mut prev: Option<i32> = None;
            for r in 0..12 {
                let PartitionValue::Int(t) = eval_partition_value(&i32s, r, PartitionTransform::Truncate(w)).unwrap() else { panic!("int") };
                if i32s.value(r) < 0 { assert!(t <= 0, "negative i32 wrapped positive for w={w}: {t}"); }
                if let Some(p) = prev { assert!(p <= t, "non-monotonic i32 truncate[{w}]: {p} > {t}"); }
                prev = Some(t);
            }
        }
        assert_eq!(eval_partition_value(&i32s, 0, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(i32::MIN));
        assert_eq!(eval_partition_value(&i32s, 2, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(i32::MIN));
        assert_eq!(eval_partition_value(&i32s, 3, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Int(i32::MIN + 8));

        let i64s = Int64Array::from(vec![
            i64::MIN, i64::MIN + 1, i64::MIN + 7, i64::MIN + 8, -11, -10, -1, 0, 1, 15, i64::MAX,
        ]);
        for w in [1, 10, 100, 1000, i32::MAX] {
            let mut prev: Option<i64> = None;
            for r in 0..i64s.len() {
                let PartitionValue::Long(t) = eval_partition_value(&i64s, r, PartitionTransform::Truncate(w)).unwrap() else { panic!("long") };
                if i64s.value(r) < 0 { assert!(t <= 0, "negative i64 wrapped positive for w={w}: {t}"); }
                if let Some(p) = prev { assert!(p <= t, "non-monotonic i64 truncate[{w}]: {p} > {t}"); }
                prev = Some(t);
            }
        }
        assert_eq!(eval_partition_value(&i64s, 0, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Long(i64::MIN));
        assert_eq!(eval_partition_value(&i64s, 2, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Long(i64::MIN));
        assert_eq!(eval_partition_value(&i64s, 3, PartitionTransform::Truncate(10)).unwrap(), PartitionValue::Long(i64::MIN + 8));

        // End-to-end partitioned commit verifying PartitionFieldSummary lower/upper bounds remain sound
        let dir = TmpDir::new("p0_2_e2e");
        let be: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&dir.0).unwrap());
        let pspec = vec![IcebergPartitionFieldSpec { column: "k".into(), transform: "truncate[10]".into(), name: Some("k_t10".into()) }];
        let mut committer = SyncIcebergV2Committer::open_or_create(Arc::clone(&be), "t_trunc", pspec).unwrap();
        let sc = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
        let vals = vec![i64::MIN, i64::MIN + 7, i64::MIN + 8, -1, 0, 15];
        let b = RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vals.clone()))]).unwrap();
        committer.commit_append_batches(1, 1_700_000_001_000, &[b]).unwrap();
        let meta = committer.current_metadata().unwrap();
        let ml_rel = meta.snapshots[0]
            .manifest_list
            .strip_prefix(meta.location.trim_end_matches('/'))
            .unwrap()
            .trim_start_matches('/');
        let ml = decode_manifest_list(&be.get(ml_rel).unwrap()).unwrap();
        let sum = &ml[0].partitions.as_ref().unwrap()[0];
        assert_eq!(sum.lower_bound.as_deref(), Some(i64::MIN.to_le_bytes().as_slice()));
        assert_eq!(sum.upper_bound.as_deref(), Some(10i64.to_le_bytes().as_slice()));
        let mut got: Vec<i64> = scan_all_batches(&be, &TableId::new("default", "t_trunc"))
            .into_iter()
            .flat_map(|rb| rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().to_vec())
            .collect();
        got.sort_unstable();
        assert_eq!(got, vals);
    }

    #[test]
    fn p1_1_initial_load_stream_falls_back_on_absent_or_nullable_ddl_not_null_cols() {
        let ddl_sc = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, false),
        ]));
        let tid = TableId::new("default", "t_ddl");

        // 1) Empty DDL table with NOT NULL `tag`; Epoch 1 omits `tag` -> falls back & widens `tag` to optional
        let d1 = TmpDir::new("p1_1_omit");
        let be1: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d1.0).unwrap());
        let mut s1 = SyncIcebergTransactionalSink::new(
            tid.clone(), vec!["id".into()],
            SyncIcebergV2Committer::open_or_create(Arc::clone(&be1), "t_ddl", Vec::new()).unwrap(),
        );
        s1.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&ddl_sc), pk_columns: vec!["id".into()] }).unwrap();
        let b_omit = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        ).unwrap();
        s1.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        s1.write_op(SinkWriteOp::Append(&b_omit)).unwrap();
        let tok1 = s1.prepare_epoch("e1", 1).unwrap();
        s1.commit_epoch(&tok1).unwrap();
        let m1 = s1.committer().current_metadata().unwrap();
        let act1 = m1.schemas.iter().find(|s| s.schema_id == m1.current_schema_id).unwrap();
        assert!(!act1.fields.iter().find(|f| f.name == "tag").unwrap().required, "omitted NOT NULL col must widen to optional");
        assert_eq!(collect_id_opt_str(&scan_all_batches(&be1, &tid)), vec![(1, None), (2, None)]);

        // 2) Empty DDL table with NOT NULL `tag`; Epoch 1 Upsert has nullable `tag` with a NULL -> falls back cleanly
        let d2 = TmpDir::new("p1_1_null");
        let be2: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d2.0).unwrap());
        let mut s2 = SyncIcebergTransactionalSink::new(
            tid.clone(), vec!["id".into()],
            SyncIcebergV2Committer::open_or_create(Arc::clone(&be2), "t_ddl", Vec::new()).unwrap(),
        );
        s2.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&ddl_sc), pk_columns: vec!["id".into()] }).unwrap();
        let b_null = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("tag", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringViewArray::from(vec![Some("ok"), None])),
            ],
        ).unwrap();
        s2.begin_epoch("e1", 1, WriteMode::Upsert).unwrap();
        s2.write_op(SinkWriteOp::Upsert { batch: &b_null, changed_cols_mask: None }).unwrap();
        let tok2 = s2.prepare_epoch("e1", 1).unwrap();
        s2.commit_epoch(&tok2).unwrap();
        let m2 = s2.committer().current_metadata().unwrap();
        let act2 = m2.schemas.iter().find(|s| s.schema_id == m2.current_schema_id).unwrap();
        assert!(!act2.fields.iter().find(|f| f.name == "tag").unwrap().required);
        assert_eq!(collect_id_opt_str(&scan_all_batches(&be2, &tid)), vec![(1, Some("ok".into())), (2, None)]);

        // 3) Empty DDL table with NOT NULL `tag`; nullable batch column with 0 nulls STILL falls back to widen `required: false`
        let d3 = TmpDir::new("p1_1_nullable0");
        let be3: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d3.0).unwrap());
        let mut s3 = SyncIcebergTransactionalSink::new(
            tid.clone(), vec!["id".into()],
            SyncIcebergV2Committer::open_or_create(Arc::clone(&be3), "t_ddl", Vec::new()).unwrap(),
        );
        s3.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: Arc::clone(&ddl_sc), pk_columns: vec!["id".into()] }).unwrap();
        let b_nullable_zero = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("tag", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("no_nulls")])),
            ],
        ).unwrap();
        s3.begin_epoch("e1", 1, WriteMode::Append).unwrap();
        s3.write_op(SinkWriteOp::Append(&b_nullable_zero)).unwrap();
        let tok3 = s3.prepare_epoch("e1", 1).unwrap();
        s3.commit_epoch(&tok3).unwrap();
        let m3 = s3.committer().current_metadata().unwrap();
        let act3 = m3.schemas.iter().find(|s| s.schema_id == m3.current_schema_id).unwrap();
        assert!(!act3.fields.iter().find(|f| f.name == "tag").unwrap().required, "nullable batch col must widen required=true");

        // 4) Matching non-nullable cols + omitted optional col STILL uses InitialLoad fast path (0 equality deletes)
        let d4 = TmpDir::new("p1_1_fast");
        let be4: Arc<dyn SyncObjectBackend> = Arc::new(LocalFsBackend::open_or_create(&d4.0).unwrap());
        let ddl_opt = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8View, false),
            Field::new("opt", DataType::Utf8View, true),
        ]));
        let mut s4 = SyncIcebergTransactionalSink::new(
            tid.clone(), vec!["id".into()],
            SyncIcebergV2Committer::open_or_create(Arc::clone(&be4), "t_ddl", Vec::new()).unwrap(),
        );
        s4.apply_plan(&tid, &TableSchemaPlan::CreateTable { schema: ddl_opt, pk_columns: vec!["id".into()] }).unwrap();
        let b_fit = RecordBatch::try_new(
            ddl_sc,
            vec![
                Arc::new(Int64Array::from(vec![2, 1, 2])),
                Arc::new(StringViewArray::from(vec!["a", "b", "c"])),
            ],
        ).unwrap();
        s4.begin_epoch("e1", 1, WriteMode::Upsert).unwrap();
        s4.write_op(SinkWriteOp::Upsert { batch: &b_fit, changed_cols_mask: None }).unwrap();
        let tok4 = s4.prepare_epoch("e1", 1).unwrap();
        let rec4 = s4.commit_epoch(&tok4).unwrap();
        assert_eq!(rec4.physical_rows_written, 2);
        let m4 = s4.committer().current_metadata().unwrap();
        assert_eq!(m4.snapshots[0].summary.get("total-delete-files").map(String::as_str), Some("0"));
        let act4 = m4.schemas.iter().find(|s| s.schema_id == m4.current_schema_id).unwrap();
        assert!(act4.fields.iter().find(|f| f.name == "tag").unwrap().required);
    }
}

#[cfg(feature = "dialects")]
mod p1_2_dialects_cursor_restart {
    use std::collections::VecDeque;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        AdbcPortConfig, ConnectorError, NamespaceFilter, RdbmsDialect, SplitCursor,
        SplitEnumerator, SplitReader, TableId, TableSpec,
    };
    use deltaring_connectors::dialects::{
        AdbcDialectExecutor, AdbcDialectSource, OracleDialect, SqlServerDialect,
    };

    struct MockRowidExec {
        scn: u64,
        scn_queries: usize,
        lookahead_queue: VecDeque<Vec<&'static str>>,
        recorded: Vec<(String, Option<String>)>,
    }

    impl AdbcDialectExecutor for MockRowidExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
            if sql.contains("CURRENT_SCN") {
                self.scn_queries += 1;
                let sc = Arc::new(Schema::new(vec![Field::new("CURRENT_SCN", DataType::Int64, false)]));
                return Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![self.scn as i64]))]).unwrap()]);
            }
            let low0 = params.and_then(|p| p.column_by_name("low0")).map(|c| {
                c.as_any().downcast_ref::<StringViewArray>().unwrap().value(0).to_string()
            });
            self.recorded.push((sql.to_string(), low0));
            if sql.contains("ROWIDTOCHAR") {
                let rids = self.lookahead_queue.pop_front().unwrap_or_default();
                if rids.is_empty() { return Ok(Vec::new()); }
                let sc = Arc::new(Schema::new(vec![Field::new("_rowid", DataType::Utf8View, false)]));
                return Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(StringViewArray::from(rids))]).unwrap()]);
            }
            let sc = Arc::new(Schema::new(vec![Field::new("val", DataType::Int64, false)]));
            Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![99]))]).unwrap()])
        }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, _: &RecordBatch) -> Result<u64, ConnectorError> { Ok(0) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn p1_2_oracle_rowid_range_cursor_persists_across_restart_without_builder_flag() {
        let spec = TableSpec::new(
            TableId::new("HR", "HEAP_LOG"),
            Arc::new(Schema::new(vec![Field::new("val", DataType::Int64, false)])),
            Vec::new(),
        );
        let cfg = AdbcPortConfig { pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: Vec::new() };

        // Worker 1 with rowid_splits=true & consistent_snapshot=true emits Split 1 + cur1 (rowid_range=true)
        let mut src1 = AdbcDialectSource::new(
            OracleDialect::new(),
            MockRowidExec {
                scn: 12_345, scn_queries: 0,
                lookahead_queue: VecDeque::from([vec!["AAAR3sAAEAAAACXAAA", "AAAR3sAAEAAAACXAAB"]]),
                recorded: Vec::new(),
            },
            cfg.clone(),
        ).unwrap().with_consistent_snapshot(true).with_rowid_splits(true);
        let (_sp1, cur1) = src1.next_split(&spec, None, 100).unwrap().unwrap();
        assert_eq!(src1.executor().scn_queries, 1);

        // Worker 2 restarts FRESH WITHOUT `.with_rowid_splits(true)` or `.with_consistent_snapshot(true)`!
        let mut src2 = AdbcDialectSource::new(
            OracleDialect::new(),
            MockRowidExec {
                scn: 99_999, scn_queries: 0,
                lookahead_queue: VecDeque::from([vec!["AAAR3sAAEAAAACXAAC"]]),
                recorded: Vec::new(),
            },
            cfg,
        ).unwrap();
        let (sp2, cur2) = src2.next_split(&spec, Some(&cur1), 100).unwrap().unwrap();
        assert_eq!(src2.executor().scn_queries, 0, "must pin persisted SCN without re-querying");
        assert_eq!(src2.executor().recorded.len(), 1);
        assert!(src2.executor().recorded[0].0.contains("AS OF SCN 12345"), "sql={}", src2.executor().recorded[0].0);
        assert!(src2.executor().recorded[0].0.contains("WHERE ROWID > CHARTOROWID(:low0)"), "sql={}", src2.executor().recorded[0].0);
        assert_eq!(src2.executor().recorded[0].1.as_deref(), Some("AAAR3sAAEAAAACXAAA"));

        // read_split on Worker 2 must also issue bounded ROWID query, NEVER full-table scan!
        let batches: Vec<_> = src2.read_split(&spec, &sp2).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(src2.executor().recorded.len(), 2);
        assert!(src2.executor().recorded[1].0.contains("AS OF SCN 12345"));
        assert!(src2.executor().recorded[1].0.contains("WHERE ROWID > CHARTOROWID(:low0)"));
        assert!(src2.executor().recorded[1].0.contains("ORDER BY ROWID"));
        assert_eq!(src2.executor().recorded[1].1.as_deref(), Some("AAAR3sAAEAAAACXAAA"));
        assert!(src2.next_split(&spec, Some(&cur2), 100).unwrap().is_none());
    }

    struct MockMssqlExec {
        rv_upper: i64,
        rv_queries: usize,
        lookahead_rows: Vec<i64>,
        bound_windows: Vec<(i64, i64)>,
    }

    impl AdbcDialectExecutor for MockMssqlExec {
        fn list_tables(&mut self, _: &NamespaceFilter) -> Result<Vec<TableId>, ConnectorError> { Ok(Vec::new()) }
        fn inspect_table(&mut self, _: &dyn RdbmsDialect, _: &TableId) -> Result<Option<TableSpec>, ConnectorError> { Ok(None) }
        fn query_batches(&mut self, sql: &str, params: Option<&RecordBatch>) -> Result<Vec<RecordBatch>, ConnectorError> {
            if sql.contains("MIN_ACTIVE_ROWVERSION") {
                self.rv_queries += 1;
                let sc = Arc::new(Schema::new(vec![Field::new("safe_rv", DataType::Int64, false)]));
                return Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(vec![self.rv_upper]))]).unwrap()]);
            }
            if let Some(p) = params {
                let lo = p.column_by_name("rv_low").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                let hi = p.column_by_name("rv_high").unwrap().as_any().downcast_ref::<Int64Array>().unwrap().value(0);
                self.bound_windows.push((lo, hi));
            }
            let sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let rows = std::mem::take(&mut self.lookahead_rows);
            if rows.is_empty() { Ok(Vec::new()) } else { Ok(vec![RecordBatch::try_new(sc, vec![Arc::new(Int64Array::from(rows))]).unwrap()]) }
        }
        fn execute_sql(&mut self, _: &str) -> Result<(), ConnectorError> { Ok(()) }
        fn bulk_load_stage(&mut self, _: &str, _: &RecordBatch) -> Result<u64, ConnectorError> { Ok(0) }
        fn begin_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn commit_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
        fn rollback_tx(&mut self) -> Result<(), ConnectorError> { Ok(()) }
    }

    #[test]
    fn p1_2_mssql_rowversion_low_preserved_on_read_split_and_legacy_fallback() {
        let spec = TableSpec::new(
            TableId::new("dbo", "events"),
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
            vec!["id".into()],
        );
        let cfg = AdbcPortConfig { pipeline_id: 1, table_id: 1, schema_ver: 1, vnode_count: 4, pk_columns: vec!["id".into()] };

        let mut w1 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockMssqlExec { rv_upper: 499, rv_queries: 0, lookahead_rows: vec![10, 11], bound_windows: Vec::new() },
            cfg.clone(),
        ).unwrap().with_rowversion_cursor(100);
        let (_sp1, cur1) = w1.next_split(&spec, None, 10).unwrap().unwrap();
        assert_eq!(w1.executor().bound_windows, vec![(100, 499)]);

        // Worker 2 restarts WITHOUT `.with_rowversion_cursor`: both lookahead AND read_split bind (100, 499)
        let mut w2 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockMssqlExec { rv_upper: 999, rv_queries: 0, lookahead_rows: vec![20], bound_windows: Vec::new() },
            cfg.clone(),
        ).unwrap();
        let (sp2, cur2) = w2.next_split(&spec, Some(&cur1), 10).unwrap().unwrap();
        let _ = w2.read_split(&spec, &sp2).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(w2.executor().rv_queries, 0);
        assert_eq!(w2.executor().bound_windows, vec![(100, 499), (100, 499)]);
        let cur2_json: serde_json::Value = serde_json::from_slice(&cur2.0).unwrap();
        assert_eq!(cur2_json["rowversion_low"], serde_json::json!(100));
        assert_eq!(cur2_json["last_rowversion"], serde_json::json!(499));

        // Legacy JSON cursor (missing `rowversion_low`) falls back cleanly to (0, 499)
        let mut legacy_json: serde_json::Value = serde_json::from_slice(&cur1.0).unwrap();
        legacy_json.as_object_mut().unwrap().remove("rowversion_low");
        let legacy_cur = SplitCursor(serde_json::to_vec(&legacy_json).unwrap());
        let mut w3 = AdbcDialectSource::new(
            SqlServerDialect::new().with_rowversion_column("rv"),
            MockMssqlExec { rv_upper: 999, rv_queries: 0, lookahead_rows: vec![], bound_windows: Vec::new() },
            cfg,
        ).unwrap();
        let (sp3, _) = w3.next_split(&spec, Some(&legacy_cur), 10).unwrap().unwrap();
        let _ = w3.read_split(&spec, &sp3).unwrap().collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(w3.executor().rv_queries, 0);
        assert_eq!(w3.executor().bound_windows, vec![(0, 499), (0, 499)]);
    }
}
