//! Round-14 PostgreSQL Sink P1 Regression Tests (`r14_pg_regressions`).
//!
//! Offline, zero-Docker coverage for all 3 P1 findings from #469:
//! - P1-1: `COPY BINARY` planner falls back to SQL DML for `deltaring:pg_type` long-tail/extension metadata
//! - P1-2: Arrow `DataType::List` / `LargeList` emits valid `ARRAY[...]::pg_catalog.<elem>[]` SQL literals
//! - P1-3: `PgTransactionalSink::apply_plan(Evolve)` refreshes live schema and normalizes added/widened OIDs

#![forbid(unsafe_code)]

#[cfg(test)]
#[cfg(feature = "postgres")]
mod pg_r14 {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;

    use arrow_array::builder::{
        BinaryBuilder, BinaryViewBuilder, BooleanBuilder, Date32Builder, Float32Builder,
        Float64Builder, Int32Builder, Int64Builder, LargeListBuilder, ListBuilder, StringBuilder,
        StringViewBuilder,
    };
    use arrow_array::{Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use deltaring_connector::{
        ColumnEvolution, SinkSchemaAdmin, SinkWriteOp, TableId, TableSchemaPlan,
        TransactionalTableSink, WriteMode,
    };
    use deltaring_connectors::postgres::sink_ddl::PG_TYPE_NAME_META_KEY;
    use deltaring_connectors::postgres::{
        pg_col_to_arrow_field, DiscoveredPgTable, PgColumn, PgSqlExecutor, PgTransactionalSink,
        PgWalError,
    };

    #[derive(Default)]
    struct CopyBinaryPgExec {
        sql_log: Vec<String>,
        copy_log: Vec<(String, Vec<Vec<u8>>)>,
        committed: HashSet<String>,
        discovered: Option<DiscoveredPgTable>,
        inspect_calls: usize,
        in_tx: bool,
    }

    impl PgSqlExecutor for CopyBinaryPgExec {
        fn execute_sql(&mut self, sql: &str) -> Result<(), PgWalError> {
            match sql {
                "BEGIN" => self.in_tx = true,
                "COMMIT" | "ROLLBACK" => self.in_tx = false,
                _ => {}
            }
            if let Some(lbl) = sql.split("VALUES ('").nth(1).and_then(|r| r.split('\'').next()) {
                self.committed.insert(lbl.to_string());
            }
            self.sql_log.push(sql.to_string());
            Ok(())
        }
        fn query_has_row(&mut self, sql: &str) -> Result<bool, PgWalError> {
            Ok(self.committed.iter().any(|l| sql.contains(&format!("'{l}'"))))
        }
        fn inspect_pg_table(&mut self, _ns: &str, _tbl: &str) -> Result<Option<DiscoveredPgTable>, PgWalError> {
            self.inspect_calls += 1;
            Ok(self.discovered.clone())
        }
        fn supports_copy_binary(&self) -> bool { true }
        fn copy_in_binary(&mut self, copy_sql: &str, chunks: &[Vec<u8>]) -> Result<u64, PgWalError> {
            self.copy_log.push((copy_sql.to_string(), chunks.to_vec()));
            Ok(1)
        }
        fn in_open_tx(&self) -> bool { self.in_tx }
    }

    fn pg_type_field(name: &str, pg_type: &str) -> Field {
        let mut meta = HashMap::new();
        meta.insert(PG_TYPE_NAME_META_KEY.to_string(), pg_type.to_string());
        Field::new(name, DataType::Utf8View, true).with_metadata(meta)
    }

    #[test]
    fn r14_p1_1_copy_binary_falls_back_for_long_tail_pg_type_metadata() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            pg_type_field("emb", "vector(3)"),
            pg_type_field("mac", "macaddr"),
            pg_type_field("dur", "interval"),
            pg_type_field("arr", "int4[]"),
            pg_type_field("rng", "tstzrange"),
            pg_type_field("amt", "money"),
            pg_type_field("bits", "bit(8)"),
            pg_type_field("email", "citext"),
        ]));
        let n = 64usize;
        let rep = |s: &str| Arc::new(StringViewArray::from(vec![s; n])) as ArrayRef;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from((1..=n as i64).collect::<Vec<_>>())),
                rep("[0.1,0.2,0.3]"), rep("08:00:2b:01:02:03"), rep("1 day"), rep("{1,2,3}"),
                rep("[2026-01-01 00:00:00+00,2026-01-02 00:00:00+00)"),
                rep("$9.99"), rep("10101010"), rep("User@Example.COM"),
            ],
        )
        .unwrap();

        let tbl = TableId::new("public", "lt_copy");
        let mut sink = PgTransactionalSink::new(CopyBinaryPgExec::default(), tbl.clone(), vec!["id".into()]);
        sink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();

        TransactionalTableSink::begin_epoch(&mut sink, "dr_p1_1_e1", 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
        let partial = [true, true, false, false, false, false, false, false, true];
        sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&partial) }).unwrap();
        let tok = sink.prepare_epoch("dr_p1_1_e1", 1).unwrap();
        sink.commit_epoch(&tok).unwrap();

        assert!(sink.executor().copy_log.is_empty(), "long-tail pg_type columns must bypass COPY BINARY");
        let append_sql = sink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"lt_copy\"") && !s.contains("ON CONFLICT")).unwrap();
        for cast in [
            "'[0.1,0.2,0.3]'::vector(3)",
            "'08:00:2b:01:02:03'::pg_catalog.macaddr",
            "'1 day'::pg_catalog.interval",
            "'{1,2,3}'::pg_catalog.int4[]",
            "'[2026-01-01 00:00:00+00,2026-01-02 00:00:00+00)'::pg_catalog.tstzrange",
            "'$9.99'::pg_catalog.money",
            "'10101010'::pg_catalog.bit(8)",
            "'User@Example.COM'::citext",
        ] {
            assert!(append_sql.contains(cast), "Append SQL missing cast {cast}");
        }
        assert!(sink.executor().sql_log.iter().any(|s| s.contains("ON CONFLICT") && s.contains("'[0.1,0.2,0.3]'::vector(3)")));
        assert!(sink.executor().sql_log.iter().any(|s| s.starts_with("WITH _qv") && s.contains("::vector(3)") && s.contains("::citext")));

        // Cold sink (target_schema = None) + long-tail PK DeleteByKey must also bypass COPY BINARY.
        let key_sc = Arc::new(Schema::new(vec![pg_type_field("email", "citext")]));
        let keys = RecordBatch::try_new(key_sc, vec![Arc::new(StringViewArray::from(vec!["a@b.com", "c@d.com"]))]).unwrap();
        let mut del_sink = PgTransactionalSink::new(CopyBinaryPgExec::default(), TableId::new("public", "lt_del"), vec!["email".into()])
            .with_copy_binary_threshold(1);
        TransactionalTableSink::begin_epoch(&mut del_sink, "dr_p1_1_e2", 2, WriteMode::Upsert).unwrap();
        del_sink.write_op(SinkWriteOp::Append(&keys)).unwrap();
        del_sink.write_op(SinkWriteOp::DeleteByKey(&keys)).unwrap();
        let tok2 = del_sink.prepare_epoch("dr_p1_1_e2", 2).unwrap();
        del_sink.commit_epoch(&tok2).unwrap();
        assert!(del_sink.executor().copy_log.is_empty(), "cold-sink & long-tail PK DeleteByKey must bypass COPY BINARY");
        let del_sql = del_sink.executor().sql_log.iter().find(|s| s.starts_with("DELETE FROM")).unwrap();
        assert!(del_sql.contains("'a@b.com'::citext") && del_sql.contains("'c@d.com'::citext"), "{del_sql}");

        // Positive control: plain Int64 + Utf8View still uses DirectCopy.
        let plain_sc = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("s", DataType::Utf8View, true)]));
        let plain_b = RecordBatch::try_new(Arc::clone(&plain_sc), vec![Arc::new(Int64Array::from(vec![1])), Arc::new(StringViewArray::from(vec!["ok"]))]).unwrap();
        let ptbl = TableId::new("public", "plain_t");
        let mut psink = PgTransactionalSink::new(CopyBinaryPgExec::default(), ptbl.clone(), vec!["id".into()]).with_copy_binary_threshold(1);
        psink.apply_plan(&ptbl, &TableSchemaPlan::CreateTable { schema: plain_sc, pk_columns: vec!["id".into()] }).unwrap();
        TransactionalTableSink::begin_epoch(&mut psink, "dr_p1_1_e3", 3, WriteMode::Append).unwrap();
        psink.write_op(SinkWriteOp::Append(&plain_b)).unwrap();
        assert_eq!(psink.executor().copy_log.len(), 1);
        assert!(psink.executor().copy_log[0].0.starts_with("COPY \"public\".\"plain_t\""));
    }

    #[test]
    fn r14_p1_2_list_and_large_list_sql_array_literals() {
        let mut b_bool = ListBuilder::new(BooleanBuilder::new());
        for v in [Some(true), None, Some(false)] { b_bool.values().append_option(v); }
        b_bool.append(true); b_bool.append(true); b_bool.append_null();

        let mut b_i32 = ListBuilder::new(Int32Builder::new());
        for v in [Some(1), None, Some(-42)] { b_i32.values().append_option(v); }
        b_i32.append(true); b_i32.append(true); b_i32.append_null();

        let mut b_i64 = LargeListBuilder::new(Int64Builder::new());
        for v in [Some(100), Some(i64::MIN), None] { b_i64.values().append_option(v); }
        b_i64.append(true); b_i64.append(true); b_i64.append_null();

        let mut b_f32 = ListBuilder::new(Float32Builder::new());
        for v in [Some(1.5), Some(f32::NAN), Some(f32::INFINITY), Some(f32::NEG_INFINITY), None] { b_f32.values().append_option(v); }
        b_f32.append(true); b_f32.append(true); b_f32.append_null();

        let mut b_f64 = LargeListBuilder::new(Float64Builder::new());
        for v in [Some(2.25), Some(f64::NAN), Some(f64::NEG_INFINITY)] { b_f64.values().append_option(v); }
        b_f64.append(true); b_f64.append(true); b_f64.append_null();

        let mut b_txt = ListBuilder::new(StringBuilder::new());
        for v in [Some("a,b"), Some("it's"), Some("c\"d"), Some(""), None] { b_txt.values().append_option(v); }
        b_txt.append(true); b_txt.append(true); b_txt.append_null();

        let mut b_ltxt = LargeListBuilder::new(StringViewBuilder::new());
        for v in [Some("{x}"), None] { b_ltxt.values().append_option(v); }
        b_ltxt.append(true); b_ltxt.append(true); b_ltxt.append_null();

        let mut b_bin = ListBuilder::new(BinaryBuilder::new());
        for v in [Some(b"\xde\xad".as_slice()), Some(b"\x00\xff"), Some(b""), None] { b_bin.values().append_option(v); }
        b_bin.append(true); b_bin.append(true); b_bin.append_null();

        let mut b_lbin = LargeListBuilder::new(BinaryViewBuilder::new());
        b_lbin.values().append_value(b"\xbe\xef");
        b_lbin.append(true); b_lbin.append(true); b_lbin.append_null();

        let cols: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(b_bool.finish()), Arc::new(b_i32.finish()), Arc::new(b_i64.finish()),
            Arc::new(b_f32.finish()), Arc::new(b_f64.finish()), Arc::new(b_txt.finish()),
            Arc::new(b_ltxt.finish()), Arc::new(b_bin.finish()), Arc::new(b_lbin.finish()),
        ];
        let names = ["id", "bs", "i4s", "i8s", "f4s", "f8s", "ts", "lts", "bins", "lbins"];
        let schema = Arc::new(Schema::new(
            names.iter().enumerate().map(|(i, n)| Field::new(*n, cols[i].data_type().clone(), i != 0)).collect::<Vec<_>>(),
        ));
        let batch = RecordBatch::try_new(Arc::clone(&schema), cols).unwrap();

        let tbl = TableId::new("public", "arr_t");
        let mut sink = PgTransactionalSink::new(CopyBinaryPgExec::default(), tbl.clone(), vec!["id".into()]).with_copy_binary_threshold(1);
        sink.apply_plan(&tbl, &TableSchemaPlan::CreateTable { schema: Arc::clone(&schema), pk_columns: vec!["id".into()] }).unwrap();
        TransactionalTableSink::begin_epoch(&mut sink, "dr_p1_2_e1", 1, WriteMode::Upsert).unwrap();
        sink.write_op(SinkWriteOp::Append(&batch)).unwrap();
        sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: None }).unwrap();
        let mask = [true, false, true, false, false, false, true, false, true, false];
        sink.write_op(SinkWriteOp::Upsert { batch: &batch, changed_cols_mask: Some(&mask) }).unwrap();
        let tok = sink.prepare_epoch("dr_p1_2_e1", 1).unwrap();
        sink.commit_epoch(&tok).unwrap();

        assert!(sink.executor().copy_log.is_empty());
        let ins = sink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"arr_t\"") && !s.contains("ON CONFLICT")).unwrap();
        assert!(!ins.contains("'["), "must never emit invalid Arrow '[...]' literal: {ins}");
        for expected in [
            "ARRAY[TRUE, NULL, FALSE]::pg_catalog.bool[]", "ARRAY[]::pg_catalog.bool[]",
            "ARRAY[1, NULL, -42]::pg_catalog.int4[]", "ARRAY[]::pg_catalog.int4[]",
            "ARRAY[100, -9223372036854775808, NULL]::pg_catalog.int8[]", "ARRAY[]::pg_catalog.int8[]",
            "ARRAY['1.5'::pg_catalog.float4, 'NaN'::pg_catalog.float4, 'inf'::pg_catalog.float4, '-inf'::pg_catalog.float4, NULL]::pg_catalog.float4[]",
            "ARRAY['2.25'::pg_catalog.float8, 'NaN'::pg_catalog.float8, '-inf'::pg_catalog.float8]::pg_catalog.float8[]",
            "ARRAY['a,b', 'it''s', 'c\"d', '', NULL]::pg_catalog.text[]", "ARRAY[]::pg_catalog.text[]",
            "ARRAY['{x}', NULL]::pg_catalog.text[]",
            "ARRAY[pg_catalog.decode('dead', 'hex'), pg_catalog.decode('00ff', 'hex'), pg_catalog.decode('', 'hex'), NULL]::pg_catalog.bytea[]",
            "ARRAY[]::pg_catalog.bytea[]",
            "ARRAY[pg_catalog.decode('beef', 'hex')]::pg_catalog.bytea[]",
            "(3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
        ] {
            assert!(ins.contains(expected), "INSERT missing `{expected}`:\n{ins}");
        }
        let cte = sink.executor().sql_log.iter().find(|s| s.starts_with("WITH _qv")).unwrap();
        assert!(cte.contains("(ARRAY[1, NULL, -42]::pg_catalog.int4[])::pg_catalog.int4[]"), "{cte}");

        // NUL byte inside List<Utf8> MUST fail and abort tx cleanly.
        let mut bad = ListBuilder::new(StringBuilder::new());
        bad.values().append_value("bad\0nul"); bad.append(true);
        let bad_arr: ArrayRef = Arc::new(bad.finish());
        let bad_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("ts", bad_arr.data_type().clone(), true)])),
            vec![Arc::new(Int64Array::from(vec![9])), bad_arr],
        ).unwrap();
        TransactionalTableSink::begin_epoch(&mut sink, "dr_p1_2_e2", 2, WriteMode::Append).unwrap();
        assert!(sink.write_op(SinkWriteOp::Append(&bad_b)).unwrap_err().to_string().contains("NUL"));
        assert!(!sink.executor().in_tx);

        // Unsupported element type (Date32) MUST return Err.
        let mut unsup = ListBuilder::new(Date32Builder::new());
        unsup.values().append_value(1); unsup.append(true);
        let uarr: ArrayRef = Arc::new(unsup.finish());
        let ub = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("ds", uarr.data_type().clone(), true)])),
            vec![Arc::new(Int64Array::from(vec![10])), uarr],
        ).unwrap();
        TransactionalTableSink::begin_epoch(&mut sink, "dr_p1_2_e3", 3, WriteMode::Append).unwrap();
        assert!(sink.write_op(SinkWriteOp::Append(&ub)).is_err());

        // Discovered PG int8[] (OID 1016) receiving Arrow List<Int32> emits ::pg_catalog.int8[].
        let mut bi = ListBuilder::new(Int32Builder::new());
        bi.values().append_value(7); bi.append(true);
        let iarr: ArrayRef = Arc::new(bi.finish());
        let ib = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("vals", iarr.data_type().clone(), true)])),
            vec![Arc::new(Int64Array::from(vec![1])), iarr],
        ).unwrap();
        let disc = DiscoveredPgTable {
            rel_oid: 42_000, namespace: "public".into(), name: "i8_arr_t".into(), relkind: b'r', replica_identity: b'd',
            columns: vec![PgColumn { flags: 3, name: "id".into(), type_oid: 20, atttypmod: -1 }, PgColumn { flags: 0, name: "vals".into(), type_oid: 1016, atttypmod: -1 }],
            pk_columns: vec!["id".into()],
        };
        let mut s_i8 = PgTransactionalSink::new(CopyBinaryPgExec { discovered: Some(disc), ..Default::default() }, TableId::new("public", "i8_arr_t"), vec!["id".into()]);
        TransactionalTableSink::begin_epoch(&mut s_i8, "dr_p1_2_e4", 4, WriteMode::Append).unwrap();
        s_i8.write_op(SinkWriteOp::Append(&ib)).unwrap();
        let i8_sql = s_i8.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"i8_arr_t\"")).unwrap();
        assert!(i8_sql.contains("ARRAY[7]::pg_catalog.int8[]"), "{i8_sql}");
    }

    #[test]
    fn r14_p1_3_evolve_refreshes_live_schema_and_normalizes_added_widened_oids() {
        let existing = DiscoveredPgTable {
            rel_oid: 42_001, namespace: "public".into(), name: "evolve_t".into(),
            relkind: b'r', replica_identity: b'd',
            columns: vec![
                PgColumn { flags: 3, name: "id".into(), type_oid: 20, atttypmod: -1 },
                PgColumn { flags: 0, name: "legacy_json".into(), type_oid: 114, atttypmod: -1 },
                PgColumn { flags: 0, name: "legacy_oid".into(), type_oid: 26, atttypmod: -1 },
                PgColumn { flags: 0, name: "legacy_cidr".into(), type_oid: 650, atttypmod: -1 },
                PgColumn { flags: 0, name: "code".into(), type_oid: 1042, atttypmod: 8 },
            ],
            pk_columns: vec!["id".into()],
        };
        let tbl = TableId::new("public", "evolve_t");
        let exec = CopyBinaryPgExec { discovered: Some(existing), ..Default::default() };
        let mut sink = PgTransactionalSink::new(exec, tbl.clone(), Vec::new()).with_copy_binary_threshold(100);

        // Cold-sink Evolve BEFORE inspect_table / begin_epoch.
        sink.apply_plan(&tbl, &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::AddColumn { field: pg_col_to_arrow_field("new_json", 114, -1, true) },
            ColumnEvolution::AddColumn { field: pg_col_to_arrow_field("new_oid", 26, -1, true) },
            ColumnEvolution::AddColumn { field: pg_col_to_arrow_field("new_cidr", 650, -1, true) },
            ColumnEvolution::AddColumn { field: pg_col_to_arrow_field("mac", 829, -1, true) },
            ColumnEvolution::WidenLength { name: "code".into(), from: 4, to: 16 },
        ])).unwrap();
        assert_eq!(sink.executor().inspect_calls, 1, "cold-sink Evolve must inspect live schema first");

        // 1) SQL DML: legacy columns preserve OIDs 114/26/650; added columns normalize to JSONB/BIGINT/INET/macaddr.
        let sql_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                pg_col_to_arrow_field("legacy_json", 114, -1, true),
                pg_col_to_arrow_field("new_json", 114, -1, true),
                pg_col_to_arrow_field("legacy_oid", 26, -1, true),
                pg_col_to_arrow_field("new_oid", 26, -1, true),
                pg_col_to_arrow_field("legacy_cidr", 650, -1, true),
                pg_col_to_arrow_field("new_cidr", 650, -1, true),
                pg_col_to_arrow_field("mac", 829, -1, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec!["{\"old\":1}"])),
                Arc::new(StringViewArray::from(vec!["{\"new\":2}"])),
                Arc::new(Int64Array::from(vec![42])),
                Arc::new(Int64Array::from(vec![99])),
                Arc::new(StringViewArray::from(vec!["10.0.0.0/8"])),
                Arc::new(StringViewArray::from(vec!["10.0.0.1"])),
                Arc::new(StringViewArray::from(vec!["08:00:2b:01:02:03"])),
            ],
        ).unwrap();
        TransactionalTableSink::begin_epoch(&mut sink, "dr_p1_3_e1", 1, WriteMode::Upsert).unwrap();
        assert_eq!(sink.executor().inspect_calls, 1);
        sink.write_op(SinkWriteOp::Append(&sql_b)).unwrap();
        let tok1 = sink.prepare_epoch("dr_p1_3_e1", 1).unwrap();
        sink.commit_epoch(&tok1).unwrap();

        let ins = sink.executor().sql_log.iter().find(|s| s.starts_with("INSERT INTO \"public\".\"evolve_t\"")).unwrap();
        assert!(ins.contains("'{\"old\":1}'::pg_catalog.json,"), "{ins}");
        assert!(ins.contains("'{\"new\":2}'::pg_catalog.jsonb,"), "{ins}");
        assert!(ins.contains("42::pg_catalog.oid, 99,"), "{ins}");
        assert!(ins.contains("'10.0.0.0/8'::pg_catalog.cidr,"), "{ins}");
        assert!(ins.contains("'10.0.0.1'::pg_catalog.inet,"), "{ins}");
        assert!(ins.contains("'08:00:2b:01:02:03'::pg_catalog.macaddr"), "{ins}");

        // 2) DirectCopy + StagedMerge on evolved columns: pre-existing `id` intact, `new_json` has 0x01 JSONB byte, `new_cidr` casts ::inet.
        let mut fast = sink.with_copy_binary_threshold(1);
        let copy_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                pg_col_to_arrow_field("new_json", 114, -1, true),
                pg_col_to_arrow_field("new_oid", 26, -1, true),
                Field::new("code", DataType::Utf8View, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringViewArray::from(vec!["{\"v\":1}"])),
                Arc::new(Int64Array::from(vec![55])),
                Arc::new(StringViewArray::from(vec!["LONGER_CODE"])),
            ],
        ).unwrap();
        let stage_b = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                pg_col_to_arrow_field("new_json", 114, -1, true),
                pg_col_to_arrow_field("new_cidr", 650, -1, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![8])),
                Arc::new(StringViewArray::from(vec!["{\"u\":2}"])),
                Arc::new(StringViewArray::from(vec!["10.0.0.2"])),
            ],
        ).unwrap();
        TransactionalTableSink::begin_epoch(&mut fast, "dr_p1_3_e2", 2, WriteMode::Upsert).unwrap();
        fast.write_op(SinkWriteOp::Append(&copy_b)).unwrap();
        fast.write_op(SinkWriteOp::Upsert { batch: &stage_b, changed_cols_mask: None }).unwrap();
        assert_eq!(fast.executor().copy_log.len(), 2);
        assert!(fast.executor().copy_log[0].0.starts_with("COPY \"public\".\"evolve_t\""));
        let wire: Vec<u8> = fast.executor().copy_log[0].1.iter().flatten().copied().collect();
        assert!(wire.windows(8).any(|w| w == b"\x01{\"v\":1}"), "new_json must carry JSONB 0x01 header");
        let stage_ddl = fast.executor().sql_log.iter().find(|s| s.starts_with("CREATE TEMP TABLE")).unwrap();
        assert!(stage_ddl.contains("\"new_json\" JSONB"), "StagedMerge must stage JSONB, not JSON: {stage_ddl}");
        let merge_sql = fast.executor().sql_log.iter().find(|s| s.contains("SELECT s.\"id\"")).unwrap();
        assert!(merge_sql.contains("s.\"new_cidr\"::pg_catalog.inet"), "StagedMerge must cast ::inet: {merge_sql}");

        // 3) Cold-sink WidenType (OID 26 -> Float64) + unavailable-inspect Evolve must not poison target_schema.
        let widen_tbl = DiscoveredPgTable {
            rel_oid: 42_002, namespace: "public".into(), name: "widen_t".into(), relkind: b'r', replica_identity: b'd',
            columns: vec![PgColumn { flags: 3, name: "id".into(), type_oid: 20, atttypmod: -1 }, PgColumn { flags: 0, name: "metric".into(), type_oid: 26, atttypmod: -1 }],
            pk_columns: vec!["id".into()],
        };
        let wtid = TableId::new("public", "widen_t");
        let mut wsink = PgTransactionalSink::new(CopyBinaryPgExec { discovered: Some(widen_tbl.clone()), ..Default::default() }, wtid.clone(), vec!["id".into()])
            .with_copy_binary_threshold(1);
        wsink.apply_plan(&wtid, &TableSchemaPlan::Evolve(vec![
            ColumnEvolution::WidenType { name: "metric".into(), from: DataType::Int64, to: DataType::Float64 },
            ColumnEvolution::RelaxNullable { name: "metric".into() },
        ])).unwrap();
        let wb = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), Field::new("metric", DataType::Float64, true)])),
            vec![Arc::new(Int64Array::from(vec![1])), Arc::new(Float64Array::from(vec![3.5]))],
        ).unwrap();
        TransactionalTableSink::begin_epoch(&mut wsink, "dr_p1_3_e3", 3, WriteMode::Append).unwrap();
        wsink.write_op(SinkWriteOp::Append(&wb)).unwrap();
        assert!(wsink.executor().copy_log[0].0.starts_with("COPY \"public\".\"widen_t\""));

        let mut deferred = PgTransactionalSink::new(CopyBinaryPgExec::default(), wtid.clone(), vec!["id".into()]).with_copy_binary_threshold(1);
        deferred.apply_plan(&wtid, &TableSchemaPlan::Evolve(vec![ColumnEvolution::RelaxNullable { name: "metric".into() }])).unwrap();
        deferred.executor_mut().discovered = Some(widen_tbl);
        TransactionalTableSink::begin_epoch(&mut deferred, "dr_p1_3_e4", 4, WriteMode::Append).unwrap();
        assert_eq!(deferred.executor().inspect_calls, 2, "begin_epoch must refresh live schema after None-inspect Evolve");
    }
}
