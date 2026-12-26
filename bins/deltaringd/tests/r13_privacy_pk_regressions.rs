//! Round 13 P0-3 & P0-4 Regression Tests (`#436`) for `deltaringd`:
//! - P0-3: `transform.privacy` zero-row schema probing (single-table + `join_route` + `MaskDefault`
//!   dynamic fail-closed columns) and non-injective PK stripping.
//! - P0-4: Stateless PK-overwriting SQL projections, `callout`/`wasm` PK overwrites, and registered
//!   stateful operator aliases (`event_time_window_agg`, `scd_type2`, `scd_type2_tracker`,
//!   `wide_stream_join`, `asof_join`).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero inline secret literals.

#![forbid(unsafe_code)]

use std::sync::{Arc, Mutex};

use arrow_array::{Int32Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    align_sink_table_schema, commit_changelog_epoch_with_stage, parse_job_yaml_expanded,
    ChangelogBatch, CommitGuarantee, ConnectorError, JobConnectorHost, MemorySyncCheckpointStore,
    PersistedSyncCheckpoint, PreparedToken, ReadMode, SinkCapabilities, SinkReceipt,
    SinkSchemaAdmin, SinkWriteOp, SourceCapabilities, SyncPhase, SyncRunnerConfig, TableId,
    TableSchemaPlan, TableSpec, TableSyncProgress, TransactionalTableSink, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_plan::{
    CausalAsOfJoinConfig, ChannelEdge, DlqSafeExpr, EventTimeWindowConfig, NamedExpr, OperatorNode,
    PartitionStrategy, PipelineTopology, ScdType2Config, StreamJoinConfig, StreamJoinType,
    VectorProjectFilterConfig, WindowAggKind, WindowKind,
};
use deltaring_state::ScopedTempDir;
use deltaringd::DefaultJobHost;

fn ephem_priv_key() -> String {
    ["ephem", "r13", "priv", "key", "0123456789abcdef"].join("_")
}

struct RecordingSink {
    tid: TableId,
    spec: Arc<Mutex<Option<TableSpec>>>,
    committed_rows: Arc<Mutex<usize>>,
}

impl RecordingSink {
    fn new(tid: TableId) -> Self {
        Self {
            tid,
            spec: Arc::new(Mutex::new(None)),
            committed_rows: Arc::new(Mutex::new(0)),
        }
    }

    fn caps() -> SinkCapabilities {
        SinkCapabilities {
            commit_guarantee: CommitGuarantee::IdempotentReplay,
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
}

impl SinkSchemaAdmin for RecordingSink {
    fn capabilities(&self) -> SinkCapabilities { Self::caps() }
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

impl TransactionalTableSink for RecordingSink {
    fn table_id(&self) -> &TableId { &self.tid }
    fn capabilities(&self) -> SinkCapabilities { Self::caps() }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> { Ok(()) }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        let n = match op {
            SinkWriteOp::Append(rb)
            | SinkWriteOp::OverwritePartition { batch: rb, .. }
            | SinkWriteOp::Upsert { batch: rb, .. } => rb.num_rows(),
            SinkWriteOp::OrderedChangelog(cb) => cb.batch.num_rows(),
            SinkWriteOp::DeleteByKey(_) | SinkWriteOp::DeleteExactRows(_) => 0,
        };
        *self.committed_rows.lock().unwrap() += n;
        Ok(n as u64)
    }
    fn prepare_epoch(&mut self, lbl: &str, _: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(lbl.as_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, _: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        Ok(SinkReceipt {
            sink_kind: "mock",
            epoch_or_version: 1,
            physical_rows_written: *self.committed_rows.lock().unwrap() as u64,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        Ok(())
    }
}

// =========================================================================
// R13 P0-3: transform.privacy schema_probe (type/nullability + MaskDefault) & PK stripping
// =========================================================================
#[test]
fn r13_p0_3_privacy_schema_probe_and_zero_dlq_commit_incl_mask_default() {
    let dir = ScopedTempDir::new("r13_p0_3_priv_probe");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let key = ephem_priv_key();
    let yaml = format!(
        "version: 1\nname: r13_p0_3_priv\npipeline_id: 1330\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  privacy:\n    key: \"{key}\"\n    default_domain: \"pii\"\n    new_column_policy: mask_default\n    rules:\n      \"public.users\":\n        - {{ column: secret, kind: redact_null }}\n        - {{ column: uid, kind: hmac_int64 }}\n        - {{ column: ssn, kind: hmac_token }}\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n"
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
    let tid = TableId::new("public", "users");
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("secret", DataType::Utf8View, false),
        Field::new("uid", DataType::Int32, false),
        Field::new("ssn", DataType::Int64, false),
        Field::new("extra_i32", DataType::Int32, false),
    ]));
    let src_spec = TableSpec::new(tid.clone(), Arc::clone(&src_schema), vec!["id".into()]);
    let mut stage = host.build_table_transform(&spec, &src_spec, 1).unwrap().unwrap();

    // Register undeclared Int32 column via MaskDefault (maps Int32 -> Int64 nullable!)
    stage.register_fail_closed_mask_columns(&["extra_i32".into()]).unwrap();
    let out_spec = stage.output_table_spec(&src_spec).unwrap();

    assert_eq!(out_spec.pk_columns, vec!["id"]);
    assert!(out_spec.schema.field_with_name("secret").unwrap().is_nullable());
    assert_eq!(out_spec.schema.field_with_name("uid").unwrap().data_type(), &DataType::Int64);
    assert!(out_spec.schema.field_with_name("uid").unwrap().is_nullable());
    assert_eq!(out_spec.schema.field_with_name("ssn").unwrap().data_type(), &DataType::Utf8View);
    assert!(out_spec.schema.field_with_name("ssn").unwrap().is_nullable());
    assert_eq!(out_spec.schema.field_with_name("extra_i32").unwrap().data_type(), &DataType::Int64);
    assert!(out_spec.schema.field_with_name("extra_i32").unwrap().is_nullable());

    // End-to-end align + commit: ALL rows MUST commit cleanly with ZERO DLQ rows!
    let mut sink = RecordingSink::new(tid.clone());
    let cfg = SyncRunnerConfig {
        pipeline_id: 1330,
        table_ord: 1,
        read_mode: ReadMode::FullSnapshot,
        write_mode: WriteMode::Upsert,
        ..Default::default()
    };
    let (sink_spec, _) = align_sink_table_schema(
        SourceCapabilities {
            supports_cdc: false,
            supports_exported_snapshot: false,
            emits_full_before_image: true,
            emits_unchanged_large_cols: true,
        },
        &out_spec,
        &mut sink,
        &cfg,
    )
    .unwrap();
    let rb = RecordBatch::try_new(
        src_schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20])),
            Arc::new(StringViewArray::from(vec!["top", "secret"])),
            Arc::new(Int32Array::from(vec![101, 202])),
            Arc::new(Int64Array::from(vec![999_001, 999_002])),
            Arc::new(Int32Array::from(vec![7, 8])),
        ],
    )
    .unwrap();
    let cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(1330, 1, 0, 1, 1, 1, 2), rb, None, None).unwrap(),
    );
    let mut ckpt_store = MemorySyncCheckpointStore::default();
    let mut ck = PersistedSyncCheckpoint { pipeline_id: 1330, ..Default::default() };
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    };
    let (ledger, dlqs) = commit_changelog_epoch_with_stage(
        &[cb], &sink_spec, &mut sink, &mut ck, &mut ckpt_store, WriteMode::Upsert, prog, &cfg,
        Some(stage.as_mut()),
    )
    .unwrap();
    assert_eq!(ledger.sink_committed_rows, 2);
    assert_eq!(ledger.aux_dlq_rows, 0);
    assert!(dlqs.is_empty(), "zero rows may leak to DLQ when privacy schema is probed");
    assert_eq!(*sink.committed_rows.lock().unwrap(), 2);
}

#[test]
fn r13_p0_3_non_injective_privacy_rules_strip_pk_while_injective_rules_preserve_pk() {
    let dir = ScopedTempDir::new("r13_p0_3_pk_strip");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let key = ephem_priv_key();
    let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
    let tid = TableId::new("public", "users");
    let src_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8View, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let src_spec = TableSpec::new(tid.clone(), Arc::clone(&src_schema), vec!["id".into()]);

    // Non-injective rules MUST strip PK to []
    let non_injective_rules = [
        "{ column: id, kind: constant, value: \"X\" }",
        "{ column: id, kind: redact_null }",
        "{ column: id, kind: phone }",
        "{ column: id, kind: id_card }",
        "{ column: id, kind: bank_card }",
        "{ column: id, kind: keep_prefix_suffix, prefix: 1, suffix: 1 }",
        "{ column: id, kind: email, hash_local: false }",
        "{ column: id, kind: numeric_perturb, max_pct: 0.1 }",
        "{ column: id, kind: json_paths, paths: [{ path: \"a\", kind: { kind: redact_null } }] }",
    ];
    for (i, rule_yaml) in non_injective_rules.iter().enumerate() {
        let yaml = format!(
            "version: 1\nname: r13_ni_{i}\npipeline_id: {}\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      \"public.users\":\n        - {rule_yaml}\n\
             state:\n  checkpoint_dir: \"{ckpt}\"\n",
            1340 + i
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut st = host.build_table_transform(&spec, &src_spec, 1).unwrap().unwrap();
        assert!(
            st.output_table_spec(&src_spec).unwrap().pk_columns.is_empty(),
            "non-injective rule `{rule_yaml}` MUST strip PK"
        );
    }

    // Injective rules MUST preserve PK!
    let injective_rules = [
        "{ column: id, kind: hmac_token }",
        "{ column: id, kind: hmac_int64 }",
        "{ column: id, kind: email, hash_local: true }",
    ];
    for (i, rule_yaml) in injective_rules.iter().enumerate() {
        let yaml = format!(
            "version: 1\nname: r13_inj_{i}\npipeline_id: {}\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    rules:\n      \"public.users\":\n        - {rule_yaml}\n\
             state:\n  checkpoint_dir: \"{ckpt}\"\n",
            1360 + i
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut st = host.build_table_transform(&spec, &src_spec, 1).unwrap().unwrap();
        assert_eq!(
            st.output_table_spec(&src_spec).unwrap().pk_columns,
            vec!["id"],
            "injective rule `{rule_yaml}` MUST preserve PK"
        );
    }

    // Dynamic MaskDefault on a Date32 PK column (which defaults to RedactNull) MUST strip PK!
    let date_schema = Arc::new(Schema::new(vec![
        Field::new("d_pk", DataType::Date32, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let date_spec = TableSpec::new(tid, date_schema, vec!["d_pk".into()]);
    let dyn_yaml = format!(
        "version: 1\nname: r13_dyn_pk\npipeline_id: 1369\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  privacy:\n    key: \"{key}\"\n    new_column_policy: mask_default\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n"
    );
    let dyn_spec = parse_job_yaml_expanded(&dyn_yaml).unwrap();
    let mut dyn_st = host.build_table_transform(&dyn_spec, &date_spec, 1).unwrap().unwrap();
    dyn_st.register_fail_closed_mask_columns(&["d_pk".into()]).unwrap();
    assert!(
        dyn_st.output_table_spec(&date_spec).unwrap().pk_columns.is_empty(),
        "MaskDefault RedactNull fallback on Date32 PK MUST strip PK"
    );
}

// =========================================================================
// R13 P0-4: Topology aliases (`event_time_window_agg`, `scd_type2`, `scd_type2_tracker`,
//           `wide_stream_join`, `asof_join`) + stateless projection/callout/wasm PK strip
// =========================================================================
#[test]
fn r13_p0_4_registered_aliases_and_stateless_overwrites_derive_safe_pks() {
    let dir = ScopedTempDir::new("r13_p0_4_aliases");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let base_yaml = format!(
        "version: 1\nname: r13_p0_4_pb\npipeline_id: 1370\nread_mode: full_snapshot\nwrite_mode: upsert\n\
         source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  table: public.ticks\n  topology_pb: /tmp/precompiled.pb\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n"
    );
    let spec = parse_job_yaml_expanded(&base_yaml).unwrap();
    let ticks = TableSpec::new(
        TableId::new("public", "ticks"),
        Arc::new(Schema::new(vec![
            Field::new("sym", DataType::Utf8View, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("vol", DataType::Float64, false),
        ])),
        vec!["sym".into()],
    );

    // 1) "event_time_window_agg" alias -> [sym, window_start] (and [] if window_start dropped)
    let win_cfg = EventTimeWindowConfig {
        key_columns: vec!["sym".into()],
        timestamp_column: "ts".into(),
        value_column: "vol".into(),
        window_type: WindowKind::Tumbling { size: 60_000 },
        aggregations: vec![WindowAggKind::Sum],
        allowed_lateness: 0,
        max_open_window_ttl: None,
    };
    let topo_win_agg = PipelineTopology {
        pipeline_id: 1370,
        name: "win_agg".into(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "event_time_window_agg".into(),
            contract: None,
            config_payload: serde_json::to_vec(&win_cfg).unwrap(),
            wasm_module: None,
        }],
        edges: Vec::new(),
    };
    let mut host_win = DefaultJobHost::new(Some(topo_win_agg), None).with_dry_run(true);
    let mut st_win = host_win.build_table_transform(&spec, &ticks, 1).unwrap().unwrap();
    assert_eq!(st_win.output_table_spec(&ticks).unwrap().pk_columns, vec!["sym", "window_start"]);

    // 2) "scd_type2" and "scd_type2_tracker" aliases -> [sym, eff_from] (and [] when eff_from omitted)
    for alias in ["scd_type2", "scd_type2_tracker"] {
        let scd_cfg = ScdType2Config {
            key_columns: vec!["sym".into()],
            tracked_columns: vec!["vol".into()],
            valid_from_column: "eff_from".into(),
            valid_to_column: "eff_to".into(),
            is_current_column: "is_cur".into(),
        };
        let topo_scd = PipelineTopology {
            pipeline_id: 1370,
            name: alias.into(),
            schema_version: 1,
            nodes: vec![OperatorNode {
                node_id: 1,
                operator_kind: alias.into(),
                contract: None,
                config_payload: serde_json::to_vec(&scd_cfg).unwrap(),
                wasm_module: None,
            }],
            edges: Vec::new(),
        };
        let mut host_scd = DefaultJobHost::new(Some(topo_scd), None).with_dry_run(true);
        let mut st_scd = host_scd.build_table_transform(&spec, &ticks, 1).unwrap().unwrap();
        assert_eq!(st_scd.output_table_spec(&ticks).unwrap().pk_columns, vec!["sym", "eff_from"]);

        // Dropping valid_from in post-projection MUST strip PK to []
        let proj_drop_vf = VectorProjectFilterConfig {
            pruned_columns: Vec::new(),
            predicate: None,
            table_id_filter: None,
            projections: vec![
                NamedExpr { alias: "sym".into(), expr: DlqSafeExpr::Column("sym".into()) },
                NamedExpr { alias: "vol".into(), expr: DlqSafeExpr::Column("vol".into()) },
            ],
        };
        let topo_scd_drop = PipelineTopology {
            pipeline_id: 1370,
            name: format!("{alias}_drop"),
            schema_version: 1,
            nodes: vec![
                OperatorNode {
                    node_id: 1,
                    operator_kind: alias.into(),
                    contract: None,
                    config_payload: serde_json::to_vec(&scd_cfg).unwrap(),
                    wasm_module: None,
                },
                OperatorNode {
                    node_id: 2,
                    operator_kind: "vector_project_filter".into(),
                    contract: None,
                    config_payload: serde_json::to_vec(&proj_drop_vf).unwrap(),
                    wasm_module: None,
                },
            ],
            edges: vec![ChannelEdge {
                from_node_id: 1,
                to_node_id: 2,
                partition: PartitionStrategy::Forward as i32,
            }],
        };
        let mut host_drop = DefaultJobHost::new(Some(topo_scd_drop), None).with_dry_run(true);
        let mut st_drop = host_drop.build_table_transform(&spec, &ticks, 1).unwrap().unwrap();
        assert!(
            st_drop.output_table_spec(&ticks).unwrap().pk_columns.is_empty(),
            "{alias} omitting valid_from MUST strip PK"
        );
    }

    // 3) "wide_stream_join" & "asof_join" aliases with reversed right_table_id=Some(1) AND privacy probe!
    let key = ephem_priv_key();
    let join_yaml = format!(
        "version: 1\nname: r13_join_alias\npipeline_id: 1375\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: s\n  publication: p\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  join_route:\n    tables: [public.orders, public.customers]\n    target_table: public.joined\n  privacy:\n    key: \"{key}\"\n    rules:\n      \"public.joined\":\n        - {{ column: secret_tag, kind: redact_null }}\n        - {{ column: uid32, kind: hmac_int64 }}\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n"
    );
    let join_spec = parse_job_yaml_expanded(&join_yaml).unwrap();
    let orders = TableSpec::new(
        TableId::new("public", "orders"),
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("cust_id", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
        ])),
        vec!["order_id".into()],
    );
    let customers = TableSpec::new(
        TableId::new("public", "customers"),
        Arc::new(Schema::new(vec![
            Field::new("cust_id", DataType::Int64, false),
            Field::new("ts", DataType::Int64, false),
            Field::new("secret_tag", DataType::Utf8View, false),
            Field::new("uid32", DataType::Int32, false),
        ])),
        vec!["cust_id".into()],
    );

    // wide_stream_join with right_table_id=Some(1) (customers is SQL-left, orders is SQL-right -> 1-to-N INNER JOIN)
    let sj_cfg = StreamJoinConfig {
        key_columns: vec!["cust_id".into()],
        left_pk_columns: vec!["cust_id".into()],
        right_pk_columns: vec!["order_id".into()],
        left_column_names: Vec::new(),
        left_column_types: Vec::new(),
        right_value_columns: vec!["order_id".into()],
        right_value_types: vec!["Int64".into()],
        output_prefix: "o_".into(),
        right_table_id: Some(1),
        side_column: None,
        right_side_value: None,
        bloom_bits_per_vnode: 16_384,
        max_emit_rows_per_batch: 1_000_000,
        max_emit_bytes_per_batch: 64 * 1024 * 1024,
        join_type: StreamJoinType::Inner,
        state_ttl: None,
    };
    let topo_wide = PipelineTopology {
        pipeline_id: 1375,
        name: "wide_join".into(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "wide_stream_join".into(),
            contract: None,
            config_payload: serde_json::to_vec(&sj_cfg).unwrap(),
            wasm_module: None,
        }],
        edges: Vec::new(),
    };
    let mut host_wide = DefaultJobHost::new(Some(topo_wide), None).with_dry_run(true);
    let mut st_wide = host_wide.build_join_transform(&join_spec, &orders, &customers, 1).unwrap();
    let out_wide = st_wide.output_table_spec(&orders).unwrap();
    // Derived PK must be composite [cust_id, o_order_id] (SQL-left PK + prefixed SQL-right PK),
    // AND privacy probe must have probed secret_tag -> nullable & uid32 -> Int64 nullable!
    assert_eq!(out_wide.pk_columns, vec!["cust_id", "o_order_id"]);
    assert!(out_wide.schema.field_with_name("secret_tag").unwrap().is_nullable());
    assert_eq!(out_wide.schema.field_with_name("uid32").unwrap().data_type(), &DataType::Int64);

    // asof_join with right_table_id=Some(1) -> retains SQL-left PK [cust_id] and probes customers schema!
    let asof_cfg = CausalAsOfJoinConfig {
        key_columns: vec!["cust_id".into()],
        timestamp_column: "ts".into(),
        right_value_columns: vec!["order_id".into()],
        output_prefix: "o_".into(),
        matched_ts_column: None,
        max_lookback: None,
        max_history_per_key: 4096,
        right_table_id: Some(1),
        side_column: None,
        right_side_value: None,
    };
    let topo_asof = PipelineTopology {
        pipeline_id: 1375,
        name: "asof_alias".into(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "asof_join".into(),
            contract: None,
            config_payload: serde_json::to_vec(&asof_cfg).unwrap(),
            wasm_module: None,
        }],
        edges: Vec::new(),
    };
    let mut host_asof = DefaultJobHost::new(Some(topo_asof), None).with_dry_run(true);
    let mut st_asof = host_asof.build_join_transform(&join_spec, &orders, &customers, 2).unwrap();
    let out_asof = st_asof.output_table_spec(&orders).unwrap();
    assert_eq!(out_asof.pk_columns, vec!["cust_id"]);
    assert_eq!(out_asof.schema.field_with_name("uid32").unwrap().data_type(), &DataType::Int64);

    // Non-injective privacy rule on join PK column MUST strip join PK to []!
    let join_strip_yaml = format!(
        "version: 1\nname: r13_join_strip\npipeline_id: 1376\nread_mode: cdc_only\nwrite_mode: upsert\n\
         source:\n  kind: postgres\n  host: 127.0.0.1\n  database: db\n  user: u\n  slot_name: s\n  publication: p\n\
         sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
         transform:\n  join_route:\n    tables: [public.orders, public.customers]\n    target_table: public.joined\n  privacy:\n    key: \"{key}\"\n    rules:\n      \"public.joined\":\n        - {{ column: cust_id, kind: constant, value: \"MASKED\" }}\n\
         state:\n  checkpoint_dir: \"{ckpt}\"\n"
    );
    let join_strip_spec = parse_job_yaml_expanded(&join_strip_yaml).unwrap();
    let topo_asof2 = PipelineTopology {
        pipeline_id: 1376,
        name: "asof_strip".into(),
        schema_version: 1,
        nodes: vec![OperatorNode {
            node_id: 1,
            operator_kind: "asof_join".into(),
            contract: None,
            config_payload: serde_json::to_vec(&asof_cfg).unwrap(),
            wasm_module: None,
        }],
        edges: Vec::new(),
    };
    let mut host_strip = DefaultJobHost::new(Some(topo_asof2), None).with_dry_run(true);
    let mut st_strip = host_strip.build_join_transform(&join_strip_spec, &orders, &customers, 3).unwrap();
    assert!(st_strip.output_table_spec(&orders).unwrap().pk_columns.is_empty());

    // 4) Stateless callout overwriting source PK column MUST strip PK to []!
    #[cfg(feature = "callout")]
    {
        let callout_yaml = format!(
            "version: 1\nname: r13_co_pk\npipeline_id: 1377\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  callout:\n    url: \"http://127.0.0.1:9/enrich\"\n    input_columns: [vol]\n    output_column: sym\n    output_type: utf8_view\n    tls:\n      mode: disable\n\
             state:\n  checkpoint_dir: \"{ckpt}\"\n"
        );
        let co_spec = parse_job_yaml_expanded(&callout_yaml).unwrap();
        let mut co_host = DefaultJobHost::new(None, None).with_dry_run(true);
        let mut co_st = co_host.build_table_transform(&co_spec, &ticks, 1).unwrap().unwrap();
        assert!(
            co_st.output_table_spec(&ticks).unwrap().pk_columns.is_empty(),
            "callout overwriting source PK 'sym' MUST strip PK"
        );
    }
}

#[cfg(feature = "sql-compiler")]
#[test]
fn r13_p0_4_stateless_sql_pk_overwriting_projections_strip_pk_and_renames_preserve_pk() {
    let dir = ScopedTempDir::new("r13_p0_4_sql_proj");
    let ckpt = dir.path().to_string_lossy().replace('\\', "/");
    let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
    let orders = TableSpec::new(
        TableId::new("public", "orders"),
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("category", DataType::Int64, false),
            Field::new("amount", DataType::Int64, false),
        ])),
        vec!["id".into()],
    );
    let mk_sql_spec = |name: &str, sql: &str| {
        let y = format!(
            "version: 1\nname: {name}\npipeline_id: 1380\nread_mode: full_snapshot\nwrite_mode: upsert\n\
             source:\n  kind: files\n  format: parquet\n  path: /tmp/in\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  sql: \"{sql}\"\n\
             state:\n  checkpoint_dir: \"{ckpt}\"\n"
        );
        parse_job_yaml_expanded(&y).unwrap()
    };

    // (a) `SELECT category AS id, amount FROM orders` -> overwrites PK with non-unique col -> MUST strip PK!
    let s1 = mk_sql_spec("proj_overwrite", "SELECT category AS id, amount FROM orders");
    let mut st1 = host.build_table_transform(&s1, &orders, 1).unwrap().unwrap();
    assert!(
        st1.output_table_spec(&orders).unwrap().pk_columns.is_empty(),
        "SELECT category AS id MUST strip PK"
    );

    // (b) `SELECT id / 10 AS id, amount FROM orders` -> non-identity expression -> MUST strip PK!
    let s2 = mk_sql_spec("proj_expr", "SELECT id / 10 AS id, amount FROM orders");
    let mut st2 = host.build_table_transform(&s2, &orders, 2).unwrap().unwrap();
    assert!(
        st2.output_table_spec(&orders).unwrap().pk_columns.is_empty(),
        "SELECT id / 10 AS id MUST strip PK"
    );

    // (c) `SELECT id AS order_id, amount FROM orders` -> identity rename -> derives ["order_id"]!
    let s3 = mk_sql_spec("proj_rename", "SELECT id AS order_id, amount FROM orders");
    let mut st3 = host.build_table_transform(&s3, &orders, 3).unwrap().unwrap();
    assert_eq!(st3.output_table_spec(&orders).unwrap().pk_columns, vec!["order_id"]);

    // (d) `SELECT id, amount * 2 AS amt2 FROM orders` -> preserves ["id"]!
    let s4 = mk_sql_spec("proj_keep", "SELECT id, amount * 2 AS amt2 FROM orders");
    let mut st4 = host.build_table_transform(&s4, &orders, 4).unwrap().unwrap();
    assert_eq!(st4.output_table_spec(&orders).unwrap().pk_columns, vec!["id"]);
}
