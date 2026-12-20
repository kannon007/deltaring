//! Round 7 P0 #1 Regression Tests (`#319` #1) for `deltaringd` (`DefaultJobHost` Privacy + Partial Masks).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero inline secret literals.

#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use deltaring_connector::runner::{
    commit_changelog_epoch_timed, fingerprint_file_path, SyncRunnerConfig,
};
use deltaring_connector::{
    parse_job_yaml_expanded, ChangelogBatch, CommitGuarantee, ConnectorError,
    FsSyncCheckpointStore, JobConnectorHost, PersistedSyncCheckpoint, PreparedToken, ReadMode,
    RowKind, SinkCapabilities, SinkReceipt, SinkSchemaAdmin, SinkWriteOp, SyncPhase,
    TableFingerprintSession, TableId, TableSchemaPlan, TableSpec, TableSyncProgress,
    TransactionalTableSink, WriteMode,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;
use deltaringd::DefaultJobHost;

fn ephem_key(tag: &str) -> String {
    ["ephem", "deltaringd", "r7", tag, "0123456789abcdef"].join("_")
}

type UserRowMap = Arc<Mutex<BTreeMap<i64, (Option<String>, Option<String>)>>>;
type StagedUserPatch = (i64, Option<Option<String>>, Option<Option<String>>);

struct PartialUsersSink {
    tid: TableId,
    schema: SchemaRef,
    rows: UserRowMap,
    staged: Vec<StagedUserPatch>,
    last_mask: Arc<Mutex<Option<Vec<bool>>>>,
}

impl SinkSchemaAdmin for PartialUsersSink {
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
        Ok(Some(TableSpec::new(self.tid.clone(), Arc::clone(&self.schema), vec!["id".into()])))
    }
    fn apply_plan(&mut self, _: &TableId, _: &TableSchemaPlan) -> Result<(), ConnectorError> {
        Ok(())
    }
}

impl TransactionalTableSink for PartialUsersSink {
    fn capabilities(&self) -> SinkCapabilities {
        SinkSchemaAdmin::capabilities(self)
    }
    fn table_id(&self) -> &TableId {
        &self.tid
    }
    fn begin_epoch(&mut self, _: &str, _: u64, _: WriteMode) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
    fn write_op(&mut self, op: SinkWriteOp<'_>) -> Result<u64, ConnectorError> {
        if let SinkWriteOp::Upsert { batch, changed_cols_mask } = op {
            *self.last_mask.lock().unwrap() = changed_cols_mask.map(|m| m.to_vec());
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            let emails = batch.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
            let bios = batch.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
            let email_on = changed_cols_mask.is_none_or(|m| m[1]);
            let bio_on = changed_cols_mask.is_none_or(|m| m[2]);
            for r in 0..batch.num_rows() {
                let em = email_on.then(|| (!emails.is_null(r)).then(|| emails.value(r).to_string()));
                let bio = bio_on.then(|| (!bios.is_null(r)).then(|| bios.value(r).to_string()));
                self.staged.push((ids.value(r), em, bio));
            }
            return Ok(batch.num_rows() as u64);
        }
        Ok(0)
    }
    fn prepare_epoch(&mut self, _: &str, epoch_id: u64) -> Result<PreparedToken, ConnectorError> {
        Ok(PreparedToken(epoch_id.to_le_bytes().to_vec()))
    }
    fn commit_epoch(&mut self, token: &PreparedToken) -> Result<SinkReceipt, ConnectorError> {
        let mut g = self.rows.lock().unwrap();
        for (id, em_opt, bio_opt) in std::mem::take(&mut self.staged) {
            let ent = g.entry(id).or_insert((None, None));
            if let Some(em) = em_opt {
                ent.0 = em;
            }
            if let Some(bio) = bio_opt {
                ent.1 = bio;
            }
        }
        Ok(SinkReceipt {
            sink_kind: "partial_users",
            epoch_or_version: u64::from_le_bytes(token.0.as_slice().try_into().unwrap()),
            physical_rows_written: g.len() as u64,
            skipped_duplicate: false,
        })
    }
    fn abort_by_label(&mut self, _: &str, _: Option<&PreparedToken>) -> Result<(), ConnectorError> {
        self.staged.clear();
        Ok(())
    }
}

#[test]
fn r7_p0_1_pg_default_partial_update_through_transform_privacy_preserves_toast_and_fails_closed() {
    let toast_bio = "T".repeat(3072);
    let prog = TableSyncProgress {
        phase: SyncPhase::LiveStreaming,
        split_cursor: None,
        inflight_splits: Vec::new(),
        high_fence: None,
        committed_cursor: None,
    };

    // Test BOTH nullable `bio` (previously silently corrupted to NULL!) AND `NOT NULL bio`
    // (previously DLQ-dropped as ConstraintViolation!).
    for bio_nullable in [true, false] {
        let dir = ScopedTempDir::new(&format!("r7_p0_1_toast_nullable_{bio_nullable}"));
        let key = ephem_key("toast");
        let yaml = format!(
            "version: 1\nname: pg_toast_priv\npipeline_id: 711\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    default_domain: \"pii\"\n    rules:\n      users:\n        - column: email\n          kind: email\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.path().to_string_lossy().replace('\\', "/")
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut host = DefaultJobHost::new(None, None).with_dry_run(true);

        let tid = TableId::new("public", "users");
        let strict_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8View, true),
            Field::new("bio", DataType::Utf8View, bio_nullable),
        ]));
        let carrier_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8View, true),
            Field::new("bio", DataType::Utf8View, true),
        ]));
        let table_spec = TableSpec::new(tid.clone(), Arc::clone(&strict_schema), vec!["id".into()]);
        let mut stage = host
            .build_table_transform(&spec, &table_spec, 1)
            .unwrap()
            .expect("privacy stage");

        let rows: UserRowMap = Arc::new(Mutex::new(BTreeMap::new()));
        let last_mask = Arc::new(Mutex::new(None));
        let mut sink = PartialUsersSink {
            tid: tid.clone(),
            schema: Arc::clone(&strict_schema),
            rows: Arc::clone(&rows),
            staged: Vec::new(),
            last_mask: Arc::clone(&last_mask),
        };
        let mut ckpt_store = FsSyncCheckpointStore::new(dir.path()).unwrap();
        let mut ckpt = PersistedSyncCheckpoint { pipeline_id: 711, ..Default::default() };
        let ord = ckpt.allocate_table_ordinal(&tid.canonical_key());
        let mut fp = TableFingerprintSession::open_or_init(
            dir.path(), ord, 0, &table_spec, 16, None, Vec::new(),
        )
        .unwrap();
        let cfg = SyncRunnerConfig {
            pipeline_id: 711,
            table_ord: ord,
            read_mode: ReadMode::CdcOnly,
            ..Default::default()
        };

        // Epoch 1: Full INSERT `(1, "old@secret.test", <3 KiB TOAST bio>)`.
        let rb1 = RecordBatch::try_new(
            Arc::clone(&strict_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("old@secret.test")])),
                Arc::new(StringViewArray::from(vec![Some(toast_bio.as_str())])),
            ],
        )
        .unwrap();
        let cb1 = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(711, ord, 0, 1, 10, 1, 1), rb1, None, None).unwrap(),
        )
        .with_row_kinds(vec![RowKind::Insert as u8].into());
        let (l1, dlq1, _) = commit_changelog_epoch_timed(
            &[cb1], &table_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            prog.clone(), &cfg, Some(stage.as_mut()), Some(&mut fp),
        )
        .unwrap();
        assert_eq!(l1.aux_dlq_rows, 0);
        assert!(dlq1.is_empty());
        let old_masked_email = rows.lock().unwrap().get(&1).unwrap().0.clone().unwrap();
        assert_ne!(old_masked_email, "old@secret.test");
        assert_eq!(rows.lock().unwrap().get(&1).unwrap().1.as_deref(), Some(toast_bio.as_str()));
        assert!(fingerprint_file_path(dir.path(), ord).exists());

        // Epoch 2: PG `REPLICA IDENTITY DEFAULT` partial UPDATE (`email` changed, TOAST `bio` omitted as NULL
        // with `changed_cols_mask = Some([true, true, false])`).
        let rb2 = RecordBatch::try_new(
            Arc::clone(&carrier_schema),
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("new@secret.test")])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let cb2 = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(711, ord, 0, 2, 20, 1, 1), rb2, None, None).unwrap(),
        )
        .with_row_kinds(vec![RowKind::UpdateAfter as u8].into())
        .with_changed_cols(vec![true, true, false]);
        let (l2, dlq2, _) = commit_changelog_epoch_timed(
            &[cb2], &table_spec, &mut sink, &mut ckpt, &mut ckpt_store, WriteMode::Upsert,
            prog.clone(), &cfg, Some(stage.as_mut()), Some(&mut fp),
        )
        .unwrap();

        assert_eq!(l2.aux_dlq_rows, 0, "bio_nullable={bio_nullable}: omitted NOT NULL TOAST col MUST NOT DLQ");
        assert!(dlq2.is_empty());
        assert_eq!(
            *last_mask.lock().unwrap(),
            Some(vec![true, true, false]),
            "changed_cols_mask=[true,true,false] MUST survive RingTransformStage intact to sink"
        );
        let (final_email, final_bio) = rows.lock().unwrap().get(&1).unwrap().clone();
        let final_email = final_email.unwrap();
        assert_ne!(final_email, "new@secret.test", "updated email MUST be masked");
        assert_ne!(final_email, old_masked_email, "updated email MUST replace old masked value");
        assert_eq!(
            final_bio.as_deref(),
            Some(toast_bio.as_str()),
            "bio_nullable={bio_nullable}: untouched TOAST bio MUST NOT be overwritten with NULL"
        );
        assert!(
            !fingerprint_file_path(dir.path(), ord).exists(),
            "partial-column update after RingTransformStage MUST still invalidate fingerprint"
        );
    }

    // Negative check: privacy rule targeting the omitted column (`bio`, mask bit = false) MUST fail closed!
    {
        let dir = ScopedTempDir::new("r7_p0_1_priv_omitted_fail_closed");
        let key = ephem_key("fail_closed_bio");
        let yaml = format!(
            "version: 1\nname: pg_toast_priv_fc\npipeline_id: 712\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  privacy:\n    key: \"{key}\"\n    default_domain: \"pii\"\n    rules:\n      users:\n        - column: bio\n          kind: hmac_token\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.path().to_string_lossy().replace('\\', "/")
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
        let tid = TableId::new("public", "users");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8View, true),
            Field::new("bio", DataType::Utf8View, true),
        ]));
        let table_spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]);
        let mut stage = host.build_table_transform(&spec, &table_spec, 1).unwrap().unwrap();
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("x@y.test")])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(712, 1, 0, 1, 10, 1, 1), rb, None, None).unwrap(),
        )
        .with_changed_cols(vec![true, true, false]);
        let err = stage.transform_and_stage_epoch(&tid, 1, &[cb]).err().unwrap();
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "privacy rule targeting omitted column MUST fail closed with PreflightRejected, got {err:?}"
        );
    }

    // Negative check: SQL transform receiving partial-mask update MUST fail closed!
    #[cfg(feature = "sql-compiler")]
    {
        let dir = ScopedTempDir::new("r7_p0_1_sql_partial_fail_closed");
        let yaml = format!(
            "version: 1\nname: pg_sql_partial_fc\npipeline_id: 713\nread_mode: cdc_only\nwrite_mode: upsert\n\
             source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
             sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
             transform:\n  table: users\n  sql: \"SELECT id, email, bio FROM users WHERE id > 0\"\n\
             state:\n  checkpoint_dir: \"{}\"\n",
            dir.path().to_string_lossy().replace('\\', "/")
        );
        let spec = parse_job_yaml_expanded(&yaml).unwrap();
        let mut host = DefaultJobHost::new(None, None).with_dry_run(true);
        let tid = TableId::new("public", "users");
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("email", DataType::Utf8View, true),
            Field::new("bio", DataType::Utf8View, true),
        ]));
        let table_spec = TableSpec::new(tid.clone(), Arc::clone(&schema), vec!["id".into()]);
        let mut stage = host.build_table_transform(&spec, &table_spec, 1).unwrap().unwrap();
        let rb = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec![Some("x@y.test")])),
                Arc::new(StringViewArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let cb = ChangelogBatch::from_deltaring(
            DeltaBatch::try_new(FrameEnvelope::new_data(713, 1, 0, 1, 10, 1, 1), rb, None, None).unwrap(),
        )
        .with_changed_cols(vec![true, true, false]);
        let err = stage.transform_and_stage_epoch(&tid, 1, &[cb]).err().unwrap();
        assert!(
            matches!(err, ConnectorError::PreflightRejected(_)),
            "SQL transform receiving partial-mask update MUST fail closed, got {err:?}"
        );
    }
}
