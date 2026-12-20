//! Round 1 P0 #4a & #4b Regression Tests for `deltaringd` (`DefaultJobHost` Privacy & Routed Joins).
//!
//! Strictly `#![forbid(unsafe_code)]`, zero inline secret literals.

#![forbid(unsafe_code)]
#![cfg(feature = "sql-compiler")]

use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_expanded, ChangelogBatch, JobConnectorHost, TableId, TableSpec,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use deltaring_state::ScopedTempDir;
use deltaringd::DefaultJobHost;

fn ephem_privacy_key(tag: &str) -> String {
    ["ephem", "deltaringd", tag, "0123456789abcdef"].join("_")
}

#[cfg(feature = "sql-compiler")]
#[test]
fn r1_p0_4a_default_host_masks_non_target_table_when_transform_table_and_privacy_set() {
    let dir = ScopedTempDir::new("r1_p0_4a_host_privacy");
    let key = ephem_privacy_key("p4a");
    let yaml = format!(
        "version: 1\nname: multi_table_priv_sql\npipeline_id: 41\nread_mode: cdc_only\nwrite_mode: upsert\n\
source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
transform:\n  table: orders\n  sql: \"SELECT id, amount FROM orders WHERE amount > 10\"\n  privacy:\n    key: \"{key}\"\n    default_domain: \"pii\"\n    new_column_policy: mask_default\n    rules:\n      users:\n        - column: email\n          kind: email\n\
state:\n  checkpoint_dir: \"{}\"\n",
        dir.path().to_string_lossy().replace('\\', "/")
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let mut host = DefaultJobHost::new(None, None).with_dry_run(true);

    // 1. Sibling table `users` (!= transform.table `orders`) MUST receive a stateless privacy-only stage!
    let users_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
    ]));
    let users_tid = TableId::new("public", "users");
    let users_spec = TableSpec::new(users_tid.clone(), Arc::clone(&users_schema), vec!["id".into()]);
    let mut users_stage = host
        .build_table_transform(&spec, &users_spec, 2)
        .unwrap()
        .expect("sibling table users MUST receive privacy-only transform stage");
    assert!(!users_stage.is_stateful(), "privacy-only sibling stage must remain stateless");
    users_stage
        .register_fail_closed_mask_columns(&["ssn".into()])
        .expect("sibling privacy stage must expose fail_closed_mask_cols handle");

    let users_rb = RecordBatch::try_new(
        users_schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringViewArray::from(vec!["alice@secret.test", "bob@secret.test"])),
            Arc::new(StringViewArray::from(vec!["123-45-6789", "987-65-4321"])),
        ],
    )
    .unwrap();
    let users_cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(41, 2, 0, 1, 100, 1, 2), users_rb, None, None).unwrap(),
    );
    let out = users_stage.transform_and_stage_epoch(&users_tid, 1, &[users_cb]).unwrap();
    assert_eq!(out.batches.len(), 1);
    let out_rb = &out.batches[0].batch.payload;
    assert_eq!(out_rb.num_rows(), 2, "orders SQL filter must NOT apply to sibling table users");
    let emails = out_rb.column_by_name("email").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    let ssns = out_rb.column_by_name("ssn").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_ne!(emails.value(0), "alice@secret.test", "users.email must be masked");
    assert_ne!(ssns.value(0), "123-45-6789", "users.ssn fail-closed column must be masked");

    // 2. Primary target table `orders` receives BOTH SQL filter AND privacy stage.
    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, false),
    ]));
    let orders_tid = TableId::new("public", "orders");
    let orders_spec = TableSpec::new(orders_tid.clone(), Arc::clone(&orders_schema), vec!["id".into()]);
    let mut orders_stage = host
        .build_table_transform(&spec, &orders_spec, 1)
        .unwrap()
        .expect("orders target stage");
    let orders_rb = RecordBatch::try_new(
        orders_schema,
        vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(Int64Array::from(vec![5, 25]))],
    )
    .unwrap();
    let orders_cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(41, 1, 0, 1, 100, 1, 2), orders_rb, None, None).unwrap(),
    );
    let o_out = orders_stage.transform_and_stage_epoch(&orders_tid, 1, &[orders_cb]).unwrap();
    let kept: usize = o_out.batches.iter().map(|b| b.batch.num_rows()).sum();
    assert_eq!(kept, 1, "orders SQL filter (amount > 10) must still run on primary target");
}

#[cfg(feature = "sql-compiler")]
#[test]
fn r1_p0_4b_routed_join_stage_applies_privacy_mask_and_fail_closed_mask_cols() {
    let dir = ScopedTempDir::new("r1_p0_4b_join_privacy");
    let key = ephem_privacy_key("p4b");
    let yaml = format!(
        "version: 1\nname: routed_join_priv\npipeline_id: 42\nread_mode: cdc_only\nwrite_mode: upsert\n\
source:\n  kind: postgres\n  host: 127.0.0.1\n  port: 5432\n  database: db\n  user: u\n  slot_name: s1\n  publication: p1\n\
sink:\n  kind: files\n  format: parquet\n  path: /tmp/out\n\
transform:\n  join_route:\n    tables: [orders, users]\n    target_table: joined_orders\n  sql: \"SELECT o.id, o.user_id, u.email, u.ssn FROM orders o JOIN users u ON o.user_id = u.user_id\"\n  privacy:\n    key: \"{key}\"\n    default_domain: \"pii\"\n    new_column_policy: mask_default\n    rules:\n      public.users:\n        - column: email\n          kind: email\n\
state:\n  checkpoint_dir: \"{}\"\n",
        dir.path().to_string_lossy().replace('\\', "/")
    );
    let spec = parse_job_yaml_expanded(&yaml).unwrap();
    let mut host = DefaultJobHost::new(None, None).with_dry_run(true);

    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("user_id", DataType::Int64, false),
    ]));
    let users_schema = Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("email", DataType::Utf8View, true),
        Field::new("ssn", DataType::Utf8View, true),
    ]));
    let orders_tid = TableId::new("public", "orders");
    let users_tid = TableId::new("public", "users");
    let left_spec = TableSpec::new(orders_tid.clone(), Arc::clone(&orders_schema), vec!["id".into()]);
    let right_spec = TableSpec::new(users_tid.clone(), Arc::clone(&users_schema), vec!["user_id".into()]);

    let mut stage = host.build_join_transform(&spec, &left_spec, &right_spec, 1).unwrap();
    stage
        .register_fail_closed_mask_columns(&["ssn".into()])
        .expect("routed join stage MUST wire fail_closed_mask_cols handle when transform.privacy is set");

    let o_rb = RecordBatch::try_new(
        orders_schema,
        vec![Arc::new(Int64Array::from(vec![100])), Arc::new(Int64Array::from(vec![10]))],
    )
    .unwrap();
    let o_cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(42, 1, 0, 1, 100, 1, 1), o_rb, None, None).unwrap(),
    );
    let _ = stage.transform_and_stage_epoch(&orders_tid, 1, &[o_cb]).unwrap();

    let u_rb = RecordBatch::try_new(
        users_schema,
        vec![
            Arc::new(Int64Array::from(vec![10])),
            Arc::new(StringViewArray::from(vec!["vip@secret.test"])),
            Arc::new(StringViewArray::from(vec!["555-66-7777"])),
        ],
    )
    .unwrap();
    let u_cb = ChangelogBatch::from_deltaring(
        DeltaBatch::try_new(FrameEnvelope::new_data(42, 2, 0, 2, 100, 1, 1), u_rb, None, None).unwrap(),
    );
    let out = stage.transform_and_stage_epoch(&users_tid, 2, &[u_cb]).unwrap();
    assert!(!out.batches.is_empty(), "join must emit matched row");
    let out_rb = &out.batches[0].batch.payload;
    let emails = out_rb.column_by_name("email").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    let ssns = out_rb.column_by_name("ssn").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_ne!(emails.value(0), "vip@secret.test", "joined output email MUST be masked");
    assert_ne!(ssns.value(0), "555-66-7777", "joined output fail-closed ssn MUST be masked");
}
