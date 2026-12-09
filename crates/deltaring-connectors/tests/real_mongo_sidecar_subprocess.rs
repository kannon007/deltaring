//! Real OS Subprocess `IpcSidecarBridge` + `MongoSidecarConnector` E2E Test (`harness = false`).
//!
//! Spawns a genuine child OS worker speaking `SidecarControlReq`/`SidecarControlResp` + zero-copy
//! Arrow IPC `SidecarFrame::Batch` over `stdin`/`stdout` pipes:
//! 1. Verifies `_id` lazy cursor splits, Change Stream (`Insert`, partial `$set` `Update` without
//!    `updateLookup` emitting `changed_cols_mask`, `Delete`), and `MongoSidecarConnector` `bulkWrite`
//!    (`Upsert` + `DeleteByKey` + duplicate-epoch suppression).
//! 2. Injects an abrupt `exit(137)` sidecar child crash after the first split, proving that
//!    `IpcSidecarBridge` automatically reaps the dead child, respawns a fresh worker
//!    (`respawn_count() == 1`), and finishes reading all remaining splits from the saved `SplitCursor`!

#![forbid(unsafe_code)]

use std::io::{self, BufReader, BufWriter};
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, MultiplexedCdcStream, NamespaceFilter, SinkWriteOp, SourceMetadata, SplitEnumerator,
    SplitReader, TableId, TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    serve_mongo_sidecar_loop, InMemoryMongoBackend, MongoSchemaMode, MongoSidecarConnector,
};
use deltaring_state::ScopedTempDir;

fn seed_backend(update_lookup: bool) -> InMemoryMongoBackend {
    let mut b = InMemoryMongoBackend::new(MongoSchemaMode::ControlledFlatten { max_expanded_columns: 8 }, update_lookup);
    let coll = TableId::new("app_db", "users");
    for i in 1..=6 {
        b.insert_json_doc(&coll, &format!("{{\"_id\":\"u_{i:02}\",\"age\":{},\"tier\":\"BRONZE\"}}", 20 + i)).unwrap();
    }
    b.update_set_doc(&coll, "u_02", "{\"tier\":\"GOLD\"}").unwrap();
    b.delete_doc(&coll, "u_06");
    b
}

fn run_child_worker(marker_path: &str) {
    let crash_once = !marker_path.is_empty() && !std::path::Path::new(marker_path).exists();
    let mut backend = seed_backend(false);
    if crash_once {
        // Write marker file and crash abruptly after answering 2 control frames (`TableSpec` + first `NextSplit`)!
        let _ = std::fs::write(marker_path, b"crashed_once");
        let stdin = io::stdin();
        let stdout = io::stdout();
        let mut r = deltaring_connector::SidecarFrameReader::new(BufReader::new(stdin.lock()));
        let w = deltaring_connector::SidecarFrameWriter::new(BufWriter::new(stdout.lock()));
        // Handle exactly 1 request (`TableSpec`), then crash on the 2nd request (`NextSplit`)!
        let first = r.read_frame().unwrap().unwrap();
        let mut one_req_buf = Vec::new();
        deltaring_connector::SidecarFrameWriter::new(&mut one_req_buf).write_frame(&first).unwrap();
        let mut out_buf = Vec::new();
        serve_mongo_sidecar_loop(&mut backend, std::io::Cursor::new(one_req_buf), &mut out_buf).unwrap();
        use std::io::Write;
        let raw_out = w.into_inner().into_inner().unwrap();
        let mut lock = raw_out;
        lock.write_all(&out_buf).unwrap();
        lock.flush().unwrap();
        let _second = r.read_frame().unwrap();
        std::process::exit(137);
    }

    let stdin = io::stdin();
    let stdout = io::stdout();
    serve_mongo_sidecar_loop(&mut backend, BufReader::new(stdin.lock()), BufWriter::new(stdout.lock())).unwrap();
}

fn main() {
    if let Ok(marker) = std::env::var("DELTARING_MONGO_SIDECAR_CHILD") {
        run_child_worker(&marker);
        return;
    }

    let tmp = ScopedTempDir::new("mongo_sidecar_e2e");
    let crash_marker = tmp.join("crashed.flag");
    let exe = std::env::current_exe().expect("current_exe");
    let src_coll = TableId::new("app_db", "users");
    let dst_coll = TableId::new("app_db", "users_mirror");

    let mut conn = MongoSidecarConnector::from_command(
        exe.to_str().unwrap(),
        Vec::new(),
        vec![("DELTARING_MONGO_SIDECAR_CHILD".into(), crash_marker.to_str().unwrap().into())],
        dst_coll.clone(),
        false,
    );

    let spec = conn.table_spec(&src_coll).unwrap();
    assert_eq!(spec.pk_columns, vec!["_id"]);

    // First `next_split` hits `exit(137)` in child #1 -> `IpcSidecarBridge` MUST auto-reap & respawn child #2!
    let mut cur = None;
    let mut snapshot_ids = Vec::new();
    while let Some((sp, nc)) = conn.next_split(&spec, cur.as_ref(), 2).unwrap() {
        cur = Some(nc);
        for qb in conn.read_split(&spec, &sp).unwrap() {
            let rb = qb.unwrap().payload;
            let ids = rb.column_by_name("_id").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in 0..rb.num_rows() {
                snapshot_ids.push(ids.value(r).to_string());
            }
        }
    }
    assert_eq!(conn.respawn_count(), 1, "sidecar bridge must automatically respawn crashed child once");
    assert_eq!(snapshot_ids, vec!["u_01", "u_02", "u_03", "u_04", "u_05"]);

    // Drain Change Stream events (`6` inserts + `1` partial `$set` update with `changed_cols_mask` + `1` delete = `8` events)
    let mut seen_partial_update = false;
    let mut seen_delete = false;
    while let Some(ev) = conn.next_event().unwrap() {
        if let CdcEvent::Data { batch, .. } = ev {
            if batch.changed_cols_mask.as_deref() == Some(&[true, false, true, false]) {
                seen_partial_update = true;
            }
            if batch.batch.z_weights.as_ref().is_some_and(|w| w.as_ref() == [-1]) {
                seen_delete = true;
            }
        }
    }
    let fence = conn.fence_cursor().unwrap();
    assert_eq!(fence.cursor().to_u64(), Some(8));
    assert!(seen_partial_update, "update without updateLookup must emit exact changed_cols_mask");
    assert!(seen_delete, "delete event must emit Z-set -1 weight");

    // Sink `bulkWrite` (`Upsert` + `DeleteByKey` + duplicate epoch replay) into `app_db.users_mirror`
    let w_schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("age", DataType::Int64, true),
        Field::new("tier", DataType::Utf8View, true),
    ]));
    let ups = RecordBatch::try_new(
        Arc::clone(&w_schema),
        vec![
            Arc::new(StringViewArray::from(vec!["m_1", "m_2"])),
            Arc::new(Int64Array::from(vec![30, 40])),
            Arc::new(StringViewArray::from(vec!["VIP", "STD"])),
        ],
    ).unwrap();
    let del = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("_id", DataType::Utf8View, false)])),
        vec![Arc::new(StringViewArray::from(vec!["m_2"]))],
    ).unwrap();

    conn.begin_epoch("deltaring_mongo_e1", 1, WriteMode::Upsert).unwrap();
    assert_eq!(conn.write_op(SinkWriteOp::Upsert { batch: &ups, changed_cols_mask: None }).unwrap(), 2);
    assert_eq!(conn.write_op(SinkWriteOp::DeleteByKey(&del)).unwrap(), 1);
    let tok = conn.prepare_epoch("deltaring_mongo_e1", 1).unwrap();
    let rec = conn.commit_epoch(&tok).unwrap();
    assert_eq!(rec.physical_rows_written, 3);
    assert!(!rec.skipped_duplicate);
    assert!(conn.commit_epoch(&tok).unwrap().skipped_duplicate);

    let tables = conn.list_tables(&NamespaceFilter::default()).unwrap();
    assert!(tables.contains(&dst_coll));
    println!("REAL_MONGO_SIDECAR_SUBPROCESS_PASS=OK (respawns={})", conn.respawn_count());
}
