//! Round-1 Unit `U3-pg-mongo-buffered-cdc` Regression Suite:
//! - `R-P0-1`: PG unchanged-TOAST (`'u'`) cache-miss partial-column emission + PK/keyless fail-closed + `OldTuple::Full` fallback.
//! - `R-P0-2` + `R-P1-3`: $O(1)$ bounded `TxnStagedToast` (100k-row stress, savepoint undo cap, eviction shadow) + child-partition `Truncate` invalidating root `toast_cache`.
//! - `R-P0-5`: MongoDB `RawDocument` partial-patch `$deltaring_partial` protocol (`changed_cols_mask == Some([true, true])`, `UpdateSet` never `ReplaceOne`), `full_document_update_lookup()`, `RawDocument`+`updateLookup` null race fail-closed, and `ControlledFlatten`+`updateLookup` zero sentinel leak.
//! - `R-P0-6` + `R-P1-4(b)`: `BufferedCdcStream` dead-reader `ack_cursor` error + lossless shutdown ack delivery + PG Notice `'N'` timeout re-arm on real loopback socket.

#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::io::{Cursor, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    CdcEvent, CommitGuarantee, ConnectorError, CursorFence, MultiplexedCdcStream, OpaqueCursor,
    ReadMode, RowKind, SidecarCdcWire, SidecarControlReq, SidecarControlResp, SidecarFrame,
    SidecarFrameReader, SidecarFrameWriter, SinkCapabilities, TableId, TableSpec, WriteMode,
    OVERFLOW_JSON_COLUMN,
};
use deltaring_connectors::mongodb::bulk_write::{OVERFLOW_PARTIAL_SENTINEL, OVERFLOW_UNSET_SENTINEL};
use deltaring_connectors::mongodb::{
    batch_to_mongo_bulk_ops_multi, mongo_sink_capabilities, serve_mongo_sidecar_loop,
    validate_mongo_cdc_preflight_for_target, InMemoryMongoBackend, MongoBulkOp, MongoChangeOp,
    MongoChangeRecord, MongoCollectionBackend, MongoSchemaMode,
};
use deltaring_connectors::postgres::{
    encode_pgoutput, encode_pgoutput_v2, encode_xlog_data, BufferedCdcStream, OldTuple, PgColumn,
    PgMultiplexedCdcStream, PgOutputMessage, PgRelation, PgReplicationClient,
    PgReplicationClientConfig, TupleField, XLogData,
};

// ============================================================================
// Loopback PostgreSQL v3 Replication Wire Helpers
// ============================================================================

fn write_pg_frame(s: &mut TcpStream, tag: u8, body: &[u8]) {
    let len = (body.len() + 4) as i32;
    s.write_all(&[tag]).unwrap();
    s.write_all(&len.to_be_bytes()).unwrap();
    s.write_all(body).unwrap();
    s.flush().unwrap();
}

fn read_pg_query(s: &mut TcpStream) -> Option<String> {
    let mut hdr = [0u8; 5];
    if s.read_exact(&mut hdr).is_err() {
        return None;
    }
    if hdr[0] != b'Q' {
        return None;
    }
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut buf = vec![0u8; len.saturating_sub(4)];
    if !buf.is_empty() && s.read_exact(&mut buf).is_err() {
        return None;
    }
    if buf.last() == Some(&0) {
        buf.pop();
    }
    String::from_utf8(buf).ok()
}

fn accept_pg_conn(listener: &TcpListener, server_ver: &str) -> TcpStream {
    let (mut s, _) = listener.accept().unwrap();
    let mut len_buf = [0u8; 4];
    s.read_exact(&mut len_buf).unwrap();
    let slen = i32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; slen - 4];
    s.read_exact(&mut body).unwrap();
    write_pg_frame(&mut s, b'R', &0i32.to_be_bytes());
    let mut ps = b"server_version\0".to_vec();
    ps.extend_from_slice(server_ver.as_bytes());
    ps.push(0);
    write_pg_frame(&mut s, b'S', &ps);
    write_pg_frame(&mut s, b'Z', b"I");
    s
}

fn write_pg_query_rows(s: &mut TcpStream, cols: &[&str], rows: &[&[&str]]) {
    let mut td = Vec::new();
    td.extend_from_slice(&(cols.len() as i16).to_be_bytes());
    for c in cols {
        td.extend_from_slice(c.as_bytes());
        td.push(0);
        td.extend_from_slice(&0u32.to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
        td.extend_from_slice(&25u32.to_be_bytes());
        td.extend_from_slice(&(-1i16).to_be_bytes());
        td.extend_from_slice(&(-1i32).to_be_bytes());
        td.extend_from_slice(&0i16.to_be_bytes());
    }
    write_pg_frame(s, b'T', &td);
    for row in rows {
        let mut dr = Vec::new();
        dr.extend_from_slice(&(row.len() as i16).to_be_bytes());
        for cell in *row {
            dr.extend_from_slice(&(cell.len() as i32).to_be_bytes());
            dr.extend_from_slice(cell.as_bytes());
        }
        write_pg_frame(s, b'D', &dr);
    }
    write_pg_frame(s, b'C', format!("SELECT {}\0", rows.len()).as_bytes());
    write_pg_frame(s, b'Z', b"I");
}

fn push_xlog_frame(out: &mut Vec<u8>, lsn: u64, payload: &[u8]) {
    let xlog = encode_xlog_data(&XLogData {
        wal_start: lsn,
        wal_end: lsn + 1,
        server_ts_us: 1000,
        payload,
    });
    out.push(b'd');
    out.extend_from_slice(&((xlog.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&xlog);
}

fn push_pgout(out: &mut Vec<u8>, lsn: u64, msg: &PgOutputMessage<'_>) {
    push_xlog_frame(out, lsn, &encode_pgoutput(msg));
}

fn push_pgout_v2(out: &mut Vec<u8>, lsn: u64, msg: &PgOutputMessage<'_>, subxid: Option<u32>) {
    push_xlog_frame(out, lsn, &encode_pgoutput_v2(msg, subxid));
}

fn spawn_pg_mock_server(
    wal_burst: Vec<u8>,
    meta_handler: impl Fn(&str, &mut TcpStream) + Send + 'static,
) -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        let mut s_repl = accept_pg_conn(&listener, "16.4");
        let mut s_meta = accept_pg_conn(&listener, "16.4");
        drop(listener);

        let meta_thread = thread::spawn(move || {
            while let Some(sql) = read_pg_query(&mut s_meta) {
                if sql.contains("FROM pg_replication_slots") {
                    write_pg_query_rows(&mut s_meta, &["lsn"], &[&["0/1"]]);
                } else {
                    meta_handler(&sql, &mut s_meta);
                }
            }
        });

        if let Some(cmd) = read_pg_query(&mut s_repl) {
            assert!(cmd.starts_with("START_REPLICATION"), "unexpected repl cmd: {cmd}");
            let mut resp = Vec::with_capacity(8 + wal_burst.len());
            resp.push(b'W');
            resp.extend_from_slice(&7i32.to_be_bytes());
            resp.extend_from_slice(&[0, 0, 0]);
            resp.extend_from_slice(&wal_burst);
            let _ = s_repl.write_all(&resp);
            let _ = s_repl.flush();
            let mut drain = [0u8; 64];
            while s_repl.read(&mut drain).unwrap_or(0) > 0 {}
        }
        let _ = meta_thread.join();
    });
    (port, handle)
}

fn default_meta_empty(_sql: &str, s: &mut TcpStream) {
    write_pg_frame(s, b'C', b"SELECT 0\0");
    write_pg_frame(s, b'Z', b"I");
}

fn drain_events_until_commit_lsn(stream: &mut PgMultiplexedCdcStream, target_lsn: u64) -> Vec<CdcEvent> {
    let mut out = Vec::new();
    let mut max_commit_lsn = 0u64;
    let deadline = Instant::now() + Duration::from_secs(10);
    while max_commit_lsn < target_lsn && Instant::now() < deadline {
        match stream.next_event().unwrap() {
            Some(ev) => {
                if let CdcEvent::Commit { ref cursor, .. } = ev {
                    if let Some(lsn) = cursor.to_u64() {
                        max_commit_lsn = max_commit_lsn.max(lsn);
                    }
                }
                out.push(ev);
            }
            None => thread::sleep(Duration::from_millis(5)),
        }
    }
    assert!(
        max_commit_lsn >= target_lsn,
        "timed out awaiting commit LSN >= {target_lsn}, got {max_commit_lsn}"
    );
    out
}

// ============================================================================
// R-P0-1: PG Unchanged-TOAST Cache-Miss Partial-Column Emission
// ============================================================================

#[test]
fn r_p0_1_pg_cold_cache_unchanged_toast_emits_partial_mask_and_preserves_target_column() {
    let rel = PgRelation {
        rel_id: 101,
        namespace: "public".into(),
        name: "articles".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "title".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec = TableSpec::new(
        TableId::new("public", "articles"),
        rel.to_arrow_schema().unwrap(),
        vec!["id".into()],
    );

    let mut wal = Vec::new();
    // Tx1: cold toast_cache (row id=1 pre-existed before restart) receives UPDATE touching `title`
    //      with `body = UnchangedToast` ('u') -> must emit partial mask [true, true, false], body=NULL!
    push_pgout(&mut wal, 10, &PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 });
    push_pgout(&mut wal, 11, &PgOutputMessage::Relation(rel.clone()));
    push_pgout(&mut wal, 12, &PgOutputMessage::Update {
        rel_id: 101,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"1"), TupleField::Text(b"revised_title"), TupleField::UnchangedToast],
    });
    push_pgout(&mut wal, 14, &PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 });

    // Tx2: Insert id=2 with toasted body, then Update id=2 with UnchangedToast -> cache HIT must return changed_cols_mask == None!
    let big_body = "LONG_TOAST_BODY_".repeat(64);
    push_pgout(&mut wal, 20, &PgOutputMessage::Begin { final_lsn: 24, commit_ts_us: 200, xid: 2 });
    push_pgout(&mut wal, 21, &PgOutputMessage::Insert {
        rel_id: 101,
        tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"t2_init"), TupleField::Text(big_body.as_bytes())],
    });
    push_pgout(&mut wal, 22, &PgOutputMessage::Update {
        rel_id: 101,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"t2_upd"), TupleField::UnchangedToast],
    });
    push_pgout(&mut wal, 24, &PgOutputMessage::Commit { flags: 0, commit_lsn: 23, end_lsn: 24, commit_ts_us: 200 });

    // Tx3: OldTuple::Full with UnchangedToast on id=2 (cached!) AND id=1 (uncached!)
    push_pgout(&mut wal, 30, &PgOutputMessage::Begin { final_lsn: 34, commit_ts_us: 300, xid: 3 });
    push_pgout(&mut wal, 31, &PgOutputMessage::Update {
        rel_id: 101,
        old_tuple: Some(OldTuple::Full(vec![TupleField::Text(b"2"), TupleField::Text(b"t2_upd"), TupleField::UnchangedToast])),
        new_tuple: vec![TupleField::Text(b"2"), TupleField::Text(b"t2_full_upd"), TupleField::UnchangedToast],
    });
    push_pgout(&mut wal, 32, &PgOutputMessage::Delete {
        rel_id: 101,
        old_tuple: OldTuple::Full(vec![TupleField::Text(b"2"), TupleField::Text(b"t2_full_upd"), TupleField::UnchangedToast]),
    });
    push_pgout(&mut wal, 34, &PgOutputMessage::Commit { flags: 0, commit_lsn: 33, end_lsn: 34, commit_ts_us: 300 });

    let (port, srv) = spawn_pg_mock_server(wal, default_meta_empty);
    let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
    let mut stream = PgMultiplexedCdcStream::connect(
        &cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20),
    ).unwrap();
    let events = drain_events_until_commit_lsn(&mut stream, 34);

    // Simulate a partial-update target DB pre-populated with row id=1 having an existing toasted body.
    let mut target_db: BTreeMap<i64, (String, String)> = BTreeMap::new();
    target_db.insert(1, ("orig_title".into(), "EXISTING_TOAST_PRESERVED".into()));

    let mut saw_partial_id1 = false;
    let mut saw_full_hit_id2 = false;
    let mut saw_full_delete_id2 = false;

    for ev in &events {
        let CdcEvent::Data { batch, .. } = ev else { continue; };
        let rb = &batch.batch.payload;
        let ids = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let titles = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let bodies = rb.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
        let kinds = batch.row_kinds.as_ref().unwrap();
        let mask = batch.changed_cols_mask.as_deref();

        for r in 0..rb.num_rows() {
            let id = ids.value(r);
            let k = kinds[r];
            if id == 1 {
                assert_eq!(k, RowKind::UpdateAfter as u8);
                assert_eq!(mask, Some(&[true, true, false][..]), "cold TOAST miss must emit partial mask");
                assert!(bodies.is_null(r), "unresolved TOAST column must carry NULL placeholder");
                saw_partial_id1 = true;
                // Partial-column upsert preserves untouched `body`!
                let row = target_db.get_mut(&1).unwrap();
                if mask.unwrap()[1] { row.0 = titles.value(r).to_string(); }
                if mask.unwrap()[2] { row.1 = bodies.value(r).to_string(); }
            } else if id == 2 && k == RowKind::UpdateAfter as u8 && titles.value(r) == "t2_upd" {
                assert_eq!(mask, None, "resolved TOAST cache hit must emit changed_cols_mask == None");
                assert_eq!(bodies.value(r), big_body);
                saw_full_hit_id2 = true;
            } else if id == 2 && k == RowKind::Delete as u8 {
                assert_eq!(bodies.value(r), big_body, "OldTuple::Full Delete must resolve TOAST from cache");
                saw_full_delete_id2 = true;
            }
        }
    }
    assert!(saw_partial_id1 && saw_full_hit_id2 && saw_full_delete_id2);
    assert_eq!(
        target_db.get(&1).unwrap(),
        &("revised_title".to_string(), "EXISTING_TOAST_PRESERVED".to_string()),
        "partial-column UPDATE must preserve existing toasted body in target DB"
    );

    drop(stream);
    srv.join().unwrap();
}

#[test]
fn r_p0_1_pg_unresolved_pk_toast_and_keyless_table_fail_closed() {
    // Case A: Unresolved 'u' on a PK column MUST fail closed with UnresolvedToastColumn!
    let rel_pk = PgRelation {
        rel_id: 102,
        namespace: "public".into(),
        name: "pk_toast".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "v".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec_pk = TableSpec::new(
        TableId::new("public", "pk_toast"),
        rel_pk.to_arrow_schema().unwrap(),
        vec!["id".into()],
    );
    let mut wal_pk = Vec::new();
    push_pgout(&mut wal_pk, 10, &PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 });
    push_pgout(&mut wal_pk, 11, &PgOutputMessage::Relation(rel_pk));
    push_pgout(&mut wal_pk, 12, &PgOutputMessage::Update {
        rel_id: 102,
        old_tuple: None,
        new_tuple: vec![TupleField::UnchangedToast, TupleField::Text(b"x")],
    });
    let (port_pk, srv_pk) = spawn_pg_mock_server(wal_pk, default_meta_empty);
    let cfg_pk = PgReplicationClientConfig::new("127.0.0.1", port_pk, "postgres", "postgres");
    let mut s_pk = PgMultiplexedCdcStream::connect(
        &cfg_pk, "dr_slot", "dr_pub", false, 1, &[spec_pk], None, Duration::from_millis(20),
    ).unwrap();
    let mut err_pk = None;
    for _ in 0..16 {
        match s_pk.next_event() {
            Ok(Some(_)) => continue,
            Ok(None) => thread::sleep(Duration::from_millis(5)),
            Err(e) => { err_pk = Some(e); break; }
        }
    }
    let err_pk = err_pk.expect("unresolved PK TOAST MUST fail closed");
    assert!(
        err_pk.to_string().contains("unchanged TOAST") && err_pk.to_string().contains("pk_toast.id"),
        "expected UnresolvedToastColumn for PK col, got: {err_pk}"
    );
    drop(s_pk);
    srv_pk.join().unwrap();

    // Case B: Unresolved 'u' on a keyless table (pk_columns.is_empty()) MUST fail closed!
    let rel_kl = PgRelation {
        rel_id: 103,
        namespace: "public".into(),
        name: "keyless_toast".into(),
        replica_identity: b'f',
        columns: vec![
            PgColumn { flags: 0, name: "k".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec_kl = TableSpec::new(
        TableId::new("public", "keyless_toast"),
        rel_kl.to_arrow_schema().unwrap(),
        Vec::new(),
    );
    let mut wal_kl = Vec::new();
    push_pgout(&mut wal_kl, 10, &PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 });
    push_pgout(&mut wal_kl, 11, &PgOutputMessage::Relation(rel_kl));
    push_pgout(&mut wal_kl, 12, &PgOutputMessage::Update {
        rel_id: 103,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast],
    });
    let (port_kl, srv_kl) = spawn_pg_mock_server(wal_kl, default_meta_empty);
    let cfg_kl = PgReplicationClientConfig::new("127.0.0.1", port_kl, "postgres", "postgres");
    let mut s_kl = PgMultiplexedCdcStream::connect(
        &cfg_kl, "dr_slot", "dr_pub", false, 1, &[spec_kl], None, Duration::from_millis(20),
    ).unwrap();
    let mut err_kl = None;
    for _ in 0..16 {
        match s_kl.next_event() {
            Ok(Some(_)) => continue,
            Ok(None) => thread::sleep(Duration::from_millis(5)),
            Err(e) => { err_kl = Some(e); break; }
        }
    }
    let err_kl = err_kl.expect("keyless table unresolved TOAST MUST fail closed");
    assert!(
        err_kl.to_string().contains("unchanged TOAST"),
        "expected UnresolvedToastColumn for keyless table, got: {err_kl}"
    );
    drop(s_kl);
    srv_kl.join().unwrap();
}

// ============================================================================
// R-P0-2 + R-P1-3: O(1) Bounded TxnStagedToast (100k-Row + Subxid + Shadow) & Partition Truncate
// ============================================================================

#[test]
fn r_p0_2_txn_staged_toast_100k_rows_and_subxid_stress_stay_linear_and_bounded() {
    let rel = PgRelation {
        rel_id: 200,
        namespace: "public".into(),
        name: "big_txn".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let spec = TableSpec::new(
        TableId::new("public", "big_txn"),
        rel.to_arrow_schema().unwrap(),
        vec!["id".into()],
    );

    // Build 100,000 TOAST-eligible inserts in ONE streamed transaction (mix of top-level + savepoint subxid)
    // to prove O(1) indexing + 4 MiB collapse (previous O(N^2) Vec scan would take minutes!).
    let n_rows: u64 = 100_000;
    let payload = "B".repeat(200);
    let mut wal = Vec::with_capacity(n_rows as usize * 260);
    push_pgout_v2(&mut wal, 1, &PgOutputMessage::StreamStart { xid: 500, first_segment: true }, None);
    push_pgout_v2(&mut wal, 2, &PgOutputMessage::Relation(rel), Some(500));
    for i in 1..=n_rows {
        let id_s = i.to_string();
        let sub = if i <= 25_000 { Some(501u32) } else { Some(500u32) };
        push_pgout_v2(
            &mut wal,
            10 + i,
            &PgOutputMessage::Insert {
                rel_id: 200,
                tuple: vec![TupleField::Text(id_s.as_bytes()), TupleField::Text(payload.as_bytes())],
            },
            sub,
        );
    }
    push_pgout_v2(&mut wal, 10 + n_rows + 1, &PgOutputMessage::StreamStop, None);
    push_pgout_v2(&mut wal, 10 + n_rows + 2, &PgOutputMessage::StreamCommit {
        flags: 0, xid: 500, commit_lsn: 10 + n_rows + 2, end_lsn: 10 + n_rows + 3, commit_ts_us: 1000,
    }, None);

    let (port, srv) = spawn_pg_mock_server(wal, default_meta_empty);
    let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
    let mut stream = PgMultiplexedCdcStream::connect(
        &cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20),
    ).unwrap();

    let t0 = Instant::now();
    let events = drain_events_until_commit_lsn(&mut stream, 10 + n_rows + 3);
    let elapsed = t0.elapsed();
    let total_rows: usize = events.iter().map(|ev| match ev {
        CdcEvent::Data { batch, .. } => batch.batch.num_rows(),
        _ => 0,
    }).sum();
    assert_eq!(total_rows as u64, n_rows, "all 100k rows must decode cleanly");
    assert!(
        elapsed < Duration::from_secs(5),
        "100k-row TOAST txn must run in O(N) time (took {elapsed:?})"
    );

    drop(stream);
    srv.join().unwrap();
}

#[test]
fn r_p0_2_and_r_p1_3_eviction_shadow_and_child_partition_truncate_invalidate_root_toast_cache() {
    let parent_rel = PgRelation {
        rel_id: 300,
        namespace: "public".into(),
        name: "events".into(),
        replica_identity: b'd',
        columns: vec![
            PgColumn { flags: 1, name: "id".into(), type_oid: 20, atttypmod: -1 },
            PgColumn { flags: 0, name: "body".into(), type_oid: 25, atttypmod: -1 },
            PgColumn { flags: 0, name: "tag".into(), type_oid: 25, atttypmod: -1 },
        ],
    };
    let child_rel = PgRelation {
        rel_id: 301,
        namespace: "public".into(),
        name: "events_p1".into(),
        replica_identity: b'd',
        columns: parent_rel.columns.clone(),
    };
    let spec = TableSpec::new(
        TableId::new("public", "events"),
        parent_rel.to_arrow_schema().unwrap(),
        vec!["id".into()],
    );

    let secret_body = "CHILD_PARTITION_SECRET_".repeat(32);
    let mut wal = Vec::new();
    // Tx1: Insert row id=1 via child partition rel_id=301 -> cached in root `public.events` toast_cache!
    push_pgout(&mut wal, 10, &PgOutputMessage::Begin { final_lsn: 14, commit_ts_us: 100, xid: 1 });
    push_pgout(&mut wal, 11, &PgOutputMessage::Relation(child_rel));
    push_pgout(&mut wal, 12, &PgOutputMessage::Insert {
        rel_id: 301,
        tuple: vec![TupleField::Text(b"1"), TupleField::Text(secret_body.as_bytes()), TupleField::Text(b"v1")],
    });
    push_pgout(&mut wal, 14, &PgOutputMessage::Commit { flags: 0, commit_lsn: 13, end_lsn: 14, commit_ts_us: 100 });

    // Tx2: Truncate child partition rel_id=301 -> must NOT emit CdcEvent::Truncate for root table,
    //      AND must stage ClearAll so intra-txn & post-commit UnchangedToast NEVER falls through to secret_body!
    push_pgout(&mut wal, 20, &PgOutputMessage::Begin { final_lsn: 24, commit_ts_us: 200, xid: 2 });
    push_pgout(&mut wal, 21, &PgOutputMessage::Truncate { options: 0, rel_ids: vec![301] });
    push_pgout(&mut wal, 22, &PgOutputMessage::Update {
        rel_id: 301,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"intra_after_trunc")],
    });
    push_pgout(&mut wal, 24, &PgOutputMessage::Commit { flags: 0, commit_lsn: 23, end_lsn: 24, commit_ts_us: 200 });

    // Tx3: Post-commit Update on id=1 with UnchangedToast -> root toast_cache must have been cleared on Tx2 commit!
    push_pgout(&mut wal, 30, &PgOutputMessage::Begin { final_lsn: 34, commit_ts_us: 300, xid: 3 });
    push_pgout(&mut wal, 31, &PgOutputMessage::Update {
        rel_id: 301,
        old_tuple: None,
        new_tuple: vec![TupleField::Text(b"1"), TupleField::UnchangedToast, TupleField::Text(b"post_trunc")],
    });
    push_pgout(&mut wal, 34, &PgOutputMessage::Commit { flags: 0, commit_lsn: 33, end_lsn: 34, commit_ts_us: 300 });

    let (port, srv) = spawn_pg_mock_server(wal, |sql, s| {
        if sql.contains("FROM pg_catalog.pg_inherits") {
            if sql.contains("WHERE i.inhrelid = 301") {
                write_pg_query_rows(s, &["nspname", "relname"], &[&["public", "events"]]);
            } else {
                write_pg_query_rows(s, &["c_ns", "c_nm", "r_ns", "r_nm"], &[&["public", "events_p1", "public", "events"]]);
            }
        } else {
            default_meta_empty(sql, s);
        }
    });
    let cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
    let mut stream = PgMultiplexedCdcStream::connect(
        &cfg, "dr_slot", "dr_pub", false, 1, &[spec], None, Duration::from_millis(20),
    ).unwrap();
    let events = drain_events_until_commit_lsn(&mut stream, 34);

    assert!(
        !events.iter().any(|ev| matches!(ev, CdcEvent::Truncate { .. })),
        "child partition Truncate must NOT emit CdcEvent::Truncate for parent table"
    );
    let mut checked = 0usize;
    for ev in &events {
        let CdcEvent::Data { batch, .. } = ev else { continue; };
        let rb = &batch.batch.payload;
        let bodies = rb.column(1).as_any().downcast_ref::<StringViewArray>().unwrap();
        let tags = rb.column(2).as_any().downcast_ref::<StringViewArray>().unwrap();
        for r in 0..rb.num_rows() {
            let tag = tags.value(r);
            if tag == "intra_after_trunc" || tag == "post_trunc" {
                assert!(bodies.is_null(r), "{tag}: ClearAll shadow must prevent stale secret_body leak");
                assert_eq!(batch.changed_cols_mask.as_deref(), Some(&[true, false, true][..]));
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 2, "must observe both intra-txn and post-commit truncated updates");

    drop(stream);
    srv.join().unwrap();
}

// ============================================================================
// R-P0-5: MongoDB RawDocument Partial-Patch Protocol & ControlledFlatten Sentinel Hygiene
// ============================================================================

struct RawNullRaceBackend {
    mode: MongoSchemaMode,
    update_lookup: bool,
    sample_doc: String,
    change: Option<MongoChangeRecord>,
}

impl MongoCollectionBackend for RawNullRaceBackend {
    fn schema_mode(&self) -> MongoSchemaMode { self.mode }
    fn full_document_update_lookup(&self) -> bool { self.update_lookup }
    fn list_collections(&mut self) -> Result<Vec<TableId>, ConnectorError> {
        Ok(vec![TableId::new("app", "docs")])
    }
    fn sample_docs(&mut self, _coll: &TableId, _limit: usize) -> Result<Vec<String>, ConnectorError> {
        Ok(vec![self.sample_doc.clone()])
    }
    fn next_id_bound(&mut self, _: &TableId, _: Option<&str>, _: usize) -> Result<(Option<String>, bool), ConnectorError> {
        Ok((None, false))
    }
    fn scan_id_range(&mut self, _: &TableId, _: Option<&str>, _: Option<&str>) -> Result<Vec<String>, ConnectorError> {
        Ok(Vec::new())
    }
    fn latest_resume_token(&mut self) -> Result<u64, ConnectorError> { Ok(1) }
    fn seek_after_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn next_change(&mut self) -> Result<Option<MongoChangeRecord>, ConnectorError> { Ok(self.change.take()) }
    fn ack_resume_token(&mut self, _: u64) -> Result<(), ConnectorError> { Ok(()) }
    fn truncate_collection(&mut self, _: &TableId) -> Result<(), ConnectorError> { Ok(()) }
    fn execute_bulk_write(&mut self, _: &TableId, _: &[MongoBulkOp]) -> Result<u64, ConnectorError> { Ok(0) }
    fn is_epoch_committed(&mut self, _: &str, _: &str) -> Result<bool, ConnectorError> { Ok(false) }
    fn record_epoch_committed(&mut self, _: &str, _: &str) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn r_p0_5_mongo_raw_document_partial_update_emits_true_true_mask_and_update_set_never_replace_one() {
    let mut src_be = InMemoryMongoBackend::new(MongoSchemaMode::RawDocument, false);
    assert!(!src_be.full_document_update_lookup());
    assert!(InMemoryMongoBackend::new(MongoSchemaMode::RawDocument, true).full_document_update_lookup());

    let coll = TableId::new("shop", "orders_raw");
    let init_doc = r#"{"_id":"o1","keep":"untouched_field","status":"pending","temp":"drop_me"}"#;
    src_be.insert_json_doc(&coll, init_doc).unwrap();
    let fence_tok = src_be.latest_resume_token().unwrap();
    src_be.update_doc(&coll, "o1", r#"{"status":"shipped"}"#, vec!["temp".into()]).unwrap();

    let mut req_buf = Vec::new();
    let mut fw = SidecarFrameWriter::new(&mut req_buf);
    fw.write_control(&serde_json::to_vec(&SidecarControlReq::TableSpec { table: coll.clone() }).unwrap()).unwrap();
    fw.write_control(&serde_json::to_vec(&SidecarControlReq::NextCdcEvent {
        after_cursor: Some(OpaqueCursor::from_u64(fence_tok)),
    }).unwrap()).unwrap();

    let mut resp_buf = Vec::new();
    serve_mongo_sidecar_loop(&mut src_be, Cursor::new(req_buf), &mut resp_buf).unwrap();

    let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
    let SidecarFrame::Control(_) = fr.read_frame().unwrap().unwrap() else { panic!("spec ctrl"); };
    let SidecarFrame::Control(cdc_b) = fr.read_frame().unwrap().unwrap() else { panic!("cdc ctrl"); };
    let SidecarControlResp::Cdc(SidecarCdcWire::Data { changed_cols_mask, .. }) =
        serde_json::from_slice::<SidecarControlResp>(&cdc_b).unwrap()
    else { panic!("expected Cdc Data"); };
    assert_eq!(
        changed_cols_mask,
        Some(vec![true, true]),
        "RawDocument + !updateLookup MUST emit strictly Some(vec![true, true]), never None or [true, false]"
    );
    let SidecarFrame::Batch(qb) = fr.read_frame().unwrap().unwrap() else { panic!("cdc batch"); };
    let doc_s = qb.payload.column(1).as_any().downcast_ref::<StringViewArray>().unwrap().value(0);
    let env: serde_json::Value = serde_json::from_str(doc_s).unwrap();
    assert_eq!(env[OVERFLOW_PARTIAL_SENTINEL], serde_json::json!(true));
    assert_eq!(env["$set"], serde_json::json!({"status": "shipped"}));
    assert_eq!(env["$unset"], serde_json::json!(["temp"]));

    // Encode to MongoBulkOp -> MUST produce UpdateSet (NEVER ReplaceOne)!
    let ops = batch_to_mongo_bulk_ops_multi(&qb.payload, &["_id".into()], false, changed_cols_mask.as_deref()).unwrap();
    assert_eq!(ops.len(), 1);
    match &ops[0] {
        MongoBulkOp::UpdateSet { id, set_fields, unset_fields } => {
            assert_eq!(id, "o1");
            assert_eq!(set_fields.get("status"), Some(&serde_json::json!("shipped")));
            assert_eq!(unset_fields, &vec!["temp".to_string()]);
        }
        other => panic!("RawDocument partial update MUST emit UpdateSet, never ReplaceOne, got {other:?}"),
    }

    // Apply onto target Mongo backend pre-seeded with `init_doc` -> `keep` MUST survive intact!
    let mut dst_be = InMemoryMongoBackend::new(MongoSchemaMode::RawDocument, false);
    dst_be.insert_json_doc(&coll, init_doc).unwrap();
    dst_be.execute_bulk_write(&coll, &ops).unwrap();
    let final_doc = &dst_be.collection_docs(&coll).unwrap()["o1"];
    assert_eq!(final_doc.get("keep"), Some(&serde_json::json!("untouched_field")));
    assert_eq!(final_doc.get("status"), Some(&serde_json::json!("shipped")));
    assert!(!final_doc.contains_key("temp"));

    // Fail-closed guard: RawDocument batch with mask=[true, false] and non-envelope `_doc` MUST error (never ReplaceOne)!
    let plain_schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8View, false),
        Field::new("_doc", DataType::Utf8View, true),
    ]));
    let plain_rb = RecordBatch::try_new(plain_schema, vec![
        Arc::new(StringViewArray::from(vec!["o1"])),
        Arc::new(StringViewArray::from(vec![r#"{"status":"only"}"#])),
    ]).unwrap();
    assert!(
        batch_to_mongo_bulk_ops_multi(&plain_rb, &["_id".into()], false, Some(&[true, false])).is_err(),
        "RawDocument with mask[1]=false without $deltaring_partial envelope must fail closed"
    );

    // Preflight: RawDocument + !updateLookup allowed for Mongo->Mongo (merge=true), blocked for SQL (merge=false)!
    let sql_like = SinkCapabilities {
        commit_guarantee: CommitGuarantee::TwoPhase, accepts_ordered_op_stream: false,
        supports_upsert: true, supports_delete_by_key: true, supports_exact_keyless_delete: false,
        supports_partial_column_update: true, supports_partition_overwrite: false,
        supports_online_ddl: true, case_sensitive_identifiers: true,
    };
    assert!(validate_mongo_cdc_preflight_for_target(
        false, MongoSchemaMode::RawDocument, ReadMode::CdcOnly, &WriteMode::Upsert, mongo_sink_capabilities(), true
    ).is_ok());
    assert!(validate_mongo_cdc_preflight_for_target(
        false, MongoSchemaMode::RawDocument, ReadMode::CdcOnly, &WriteMode::Upsert, sql_like, false
    ).is_err());
}

#[test]
fn r_p0_5_mongo_update_lookup_null_full_doc_race_fails_closed_on_raw_and_leaks_zero_sentinels_on_flatten() {
    let coll = TableId::new("app", "docs");
    // 1) RawDocument + full_document_update_lookup == true + full_doc_json == None -> MUST fail closed!
    let mut raw_be = RawNullRaceBackend {
        mode: MongoSchemaMode::RawDocument,
        update_lookup: true,
        sample_doc: r#"{"_id":"d1","a":1}"#.into(),
        change: Some(MongoChangeRecord {
            resume_token: 2,
            resume_cursor: None,
            collection: coll.clone(),
            op: MongoChangeOp::Update {
                id: "d1".into(),
                full_doc_json: None,
                updated_fields_json: r#"{"a":2}"#.into(),
                removed_fields: Vec::new(),
            },
        }),
    };
    let mut req_buf = Vec::new();
    let mut fw = SidecarFrameWriter::new(&mut req_buf);
    fw.write_control(&serde_json::to_vec(&SidecarControlReq::NextCdcEvent { after_cursor: None }).unwrap()).unwrap();
    let mut resp_buf = Vec::new();
    serve_mongo_sidecar_loop(&mut raw_be, Cursor::new(req_buf), &mut resp_buf).unwrap();
    let mut fr = SidecarFrameReader::new(Cursor::new(resp_buf));
    let SidecarFrame::Control(b) = fr.read_frame().unwrap().unwrap() else { panic!("ctrl"); };
    match serde_json::from_slice::<SidecarControlResp>(&b).unwrap() {
        SidecarControlResp::Error { message } => {
            assert!(message.contains("concurrent delete race") || message.contains("null fullDocument"), "got: {message}");
        }
        other => panic!("RawDocument + updateLookup=true null race must fail closed, got {other:?}"),
    }

    // 2) ControlledFlatten + full_document_update_lookup == true + full_doc_json == None ->
    //    R6-RL-4: MUST preserve $deltaring_partial / $deltaring_unset and _overflow_json mask == true
    //    so downstream partial merge never silently drops dynamic updates or unsets.
    let mut flat_be = RawNullRaceBackend {
        mode: MongoSchemaMode::default(),
        update_lookup: true,
        sample_doc: r#"{"_id":"d1","status":"open","keep":"v","note":"hello"}"#.into(),
        change: Some(MongoChangeRecord {
            resume_token: 3,
            resume_cursor: None,
            collection: coll,
            op: MongoChangeOp::Update {
                id: "d1".into(),
                full_doc_json: None,
                updated_fields_json: r#"{"status":"done","dyn_extra":99}"#.into(),
                removed_fields: vec!["note".into(), "dyn_removed".into()],
            },
        }),
    };
    let mut req_buf2 = Vec::new();
    let mut fw2 = SidecarFrameWriter::new(&mut req_buf2);
    fw2.write_control(&serde_json::to_vec(&SidecarControlReq::NextCdcEvent { after_cursor: None }).unwrap()).unwrap();
    let mut resp_buf2 = Vec::new();
    serve_mongo_sidecar_loop(&mut flat_be, Cursor::new(req_buf2), &mut resp_buf2).unwrap();

    let mut fr2 = SidecarFrameReader::new(Cursor::new(resp_buf2));
    let SidecarFrame::Control(cb) = fr2.read_frame().unwrap().unwrap() else { panic!("ctrl"); };
    let SidecarControlResp::Cdc(SidecarCdcWire::Data { changed_cols_mask: Some(mask), .. }) =
        serde_json::from_slice::<SidecarControlResp>(&cb).unwrap()
    else { panic!("expected Cdc Data"); };
    let SidecarFrame::Batch(qb) = fr2.read_frame().unwrap().unwrap() else { panic!("batch"); };

    let schema = qb.payload.schema();
    let status_idx = schema.index_of("status").unwrap();
    let keep_idx = schema.index_of("keep").unwrap();
    let note_idx = schema.index_of("note").unwrap();
    let ov_idx = schema.index_of(OVERFLOW_JSON_COLUMN).unwrap();

    assert!(mask[status_idx], "updated promoted col must be true");
    assert!(mask[note_idx], "removed promoted col must be true (NULL)");
    assert!(!mask[keep_idx], "untouched promoted col must be false");
    assert!(mask[ov_idx], "_overflow_json mask bit MUST be true when full_doc_json is None");
    assert_eq!(qb.payload.column(status_idx).as_any().downcast_ref::<StringViewArray>().unwrap().value(0), "done");
    assert!(qb.payload.column(note_idx).is_null(0));

    let ov_col = qb.payload.column(ov_idx).as_any().downcast_ref::<StringViewArray>().unwrap();
    let ov_text = ov_col.value(0);
    let ov_val: serde_json::Value = serde_json::from_str(ov_text).unwrap();
    assert_eq!(ov_val[OVERFLOW_PARTIAL_SENTINEL], serde_json::json!(true));
    assert_eq!(ov_val[OVERFLOW_UNSET_SENTINEL], serde_json::json!(["note", "dyn_removed"]));
    assert_eq!(ov_val["dyn_extra"], serde_json::json!(99));
}

// ============================================================================
// R-P0-6 + R-P1-4(b): BufferedCdcStream Dead-Reader Ack, Lossless Drop Ack & PG Notice Timeout
// ============================================================================

struct TestCdc {
    events: VecDeque<Result<Option<CdcEvent>, ConnectorError>>,
    acks: Arc<Mutex<Vec<u64>>>,
    panic_on_next: bool,
    dropped: Arc<AtomicBool>,
}

impl Drop for TestCdc {
    fn drop(&mut self) { self.dropped.store(true, Ordering::Release); }
}

impl MultiplexedCdcStream for TestCdc {
    fn fence_cursor(&mut self) -> Result<CursorFence, ConnectorError> {
        Ok(CursorFence::DrainedWatermark { cursor: OpaqueCursor::from_u64(1) })
    }
    fn next_event(&mut self) -> Result<Option<CdcEvent>, ConnectorError> {
        if self.panic_on_next { panic!("reader panic test"); }
        self.events.pop_front().unwrap_or(Ok(None))
    }
    fn ack_cursor(&mut self, min_committed: &OpaqueCursor) -> Result<(), ConnectorError> {
        if let Some(v) = min_committed.to_u64() { self.acks.lock().unwrap().push(v); }
        Ok(())
    }
    fn register_table_schema(&mut self, _: &TableSpec) -> Result<(), ConnectorError> { Ok(()) }
}

#[test]
fn r_p0_6_buffered_cdc_dead_reader_ack_returns_err_and_drop_delivers_final_ack() {
    // 1) Dead reader (transport error) -> ack_cursor MUST return Err (never Ok(()))!
    let acks = Arc::new(Mutex::new(Vec::new()));
    let mut events = VecDeque::new();
    events.push_back(Err(ConnectorError::Transport("socket reset".into())));
    let mut buf = BufferedCdcStream::new(
        TestCdc { events, acks: Arc::clone(&acks), panic_on_next: false, dropped: Arc::new(AtomicBool::new(false)) },
        4,
        Duration::from_millis(20),
    );
    let _ = buf.next_event().unwrap_err();
    let ack_err = buf.ack_cursor(&OpaqueCursor::from_u64(99)).unwrap_err();
    assert!(
        ack_err.to_string().contains("exited") || ack_err.to_string().contains("socket reset"),
        "dead reader ack_cursor must error, got: {ack_err}"
    );

    // 2) Dead reader (panic) -> ack_cursor surfaces panic error!
    let mut buf_p = BufferedCdcStream::new(
        TestCdc { events: VecDeque::new(), acks: Arc::new(Mutex::new(Vec::new())), panic_on_next: true, dropped: Arc::new(AtomicBool::new(false)) },
        4,
        Duration::from_millis(20),
    );
    let _ = buf_p.next_event().unwrap_err();
    assert!(buf_p.ack_cursor(&OpaqueCursor::from_u64(1)).is_err());

    // 3) Immediate `ack_cursor(L)` followed by `drop(buf)` MUST deliver L to inner stream BEFORE Drop returns,
    //    both when reader is idle AND when reader is blocked on a full bounded channel!
    for round in 0..20u64 {
        let acks = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::new(AtomicBool::new(false));
        let count = if round % 2 == 0 { 1 } else { 200 }; // even: idle reader; odd: full-channel backpressure
        let events: VecDeque<_> = (1..=count)
            .map(|i| Ok(Some(CdcEvent::Commit { xid: i, cursor: OpaqueCursor::from_u64(i), commit_ts_ms: 0 })))
            .collect();
        let mut buf = BufferedCdcStream::new(
            TestCdc { events, acks: Arc::clone(&acks), panic_on_next: false, dropped: Arc::clone(&dropped) },
            4,
            Duration::from_millis(20),
        );
        assert!(buf.next_event().unwrap().is_some());
        if round % 2 == 1 {
            thread::sleep(Duration::from_millis(5));
        }
        let target_lsn = 10_000 + round;
        buf.ack_cursor(&OpaqueCursor::from_u64(target_lsn)).unwrap();
        drop(buf);
        assert!(dropped.load(Ordering::Acquire));
        assert!(
            acks.lock().unwrap().contains(&target_lsn),
            "round {round}: final ack_cursor({target_lsn}) was discarded on Drop! saw: {:?}",
            *acks.lock().unwrap()
        );
    }
}

#[test]
fn r_p1_4b_pg_read_copy_data_rearms_poll_timeout_after_buffered_and_split_notice_frames() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let release = Arc::new(AtomicBool::new(false));
    let release_srv = Arc::clone(&release);

    let srv = thread::spawn(move || {
        let mut sock = accept_pg_conn(&listener, "16.4");
        drop(listener);
        let cmd = read_pg_query(&mut sock).unwrap();
        assert!(cmd.starts_with("START_REPLICATION"));
        // Coalesce CopyBothResponse ('W') + NoticeResponse ('N') in one TCP write so `BufReader`
        // initially has `buffer_len() > 0` when `read_copy_data_into` enters, then stall!
        let notice_body = b"SNOTICE\0Mhello notice\0\0";
        let mut burst = Vec::new();
        burst.push(b'W');
        burst.extend_from_slice(&7i32.to_be_bytes());
        burst.extend_from_slice(&[0, 0, 0]);
        burst.push(b'N');
        burst.extend_from_slice(&((notice_body.len() + 4) as i32).to_be_bytes());
        burst.extend_from_slice(notice_body);
        sock.write_all(&burst).unwrap();
        sock.flush().unwrap();

        // Wait until first timeout succeeds, then send a split-packet Notice ('N') forcing
        // `read_exact_with_io_timeout` to temporarily restore `io_timeout = 10s`, then stall again!
        while !release_srv.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(10));
        }
        sock.write_all(b"N").unwrap();
        sock.flush().unwrap();
        thread::sleep(Duration::from_millis(15));
        sock.write_all(&((notice_body.len() + 4) as i32).to_be_bytes()).unwrap();
        sock.write_all(notice_body).unwrap();
        sock.flush().unwrap();

        // Keep socket open until client closes.
        let mut drain = [0u8; 64];
        while sock.read(&mut drain).unwrap_or(0) > 0 {}
    });

    let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "postgres", "postgres");
    cfg.io_timeout = Duration::from_secs(10);
    let mut client = PgReplicationClient::connect(&cfg).unwrap();
    client.start_logical_replication("dr_slot", 0, &["dr_pub"]).unwrap();

    // 1) Coalesced Notice drained BufReader -> must re-arm 60ms poll timeout (NOT stall 10s)!
    let mut out = Vec::new();
    let t0 = Instant::now();
    let got1 = client.read_copy_data_into(Duration::from_millis(60), &mut out).unwrap();
    let elapsed1 = t0.elapsed();
    assert!(!got1, "idle socket after buffered Notice must return Ok(false)");
    assert!(!client.is_closed(), "timeout must not poison replication client");
    assert!(
        elapsed1 < Duration::from_secs(2),
        "buffered Notice leaked 10s io_timeout! elapsed={elapsed1:?}"
    );

    // 2) Split-packet Notice restored 10s io_timeout mid-frame -> next loop iteration MUST re-arm 60ms!
    release.store(true, Ordering::Release);
    let t1 = Instant::now();
    let got2 = client.read_copy_data_into(Duration::from_millis(60), &mut out).unwrap();
    let elapsed2 = t1.elapsed();
    assert!(!got2, "idle socket after split Notice must return Ok(false)");
    assert!(!client.is_closed());
    assert!(
        elapsed2 < Duration::from_secs(2),
        "split Notice leaked 10s io_timeout! elapsed={elapsed2:?}"
    );

    let _ = client.close();
    srv.join().unwrap();
}
