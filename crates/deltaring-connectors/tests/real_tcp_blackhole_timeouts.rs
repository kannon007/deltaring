//! Tier-1 Real Zero-Mock TCP Blackhole & Timeout Hardening Tests (`real_tcp_blackhole_timeouts`)
//! + Real Iceberg v2 Idempotent `commit_epoch` & Lazy Streaming `SyncIcebergV2Source`.
//!
//! Uses 100% REAL OS `std::net::TcpListener` blackhole sockets on `127.0.0.1:0` and real on-disk
//! Iceberg v2 files on `ScopedTempDir` — ZERO mocks.

#![forbid(unsafe_code)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Int64Array, RecordBatch, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{SourceMetadata, SplitEnumerator, SplitReader, TableId};
use deltaring_connectors::{
    configure_sync_tcp, IcebergCommitRequest, LocalFsBackend, MysqlClientConfig, MysqlWireClient,
    PgQueryClient, PgReplicationClient, PgReplicationClientConfig, SyncIcebergV2Committer,
    SyncIcebergV2Source, DEFAULT_TCP_KEEPALIVE_IDLE, DEFAULT_TCP_KEEPALIVE_INTERVAL,
};
use deltaring_state::ScopedTempDir;

/// Spawns a real OS TCP blackhole listener that accepts connections and holds them open forever
/// without sending bytes or RST until `stop` is signaled.
fn spawn_blackhole_listener() -> (u16, Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole");
    listener.set_nonblocking(true).expect("nonblocking");
    let port = listener.local_addr().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let handle = thread::spawn(move || {
        let mut held: Vec<TcpStream> = Vec::new();
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((stream, _)) => held.push(stream),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
        drop(held);
    });
    (port, stop, handle)
}

#[test]
fn real_blackhole_pg_query_pg_repl_and_mysql_wire_escape_within_io_timeout() {
    let (port, stop, handle) = spawn_blackhole_listener();
    let io_timeout = Duration::from_millis(250);
    let ceiling = Duration::from_millis(1_800);

    // 1. PgReplicationClient startup blackhole
    let mut pg_cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pg", "db");
    pg_cfg.connect_timeout = Duration::from_secs(2);
    pg_cfg.io_timeout = io_timeout;
    let t0 = Instant::now();
    let err = PgReplicationClient::connect(&pg_cfg).err().expect("PgReplicationClient must time out");
    assert!(t0.elapsed() < ceiling, "PgReplicationClient hung {:?}: {err}", t0.elapsed());

    // 2. PgQueryClient startup blackhole
    let t1 = Instant::now();
    let err = PgQueryClient::connect(&pg_cfg).err().expect("PgQueryClient must time out");
    assert!(t1.elapsed() < ceiling, "PgQueryClient hung {:?}: {err}", t1.elapsed());

    // 3. MysqlWireClient startup blackhole
    let mut my_cfg = MysqlClientConfig::new("127.0.0.1", port, "root", Some("db".into()));
    my_cfg.connect_timeout = Duration::from_secs(2);
    my_cfg.io_timeout = io_timeout;
    let t2 = Instant::now();
    let err = MysqlWireClient::connect(&my_cfg).err().expect("MysqlWireClient must time out");
    assert!(t2.elapsed() < ceiling, "MysqlWireClient hung {:?}: {err}", t2.elapsed());

    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
}

#[test]
fn real_pg_replication_midframe_blackhole_poisons_stream_and_fails_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);

    let srv = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        // Consume startup packet
        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let slen = i32::from_be_bytes(len_buf) as usize;
        let mut sbody = vec![0u8; slen - 4];
        s.read_exact(&mut sbody).unwrap();
        // AuthOk + ReadyForQuery
        let write_frame = |sock: &mut TcpStream, tag: u8, body: &[u8]| {
            let l = (body.len() + 4) as i32;
            sock.write_all(&[tag]).unwrap();
            sock.write_all(&l.to_be_bytes()).unwrap();
            sock.write_all(body).unwrap();
            sock.flush().unwrap();
        };
        write_frame(&mut s, b'R', &0i32.to_be_bytes());
        write_frame(&mut s, b'Z', b"I");

        // Consume START_REPLICATION query
        let mut hdr = [0u8; 5];
        s.read_exact(&mut hdr).unwrap();
        let qlen = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut qbody = vec![0u8; qlen - 4];
        s.read_exact(&mut qbody).unwrap();
        // CopyBothResponse ('W')
        write_frame(&mut s, b'W', &[0, 0, 0]);

        // Send ONLY the 1-byte CopyData tag 'd' and blackhole the remaining 4-byte length forever!
        s.write_all(b"d").unwrap();
        s.flush().unwrap();
        while !stop_bg.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(15));
        }
    });

    let mut cfg = PgReplicationClientConfig::new("127.0.0.1", port, "pg", "db");
    cfg.io_timeout = Duration::from_millis(250);
    let mut client = PgReplicationClient::connect(&cfg).expect("handshake succeeds");
    client.start_logical_replication("slot_a", 0, &["pub_a"]).expect("enter CopyBoth");

    let t0 = Instant::now();
    let mid_err = client
        .read_copy_data(Duration::from_millis(200))
        .expect_err("mid-frame blackhole must fail (never silently return None)");
    assert!(t0.elapsed() < Duration::from_millis(1_800), "mid-frame stall took {:?}", t0.elapsed());
    assert!(client.is_closed(), "mid-frame failure MUST poison stream: {mid_err}");

    // Any subsequent call on the poisoned client MUST immediately fail closed!
    let retry_err = client
        .read_copy_data(Duration::from_millis(200))
        .expect_err("poisoned client must fail closed");
    assert!(retry_err.to_string().contains("closed or poisoned"), "unexpected err: {retry_err}");

    stop.store(true, Ordering::Relaxed);
    srv.join().unwrap();
}

#[test]
fn real_tcp_util_and_clients_reject_zero_timeouts() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = thread::spawn(move || {
        let _ = listener.accept();
    });
    let stream = TcpStream::connect(addr).unwrap();
    assert!(
        configure_sync_tcp(
            &stream,
            Duration::ZERO,
            DEFAULT_TCP_KEEPALIVE_IDLE,
            DEFAULT_TCP_KEEPALIVE_INTERVAL,
        )
        .is_err(),
        "Duration::ZERO io_timeout must be rejected"
    );
    assert!(
        configure_sync_tcp(&stream, Duration::from_millis(200), Duration::ZERO, Duration::from_secs(5))
            .is_err(),
        "Duration::ZERO keepalive idle must be rejected"
    );
    assert!(
        configure_sync_tcp(
            &stream,
            Duration::from_millis(200),
            DEFAULT_TCP_KEEPALIVE_IDLE,
            DEFAULT_TCP_KEEPALIVE_INTERVAL,
        )
        .is_ok()
    );
    drop(stream);
    srv.join().unwrap();

    // Clients reject Duration::ZERO connect_timeout or io_timeout immediately without network stall.
    let mut pg_zero = PgReplicationClientConfig::new("127.0.0.1", addr.port(), "pg", "db");
    pg_zero.connect_timeout = Duration::ZERO;
    assert!(PgReplicationClient::connect(&pg_zero).is_err());
    assert!(PgQueryClient::connect(&pg_zero).is_err());

    let mut my_zero = MysqlClientConfig::new("127.0.0.1", addr.port(), "root", None);
    my_zero.connect_timeout = Duration::ZERO;
    assert!(MysqlWireClient::connect(&my_zero).is_err());
}

#[test]
fn real_iceberg_v2_idempotent_commit_epoch_and_lazy_streaming_split_reader() {
    let tmp = ScopedTempDir::new("real_iceberg_idemp_lazy");
    let root = tmp.path().join("tbl_orders");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("note", DataType::Utf8View, false),
    ]));
    let mk = |ids: &[i64], notes: &[&str]| {
        RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringViewArray::from(notes.to_vec())),
            ],
        )
        .unwrap()
    };

    let backend = Arc::new(LocalFsBackend::open_or_create(&root).unwrap());
    let mut committer = SyncIcebergV2Committer::open_or_create(backend, "orders", Vec::new()).unwrap();
    let b1 = mk(&[1, 2, 3], &["a", "b", "c"]);
    let r1 = committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_001_000, batches: std::slice::from_ref(&b1) })
        .unwrap();
    assert_eq!(r1.metadata_version, 1);
    assert_eq!(r1.added_records, 3);

    // Replaying exact same epoch_id=1 on commit_epoch MUST be idempotent (no duplicate v2 snapshot!).
    let r1_dup = committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 1, committed_at_ms: 1_700_000_001_500, batches: &[b1] })
        .unwrap();
    assert_eq!(r1_dup.metadata_version, 1);
    assert_eq!(r1_dup.snapshot_id, r1.snapshot_id);
    assert_eq!(r1_dup.added_records, 0);
    assert_eq!(committer.current_version(), 1);

    let b2 = mk(&[4, 5, 6, 7], &["d", "e", "f", "g"]);
    let r2 = committer
        .commit_epoch(&IcebergCommitRequest { epoch_id: 2, committed_at_ms: 1_700_000_002_000, batches: &[b2] })
        .unwrap();
    assert_eq!(r2.metadata_version, 2);

    // Stream both data files lazily with batch_size = 2 (proving incremental multi-batch streaming!).
    let tid = TableId::new("lake", "orders");
    let mut src = SyncIcebergV2Source::open(Arc::new(LocalFsBackend::open_existing(&root).unwrap()), tid.clone()).unwrap().with_batch_size(2);
    let spec = src.table_spec(&tid).unwrap();
    let (split, _) = src.next_split(&spec, None, 100).unwrap().expect("split");
    let mut batches = 0usize;
    let mut total_rows = 0usize;
    for item in src.read_split(&spec, &split).unwrap() {
        let qb = item.unwrap();
        assert!(qb.num_rows() <= 2, "lazy reader must honor batch_size=2, got {}", qb.num_rows());
        batches += 1;
        total_rows += qb.num_rows();
    }
    assert_eq!(total_rows, 7);
    assert!(batches >= 4, "expected >= 4 streamed batches across 2 files, got {batches}");
}
