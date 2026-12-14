#![cfg(feature = "flight")]
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, RecordBatch, StringViewArray, UInt64Array};
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use deltaring_gateway::flight_mesh::{
    encode_flight_sql_query_descriptor, deltaring_batch_to_flight_data, serve_flight_mesh,
    serve_flight_mesh_with_shutdown, FlightNodeLimits, FlightShuffleClient,
    FugueMigrateActionRequest, FugueMigrateActionResponse, HotswapPipelineActionRequest,
    PipelineActionResponse, DeltaFlightNode, ACTION_FUGUE_MIGRATE_VNODE, ACTION_HOTSWAP_PIPELINE,
};
use deltaring_gateway::pgwire_srv::server::{serve_pg_wire_with_shutdown, PgServerLimits};
use deltaring_gateway::pgwire_srv::{
    decode_frontend_message, encode_row_description, CatalogError, CatalogLimits,
    ControlPlaneCatalog, PgFrontendMessage, PgWireError, PgWireSession, MAX_NAMED_PORTALS,
    MAX_NAMED_STATEMENTS, PG_PROTOCOL_V3, PG_SERVER_VERSION, PG_SSL_REQUEST_CODE,
};
use deltaring_core::{frame_flags, EpochIronLedger, FrameEnvelope, FrameKind, DeltaBatch};
use deltaring_ring::{
    export_batches_to_alp_parquet, BackpressureMetrics, CausalVwapCartridge,
    DeterministicRingRuntime, FugueMigrationCoordinator, OperatorCartridge, VNodePartitionRouter,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn spawn_test_pg_server(
    catalog: ControlPlaneCatalog,
) -> (std::net::SocketAddr, tokio::sync::watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pg");
    let addr = listener.local_addr().expect("pg addr");
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = serve_pg_wire_with_shutdown(listener, catalog, PgServerLimits::default(), rx).await;
    });
    (addr, tx)
}

async fn spawn_test_flight_server(node: DeltaFlightNode) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind flight");
    let addr = listener.local_addr().expect("flight addr");
    tokio::spawn(async move {
        let _ = serve_flight_mesh(listener, node).await;
    });
    addr
}

fn pg_frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn pg_startup_packet() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
    body.extend_from_slice(b"user\0deltaring\0database\0deltaring\0\0");
    let mut pkt = Vec::with_capacity(4 + body.len());
    pkt.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    pkt.extend_from_slice(&body);
    pkt
}

fn pg_query_msg(sql: &str) -> Vec<u8> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    pg_frame(b'Q', &body)
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.expect("read pg hdr");
        let tag = hdr[0];
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.expect("read pg body");
        msgs.push((tag, body));
        if tag == b'Z' { break; }
    }
    msgs
}

fn parse_data_row(body: &[u8]) -> Vec<Option<String>> {
    let ncols = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut off = 2;
    let mut out = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let len = i32::from_be_bytes([body[off], body[off + 1], body[off + 2], body[off + 3]]);
        off += 4;
        if len < 0 {
            out.push(None);
        } else {
            let s = String::from_utf8(body[off..off + len as usize].to_vec()).expect("utf8 cell");
            off += len as usize;
            out.push(Some(s));
        }
    }
    out
}

async fn flight_sql_query(
    client: &mut FlightServiceClient<tonic::transport::Channel>,
    sql: &str,
) -> Vec<RecordBatch> {
    let desc = encode_flight_sql_query_descriptor(sql).expect("descriptor");
    let info = client.get_flight_info(desc).await.expect("get_flight_info").into_inner();
    let ticket = info.endpoint[0].ticket.clone().expect("ticket");
    let stream = client.do_get(ticket).await.expect("do_get").into_inner();
    let rb_stream = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|s| arrow_flight::error::FlightError::Tonic(Box::new(s))),
    );
    rb_stream.try_collect().await.expect("collect batches")
}

#[tokio::test]
async fn pgwire_v3_and_flight_sql_share_single_control_plane_catalog() {
    let catalog = ControlPlaneCatalog::new();
    let sample_ledger = EpochIronLedger {
        epoch_id: 7,
        source_rows: 1024,
        synthesized_rows: 0,
        sink_committed_rows: 1020,
        filtered_rows: 3,
        aux_dlq_rows: 1,
        numeric_checksum: 987_654_321_000,
    };
    catalog.record_iron_ledger(1, "orders_vwap", sample_ledger);
    catalog.record_backpressure(0, 1, BackpressureMetrics::default());

    let (pg_addr, _pg_shutdown) = spawn_test_pg_server(catalog.clone()).await;
    let flight_addr = spawn_test_flight_server(DeltaFlightNode::new(0, catalog.clone())).await;

    // 1. Live TCP PG Wire v3 handshake + Simple Query + Extended Query
    let mut tcp = TcpStream::connect(pg_addr).await.expect("connect pg");
    let mut ssl_req = Vec::with_capacity(8);
    ssl_req.extend_from_slice(&8i32.to_be_bytes());
    ssl_req.extend_from_slice(&PG_SSL_REQUEST_CODE.to_be_bytes());
    tcp.write_all(&ssl_req).await.expect("write ssl");
    let mut ssl_resp = [0u8; 1];
    tcp.read_exact(&mut ssl_resp).await.expect("read ssl resp");
    assert_eq!(ssl_resp[0], b'N');

    tcp.write_all(&pg_startup_packet()).await.expect("write startup");
    let startup_msgs = read_until_ready(&mut tcp).await;
    assert_eq!(startup_msgs[0].0, b'R');
    assert!(startup_msgs.iter().any(|(t, b)| *t == b'S' && b.windows(PG_SERVER_VERSION.len()).any(|w| w == PG_SERVER_VERSION.as_bytes())));

    // Create two pipelines via PG Wire
    tcp.write_all(&pg_query_msg("CREATE PIPELINE orders_vwap AS SELECT symbol, vwap FROM orders")).await.unwrap();
    let c1 = read_until_ready(&mut tcp).await;
    assert!(c1.iter().any(|(t, b)| *t == b'C' && b.starts_with(b"CREATE PIPELINE")));

    tcp.write_all(&pg_query_msg("CREATE PIPELINE trades_agg AS SELECT symbol, sum(vol) FROM trades")).await.unwrap();
    let _ = read_until_ready(&mut tcp).await;

    // SHOW PIPELINES via PG Wire
    tcp.write_all(&pg_query_msg("SHOW PIPELINES")).await.unwrap();
    let show = read_until_ready(&mut tcp).await;
    let pg_rows: Vec<Vec<Option<String>>> = show.iter().filter(|(t, _)| *t == b'D').map(|(_, b)| parse_data_row(b)).collect();
    assert_eq!(pg_rows.len(), 2);
    assert_eq!(pg_rows[0][1].as_deref(), Some("orders_vwap"));
    assert_eq!(pg_rows[1][1].as_deref(), Some("trades_agg"));

    // SELECT * FROM deltaring_sys.iron_ledgers via PG Wire
    tcp.write_all(&pg_query_msg("SELECT * FROM deltaring_sys.iron_ledgers")).await.unwrap();
    let ledg = read_until_ready(&mut tcp).await;
    let ledg_rows: Vec<_> = ledg.iter().filter(|(t, _)| *t == b'D').map(|(_, b)| parse_data_row(b)).collect();
    assert_eq!(ledg_rows.len(), 1);
    assert_eq!(ledg_rows[0][2].as_deref(), Some("7"));
    assert_eq!(ledg_rows[0][8].as_deref(), Some("987654321000"));

    // Extended Query: Parse + Bind + Describe + Execute(max_rows=1 -> PortalSuspended) + Execute + Close + Sync
    let mut parse_body = Vec::new();
    parse_body.extend_from_slice(b"s1\0SHOW PIPELINES\0");
    parse_body.extend_from_slice(&0i16.to_be_bytes());
    let mut bind_body = Vec::new();
    bind_body.extend_from_slice(b"p1\0s1\0");
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    bind_body.extend_from_slice(&0i16.to_be_bytes());
    let mut exec1_body = b"p1\0".to_vec();
    exec1_body.extend_from_slice(&1i32.to_be_bytes());
    let mut exec2_body = b"p1\0".to_vec();
    exec2_body.extend_from_slice(&10i32.to_be_bytes());
    let mut ext = Vec::new();
    ext.extend_from_slice(&pg_frame(b'P', &parse_body));
    ext.extend_from_slice(&pg_frame(b'B', &bind_body));
    ext.extend_from_slice(&pg_frame(b'D', b"Pp1\0"));
    ext.extend_from_slice(&pg_frame(b'E', &exec1_body));
    ext.extend_from_slice(&pg_frame(b'E', &exec2_body));
    ext.extend_from_slice(&pg_frame(b'C', b"Pp1\0"));
    ext.extend_from_slice(&pg_frame(b'S', &[]));
    tcp.write_all(&ext).await.unwrap();
    let ext_resp = read_until_ready(&mut tcp).await;
    assert!(ext_resp.iter().any(|(t, _)| *t == b's'), "expected PortalSuspended");
    assert!(ext_resp.iter().any(|(t, _)| *t == b'3'), "expected CloseComplete");
    assert_eq!(ext_resp.iter().filter(|(t, _)| *t == b'D').count(), 2);

    // Extended Query error recovery: bad Parse + ignored Bind + Sync
    let mut bad_parse = b"bad\0SELECT * FROM nope\0".to_vec();
    bad_parse.extend_from_slice(&0i16.to_be_bytes());
    let mut err_seq = pg_frame(b'P', &bad_parse);
    err_seq.extend_from_slice(&pg_frame(b'B', &bind_body));
    err_seq.extend_from_slice(&pg_frame(b'S', &[]));
    tcp.write_all(&err_seq).await.unwrap();
    let err_resp = read_until_ready(&mut tcp).await;
    assert_eq!(err_resp.iter().filter(|(t, _)| *t == b'E').count(), 1);
    assert_eq!(err_resp.iter().filter(|(t, _)| *t == b'2').count(), 0);

    // Coalesced Startup + Query in a single write on a fresh TCP connection
    let mut tcp2 = TcpStream::connect(pg_addr).await.expect("connect pg2");
    let mut coalesced = pg_startup_packet();
    coalesced.extend_from_slice(&pg_query_msg("SELECT 1"));
    coalesced.extend_from_slice(&pg_frame(b'X', &[]));
    tcp2.write_all(&coalesced).await.unwrap();
    let _ = read_until_ready(&mut tcp2).await;
    let q1 = read_until_ready(&mut tcp2).await;
    let q1_rows: Vec<_> = q1.iter().filter(|(t, _)| *t == b'D').map(|(_, b)| parse_data_row(b)).collect();
    assert_eq!(q1_rows, vec![vec![Some("1".to_owned())]]);

    // 2. Verify exact same rows via real Arrow FlightServiceClient (get_flight_info + do_get)
    let flight_ch = tonic::transport::Channel::from_shared(format!("http://{flight_addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect flight");
    let mut flight_cli = FlightServiceClient::new(flight_ch);
    let fl_pipes = flight_sql_query(&mut flight_cli, "SHOW PIPELINES").await;
    assert_eq!(fl_pipes.len(), 1);
    let names = fl_pipes[0].column_by_name("name").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(names.len(), 2);
    assert_eq!(names.value(0), "orders_vwap");
    assert_eq!(names.value(1), "trades_agg");

    let fl_ledg = flight_sql_query(&mut flight_cli, "SELECT * FROM deltaring_sys.iron_ledgers").await;
    let epochs = fl_ledg[0].column_by_name("epoch_id").unwrap().as_any().downcast_ref::<UInt64Array>().unwrap();
    assert_eq!(epochs.value(0), 7);

    // 3. Bidirectional do_action("hotswap_pipeline") visible immediately via PG Wire
    let body = serde_json::to_vec(&HotswapPipelineActionRequest { name: "orders_vwap".into() }).unwrap();
    let mut act_stream = flight_cli
        .do_action(arrow_flight::Action { r#type: ACTION_HOTSWAP_PIPELINE.into(), body: body.into() })
        .await
        .expect("hotswap action")
        .into_inner();
    let act_res = act_stream.try_next().await.unwrap().expect("action result");
    let parsed: PipelineActionResponse = serde_json::from_slice(&act_res.body).unwrap();
    assert_eq!(parsed.pipeline.wasm_generation, 2);

    tcp.write_all(&pg_query_msg("SHOW PIPELINES")).await.unwrap();
    let show2 = read_until_ready(&mut tcp).await;
    let pg_rows2: Vec<_> = show2.iter().filter(|(t, _)| *t == b'D').map(|(_, b)| parse_data_row(b)).collect();
    assert_eq!(pg_rows2[0][7].as_deref(), Some("2"));
    tcp.write_all(&pg_frame(b'X', &[])).await.unwrap();
}

fn canonical_sorted_parquet(batches: &[RecordBatch]) -> Vec<u8> {
    let mut tuples: Vec<(String, i64, i64, i64)> = Vec::new();
    for b in batches {
        let syms = b.column_by_name("symbol").unwrap().as_any().downcast_ref::<StringViewArray>().unwrap();
        let prices = b.column_by_name("price").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let vols = b.column_by_name("volume").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        let vwaps = b.column_by_name("vwap_factor").unwrap().as_any().downcast_ref::<Float64Array>().unwrap();
        for r in 0..b.num_rows() {
            tuples.push((
                syms.value(r).to_owned(),
                prices.value(r).to_bits() as i64,
                vols.value(r).to_bits() as i64,
                vwaps.value(r).to_bits() as i64,
            ));
        }
    }
    tuples.sort();
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
        Field::new("vwap_factor", DataType::Float64, false),
    ]));
    let sorted = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringViewArray::from_iter_values(tuples.iter().map(|t| t.0.as_str()))),
            Arc::new(Float64Array::from_iter_values(tuples.iter().map(|t| f64::from_bits(t.1 as u64)))),
            Arc::new(Float64Array::from_iter_values(tuples.iter().map(|t| f64::from_bits(t.2 as u64)))),
            Arc::new(Float64Array::from_iter_values(tuples.iter().map(|t| f64::from_bits(t.3 as u64)))),
        ],
    )
    .expect("sorted batch");
    export_batches_to_alp_parquet(&[sorted]).expect("alp parquet")
}

#[tokio::test]
async fn two_node_distributed_flight_shuffle_with_live_fugue_vnode_migration_is_bit_exact() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("symbol", DataType::Utf8View, false),
        Field::new("price", DataType::Float64, false),
        Field::new("volume", DataType::Float64, false),
    ]));

    // Build 2,048 deterministic rows across 4 VNodes (32 frames x 64 rows; 1 unique symbol per VNode)
    let vnode_syms = ["BTC", "ETH", "SOL", "AVAX"];
    let mut frames = Vec::with_capacity(32);
    for idx in 0..32usize {
        let vnode_id = (idx % 4) as u16;
        let sym = vnode_syms[vnode_id as usize];
        let syms = vec![sym; 64];
        let prices: Vec<f64> = (0..64).map(|r| 100.0 + (idx * 64 + r) as f64 * 0.25).collect();
        let vols: Vec<f64> = (0..64).map(|r| 1.0 + ((idx + r) % 7) as f64).collect();
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(syms)),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(vols)),
            ],
        )
        .unwrap();
        let env = FrameEnvelope::new_data(42, 1, vnode_id, 1, ((idx + 1) * 100) as i64, 1, 64);
        frames.push(DeltaBatch::try_new(env, rb, None, None).unwrap());
    }
    let mut epoch_env = FrameEnvelope::new_control(FrameKind::EpochBarrier, 42, 1, 0, 1, 10_000, 1);
    epoch_env.flags = frame_flags::BROADCAST_VNODE;
    let epoch_barrier = DeltaBatch::new_control(epoch_env, Arc::clone(&schema));

    // 1. Single-node reference run
    let ops_ref: Vec<Box<dyn OperatorCartridge>> = vec![Box::new(CausalVwapCartridge::new())];
    let mut rt_ref = DeterministicRingRuntime::new(None, ops_ref, Some("vwap_factor".into()));
    for f in &frames { rt_ref.step_frame(f.clone()).unwrap(); }
    rt_ref.step_frame(epoch_barrier.clone()).unwrap();
    let ref_ledger = rt_ref.sealed_ledgers()[0];
    ref_ledger.verify().unwrap();
    let ref_parquet = canonical_sorted_parquet(rt_ref.committed_batches());

    // 2. Two live gRPC DeltaFlightNodes
    let cat0 = ControlPlaneCatalog::new();
    let cat1 = ControlPlaneCatalog::new();
    let node0 = DeltaFlightNode::new(0, cat0);
    let node1 = DeltaFlightNode::new(1, cat1);
    let addr0 = spawn_test_flight_server(node0.clone()).await;
    let addr1 = spawn_test_flight_server(node1.clone()).await;

    let mut endpoints = BTreeMap::new();
    endpoints.insert(0, format!("http://{addr0}"));
    endpoints.insert(1, format!("http://{addr1}"));
    let mut shuffle_cli = FlightShuffleClient::connect(endpoints).await.expect("connect mesh");
    let mut router = VNodePartitionRouter::uniform(2).unwrap();

    let mut rt0 = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], Some("vwap_factor".into()));
    let mut rt1 = DeterministicRingRuntime::new(None, vec![Box::new(CausalVwapCartridge::new())], Some("vwap_factor".into()));

    let drain_and_step = |node: &DeltaFlightNode, rt: &mut DeterministicRingRuntime| {
        for f in node.drain_inbox() {
            rt.step_frame(f).unwrap();
        }
    };

    // Phase A: first 16 frames (1,024 rows)
    for f in &frames[..16] {
        let targets = shuffle_cli.shuffle_batch(&router, f).await.unwrap();
        assert_eq!(targets, vec![router.node_of(f.envelope.vnode_id)]);
    }
    drain_and_step(&node0, &mut rt0);
    drain_and_step(&node1, &mut rt1);

    // Live mid-stream Fugue migration of vnode 0 from Node 0 -> Node 1
    let mig_req = serde_json::to_vec(&FugueMigrateActionRequest {
        vnode_id: 0, source_node: 0, target_node: 1, route_epoch: 1,
    }).unwrap();
    for nid in [0u16, 1u16] {
        let res = shuffle_cli.do_action(nid, ACTION_FUGUE_MIGRATE_VNODE, mig_req.clone()).await.unwrap();
        let parsed: FugueMigrateActionResponse = serde_json::from_slice(&res[0]).unwrap();
        assert!(parsed.accepted);
    }
    let pkg = FugueMigrationCoordinator::begin_precopy(&mut rt0, 0, 1, 1).unwrap();

    // Phase B: frames 16..24 (in-flight pre-copy tail frames for vnode 0 still route to Node 0)
    for f in &frames[16..24] {
        shuffle_cli.shuffle_batch(&router, f).await.unwrap();
    }
    drain_and_step(&node0, &mut rt0);
    drain_and_step(&node1, &mut rt1);

    // Deliver FrameKind::VNodeMigration barrier over gRPC do_put to Node 0
    let mig_barrier = DeltaBatch::new_control(
        FrameEnvelope::new_control(FrameKind::VNodeMigration, 42, 1, 0, 1, 2_500, 1),
        Arc::clone(&schema),
    );
    shuffle_cli.send_batch_to_node(0, &mig_barrier).await.unwrap();
    let mut n0_inbox = node0.drain_inbox();
    assert_eq!(n0_inbox.len(), 1);
    let recv_barrier = n0_inbox.pop().unwrap();
    assert_eq!(recv_barrier.envelope.kind, FrameKind::VNodeMigration);

    let delta = FugueMigrationCoordinator::cutover_on_barrier(&mut rt0, &mut router, 0, 1, recv_barrier).unwrap();
    FugueMigrationCoordinator::install_and_catchup(&mut rt1, &pkg, &delta).unwrap();
    assert_eq!(router.node_of(0), 1);

    // Phase C: frames 24..32 (vnode 0 now automatically routes to Node 1 over gRPC!)
    for f in &frames[24..] {
        let targets = shuffle_cli.shuffle_batch(&router, f).await.unwrap();
        if f.envelope.vnode_id == 0 {
            assert_eq!(targets, vec![1]);
        }
    }
    drain_and_step(&node0, &mut rt0);
    drain_and_step(&node1, &mut rt1);

    // Broadcast EpochBarrier to both nodes over gRPC
    let bcast_targets = shuffle_cli.shuffle_batch(&router, &epoch_barrier).await.unwrap();
    assert_eq!(bcast_targets, vec![0, 1]);
    drain_and_step(&node0, &mut rt0);
    drain_and_step(&node1, &mut rt1);

    // Verify 100% Iron Ledger conservation & exact sum equality vs single-node reference
    let l0 = rt0.sealed_ledgers()[0];
    let l1 = rt1.sealed_ledgers()[0];
    l0.verify().unwrap();
    l1.verify().unwrap();
    assert_eq!(l0.source_rows + l1.source_rows, ref_ledger.source_rows);
    assert_eq!(l0.sink_committed_rows + l1.sink_committed_rows, ref_ledger.sink_committed_rows);
    assert_eq!(l0.aux_dlq_rows + l1.aux_dlq_rows, ref_ledger.aux_dlq_rows);
    assert_eq!(l0.numeric_checksum + l1.numeric_checksum, ref_ledger.numeric_checksum);
    assert!(rt0.state_shards.shard(0).is_none());
    assert!(rt1.state_shards.shard(0).is_some());

    // Verify 100% byte-for-byte identical canonical Parquet output vs single-node reference
    let mut combined = Vec::new();
    combined.extend_from_slice(rt0.committed_batches());
    combined.extend_from_slice(rt1.committed_batches());
    let dist_parquet = canonical_sorted_parquet(&combined);
    assert_eq!(dist_parquet, ref_parquet, "2-node Flight Shuffle + live Fugue migration must be 100% bit-exact");
}

fn sample_vnode_batch(vnode_id: u16, rows: usize) -> DeltaBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("sym", DataType::Utf8View, false),
    ]));
    let ids: Vec<u64> = (0..rows as u64).collect();
    let syms = vec!["BTC"; rows];
    let rb = RecordBatch::try_new(
        schema,
        vec![Arc::new(UInt64Array::from(ids)), Arc::new(StringViewArray::from(syms))],
    )
    .unwrap();
    let env = FrameEnvelope::new_data(1, 1, vnode_id, 1, 1_000, 1, rows as u32);
    DeltaBatch::try_new(env, rb, None, None).unwrap()
}

#[tokio::test]
async fn bounded_flight_node_enforces_quotas_and_single_copy_drains() {
    let batch = sample_vnode_batch(3, 64);
    let wire_frames = deltaring_batch_to_flight_data(&batch, None).unwrap();
    let wire_bytes: usize = wire_frames
        .iter()
        .map(|f| f.data_header.len() + f.data_body.len() + f.app_metadata.len())
        .sum();

    // 1. Oversized do_put stream rejected with ResourceExhausted
    let tight_put_node = DeltaFlightNode::with_limits(
        0,
        ControlPlaneCatalog::new(),
        FlightNodeLimits {
            max_do_put_bytes: wire_bytes.saturating_sub(1),
            ..FlightNodeLimits::default()
        },
    );
    let addr_tight = spawn_test_flight_server(tight_put_node).await;
    let ch = tonic::transport::Channel::from_shared(format!("http://{addr_tight}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut cli = FlightServiceClient::new(ch);
    let err = cli
        .do_put(futures::stream::iter(wire_frames.clone()))
        .await
        .expect_err("oversized do_put must fail");
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // 2. Buffer quota overflow + single-copy drain_inbox & do_get("deltaring:vnode:<vid>") + shutdown
    let (tx_shutdown, rx_shutdown) = tokio::sync::oneshot::channel::<()>();
    let node = DeltaFlightNode::with_limits(
        1,
        ControlPlaneCatalog::new(),
        FlightNodeLimits {
            max_do_put_bytes: 1024 * 1024,
            max_buffered_bytes: 1024 * 1024,
            max_buffered_batches: 2,
            max_migration_requests: 1,
        },
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_node = node.clone();
    let srv = tokio::spawn(async move {
        serve_flight_mesh_with_shutdown(listener, srv_node, async move {
            let _ = rx_shutdown.await;
        })
        .await
    });

    let ch = tonic::transport::Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut cli = FlightServiceClient::new(ch);

    let b_v3 = sample_vnode_batch(3, 16);
    let b_v7 = sample_vnode_batch(7, 16);
    cli.do_put(futures::stream::iter(deltaring_batch_to_flight_data(&b_v3, None).unwrap()))
        .await
        .unwrap();
    cli.do_put(futures::stream::iter(deltaring_batch_to_flight_data(&b_v7, None).unwrap()))
        .await
        .unwrap();
    assert_eq!(node.buffered_batches(), 2);
    assert!(node.buffered_bytes() > 0);

    // 3rd batch overflows max_buffered_batches = 2
    let overflow = cli
        .do_put(futures::stream::iter(deltaring_batch_to_flight_data(&b_v3, None).unwrap()))
        .await
        .expect_err("buffer quota overflow must fail");
    assert_eq!(overflow.code(), tonic::Code::ResourceExhausted);

    // do_get("deltaring:vnode:3") drains only vnode 3
    let before_bytes = node.buffered_bytes();
    let mut got = cli
        .do_get(arrow_flight::Ticket::new("deltaring:vnode:3"))
        .await
        .unwrap()
        .into_inner();
    let mut got_frames = Vec::new();
    while let Some(fd) = got.try_next().await.unwrap() {
        got_frames.push(fd);
    }
    assert!(!got_frames.is_empty());
    assert_eq!(node.buffered_batches(), 1);
    assert!(node.buffered_bytes() < before_bytes);

    // drain_inbox() drains remaining vnode 7 and resets buffered_bytes() == 0
    let drained = node.drain_inbox();
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].envelope.vnode_id, 7);
    assert_eq!(node.buffered_batches(), 0);
    assert_eq!(node.buffered_bytes(), 0);

    // Verify do_get on a single vnode drains its bytes all the way to 0
    cli.do_put(futures::stream::iter(deltaring_batch_to_flight_data(&b_v3, None).unwrap()))
        .await
        .unwrap();
    assert!(node.buffered_bytes() > 0);
    let _ = cli.do_get(arrow_flight::Ticket::new("deltaring:vnode:3")).await.unwrap();
    assert_eq!(node.buffered_bytes(), 0);
    assert_eq!(node.buffered_batches(), 0);

    // Migration request cap enforced
    let mig_body = serde_json::to_vec(&FugueMigrateActionRequest {
        vnode_id: 3, source_node: 0, target_node: 1, route_epoch: 1,
    })
    .unwrap();
    cli.do_action(arrow_flight::Action {
        r#type: ACTION_FUGUE_MIGRATE_VNODE.into(),
        body: mig_body.clone().into(),
    })
    .await
    .unwrap();
    let mig_err = cli
        .do_action(arrow_flight::Action {
            r#type: ACTION_FUGUE_MIGRATE_VNODE.into(),
            body: mig_body.into(),
        })
        .await
        .expect_err("2nd migration request must fail");
    assert_eq!(mig_err.code(), tonic::Code::ResourceExhausted);
    assert_eq!(node.drain_migration_requests().len(), 1);

    let _ = tx_shutdown.send(());
    srv.await.unwrap().unwrap();
}

#[test]
fn catalog_limits_evict_ledgers_and_sql_ast_validates_comments_and_quotes() {
    let cat = ControlPlaneCatalog::with_limits(CatalogLimits {
        max_pipelines: 2,
        max_ledger_history: 2,
    });

    // FIFO ledger eviction keeps only epochs 2 and 3
    for ep in 1..=3u64 {
        cat.record_iron_ledger(
            1,
            "p1",
            EpochIronLedger {
                epoch_id: ep,
                source_rows: 10,
                synthesized_rows: 0,
                sink_committed_rows: 10,
                filtered_rows: 0,
                aux_dlq_rows: 0,
                numeric_checksum: ep as i128,
            },
        );
    }
    let ledg_batch = cat
        .execute_sql("SELECT * FROM deltaring_sys.iron_ledgers")
        .unwrap()
        .batch
        .unwrap();
    let epochs = ledg_batch
        .column_by_name("epoch_id")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(epochs.values(), &[2u64, 3u64]);

    // Reject garbage body & unclosed comment/quote
    let err = cat
        .execute_sql("CREATE PIPELINE bad AS GARBAGE @@@")
        .expect_err("invalid body must be rejected");
    assert!(matches!(err, CatalogError::InvalidStatement(_)));
    assert!(cat.execute_sql("/* unclosed comment SELECT 1").is_err());

    // Accept line/block comments + quoted pipeline name + JSON/SELECT bodies
    cat.execute_sql("-- leading comment\nCREATE PIPELINE \"my-pipe\" /* mid */ AS SELECT 1")
        .unwrap();
    cat.execute_sql("CREATE PIPELINE json_pipe AS {\"op\":\"vwap\"}")
        .unwrap();
    assert_eq!(cat.list_pipelines().len(), 2);
    assert_eq!(cat.list_pipelines()[0].name, "my-pipe");

    // 3rd pipeline hits max_pipelines = 2 (SQLSTATE 54000)
    let lim_err = cat
        .execute_sql("CREATE PIPELINE third AS SELECT 1")
        .expect_err("max_pipelines must be enforced");
    assert_eq!(lim_err.sqlstate(), "54000");

    // Probe queries
    let cs = cat.execute_sql("SELECT current_schema()").unwrap().batch.unwrap();
    let cs_col = cs.column(0).as_any().downcast_ref::<StringViewArray>().unwrap();
    assert_eq!(cs_col.value(0), "public");
    assert!(cat.execute_sql("SHOW ALL").unwrap().batch.unwrap().num_rows() >= 3);
    assert_eq!(cat.execute_sql("SHOW server_version").unwrap().command_tag, "SHOW");
    assert_eq!(cat.execute_sql("SHOW transaction_isolation").unwrap().command_tag, "SHOW");
}

#[test]
fn pgwire_session_caps_named_objects_and_maps_uint64_to_numeric_oid() {
    let cat = ControlPlaneCatalog::new();
    let mut sess = PgWireSession::new();
    let mut out = Vec::new();

    // Unnamed "" statement/portal overwrites are unlimited
    for _ in 0..(MAX_NAMED_STATEMENTS + 10) {
        out.clear();
        sess.handle_message(
            PgFrontendMessage::Parse {
                statement: String::new(),
                query: "SELECT 1".into(),
                param_types: vec![],
            },
            &cat,
            &mut out,
        );
        assert_eq!(out.first().copied(), Some(b'1'));
        out.clear();
        sess.handle_message(
            PgFrontendMessage::Bind {
                portal: String::new(),
                statement: String::new(),
                params: vec![],
            },
            &cat,
            &mut out,
        );
        assert_eq!(out.first().copied(), Some(b'2'));
    }

    // Named statements capped at MAX_NAMED_STATEMENTS (256)
    for i in 0..MAX_NAMED_STATEMENTS {
        out.clear();
        sess.handle_message(
            PgFrontendMessage::Parse {
                statement: format!("s_{i}"),
                query: "SELECT 1".into(),
                param_types: vec![],
            },
            &cat,
            &mut out,
        );
        assert_eq!(out.first().copied(), Some(b'1'));
    }
    out.clear();
    sess.handle_message(
        PgFrontendMessage::Parse {
            statement: "s_overflow".into(),
            query: "SELECT 1".into(),
            param_types: vec![],
        },
        &cat,
        &mut out,
    );
    assert_eq!(out.first().copied(), Some(b'E'));
    assert!(out.windows(5).any(|w| w == b"54000"));
    sess.handle_message(PgFrontendMessage::Sync, &cat, &mut out);

    // Named portals capped at MAX_NAMED_PORTALS (256)
    for i in 0..MAX_NAMED_PORTALS {
        out.clear();
        sess.handle_message(
            PgFrontendMessage::Bind {
                portal: format!("p_{i}"),
                statement: "s_0".into(),
                params: vec![],
            },
            &cat,
            &mut out,
        );
        assert_eq!(out.first().copied(), Some(b'2'));
    }
    out.clear();
    sess.handle_message(
        PgFrontendMessage::Bind {
            portal: "p_overflow".into(),
            statement: "s_0".into(),
            params: vec![],
        },
        &cat,
        &mut out,
    );
    assert_eq!(out.first().copied(), Some(b'E'));
    assert!(out.windows(5).any(|w| w == b"54000"));

    // UInt64 maps to PG OID 1700 (NUMERIC) in RowDescription
    let schema = Schema::new(vec![Field::new("u64_col", DataType::UInt64, false)]);
    let mut desc_buf = Vec::new();
    encode_row_description(&schema, &mut desc_buf);
    assert_eq!(desc_buf[0], b'T');
    // Header: 1B tag + 4B len + 2B ncols + "u64_col\0" (8B) + 4B table_oid + 2B col_attr = 21B, then 4B type_oid
    let oid = i32::from_be_bytes([desc_buf[21], desc_buf[22], desc_buf[23], desc_buf[24]]);
    assert_eq!(oid, 1700);
}

#[tokio::test]
async fn flight_vnode_multi_batch_single_schema_stream_and_post_drain_not_found() {
    let catalog = ControlPlaneCatalog::new();
    let node = DeltaFlightNode::new(0, catalog);
    let addr = spawn_test_flight_server(node).await;
    let uri = format!("http://{addr}");

    let schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Utf8View, false),
        Field::new("px", DataType::Float64, false),
    ]));
    let mk_qb = |epoch_id: u64, sym: &str, px: f64| {
        let rb = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringViewArray::from(vec![sym])),
                Arc::new(Float64Array::from(vec![px])),
            ],
        )
        .expect("rb");
        let env = FrameEnvelope::new_data(1, 1, 7, epoch_id, 1000 * epoch_id as i64, 1, 1);
        DeltaBatch::try_new(env, rb, None, None).expect("qb")
    };

    let mut endpoints = BTreeMap::new();
    endpoints.insert(0, uri.clone());
    let mut shuffle = FlightShuffleClient::connect(endpoints).await.expect("connect");
    assert_eq!(shuffle.send_batch_to_node(0, &mk_qb(1, "AAPL", 190.5)).await.expect("put 1"), 1);
    assert_eq!(shuffle.send_batch_to_node(0, &mk_qb(2, "NVDA", 910.25)).await.expect("put 2"), 1);

    let channel = tonic::transport::Channel::from_shared(uri).expect("uri").connect().await.expect("flight channel");
    let mut client = FlightServiceClient::new(channel);
    let desc = arrow_flight::FlightDescriptor::new_cmd(b"deltaring:vnode:7".to_vec());
    let info = client.get_flight_info(desc.clone()).await.expect("get_flight_info").into_inner();
    let ticket = info.endpoint[0].ticket.clone().expect("ticket");

    let stream = client.do_get(ticket.clone()).await.expect("do_get").into_inner();
    let rb_stream = FlightRecordBatchStream::new_from_flight_data(
        stream.map_err(|s| arrow_flight::error::FlightError::Tonic(Box::new(s))),
    );
    let batches: Vec<RecordBatch> = rb_stream.try_collect().await.expect("collect multi-batch");
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].num_rows(), 1);
    assert_eq!(batches[1].num_rows(), 1);

    // Post-drain get_flight_info & do_get must both return NotFound (no stale vnode_schemas)
    let err_info = client.get_flight_info(desc).await.expect_err("post-drain get_flight_info");
    assert_eq!(err_info.code(), tonic::Code::NotFound);
    let err_get = client.do_get(ticket).await.expect_err("post-drain do_get");
    assert_eq!(err_get.code(), tonic::Code::NotFound);
}

#[test]
fn pgwire_json_escapes_multi_stmt_rejection_portal_idempotency_and_tail_bytes() {
    let cat = ControlPlaneCatalog::new();

    // JSON pipeline spec with escaped quotes, backslashes, and interior semicolons
    cat.execute_sql(r#"CREATE PIPELINE json_esc AS {"expr": "a \"quoted\"; value", "path": "C:\\tmp"}"#)
        .expect("valid JSON with escapes");
    assert_eq!(cat.list_pipelines().len(), 1);

    // Invalid JSON rejected
    let bad_json = cat.execute_sql("CREATE PIPELINE bad_json AS {not_json}").expect_err("bad json");
    assert!(matches!(bad_json, CatalogError::InvalidStatement(_)));

    // Unquoted interior semicolon rejected
    let multi = cat.execute_sql("SELECT 1; SELECT 2").expect_err("multi-stmt");
    assert!(multi.to_string().contains("multi-statement queries are not supported"));
    let double_semi = cat.execute_sql("SELECT 1;;").expect_err("double-semi");
    assert!(double_semi.to_string().contains("multi-statement queries are not supported"));

    // Completed portal re-Execute is idempotent without re-running DDL; Sync clears portals
    let mut sess = PgWireSession::new();
    let mut out = Vec::new();
    sess.handle_message(
        PgFrontendMessage::Parse {
            statement: "ddl_s".into(),
            query: "CREATE PIPELINE once_pipe AS SELECT 1".into(),
            param_types: vec![],
        },
        &cat,
        &mut out,
    );
    sess.handle_message(
        PgFrontendMessage::Bind { portal: "ddl_p".into(), statement: "ddl_s".into(), params: vec![] },
        &cat,
        &mut out,
    );
    out.clear();
    sess.handle_message(PgFrontendMessage::Execute { portal: "ddl_p".into(), max_rows: 0 }, &cat, &mut out);
    assert_eq!(out.first().copied(), Some(b'C'));
    // Second Execute on completed portal must NOT fail with AlreadyExists
    out.clear();
    sess.handle_message(PgFrontendMessage::Execute { portal: "ddl_p".into(), max_rows: 0 }, &cat, &mut out);
    assert_eq!(out.first().copied(), Some(b'C'));
    assert_eq!(cat.list_pipelines().len(), 2);

    // Sync clears portals
    out.clear();
    sess.handle_message(PgFrontendMessage::Sync, &cat, &mut out);
    out.clear();
    sess.handle_message(PgFrontendMessage::Execute { portal: "ddl_p".into(), max_rows: 0 }, &cat, &mut out);
    assert_eq!(out.first().copied(), Some(b'E'));
    assert!(out.windows(5).any(|w| w == b"34000"));

    // Frame trailing bytes rejected in decode_frontend_message & decode_bind
    let bad_sync = pg_frame(b'S', &[0xFF]);
    assert!(matches!(decode_frontend_message(&bad_sync), Err(PgWireError::MalformedPayload(_))));
    let mut bad_bind = Vec::new();
    bad_bind.extend_from_slice(b"p\0s\0");
    bad_bind.extend_from_slice(&0i16.to_be_bytes());
    bad_bind.extend_from_slice(&0i16.to_be_bytes());
    bad_bind.extend_from_slice(&0i16.to_be_bytes());
    bad_bind.push(0xAA); // trailing byte
    let bad_bind_frame = pg_frame(b'B', &bad_bind);
    assert!(matches!(decode_frontend_message(&bad_bind_frame), Err(PgWireError::MalformedPayload(_))));
}

#[tokio::test]
async fn pgwire_server_enforces_max_connections_53300_and_graceful_shutdown() {
    let cat = ControlPlaneCatalog::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (tx, rx) = tokio::sync::watch::channel(false);
    let limits = PgServerLimits {
        max_connections: 1,
        idle_timeout: std::time::Duration::from_secs(5),
        write_timeout: std::time::Duration::from_secs(2),
    };
    let srv = tokio::spawn(async move { serve_pg_wire_with_shutdown(listener, cat, limits, rx).await });

    let mut c1 = TcpStream::connect(addr).await.expect("c1");
    c1.write_all(&pg_startup_packet()).await.expect("startup c1");
    let _ = read_until_ready(&mut c1).await;

    // Second concurrent connection must receive SQLSTATE 53300 too_many_connections
    let mut c2 = TcpStream::connect(addr).await.expect("c2");
    let mut hdr = [0u8; 5];
    c2.read_exact(&mut hdr).await.expect("read 53300 hdr");
    assert_eq!(hdr[0], b'E');
    let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let mut body = vec![0u8; len - 4];
    c2.read_exact(&mut body).await.expect("read 53300 body");
    assert!(body.windows(5).any(|w| w == b"53300"));

    // Graceful shutdown drains idle connection cleanly
    let _ = tx.send(true);
    srv.await.expect("join").expect("serve ok");
}
