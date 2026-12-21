//! Live Tier-2 Docker E2E Suite for Production Pure Safe-Rust Kafka Source & Sink (`P2.1 + P2.2`).
//!
//! Spins up ephemeral in-memory `apache/kafka:3.9.0` KRaft containers (`--rm --tmpfs ...
//! --label deltaring.ephemeral=true` + RAII `Drop` `docker rm -f -v`), proving:
//! 1. All 4 compression codecs (`None`, Xerial `Snappy`, `LZ4`, `Zstd`) over real Kafka wire RPCs
//! 2. `KafkaTransactionalSink` (`Idempotent` + `Transactional` `InitProducerId/AddPartitionsToTxn/EndTxn`)
//!    with `READ_COMMITTED` consumer filtering aborted transactions while advancing past control markers
//! 3. Dynamic partition expansion (`2 -> 4` via `CreatePartitions v0`) catching offset `0` on new partitions
//! 4. Multi-partition SIGKILL crash/resume (strict 1-batch-at-a-time cursor advancement, zero loss/dupes)
//! 5. All 5 stream format codecs (`CdcJson`, `Jsonl`, `Csv`, `ArrowIpc`, dynamic `Protobuf`) + `doctor`
//! 6. Real `SASL/PLAIN` & `SASL/SCRAM-SHA-256` authentication (zero C crypto / zero TLS / zero rdkafka)
//!
//! Run serially:
//! `cargo test -p deltaring-connectors --test real_kafka_source_sink_e2e -- --ignored --nocapture --test-threads=1`

#![forbid(unsafe_code)]

use std::collections::BTreeSet;
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int64Array, RecordBatch, StringViewArray};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType, Field, Schema};
use deltaring_connector::{
    parse_job_yaml_expanded, CdcEvent, ChangelogBatch, ColumnSpec, ConnectorError,
    KafkaSinkCommitMode, KafkaStartOffset, MultiplexedCdcStream, NamespaceFilter, OpaqueCursor,
    RowKind, SinkWriteOp, SourceMetadata, SplitEnumerator, SplitReader, StreamFormatConfig,
    TransactionalTableSink, WriteMode,
};
use deltaring_connectors::{
    auth_crypto::base64_encode, build_stream_codec, run_doctor_checks, KafkaBatchSource,
    KafkaClusterClient, KafkaClusterConfig, KafkaCompression, KafkaMultiplexedCdcStream,
    KafkaPartitionCursor, KafkaSinkRuntimeConfig, KafkaSourceRuntimeConfig, KafkaTransactionalSink,
    SaslAuthConfig,
};
use deltaring_core::{DeltaBatch, FrameEnvelope};
use prost::Message as _;
use prost_types::{
    field_descriptor_proto::{Label, Type as PbType},
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
};

const KAFKA_IMAGE: &str = "apache/kafka:3.9.0";

fn ephemeral_token(prefix: &str) -> String {
    let ns = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("{prefix}_{}_{}", std::process::id(), ns % 1_000_000_000)
}

fn reserve_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().port()
}

struct EphemeralKafka {
    container_id: String,
    host_port: u16,
}

impl EphemeralKafka {
    fn start_plaintext() -> Self {
        let host_port = reserve_port();
        let port_map = format!("127.0.0.1:{host_port}:9092");
        let adv = format!("KAFKA_ADVERTISED_LISTENERS=EXTERNAL://127.0.0.1:{host_port},INTERNAL://localhost:9094");
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/tmp/kraft-combined-logs:rw,size=256m,mode=1777",
                "-p", &port_map,
                "-e", "CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk",
                "-e", "KAFKA_NODE_ID=1",
                "-e", "KAFKA_PROCESS_ROLES=broker,controller",
                "-e", "KAFKA_LISTENERS=EXTERNAL://:9092,INTERNAL://:9094,CONTROLLER://:9093",
                "-e", &adv,
                "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e", "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
                "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT,INTERNAL:PLAINTEXT",
                "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "-e", "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
                "-e", "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
                "-e", "KAFKA_LOG_DIRS=/tmp/kraft-combined-logs",
                "-e", "KAFKA_HEAP_OPTS=-Xmx256m -Xms128m",
                KAFKA_IMAGE,
            ])
            .output()
            .expect("docker run apache/kafka");
        assert!(out.status.success(), "docker run failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let guard = Self { container_id, host_port };
        guard.wait_ready(None);
        guard
    }

    fn start_sasl(plain_user: &str, plain_pass: &str) -> Self {
        let host_port = reserve_port();
        let port_map = format!("127.0.0.1:{host_port}:9092");
        let adv = format!("KAFKA_ADVERTISED_LISTENERS=EXTERNAL://127.0.0.1:{host_port},INTERNAL://localhost:9094");
        let boot_sh = format!(
            "cat <<'EOF' > /tmp/jaas.conf\n\
KafkaServer {{\n\
  org.apache.kafka.common.security.plain.PlainLoginModule required\n\
  username=\"{plain_user}\"\n\
  password=\"{plain_pass}\"\n\
  user_{plain_user}=\"{plain_pass}\";\n\
  org.apache.kafka.common.security.scram.ScramLoginModule required;\n\
}};\n\
EOF\n\
exec /etc/kafka/docker/run"
        );
        let out = Command::new("docker")
            .args([
                "run", "-d", "--rm", "--label", "deltaring.ephemeral=true",
                "--tmpfs", "/tmp/kraft-combined-logs:rw,size=256m,mode=1777",
                "-p", &port_map,
                "-e", "CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk",
                "-e", "KAFKA_NODE_ID=1",
                "-e", "KAFKA_PROCESS_ROLES=broker,controller",
                "-e", "KAFKA_LISTENERS=EXTERNAL://:9092,INTERNAL://:9094,CONTROLLER://:9093",
                "-e", &adv,
                "-e", "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
                "-e", "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
                "-e", "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,EXTERNAL:SASL_PLAINTEXT,INTERNAL:SASL_PLAINTEXT",
                "-e", "KAFKA_SASL_ENABLED_MECHANISMS=PLAIN,SCRAM-SHA-256",
                "-e", "KAFKA_SASL_MECHANISM_INTER_BROKER_PROTOCOL=PLAIN",
                "-e", "KAFKA_OPTS=-Djava.security.auth.login.config=/tmp/jaas.conf",
                "-e", "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093",
                "-e", "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
                "-e", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
                "-e", "KAFKA_LOG_DIRS=/tmp/kraft-combined-logs",
                "-e", "KAFKA_HEAP_OPTS=-Xmx256m -Xms128m",
                "--entrypoint", "sh",
                KAFKA_IMAGE, "-c", &boot_sh,
            ])
            .output()
            .expect("docker run sasl kafka");
        assert!(out.status.success(), "docker run sasl kafka failed: {}", String::from_utf8_lossy(&out.stderr));
        let container_id = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let guard = Self { container_id, host_port };
        guard.wait_ready(Some(SaslAuthConfig {
            mechanism: deltaring_connector::KafkaSaslMechanism::Plain,
            username: plain_user.into(),
            password: plain_pass.into(),
        }));
        guard
    }

    fn broker(&self) -> String {
        format!("127.0.0.1:{}", self.host_port)
    }

    fn wait_ready(&self, sasl: Option<SaslAuthConfig>) {
        let deadline = Instant::now() + Duration::from_secs(50);
        while Instant::now() < deadline {
            let mut client = KafkaClusterClient::new(KafkaClusterConfig {
                brokers: vec![self.broker()],
                client_id: "readiness-probe".into(),
                sasl: sasl.clone(),
                connect_timeout: Duration::from_secs(2),
                io_timeout: Duration::from_secs(3),
                tls: None,
            });
            if client.refresh_metadata(None).is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(400));
        }
        let logs = Command::new("docker")
            .args(["logs", "--tail", "40", &self.container_id])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).to_string() + &String::from_utf8_lossy(&o.stderr))
            .unwrap_or_default();
        panic!("ephemeral Kafka {} not ready on port {}:\n{logs}", self.container_id, self.host_port);
    }
}

impl Drop for EphemeralKafka {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.container_id]).output();
    }
}

fn make_cluster_cfg(broker: &str, sasl: Option<SaslAuthConfig>) -> KafkaClusterConfig {
    KafkaClusterConfig {
        brokers: vec![broker.to_string()],
        client_id: "deltaring-e2e".into(),
        sasl,
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(10),
        tls: None,
    }
}

fn make_order_batch(rows: &[(i64, &str)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("symbol", DataType::Utf8View, true),
    ]));
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let syms: Vec<Option<&str>> = rows.iter().map(|(_, s)| Some(*s)).collect();
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids)), Arc::new(StringViewArray::from(syms))]).unwrap()
}

fn build_proto_fds_b64() -> String {
    let msg = DescriptorProto {
        name: Some("OrderProto".into()),
        field: vec![
            FieldDescriptorProto {
                name: Some("id".into()),
                number: Some(1),
                label: Some(Label::Optional as i32),
                r#type: Some(PbType::Int64 as i32),
                ..Default::default()
            },
            FieldDescriptorProto {
                name: Some("symbol".into()),
                number: Some(2),
                label: Some(Label::Optional as i32),
                r#type: Some(PbType::String as i32),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let fds = FileDescriptorSet {
        file: vec![FileDescriptorProto {
            name: Some("order.proto".into()),
            package: Some("demo".into()),
            syntax: Some("proto3".into()),
            message_type: vec![msg],
            ..Default::default()
        }],
    };
    base64_encode(&fds.encode_to_vec())
}

#[test]
#[ignore = "requires Docker daemon for ephemeral apache/kafka:3.9.0"]
fn kafka_codecs_compression_txns_expansion_sigkill_and_doctor_e2e() {
    let kafka = EphemeralKafka::start_plaintext();
    let broker = kafka.broker();
    let mut admin = KafkaClusterClient::new(make_cluster_cfg(&broker, None));

    // 1. Compression matrix (None / Snappy / LZ4 / Zstd) over real Kafka 3.9.0
    admin.create_topic("comp_test", 2, 1).expect("create comp_test");
    let jsonl_cfg = StreamFormatConfig::Jsonl {
        columns: vec![ColumnSpec::new("id", "i64", false), ColumnSpec::new("symbol", "utf8", true)],
    };
    let (jsonl_codec, jsonl_schema) = build_stream_codec(&jsonl_cfg).unwrap();
    for (idx, comp) in [
        KafkaCompression::None,
        KafkaCompression::Snappy,
        KafkaCompression::Lz4,
        KafkaCompression::Zstd,
    ]
    .into_iter()
    .enumerate()
    {
        let mut sink = KafkaTransactionalSink::connect(
            KafkaSinkRuntimeConfig {
                cluster: make_cluster_cfg(&broker, None),
                topic: "comp_test".into(),
                compression: comp,
                commit_mode: KafkaSinkCommitMode::Idempotent,
                transactional_id: None,
                transaction_timeout_ms: 30_000,
                key_columns: vec!["id".into()],
                pipeline_id: 1,
            },
            Arc::clone(&jsonl_codec),
        )
        .expect("connect idempotent sink");
        let ep = (idx + 1) as u64;
        sink.begin_epoch("comp_ep", ep, WriteMode::Append).unwrap();
        let base = (idx as i64) * 10 + 1;
        let rb = make_order_batch(&[(base, "BTC"), (base + 1, "ETH")]);
        assert_eq!(sink.write_op(SinkWriteOp::Append(&rb)).unwrap(), 2);
        let tok = sink.prepare_epoch("comp_ep", ep).unwrap();
        sink.commit_epoch(&tok).unwrap();
    }

    // Read all 8 records back via KafkaBatchSource (SourceMetadata + SplitEnumerator + SplitReader)
    let mut bsrc = KafkaBatchSource::connect(
        KafkaSourceRuntimeConfig {
            cluster: make_cluster_cfg(&broker, None),
            topics: vec!["comp_test".into()],
            start_offset: KafkaStartOffset::Earliest,
            read_committed: true,
            pk_columns: vec!["id".into()],
            fetch_max_bytes: 1024 * 1024,
            fetch_max_wait_ms: 200,
            metadata_refresh_interval: Duration::from_secs(5),
            pipeline_id: 1,
        },
        Arc::clone(&jsonl_codec),
        Arc::clone(&jsonl_schema),
    )
    .expect("open KafkaBatchSource");
    let tbls = bsrc.list_tables(&NamespaceFilter::default()).unwrap();
    assert_eq!(tbls.len(), 1);
    let tspec = bsrc.table_spec(&tbls[0]).unwrap();
    let mut batch_ids = BTreeSet::new();
    let mut split_cur = None;
    while let Some((split, next_c)) = bsrc.next_split(&tspec, split_cur.as_ref(), 4).unwrap() {
        split_cur = Some(next_c);
        for qb_res in bsrc.read_split(&tspec, &split).unwrap() {
            let qb = qb_res.unwrap();
            let ids = qb.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..ids.len() {
                batch_ids.insert(ids.value(r));
            }
        }
    }
    assert_eq!(batch_ids, BTreeSet::from([1, 2, 11, 12, 21, 22, 31, 32]));

    // 2. Transactional Produce (Commit + Abort + Commit) + READ_COMMITTED filtering
    admin.create_topic("txn_topic", 2, 1).expect("create txn_topic");
    let mut tx_sink = KafkaTransactionalSink::connect(
        KafkaSinkRuntimeConfig {
            cluster: make_cluster_cfg(&broker, None),
            topic: "txn_topic".into(),
            compression: KafkaCompression::Zstd,
            commit_mode: KafkaSinkCommitMode::Transactional,
            transactional_id: Some(ephemeral_token("deltaring_tx")),
            transaction_timeout_ms: 30_000,
            key_columns: vec!["id".into()],
            pipeline_id: 2,
        },
        Arc::clone(&jsonl_codec),
    )
    .expect("connect transactional sink");
    // Epoch 1: COMMITTED (101, 102)
    tx_sink.begin_epoch("tx1", 1, WriteMode::Append).unwrap();
    tx_sink.write_op(SinkWriteOp::Append(&make_order_batch(&[(101, "OK1"), (102, "OK2")]))).unwrap();
    let tok1 = tx_sink.prepare_epoch("tx1", 1).unwrap();
    tx_sink.commit_epoch(&tok1).unwrap();
    // Epoch 2: ABORTED (998, 999) — MUST be invisible to READ_COMMITTED consumer!
    tx_sink.begin_epoch("tx2", 2, WriteMode::Append).unwrap();
    tx_sink.write_op(SinkWriteOp::Append(&make_order_batch(&[(998, "ABORT1"), (999, "ABORT2")]))).unwrap();
    tx_sink.abort_by_label("tx2", None).unwrap();
    // Epoch 3: COMMITTED (103, 104)
    tx_sink.begin_epoch("tx3", 3, WriteMode::Append).unwrap();
    tx_sink.write_op(SinkWriteOp::Append(&make_order_batch(&[(103, "OK3"), (104, "OK4")]))).unwrap();
    let tok3 = tx_sink.prepare_epoch("tx3", 3).unwrap();
    tx_sink.commit_epoch(&tok3).unwrap();

    let mut cdc = KafkaMultiplexedCdcStream::connect(
        KafkaSourceRuntimeConfig {
            cluster: make_cluster_cfg(&broker, None),
            topics: vec!["txn_topic".into()],
            start_offset: KafkaStartOffset::Earliest,
            read_committed: true,
            pk_columns: vec!["id".into()],
            fetch_max_bytes: 1024 * 1024,
            fetch_max_wait_ms: 200,
            metadata_refresh_interval: Duration::from_secs(60),
            pipeline_id: 2,
        },
        Arc::clone(&jsonl_codec),
        Arc::clone(&jsonl_schema),
        None,
    )
    .expect("open KafkaMultiplexedCdcStream");

    // 3. Multi-partition SIGKILL safety: consume ONLY first Commit cursor, simulate crash, resume!
    let mut seen_before_crash = Vec::new();
    let mut first_commit_cursor: Option<OpaqueCursor> = None;
    let deadline = Instant::now() + Duration::from_secs(10);
    while first_commit_cursor.is_none() && Instant::now() < deadline {
        if let Some(ev) = cdc.next_event().unwrap() {
            match ev {
                CdcEvent::Data { batch, .. } => {
                    let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    for r in 0..ids.len() { seen_before_crash.push(ids.value(r)); }
                }
                CdcEvent::Commit { cursor, .. } => first_commit_cursor = Some(cursor),
                _ => {}
            }
        }
    }
    let crash_cursor = first_commit_cursor.expect("must observe first committed batch");
    let parsed_crash = KafkaPartitionCursor::from_opaque(&crash_cursor).unwrap();
    assert_eq!(parsed_crash.confirmed_offsets.len(), 1, "SIGKILL cursor must contain ONLY the 1 emitted partition!");
    drop(cdc); // Simulate immediate SIGKILL before remaining buffered partition batch was committed!

    // Resume from `crash_cursor` -> MUST receive remaining committed IDs with ZERO duplicates & ZERO aborted IDs!
    let mut cdc_resumed = KafkaMultiplexedCdcStream::connect(
        KafkaSourceRuntimeConfig {
            cluster: make_cluster_cfg(&broker, None),
            topics: vec!["txn_topic".into()],
            start_offset: KafkaStartOffset::Latest, // Even with Latest, unseen partitions on resume MUST start at 0!
            read_committed: true,
            pk_columns: vec!["id".into()],
            fetch_max_bytes: 1024 * 1024,
            fetch_max_wait_ms: 150,
            metadata_refresh_interval: Duration::from_secs(60),
            pipeline_id: 2,
        },
        Arc::clone(&jsonl_codec),
        Arc::clone(&jsonl_schema),
        Some(&crash_cursor),
    )
    .expect("resume KafkaMultiplexedCdcStream");

    let mut all_seen = seen_before_crash.clone();
    let deadline2 = Instant::now() + Duration::from_secs(10);
    while all_seen.len() < 4 && Instant::now() < deadline2 {
        if let Some(CdcEvent::Data { batch, .. }) = cdc_resumed.next_event().unwrap() {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..ids.len() { all_seen.push(ids.value(r)); }
        }
    }
    all_seen.sort_unstable();
    assert_eq!(all_seen, vec![101, 102, 103, 104], "READ_COMMITTED + SIGKILL resume must yield exact committed set without dupes or aborts");

    // 4. Dynamic partition expansion (2 -> 4) catching offset 0 on newly added partitions!
    admin.create_partitions("txn_topic", 4).expect("expand txn_topic to 4 partitions");
    // Wait briefly for broker metadata propagation and produce records hitting partitions 2 & 3
    thread::sleep(Duration::from_millis(500));
    let mut exp_sink = KafkaTransactionalSink::connect(
        KafkaSinkRuntimeConfig {
            cluster: make_cluster_cfg(&broker, None),
            topic: "txn_topic".into(),
            compression: KafkaCompression::None,
            commit_mode: KafkaSinkCommitMode::Idempotent,
            transactional_id: None,
            transaction_timeout_ms: 30_000,
            key_columns: vec!["id".into()],
            pipeline_id: 2,
        },
        Arc::clone(&jsonl_codec),
    )
    .unwrap();
    exp_sink.begin_epoch("exp", 1, WriteMode::Append).unwrap();
    let exp_rows: Vec<(i64, &str)> = (200..220).map(|i| (i, "EXP")).collect();
    exp_sink.write_op(SinkWriteOp::Append(&make_order_batch(&exp_rows))).unwrap();
    let etok = exp_sink.prepare_epoch("exp", 1).unwrap();
    exp_sink.commit_epoch(&etok).unwrap();

    let added = cdc_resumed.refresh_partitions().expect("detect expanded partitions");
    assert_eq!(added, 2, "must detect 2 newly added partitions");
    let mut exp_seen = BTreeSet::new();
    let deadline3 = Instant::now() + Duration::from_secs(10);
    while exp_seen.len() < 20 && Instant::now() < deadline3 {
        if let Some(CdcEvent::Data { batch, .. }) = cdc_resumed.next_event().unwrap() {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            for r in 0..ids.len() { exp_seen.insert(ids.value(r)); }
        }
    }
    assert_eq!(exp_seen.len(), 20, "must catch offset 0 on all newly expanded partitions");

    // 5. All 5 codecs end-to-end through real Kafka (CdcJson, Jsonl, Csv, ArrowIpc, Protobuf)
    let proto_b64 = build_proto_fds_b64();
    let cols = vec![ColumnSpec::new("id", "i64", false), ColumnSpec::new("symbol", "utf8", true)];
    let codec_specs = vec![
        ("fmt_cdc", StreamFormatConfig::CdcJson { op_field: "op".into(), before_field: "before".into(), after_field: "after".into(), ts_field: "ts_ms".into(), columns: cols.clone() }),
        ("fmt_csv", StreamFormatConfig::Csv { delimiter: b',', has_header: false, quote: b'"', columns: cols.clone() }),
        ("fmt_ipc", StreamFormatConfig::ArrowIpc { columns: cols.clone() }),
        ("fmt_pb", StreamFormatConfig::Protobuf { descriptor_path: None, descriptor_b64: Some(proto_b64), message_name: "demo.OrderProto".into(), columns: Vec::new() }),
    ];
    for (topic, fcfg) in codec_specs {
        admin.create_topic(topic, 1, 1).unwrap();
        let (codec, schema) = build_stream_codec(&fcfg).unwrap();
        let mut s = KafkaTransactionalSink::connect(
            KafkaSinkRuntimeConfig {
                cluster: make_cluster_cfg(&broker, None),
                topic: topic.into(),
                compression: KafkaCompression::Snappy,
                commit_mode: KafkaSinkCommitMode::Idempotent,
                transactional_id: None,
                transaction_timeout_ms: 30_000,
                key_columns: vec!["id".into()],
                pipeline_id: 3,
            },
            Arc::clone(&codec),
        ).unwrap();
        s.begin_epoch("fmt", 1, WriteMode::Append).unwrap();
        let rb = make_order_batch(&[(501, "NVDA"), (502, "MSFT")]);
        if codec.supports_cdc_ops() {
            let env = FrameEnvelope::new_data(3, 1, 0, 1, 5000, 1, 2);
            let cb = ChangelogBatch::from_deltaring(DeltaBatch::try_new(env, rb, None, Some(ScalarBuffer::from(vec![1i32, -1]))).unwrap())
                .with_row_kinds(ScalarBuffer::from(vec![RowKind::Insert as u8, RowKind::Delete as u8]));
            s.write_op(SinkWriteOp::OrderedChangelog(&cb)).unwrap();
        } else {
            s.write_op(SinkWriteOp::Append(&rb)).unwrap();
        }
        let t = s.prepare_epoch("fmt", 1).unwrap();
        s.commit_epoch(&t).unwrap();

        let mut st = KafkaMultiplexedCdcStream::connect(
            KafkaSourceRuntimeConfig {
                cluster: make_cluster_cfg(&broker, None),
                topics: vec![topic.into()],
                start_offset: KafkaStartOffset::Earliest,
                read_committed: true,
                pk_columns: vec!["id".into()],
                fetch_max_bytes: 1024 * 1024,
                fetch_max_wait_ms: 200,
                metadata_refresh_interval: Duration::from_secs(60),
                pipeline_id: 3,
            },
            Arc::clone(&codec),
            schema,
            None,
        ).unwrap();
        let mut got = 0usize;
        let dl = Instant::now() + Duration::from_secs(5);
        while got < 2 && Instant::now() < dl {
            if let Some(CdcEvent::Data { batch, .. }) = st.next_event().unwrap() {
                assert_eq!(batch.batch.dlq_count(), 0);
                got += batch.batch.num_rows();
            }
        }
        assert_eq!(got, 2, "codec topic '{topic}' must round-trip 2 rows over live Kafka");
    }

    // 6. Live `deltaring doctor` against JobSpec with Kafka source & sink
    let tmp_ckpt = std::env::temp_dir().join(ephemeral_token("dr_kafka_doc"));
    let yaml = format!(
        r#"version: 1
name: kafka_e2e_doc
read_mode: cdc_only
write_mode: append
source:
  kind: kafka
  brokers: ["{broker}"]
  topics: ["comp_test"]
  format:
    type: jsonl
    columns:
      - name: id
        data_type: i64
        nullable: false
      - name: symbol
        data_type: utf8
sink:
  kind: kafka
  brokers: ["{broker}"]
  topic: txn_topic
  format:
    type: jsonl
    columns:
      - name: id
        data_type: i64
        nullable: false
      - name: symbol
        data_type: utf8
state:
  checkpoint_dir: "{}"
"#,
        tmp_ckpt.display().to_string().replace('\\', "/")
    );
    let spec = parse_job_yaml_expanded(&yaml).expect("parse Kafka JobSpec YAML");
    let doc = run_doctor_checks(&spec);
    assert!(doc.healthy, "Kafka live doctor failed: {doc:#?}");
    let _ = std::fs::remove_dir_all(&tmp_ckpt);
    println!("REAL_KAFKA_P21_P22_E2E=PASS");
}

#[test]
#[ignore = "requires Docker daemon for ephemeral apache/kafka:3.9.0 with SASL PLAIN & SCRAM-SHA-256"]
fn kafka_sasl_plain_and_scram_sha256_live_e2e() {
    let plain_pass = ephemeral_token("plain");
    let scram_pass = ephemeral_token("scram");
    let kafka = EphemeralKafka::start_sasl("alice", &plain_pass);
    let broker = kafka.broker();

    // Provision SCRAM-SHA-256 credentials for user `bob` inside live KRaft broker
    let cfg_props = format!(
        "security.protocol=SASL_PLAINTEXT\nsasl.mechanism=PLAIN\n\
         sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"alice\" password=\"{plain_pass}\";"
    );
    let prov_cmd = format!(
        "printf '%s' '{cfg_props}' > /tmp/admin.properties && \
         /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9094 --command-config /tmp/admin.properties \
         --alter --add-config 'SCRAM-SHA-256=[iterations=4096,password={scram_pass}]' --entity-type users --entity-name bob"
    );
    let prov = Command::new("docker")
        .args(["exec", &kafka.container_id, "sh", "-c", &prov_cmd])
        .output()
        .expect("provision SCRAM user");
    assert!(
        prov.status.success(),
        "provision SCRAM user failed: {}{}",
        String::from_utf8_lossy(&prov.stdout),
        String::from_utf8_lossy(&prov.stderr)
    );
    thread::sleep(Duration::from_millis(500));

    // 1. SASL/PLAIN create topic + metadata
    let plain_auth = SaslAuthConfig {
        mechanism: deltaring_connector::KafkaSaslMechanism::Plain,
        username: "alice".into(),
        password: plain_pass,
    };
    let mut admin = KafkaClusterClient::new(make_cluster_cfg(&broker, Some(plain_auth)));
    admin.create_topic("sasl_events", 1, 1).expect("SASL/PLAIN create topic");

    // 2. SASL/SCRAM-SHA-256 produce & fetch with pure Safe-Rust RFC 7677 mutual verification
    let scram_auth = SaslAuthConfig {
        mechanism: deltaring_connector::KafkaSaslMechanism::ScramSha256,
        username: "bob".into(),
        password: scram_pass,
    };
    let fcfg = StreamFormatConfig::Jsonl {
        columns: vec![ColumnSpec::new("id", "i64", false), ColumnSpec::new("symbol", "utf8", true)],
    };
    let (codec, schema) = build_stream_codec(&fcfg).unwrap();
    let mut sink = KafkaTransactionalSink::connect(
        KafkaSinkRuntimeConfig {
            cluster: make_cluster_cfg(&broker, Some(scram_auth.clone())),
            topic: "sasl_events".into(),
            compression: KafkaCompression::Lz4,
            commit_mode: KafkaSinkCommitMode::Idempotent,
            transactional_id: None,
            transaction_timeout_ms: 30_000,
            key_columns: vec!["id".into()],
            pipeline_id: 9,
        },
        Arc::clone(&codec),
    )
    .expect("SASL/SCRAM-SHA-256 sink connect");
    sink.begin_epoch("scram_ep", 1, WriteMode::Append).unwrap();
    sink.write_op(SinkWriteOp::Append(&make_order_batch(&[(777, "SCRAM_OK")]))).unwrap();
    let tok = sink.prepare_epoch("scram_ep", 1).unwrap();
    sink.commit_epoch(&tok).unwrap();

    let mut stream = KafkaMultiplexedCdcStream::connect(
        KafkaSourceRuntimeConfig {
            cluster: make_cluster_cfg(&broker, Some(scram_auth)),
            topics: vec!["sasl_events".into()],
            start_offset: KafkaStartOffset::Earliest,
            read_committed: true,
            pk_columns: vec!["id".into()],
            fetch_max_bytes: 1024 * 1024,
            fetch_max_wait_ms: 200,
            metadata_refresh_interval: Duration::from_secs(60),
            pipeline_id: 9,
        },
        codec,
        schema,
        None,
    )
    .expect("SASL/SCRAM-SHA-256 source connect");
    let mut got_id = None;
    let dl = Instant::now() + Duration::from_secs(8);
    while got_id.is_none() && Instant::now() < dl {
        if let Some(CdcEvent::Data { batch, .. }) = stream.next_event().unwrap() {
            let ids = batch.batch.payload.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
            got_id = Some(ids.value(0));
        }
    }
    assert_eq!(got_id, Some(777));

    // 3. Wrong SCRAM password MUST be rejected cleanly
    let bad_tok = format!("invalid_scram_{}", std::process::id());
    let bad_auth = SaslAuthConfig {
        mechanism: deltaring_connector::KafkaSaslMechanism::ScramSha256,
        username: "bob".into(),
        password: bad_tok,
    };
    let mut bad_client = KafkaClusterClient::new(make_cluster_cfg(&broker, Some(bad_auth)));
    assert!(matches!(bad_client.refresh_metadata(None), Err(ConnectorError::PreflightRejected(_))));
    println!("REAL_KAFKA_SASL_PLAIN_SCRAM_E2E=PASS");
}
