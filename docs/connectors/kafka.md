# Apache Kafka & Schema Registry (`kind: kafka`)

Pure-Rust synchronous Kafka wire protocol (`RecordBatch v2`, KIP-98 idempotent & transactional producers, IPv6-safe broker routing) with zero `rdkafka-sys` dependency, plus native **Confluent / Redpanda / Karapace Schema Registry** support for **Avro**, **Protobuf**, and **JSON Schema**.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `snapshot_then_cdc`, `cdc_only`, `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | `append`, `upsert` *(CDC-capable formats only)*; rejects `overwrite_table` / `overwrite_partition` |
| Commit Guarantee | Exact per-partition offset checkpointing + HWM fencing | `idempotent` (`IdempotentReplay`) or `transactional` (`TwoPhase` KIP-98) |
| Compression | Transparent `none` / `gzip` / `snappy` / `lz4` / `zstd` decode | `none` \| `snappy` \| `lz4` \| `zstd` |
| Auth & TLS | `SASL PLAIN` / `SCRAM-SHA-256` + `rustls` TLS/mTLS | Same |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `brokers` | `list<string>` | Yes | — | Seed bootstrap broker addresses (`host:port` or `[ipv6]:port`). |
| `topics` | `list<string>` | Yes | — | Topics to consume. |
| `client_id` | `string` | No | `deltaring` | Kafka protocol client ID. |
| `group_id` | `string` | No | `null` | Optional consumer group ID. |
| `start_offset` | `string` | No | `earliest` | Initial offset when no checkpoint exists: `earliest` \| `latest`. |
| `read_committed` | `bool` | No | `true` | Skip aborted KIP-98 broker transactions. |
| `sasl_mechanism` | `string` | No | `null` | `plain` \| `scram_sha256` (requires `sasl_username`). |
| `sasl_username` / `sasl_password` | `string` | SASL | `null` | SASL credentials (use `${ENV:...}`). |
| `format` | `object` | No | `{ type: raw }` | Stream codec (`raw`, `cdc_json`, `jsonl`, `csv`, `arrow_ipc`, `protobuf`, `schema_registry`; see [Stream Formats](/guide/formats)). |
| `schema_registry` | `object` | SR | `null` | Required when `format.type: schema_registry` (see table below). |
| `pk_columns` | `list<string>` | No | `[]` | Logical primary key columns passed downstream. |
| `fetch_max_bytes` / `fetch_max_wait_ms` | `u32` | No | `4 MiB` / `250` | Fetch batch ceiling (`>= 1024`) and server max wait. |
| `metadata_refresh_ms` | `u64` | No | `30000` | Cluster metadata refresh interval in ms. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `brokers` | `list<string>` | Yes | — | Kafka bootstrap brokers. |
| `topic` | `string` | Yes | — | Destination topic name. |
| `client_id` | `string` | No | `deltaring` | Producer client ID. |
| `compression` | `string` | No | `none` | `none` \| `snappy` \| `lz4` \| `zstd`. |
| `commit_mode` | `string` | No | `idempotent` | `idempotent` or `transactional` (requires `transactional_id`). |
| `transactional_id` | `string` | Txn | `null` | Required when `commit_mode: transactional`. |
| `transaction_timeout_ms` | `u32` | No | `60000` | Broker transaction timeout in ms. |
| `sasl_mechanism` / `sasl_username` / `sasl_password` | — | SASL | `null` | `plain` \| `scram_sha256`. |
| `format` / `schema_registry` | `object` | No | `{ type: raw }` | Output codec (Upsert/Delete require CDC-capable format such as `cdc_json` or `arrow_ipc`). |
| `key_columns` | `list<string>` | No | `[]` | Columns used to construct Kafka message partition key. |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

---

## Schema Registry Options (`schema_registry:`)

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `urls` | `list<string>` | Yes | — | One or more Schema Registry HTTP/HTTPS URLs (failover supported). |
| `auth_mode` | `string` | No | `none` | `none` \| `basic` \| `bearer`. |
| `user` / `password` / `token` | `string` | Auth | `null` | Credentials (`${ENV:...}`; URL userinfo & tokens scrubbed from errors). |
| `subject_strategy` | `string` | No | `topic_name` | `topic_name` \| `record_name` \| `topic_record_name`. |
| `auto_register` | `bool` | No | `false` | Register derived Avro/Protobuf/JSON Schema automatically on write. |
| `record_name` | `string` | Cond. | `null` | Required for `record_name` / `topic_record_name` strategies (supports dotted namespaces like `com.acme.Order`). |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | HTTP timeouts and unified HTTP `tls:` block. |

### Source YAML Example (SASL + Schema Registry)

```yaml
source:
  kind: kafka
  brokers: ["kafka-1.internal:9093", "kafka-2.internal:9093"]
  topics: ["orders.events"]
  start_offset: earliest
  read_committed: true
  sasl_mechanism: scram_sha256
  sasl_username: "${ENV:KAFKA_SASL_USER}"
  sasl_password: "${ENV:KAFKA_SASL_PASSWORD}"
  pk_columns: [order_id]
  schema_registry:
    urls: ["https://schema-registry.internal:8081"]
    auth_mode: bearer
    token: "${ENV:SCHEMA_REGISTRY_TOKEN}"
    subject_strategy: topic_name
    tls:
      mode: verify_full
  format:
    type: schema_registry
    schema_type: auto
  tls:
    mode: verify_full
```

See full templates: [`examples/jobs/kafka_sr_to_http.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml) and [`examples/jobs/kafka_to_postgres.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml).
