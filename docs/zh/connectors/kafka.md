# Apache Kafka 与 Schema Registry（`kind: kafka`）

纯 Rust 同步 Kafka 协议客户端（支持 `RecordBatch v2`、KIP-98 幂等与事务生产、IPv6 Broker 寻址），零 `rdkafka-sys` 原生依赖；内置 **Confluent / Redpanda / Karapace Schema Registry** 客户端，支持纯 Rust **Avro**、**Protobuf** 与 **JSON Schema** 编解码。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `snapshot_then_cdc`、`cdc_only`、`full_snapshot`、`incremental_batch` | — |
| 支持的 `write_mode` | — | `append`、`upsert` *（仅限支持 CDC 的格式）*；拒绝 `overwrite_table` / `overwrite_partition` |
| 交付等级 | 分区位点精确检查点 + HWM 水位栅栏 | `idempotent`（`IdempotentReplay`）或 `transactional`（`TwoPhase` KIP-98） |
| 压缩支持 | 透明解压 `none` / `gzip` / `snappy` / `lz4` / `zstd` | `none` \| `snappy` \| `lz4` \| `zstd` |
| 认证与 TLS | `SASL PLAIN` / `SCRAM-SHA-256` + `rustls` TLS/mTLS | 同左 |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `brokers` | `list<string>` | 是 | — | 引导 Broker 地址列表（支持 `host:port` 与 `[ipv6]:port`）。 |
| `topics` | `list<string>` | 是 | — | 消费的主题列表。 |
| `client_id` | `string` | 否 | `deltaring` | 客户端标识。 |
| `group_id` | `string` | 否 | `null` | 可选消费组 ID。 |
| `start_offset` | `string` | 否 | `earliest` | 无检查点时的起始位点：`earliest` \| `latest`。 |
| `read_committed` | `bool` | 否 | `true` | 跳过未提交或已回滚的 KIP-98 事务消息。 |
| `sasl_mechanism` | `string` | 否 | `null` | `plain` \| `scram_sha256`（须配合 `sasl_username`）。 |
| `sasl_username` / `sasl_password` | `string` | SASL | `null` | SASL 凭据（请使用 `${ENV:...}`）。 |
| `format` | `object` | 否 | `{ type: raw }` | 流编解码格式（`raw`、`cdc_json`、`jsonl`、`csv`、`arrow_ipc`、`protobuf`、`schema_registry`，见 [编解码格式](/zh/guide/formats)）。 |
| `schema_registry` | `object` | SR | `null` | `format.type: schema_registry` 时必填（见下表）。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 声明逻辑主键列供下游使用。 |
| `fetch_max_bytes` / `fetch_max_wait_ms` | `u32` | 否 | `4 MiB` / `250` | 单次拉取最大字节数（`>= 1024`）与等待毫秒数。 |
| `metadata_refresh_ms` | `u64` | 否 | `30000` | 集群元数据刷新间隔（毫秒）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `brokers` | `list<string>` | 是 | — | Kafka 引导节点列表。 |
| `topic` | `string` | 是 | — | 目标主题名称。 |
| `client_id` | `string` | 否 | `deltaring` | 生产者客户端标识。 |
| `compression` | `string` | 否 | `none` | 压缩算法：`none` \| `snappy` \| `lz4` \| `zstd`。 |
| `commit_mode` | `string` | 否 | `idempotent` | `idempotent` 或 `transactional`（须填 `transactional_id`）。 |
| `transactional_id` | `string` | 事务 | `null` | `commit_mode: transactional` 时必填。 |
| `transaction_timeout_ms` | `u32` | 否 | `60000` | Broker 事务超时（毫秒）。 |
| `sasl_mechanism` / `sasl_username` / `sasl_password` | — | SASL | `null` | `plain` \| `scram_sha256`。 |
| `format` / `schema_registry` | `object` | 否 | `{ type: raw }` | 输出编解码格式（`upsert`/删除须配合 `cdc_json` 或 `arrow_ipc` 等 CDC 格式）。 |
| `key_columns` | `list<string>` | 否 | `[]` | 用于生成消息分区键的列名列表。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

---

## Schema Registry 参数表（`schema_registry:`）

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `urls` | `list<string>` | 是 | — | 一个或多个 Schema Registry 地址（支持多节点切换）。 |
| `auth_mode` | `string` | 否 | `none` | `none` \| `basic` \| `bearer`。 |
| `user` / `password` / `token` | `string` | 认证 | `null` | 凭据（`${ENV:...}`，报错自动剥离 URL 密码与认证令牌）。 |
| `subject_strategy` | `string` | 否 | `topic_name` | `topic_name` \| `record_name` \| `topic_record_name`。 |
| `auto_register` | `bool` | 否 | `false` | 写入时自动向 Registry 注册推导出的 Avro/Protobuf/JSON Schema。 |
| `record_name` | `string` | 条件 | `null` | `record_name` / `topic_record_name` 策略必填（支持带命名空间的点分名如 `com.acme.Order`）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Source 配置示例（SASL + Schema Registry）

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

完整模板：[`examples/jobs/kafka_sr_to_http.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml) 与 [`examples/jobs/kafka_to_postgres.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml)。
