# NATS JetStream（`kind: nats`）

纯 Rust 同步 TCP + `rustls` NATS JetStream 连接器，源端支持持久化 Pull 消费与提交后显式 ACK，目标端通过 `Nats-Msg-Id` 实现重放去重发布。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch`、`snapshot_then_cdc`、`cdc_only` | — |
| 支持的 `write_mode` | — | `append`（配 `format.type: cdc_json` 可发布有序变更流）；拒绝 `upsert`、`overwrite_table`、`overwrite_partition` |
| 交付等级 | 下游提交成功后显式 ACK | `IdempotentReplay`（每纪元每行确定性 `Nats-Msg-Id`） |
| 支持的格式 | `raw`、`cdc_json`、`jsonl`、`csv`、`arrow_ipc`、`protobuf` *（不支持 `schema_registry`）* | 同左 |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `servers` | `list<string>` | 是 | — | NATS 节点地址列表（`host:port`）。 |
| `stream` | `string` | 是 | — | JetStream Stream 名称。 |
| `subject` | `string` | 是 | — | 消费 Subject 过滤规则。 |
| `durable_consumer` | `string` | 是 | — | 持久化 Pull Consumer 名称。 |
| `auth_mode` | `string` | 否 | `none` | `none` \| `user_pass` \| `token`。 |
| `user` / `password` / `token` | `string` | 认证 | `null` | 认证凭据（`${ENV:...}`）。 |
| `format` | `object` | 否 | `{ type: raw }` | 载荷编解码格式（见 [编解码格式](/zh/guide/formats)）。 |
| `namespace` / `table` | `string` | 否 | `nats` / `subject` | 暴露给下游的逻辑表标识。 |
| `pk_columns` | `list<string>` | 否 | `[]` | 可选主键列声明。 |
| `batch_size` | `usize` | 否 | `1024` | 单次 Pull 拉取最大条数（`> 0`）。 |
| `ack_wait_ms` | `u64` | 否 | `30000` | ACK 等待超时（毫秒，`> 0`）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `servers` | `list<string>` | 是 | — | NATS 节点列表。 |
| `stream` | `string` | 否 | `null` | 可选目标 Stream 名称（`doctor` 会核验）。 |
| `subject` | `string` | 是 | — | 目标发布 Subject。 |
| `auth_mode` / `user` / `password` / `token` | — | 否 | `none` | 同源端认证选项。 |
| `format` | `object` | 否 | `{ type: raw }` | 输出编解码格式（`cdc_json` 支持有序变更流发布）。 |
| `key_columns` | `list<string>` | 否 | `[]` | 可选消息键列名。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

### Source 配置示例

```yaml
source:
  kind: nats
  servers: ["nats-1.internal:4222"]
  stream: TELEMETRY
  subject: "telemetry.events"
  durable_consumer: deltaring_iceberg_pull
  auth_mode: token
  token: "${ENV:NATS_TOKEN}"
  batch_size: 1024
  ack_wait_ms: 30000
  format:
    type: jsonl
    columns:
      - { name: event_id, data_type: string, nullable: false }
      - { name: event_ts, data_type: timestamptz, nullable: false }
      - { name: value, data_type: f64, nullable: true }
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/nats_to_iceberg_rest.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)。
