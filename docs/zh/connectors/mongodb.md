# MongoDB（`kind: mongodb`）

MongoDB 源端与目标端通过官方 Rust MongoDB 驱动运行在独立隔离进程 `deltaring-mongo-sidecar` 中，经由零拷贝 Arrow IPC 协议（`DIPC` v1）与主进程通信。

支持单机地址、副本集以及完整 `mongodb://` / `mongodb+srv://` Atlas URI（内嵌 URI 密码会在日志、`Debug` 与 `doctor` 输出中自动脱敏）。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `full_snapshot`、`incremental_batch`、`snapshot_then_cdc`、`cdc_only` | — |
| 支持的 `write_mode` | — | `upsert`、`append`、`overwrite_table` *（仅批模式）* |
| 交付等级 | — | `IdempotentReplay`（基于 `_id`） |
| 局部列更新 | — | 支持（`$set` / `$unset`） |
| 文档展开模式 | `controlled_flatten`（可控展平 + `_overflow_json`）或 `raw_document` | 同左 |

---

## 前置准备

- **实时 Change Streams（CDC）** 要求 MongoDB 部署为 **副本集（Replica Set）** 或 **分片集群**（单机节点仅支持批快照）。
- 确保 `deltaring-mongo-sidecar` 位于 `$PATH` 中，或显式配置 `sidecar_bin`。
- 同步至非 MongoDB 目标端或使用 `schema_mode: raw_document` 时，必须保持 `full_document_update_lookup: true`（默认值）。

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | 是 | — | 主机名、副本集列表或完整 `mongodb://` / `mongodb+srv://` URI。 |
| `port` | `u16` | 否 | `27017` | TCP 端口（`mongodb+srv://` 时忽略）。 |
| `user` | `string` | 否 | `null` | 认证用户名。 |
| `password` | `string` | 否 | `null` | 认证密码（请使用 `${ENV:MONGO_PASSWORD}`）。 |
| `auth_source` | `string` | 否 | `admin` | 认证库名。 |
| `database` | `string` | 是 | — | 源库名。 |
| `schema_mode` | `string` | 否 | `controlled_flatten` | `controlled_flatten`（按上限展开字段，超限归入 `_overflow_json`）或 `raw_document`。 |
| `max_expanded_columns` | `usize` | 否 | `128` | `controlled_flatten` 最大展开列数（`> 0`）。 |
| `full_document_update_lookup` | `bool` | 否 | `true` | Change Stream 更新事件附带完整文档回查。 |
| `change_stream_max_await_ms` | `u32` | 否 | `500` | Change Stream 单次等待超时（毫秒）。 |
| `sidecar_bin` | `string` | 否 | `deltaring-mongo-sidecar` | Sidecar 可执行文件路径。 |
| `sidecar_limits` | `object` | 否 | 默认值 | 进程隔离上限（`rpc_timeout_ms`、`max_frame_bytes`、`max_memory_mb: 512`、`max_respawns`、`env_allowlist`）。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | 连接超时与 TCP `tls:` 配置块。 |

### Source 配置示例

```yaml
source:
  kind: mongodb
  host: "${ENV:MONGO_HOST}"
  port: 27017
  user: "${ENV:MONGO_USER}"
  password: "${ENV:MONGO_PASSWORD}"
  auth_source: admin
  database: app_db
  schema_mode: controlled_flatten
  max_expanded_columns: 128
  full_document_update_lookup: true
  tls:
    mode: verify_full
```

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host`、`port`、`user`、`password`、`auth_source`、`database` | — | 是* | `27017` / `admin` | 目标 MongoDB 连接信息（*`user`/`password` 可选）。 |
| `collection_name` | `string` | 否 | 同源表名 | 覆写目标集合名（仅单表作业）。 |
| `schema_mode` | `string` | 否 | `controlled_flatten` | `controlled_flatten` 或 `raw_document`。 |
| `max_expanded_columns` | `usize` | 否 | `128` | 展平列上限（`> 0`）。 |
| `sidecar_bin` / `sidecar_limits` | — | 否 | 默认值 | Sidecar 路径与隔离上限。 |
| `drop_column_policy` | `string` | 否 | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`。 |
| `require_exact_once` | `bool` | 否 | `false` | 精确一次预检开关。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | 连接超时与 TCP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: mongodb
  host: "${ENV:TARGET_MONGO_HOST}"
  port: 27017
  user: "${ENV:TARGET_MONGO_USER}"
  password: "${ENV:TARGET_MONGO_PASSWORD}"
  database: catalog_replica
  collection_name: products
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/mongo_to_iceberg.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml)。
