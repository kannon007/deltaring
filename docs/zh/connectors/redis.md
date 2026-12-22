# Redis 与 Valkey（`kind: redis`）

纯 Rust 同步 RESP2/RESP3 流水线 TCP + `rustls` 客户端（零 `tokio`），支持单机与 **Redis Cluster**（CRC16 槽位路由及 `-MOVED` / `-ASK` + `ASKING` 迁移重定向）。

---

## 核心能力

| 维度 | Source（源端） | Sink（目标端） |
| :--- | :--- | :--- |
| 支持的 `read_mode` | `scan_hash` / `scan_json`：批模式；`stream_cdc`（`XREAD`）：流模式与批模式 | — |
| 支持的 `write_mode` | — | `hash` / `json_string`：`upsert`、`append`；`stream`：仅 `append`；均拒绝 `overwrite_table` / `overwrite_partition` |
| 交付等级 | `stream_cdc` 按 Redis Stream ID 精确检查点 | `IdempotentReplay`（`hash` / `json_string`）或 `AtLeastOnce`（`stream`） |
| 局部列更新 | — | 仅 `hash` 支持（按 `changed_cols_mask` 局部 `HSET` / `HDEL`） |

---

## Source 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host` / `port` | `string` / `u16` | 是 / 否 | `6379` | Redis / Valkey 主机与端口。 |
| `username` / `password` | `string` | 否 | `null` | ACL 用户名与密码（`${ENV:REDIS_PASSWORD}`）。 |
| `db` | `u8` | 否 | `0` | 逻辑库编号（单机模式生效）。 |
| `cluster_mode` | `bool` | 否 | `false` | 开启 Redis Cluster 槽位发现与 `-MOVED`/`-ASK` 路由。 |
| `mode` | `string` | 否 | `scan_hash` | `scan_hash` \| `scan_json` \| `stream_cdc`（流式 `read_mode` 必须设为 `stream_cdc`）。 |
| `key_pattern` | `string` | 否 | `*` | `SCAN MATCH` 键通配模式（`scan_hash` / `scan_json`）。 |
| `streams` | `list<string>` | 流模式 | `[]` | `mode: stream_cdc` 时必填的 Stream 键列表。 |
| `op_field` | `string` | 否 | `_op` | Stream 条目中承载 `+1`/`-1` 操作符号的字段名。 |
| `scan_count` / `pipeline_batch` | `usize` | 否 | `1000` / `512` | `SCAN COUNT` 建议值与流水线批量数（`> 0`）。 |
| `xread_block_ms` | `u64` | 否 | `250` | `XREAD BLOCK` 轮询阻塞毫秒数。 |
| `namespace` / `table` | `string` | 否 | `redis` / `keys` | 暴露给下游的逻辑表标识。 |
| `schema` / `pk_columns` | `list` | 否 | `[]` / `["_key"]` | 可选 `ColumnSpec` 列声明与主键列。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `host`、`port`、`username`、`password`、`db`、`cluster_mode` | — | 是* | `6379` / `0` / `false` | 连接信息（*`username`/`password` 可选）。 |
| `data_type` | `string` | 否 | `hash` | `hash`（`HSET`+`EXPIRE`/`DEL`）、`json_string`（`SET`/`DEL`）或 `stream`（`XADD`）。 |
| `key_template` | `string` | Hash/JSON | `""` | 模板键名（如 `"profile:{user_id}"`）。 |
| `stream_key` | `string` | Stream | `null` | `data_type: stream` 时的目标 Stream 键名。 |
| `ttl_seconds` | `u64` | 否 | `null` | 可选键过期秒数（设置时须 `>= 1`）。 |
| `stream_maxlen` | `usize` | 否 | `null` | 可选 `XADD MAXLEN ~` 近似长度上限。 |
| `pipeline_batch` / `max_pipeline_bytes` | `usize` | 否 | `512` / `1 MiB` | 流水线批次阈值（`max_pipeline_bytes >= 1024`）。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | `require_exact_once: true` 会拒绝 `data_type: stream`。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `10000` | TCP 超时与统一 TCP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: redis
  host: "${ENV:REDIS_HOST}"
  port: 6379
  username: "${ENV:REDIS_USER}"
  password: "${ENV:REDIS_PASSWORD}"
  db: 0
  cluster_mode: false
  data_type: hash
  key_template: "profile:{user_id}"
  ttl_seconds: 86400
  pipeline_batch: 512
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/pg_to_redis.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml)。
