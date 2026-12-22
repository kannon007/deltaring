# HTTP 批量写入 / Webhook（`kind: http`）

纯 Rust 连接池化 HTTPS 批量写入目标端（仅支持 Sink），用于对接自研数据接入接口、Webhook 与 SaaS API，支持 `json_array` / `ndjson` / `cdc_json` 载荷、`Idempotency-Key` 幂等去重头、`HMAC-SHA256` 签名校验以及有界并发重试。

---

## 核心能力

| 维度 | 说明 |
| :--- | :--- |
| 支持角色 | **仅支持 Sink（目标端）** |
| 支持的 `write_mode` | `append`（全部格式）；`upsert` 与删除仅支持 `body_format: cdc_json`；拒绝 `overwrite_table` / `overwrite_partition` |
| 交付等级 | 配置非空 `idempotency_header`（默认 `Idempotency-Key`）时为 `IdempotentReplay`；置空时为 `AtLeastOnce` |
| 局部列更新 | 否 |
| 安全防护 | 拒绝 URL / Header 中的 CR/LF/NUL 注入、禁止 `https -> http` 重定向降级、所有认证字段及自定义 `headers` 值均自动脱敏 |

---

## Sink 参数表

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `url` | `string` | 是 | — | 目标 `http://` 或 `https://` 写入地址。 |
| `health_url` | `string` | 否 | `null` | 供 `deltaring doctor` 探测的健康检查地址。 |
| `method` | `string` | 否 | `post` | `post` \| `put`。 |
| `body_format` | `string` | 否 | `json_array` | `json_array` \| `ndjson` \| `cdc_json`（仅 `cdc_json` 支持 `upsert` 与删除语义）。 |
| `auth_mode` | `string` | 否 | `none` | `none` \| `basic` \| `bearer` \| `api_key` \| `hmac_sha256`。 |
| `user` / `password` | `string` | Basic | `null` | HTTP Basic 认证凭据（`${ENV:...}`）。 |
| `token` | `string` | Bearer | `null` | Bearer 令牌（`${ENV:...}`）。 |
| `api_key` / `api_key_header` | `string` | ApiKey | `null` / `X-API-Key` | API Key 值与请求头名。 |
| `hmac_secret` / `hmac_header` | `string` | HMAC | `null` / `X-DeltaRing-Signature` | HMAC-SHA256 签名密钥与签名头名。 |
| `idempotency_header` | `string` | 否 | `Idempotency-Key` | 分片确定性幂等头名（置空则关闭；`require_exact_once: true` 要求非空）。 |
| `headers` | `map<string, string>` | 否 | `{}` | 附加静态请求头（全部值自动按凭据脱敏）。 |
| `max_batch_rows` / `max_batch_bytes` | `usize` | 否 | `1000` / `2 MiB` | 单批行数与字节切分上限（`max_batch_bytes >= 256`）。 |
| `parallel_workers` | `usize` | 否 | `4` | 并发发送通道数（`1..=64`）。 |
| `retry_statuses` / `max_retries` | `list<u16>` / `u32` | 否 | `[429,500,502,503,504]` / `5` | 可重试 HTTP 状态码与重试次数上限（`<= 64`）。 |
| `drop_column_policy` / `require_exact_once` | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | 否 | `5000` / `30000` | HTTP 超时与统一 HTTP `tls:` 配置块。 |

### Sink 配置示例

```yaml
sink:
  kind: http
  url: "https://webhook-ingest.internal/v1/orders/bulk"
  health_url: "https://webhook-ingest.internal/healthz"
  method: post
  body_format: cdc_json
  auth_mode: hmac_sha256
  hmac_secret: "${ENV:HTTP_SINK_HMAC_SECRET}"
  hmac_header: X-DeltaRing-Signature
  idempotency_header: Idempotency-Key
  max_batch_rows: 1000
  max_batch_bytes: 2097152
  parallel_workers: 4
  max_retries: 5
  tls:
    mode: verify_full
```

完整模板：[`examples/jobs/kafka_sr_to_http.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)。
