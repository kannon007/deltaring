# HTTP Bulk / Webhook Sink (`kind: http`)

Sink-only pure-Rust pooled HTTPS batch writer for custom ingestion APIs, webhooks, and SaaS endpoints, supporting `json_array`, `ndjson`, and `cdc_json` payloads, `Idempotency-Key` deduplication headers, `HMAC-SHA256` request signing, and bounded parallel retry workers.

---

## Capabilities

| Feature | Behavior |
| :--- | :--- |
| Supported Roles | **Sink only** |
| Supported `write_mode` | `append` (all `body_format`s); `upsert` & deletes (`body_format: cdc_json` only). Rejects `overwrite_table` & `overwrite_partition`. |
| Commit Guarantee | `IdempotentReplay` when `idempotency_header` is non-empty (default `Idempotency-Key`); `AtLeastOnce` when `idempotency_header` is omitted/empty. |
| Partial Column Update | No |
| Security | Rejects CR/LF/NUL in URLs and headers, blocks `https -> http` redirect downgrades, redacts all secrets & custom `headers` values. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `url` | `string` | Yes | — | Target `http://` or `https://` endpoint URL. |
| `health_url` | `string` | No | `null` | Optional health-check URL probed by `deltaring doctor`. |
| `method` | `string` | No | `post` | `post` \| `put`. |
| `body_format` | `string` | No | `json_array` | `json_array` \| `ndjson` \| `cdc_json` (`cdc_json` enables `upsert` and delete propagation). |
| `auth_mode` | `string` | No | `none` | `none` \| `basic` \| `bearer` \| `api_key` \| `hmac_sha256`. |
| `user` / `password` | `string` | Basic | `null` | HTTP Basic credentials (`${ENV:...}`). |
| `token` | `string` | Bearer | `null` | Bearer token (`${ENV:...}`). |
| `api_key` / `api_key_header` | `string` | ApiKey | `null` / `X-API-Key` | API key value and header name. |
| `hmac_secret` / `hmac_header` | `string` | HMAC | `null` / `X-DeltaRing-Signature` | HMAC-SHA256 signing secret and signature header name. |
| `idempotency_header` | `string` | No | `Idempotency-Key` | Deterministic per-chunk idempotency header (set to `null` / `""` to disable; `require_exact_once: true` requires it). |
| `headers` | `map<string, string>` | No | `{}` | Extra static HTTP headers (all values automatically treated as secrets). |
| `max_batch_rows` / `max_batch_bytes` | `usize` | No | `1000` / `2 MiB` | Chunk splitting limits (`max_batch_bytes >= 256`). |
| `parallel_workers` | `usize` | No | `4` | Concurrent HTTP worker lanes (`1..=64`). |
| `retry_statuses` / `max_retries` | `list<u16>` / `u32` | No | `[429,500,502,503,504]` / `5` | Retryable HTTP status codes and retry cap (`<= 64`). |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

### Sink YAML Example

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

See full template: [`examples/jobs/kafka_sr_to_http.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml).
