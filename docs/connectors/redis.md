# Redis & Valkey (`kind: redis`)

Pure-Rust synchronous RESP2/RESP3 pipelined TCP + `rustls` client (zero `tokio`), supporting standalone and **Redis Cluster** (CRC16 slot routing with `-MOVED` and `-ASK` + `ASKING` redirection).

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `scan_hash` / `scan_json`: batch; `stream_cdc` (`XREAD`): streaming & batch | — |
| Supported `write_mode` | — | `hash` / `json_string`: `upsert`, `append`; `stream`: `append` only. Rejects `overwrite_table` & `overwrite_partition`. |
| Commit Guarantee | Exact Redis Stream ID checkpointing (`stream_cdc`) | `IdempotentReplay` (`hash` / `json_string`) or `AtLeastOnce` (`stream`) |
| Partial Column Update | — | `hash` only (`HSET` / `HDEL` for changed fields) |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host` / `port` | `string` / `u16` | Yes / No | `6379` | Redis / Valkey host and TCP port. |
| `username` / `password` | `string` | No | `null` | ACL username and password (`${ENV:REDIS_PASSWORD}`). |
| `db` | `u8` | No | `0` | Logical DB index (standalone mode). |
| `cluster_mode` | `bool` | No | `false` | Enable Redis Cluster slot discovery and `-MOVED`/`-ASK` routing. |
| `mode` | `string` | No | `scan_hash` | `scan_hash` \| `scan_json` \| `stream_cdc` (streaming `read_mode` requires `stream_cdc`). |
| `key_pattern` | `string` | No | `*` | `SCAN MATCH` glob pattern (`scan_hash` / `scan_json`). |
| `streams` | `list<string>` | Stream | `[]` | Stream keys consumed in `mode: stream_cdc` (required when `stream_cdc`). |
| `op_field` | `string` | No | `_op` | Stream entry field carrying `+1`/`-1` Z-set operation sign. |
| `scan_count` / `pipeline_batch` | `usize` | No | `1000` / `512` | `SCAN COUNT` hint and pipelined read batch size (`> 0`). |
| `xread_block_ms` | `u64` | No | `250` | `XREAD BLOCK` poll timeout in ms. |
| `namespace` / `table` | `string` | No | `redis` / `keys` | Logical table identity exposed downstream. |
| `schema` / `pk_columns` | `list` | No | `[]` / `["_key"]` | Optional `ColumnSpec` schema and PK columns. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host`, `port`, `username`, `password`, `db`, `cluster_mode` | — | Yes* | `6379` / `0` / `false` | Connection settings (*`username`/`password` optional). |
| `data_type` | `string` | No | `hash` | `hash` (`HSET`+`EXPIRE`/`DEL`), `json_string` (`SET`/`DEL`), or `stream` (`XADD`). |
| `key_template` | `string` | Hash/JSON | `""` | Key template interpolating column values (e.g. `"profile:{user_id}"`). |
| `stream_key` | `string` | Stream | `null` | Destination stream key when `data_type: stream`. |
| `ttl_seconds` | `u64` | No | `null` | Optional key expiration in seconds (`>= 1` when set). |
| `stream_maxlen` | `usize` | No | `null` | Optional approximate `XADD MAXLEN ~` cap for `stream`. |
| `pipeline_batch` / `max_pipeline_bytes` | `usize` | No | `512` / `1 MiB` | Pipeline flush bounds (`max_pipeline_bytes >= 1024`). |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | `require_exact_once: true` rejects `data_type: stream`. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | TCP timeouts and unified TCP `tls:` block. |

### Sink YAML Example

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

See full template: [`examples/jobs/pg_to_redis.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml).
