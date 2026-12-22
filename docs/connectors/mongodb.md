# MongoDB (`kind: mongodb`)

MongoDB Source and Sink run through the official Rust MongoDB driver strictly isolated inside the standalone `deltaring-mongo-sidecar` binary over DeltaRing's zero-copy Arrow IPC protocol (`DIPC` v1).

Supports standalone hosts, replica sets, and full `mongodb://` / `mongodb+srv://` Atlas URIs in `host` (embedded URI passwords are automatically redacted from logs, `Debug`, and `doctor` output).

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch`, `snapshot_then_cdc`, `cdc_only` | — |
| Supported `write_mode` | — | `upsert`, `append`, `overwrite_table` *(batch only)* |
| Commit Guarantee | — | `IdempotentReplay` (by `_id`) |
| Partial Column Update | — | Yes (`$set` / `$unset`) |
| Schema Modes | `controlled_flatten` (typed columns + `_overflow_json`) or `raw_document` | Same |

---

## Prerequisites

- **Change Streams (CDC)** require MongoDB to run as a **Replica Set** or **Sharded Cluster** (standalone instances support batch snapshots only).
- Ensure `deltaring-mongo-sidecar` is on `$PATH` or set `sidecar_bin` explicitly.
- Keep `full_document_update_lookup: true` (default) when streaming to non-MongoDB sinks or when using `schema_mode: raw_document`.

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host` | `string` | Yes | — | Hostname, replica-set host list, or full `mongodb://` / `mongodb+srv://` URI. |
| `port` | `u16` | No | `27017` | TCP port (ignored when `host` is a `mongodb+srv://` URI). |
| `user` | `string` | No | `null` | Auth username. |
| `password` | `string` | No | `null` | Auth password (use `${ENV:MONGO_PASSWORD}`). |
| `auth_source` | `string` | No | `admin` | Authentication database. |
| `database` | `string` | Yes | — | Source MongoDB database name. |
| `schema_mode` | `string` | No | `controlled_flatten` | `controlled_flatten` (expands top-level fields up to `max_expanded_columns` + `_overflow_json`) or `raw_document`. |
| `max_expanded_columns` | `usize` | No | `128` | Max flattened columns in `controlled_flatten` mode (`> 0`). |
| `full_document_update_lookup` | `bool` | No | `true` | Request `fullDocument: updateLookup` on Change Stream updates. |
| `change_stream_max_await_ms` | `u32` | No | `500` | Change Stream `maxAwaitTimeMS` poll window. |
| `sidecar_bin` | `string` | No | `deltaring-mongo-sidecar` | Custom path to `deltaring-mongo-sidecar` binary. |
| `sidecar_limits` | `object` | No | defaults | OS isolation limits (`rpc_timeout_ms`, `max_frame_bytes`, `max_memory_mb: 512`, `max_respawns`, `env_allowlist`). |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | Connection timeouts and TCP `tls:` block. |

### Source YAML Example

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

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `host`, `port`, `user`, `password`, `auth_source`, `database` | — | Yes* | `27017` / `admin` | Target MongoDB connection (*`user`/`password` optional). |
| `collection_name` | `string` | No | source table | Override target collection name (single-table jobs only). |
| `schema_mode` | `string` | No | `controlled_flatten` | `controlled_flatten` or `raw_document`. |
| `max_expanded_columns` | `usize` | No | `128` | Column cap (`> 0`). |
| `sidecar_bin` / `sidecar_limits` | — | No | defaults | Sidecar binary path and OS isolation limits. |
| `drop_column_policy` | `string` | No | `keep_nullable` | `keep_nullable` \| `drop_column` \| `fail`. |
| `require_exact_once` | `bool` | No | `false` | Standard exact-once preflight guard. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `10000` | Connection timeouts and TCP `tls:` block. |

### Sink YAML Example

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

See full template: [`examples/jobs/mongo_to_iceberg.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml).
