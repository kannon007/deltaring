# Elasticsearch & OpenSearch (`kind: elasticsearch` / `kind: opensearch`)

Pure-Rust pooled HTTPS connector supporting parallel PIT + `search_after` sliced batch reads and concurrent `_bulk` NDJSON writes (`+1` index/update, `-1` delete, `429` partial-item retry, idempotent overwrite-before-bulk retry safety, and AWS SigV4 for Amazon OpenSearch / Serverless `aoss`).

`kind: opensearch` is a first-class alias for `kind: elasticsearch`.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` | — |
| Supported `write_mode` | — | `upsert`, `append`, `overwrite_table` *(batch only; `_delete_by_query` validated before wipe)* |
| Commit Guarantee | — | `IdempotentReplay` (deterministic `_id` from `id_columns` / PK) |
| Partial Column Update | — | Configurable via `partial_update: true` |
| Auth Modes | `none`, `basic`, `api_key`, `bearer`, `sigv4` (`es` / `aoss`) | Same |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | Yes | — | One or more HTTP/HTTPS cluster node URLs. |
| `index` | `string` | Yes | — | Source index name or pattern. |
| `auth_mode` | `string` | No | `none` | `none` \| `basic` \| `api_key` \| `bearer` \| `sigv4`. |
| `user` / `password` / `api_key` / `token` | `string` | Auth | `null` | Auth credentials (`${ENV:...}`). |
| `sigv4_service` / `sigv4_region` | `string` | SigV4 | `es` / `us-east-1` | Use `es` for OpenSearch domains or `aoss` for OpenSearch Serverless. |
| `aws_access_key_id` / `aws_secret_access_key` / `aws_session_token` | `string` | No | IAM chain | Optional explicit AWS keys for SigV4. |
| `watermark_field` | `string` | No | `null` | Monotonic field for `incremental_batch` range queries. |
| `pit_keep_alive` | `string` | No | `5m` | Point-In-Time (PIT) keep-alive duration. |
| `slices` / `page_size` | `usize` | No | `4` / `4096` | Parallel PIT slice count and hits per page (`> 0`). |
| `schema` / `pk_columns` | `list` | No | `[]` / `["_id"]` | Optional explicit `ColumnSpec` schema and PK columns. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `endpoints` | `list<string>` | Yes | — | Target cluster URLs. |
| `index` | `string` | No | source table | Override target index name (single-table jobs only). |
| `auth_mode` / credentials / `sigv4_*` / `aws_*` | — | No | `none` | Same auth options as Source. |
| `id_columns` | `list<string>` | No | source PK | Columns joined by `id_delimiter` to build deterministic `_id`. |
| `id_delimiter` | `string` | No | `_` | Delimiter joining composite `id_columns`. |
| `partial_update` | `bool` | No | `false` | When `true`, sends `_bulk` `update` with `doc_as_upsert: true` respecting `changed_cols_mask`. |
| `refresh` | `string` | No | `"false"` | Bulk refresh policy: `"false"` \| `"wait_for"` \| `"true"`. |
| `max_bulk_docs` / `max_bulk_bytes` | `usize` | No | `5000` / `5 MiB` | Per-request bulk doc and byte thresholds (`>= 1024` bytes). |
| `parallel_workers` | `usize` | No | `4` | Concurrent `_bulk` worker lanes (`> 0`). |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | Standard sink guards. |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `30000` | HTTP timeouts and unified HTTP `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: elasticsearch       # or: opensearch
  endpoints: ["https://es-node1.internal:9200", "https://es-node2.internal:9200"]
  auth_mode: api_key
  api_key: "${ENV:ES_API_KEY}"
  id_columns: [order_id]
  partial_update: false
  refresh: "false"
  max_bulk_docs: 5000
  max_bulk_bytes: 5242880
  parallel_workers: 4
  tls:
    mode: verify_full
```

See full template: [`examples/jobs/pg_to_elasticsearch.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml).
