# Google BigQuery (`kind: bigquery`)

Pure-Rust HTTPS REST connector (zero gRPC / `tonic`) with native RS256 Service Account JWT, GCE metadata, and Bearer token authentication. Supports free Parquet/NDJSON Load Jobs with idempotent `jobId` + atomic staging `MERGE INTO`, as well as append-only `streaming_insert`.

---

## Capabilities

| Feature | Source | Sink |
| :--- | :--- | :--- |
| Supported `read_mode` | `full_snapshot`, `incremental_batch` *(requires `watermark_column`)* | — |
| Supported `write_mode` | — | `load_job`: `upsert`, `append`, `overwrite_table` *(batch)*; `streaming_insert`: `append` only |
| Commit Guarantee | — | `load_job`: `IdempotentReplay`; `streaming_insert`: `AtLeastOnce` |
| Partial Column Update | — | No |
| Online DDL | REST table metadata | Auto `CREATE TABLE` & schema evolution |

---

## Source Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `project_id` / `dataset` / `table` | `string` | Yes | — | BigQuery project, dataset, and table name. |
| `location` | `string` | No | `US` | BigQuery processing location (e.g. `US`, `EU`, `asia-northeast1`). |
| `auth_mode` | `string` | No | `service_account` | `service_account` \| `gce_metadata` \| `bearer_token`. |
| `credentials_path` / `credentials_json` | `path` / `string` | SA | `null` | One required when `auth_mode: service_account` (use `${ENV:...}` for JSON). |
| `bearer_token` | `string` | Bearer | `null` | Required when `auth_mode: bearer_token`. |
| `watermark_column` | `string` | Inc. | `null` | Required for `read_mode: incremental_batch`. |
| `pk_columns` | `list<string>` | No | `[]` | Logical PK columns for downstream sinks. |
| `page_rows` / `split_rows` | `usize` | No | `10000` / `100000` | `tabledata.list` page size and split row target (`> 0`). |
| `endpoint_override` | `string` | No | `https://bigquery.googleapis.com` | Custom REST endpoint (emulators / private endpoints). |
| `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `60000` | HTTP timeouts and unified HTTP `tls:` block. |

---

## Sink Options

| Option | Type | Required | Default | Description |
| :--- | :--- | :---: | :--- | :--- |
| `project_id` / `dataset` | `string` | Yes | — | Target BigQuery project and dataset. |
| `table_name` | `string` | No | source table | Override target table name (single-table jobs only). |
| `location` | `string` | No | `US` | Dataset / job processing location. |
| `auth_mode` / `credentials_path` / `credentials_json` / `bearer_token` | — | Yes* | `service_account` | Same auth options as Source. |
| `load_format` | `string` | No | `parquet` | Load Job upload payload format: `parquet` \| `ndjson`. |
| `write_strategy` | `string` | No | `load_job` | `load_job` (supports `upsert`/deletes/`overwrite_table` via staging `MERGE` + idempotent `TRUNCATE`) or `streaming_insert` (append-only, `AtLeastOnce`). |
| `staging_expiration_secs` | `u64` | No | `3600` | TTL for temporary staging tables (`> 0`). |
| `drop_column_policy` / `require_exact_once` | — | No | `keep_nullable` / `false` | `require_exact_once: true` rejects `streaming_insert`. |
| `endpoint_override` / `connect_timeout_ms` / `io_timeout_ms` / `tls` | — | No | `5000` / `60000` | Custom endpoint, timeouts, and unified HTTP `tls:` block. |

### Sink YAML Example

```yaml
sink:
  kind: bigquery
  project_id: "${ENV:BQ_PROJECT_ID}"
  dataset: analytics_raw
  location: US
  auth_mode: service_account
  credentials_json: "${ENV:BQ_SERVICE_ACCOUNT_JSON}"
  load_format: parquet
  write_strategy: load_job
  staging_expiration_secs: 3600
  tls:
    mode: verify_full
```

See full template: [`examples/jobs/pg_to_bigquery.yaml`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml).
