# `job.yaml` Configuration Reference

DeltaRing uses a single strict YAML 1.2 configuration file (`job.yaml`) for every batch and streaming job. Unknown keys are rejected (`deny_unknown_fields`), and secrets must be injected via `${ENV:VAR_NAME}` placeholders rather than hardcoded.

---

## Top-Level Structure

```yaml
version: 1                        # Required; must be 1
name: orders_cdc                  # Required; non-empty job identifier
pipeline_id: 101                  # Optional (>= 1); deterministic hash of `name` if omitted
read_mode: snapshot_then_cdc      # full_snapshot | incremental_batch | snapshot_then_cdc | cdc_only
write_mode: upsert                # append | upsert | overwrite_table | overwrite_partition:<value>

source: { ... }                   # Required; tagged by `kind`
tables: { ... }                   # Optional; defaults to include: ["*"]
transform: { ... }                # Optional; SQL, Wasm v2, C2 privacy masking, or HTTPS callout
sink: { ... }                     # Required; tagged by `kind`
compact: { ... }                  # Optional; Iceberg v2 auto-compaction settings
reconcile: { ... }                # Optional; 65,536-VNode fingerprint & checksum tracking
state: { ... }                    # Required; checkpoint & DLQ directories and intervals
limits: { ... }                   # Optional; parallelism, rate limits, retry & RSS/disk guards
observability: { ... }            # Optional; Prometheus /metrics and alert webhook
```

### `read_mode` Behavior

| Value | Process Lifecycle | Supported Sources |
| :--- | :--- | :--- |
| `full_snapshot` | Reads full table(s), verifies 5-term ledger, prints JSON exit summary, exits `0` | All sources |
| `incremental_batch` | Reads incremental changes since last checkpoint, prints JSON exit summary, exits `0` | All batch-capable sources (`bigquery` and `snowflake` require `watermark_column`) |
| `snapshot_then_cdc` | Runs parallel snapshot, bridges overlap window, then stays in foreground streaming CDC | `postgres`, `mysql`, `mongodb`, `redis` (`mode: stream_cdc`), `nats`, `oracle`, `mssql`, `sidecar` |
| `cdc_only` | Streams live CDC from current or saved cursor in foreground | `postgres`, `mysql`, `kafka`, `redis` (`mode: stream_cdc`), `nats`, `mongodb`, `oracle`, `mssql`, `sidecar` |

> `write_mode: overwrite_table` and `overwrite_partition:<value>` are supported only on batch modes (`full_snapshot`, `incremental_batch`) and are rejected during preflight on streaming modes (`snapshot_then_cdc`, `cdc_only`; use `upsert` or `append`).

---

## Environment Variables & TLS (`tls:`)

- **Secret expansion**: Write `"${ENV:MY_SECRET}"` in any string value. Missing variables fail startup immediately; resolved secret values are automatically redacted from logs, `status.json`, and `doctor` reports.
- **Unified `tls` block** (native pure-Rust `rustls` with `ring` backend):

```yaml
tls:
  mode: verify_full               # disable | prefer | require | verify_ca | verify_full | insecure_skip_verify
  ca_cert_path: /etc/deltaring/certs/ca.pem
  client_cert_path: /etc/deltaring/certs/client.pem   # Optional mTLS (must pair with client_key_path)
  client_key_path: /etc/deltaring/certs/client.key
  server_name: db.internal                            # TCP endpoints only (SNI override)
```

> On HTTP/HTTPS endpoints (`s3`, `clickhouse`, `doris`, `starrocks`, `iceberg_rest`, `elasticsearch`/`opensearch`, `schema_registry`, `bigquery`, `snowflake`, `http`, `callout`, `observability`), `prefer`, `verify_ca`, and `server_name` are rejected fail-closed. `tls.mode: disable` requires `http://`, and enabled TLS modes require `https://` (including `failover_fe_http_addrs` on Doris/StarRocks). HTTP clients unconditionally reject `https -> http` redirect downgrades and block cross-origin redirects by default.

---

## `tables:` Filtering

```yaml
tables:
  namespaces: ["public"]          # Optional schema/database allowlist
  include: ["public.orders", "public.order_*"]
  exclude: ["public.*_tmp"]
```

Matches catalog-qualified, `schema.table`, or bare `table` names with `*` globs. Internal `_deltaring_sink_commits` ledger tables are always excluded.

---

## `source:` and `sink:` Kinds

| `kind` | Source | Sink | Key Required Fields |
| :--- | :---: | :---: | :--- |
| `postgres` | Yes | Yes | `host`, `port` (5432), `user`, `database`; optional `flavor` (`auto` \| `postgres` \| `rds` \| `polardb` \| `supabase` \| `neon` \| `opengauss`), `startup_options`; streaming requires `slot_name`, `publication` (`create_slot: false` default); sink `commit_mode`: `single_txn_ledger` \| `prepared_2pc` |
| `mysql` | Yes | Yes | `host`, `port` (3306), `user`, `database`, `server_id`, `use_gtid` (auto-detects MySQL 8 / MariaDB 10–11 GTID / TiDB / OceanBase / PolarDB); sink `commit_mode`: `single_txn_ledger` \| `xa_2pc` |
| `iceberg` | Batch | Yes | Local `path` OR unified `s3:` (`endpoint`, `bucket`, `prefix`, `region`, `addressing_style`, `auth_mode`, `cas_header_mode`); sink supports `partition_by: [{ column, transform }]` (`identity`, `bucket[N]`, `truncate[W]`, `year`/`month`/`day`/`hour`) |
| `iceberg_rest` | Batch | Yes | `uri`, `warehouse`, `auth_mode` (`none` \| `bearer` \| `basic` \| `oauth2` \| `sigv4`), OAuth2 (`oauth2_token_uri`, `oauth2_client_id`, `oauth2_client_secret`, `oauth2_scope`), SigV4 (`sigv4_service`, `sigv4_region`), `vended_credentials`, `s3` or `local_warehouse_dir` |
| `clickhouse` | Batch | Yes | `endpoints: [...]`, `database`, `user`, `engine` (`replacing_merge_tree` \| `collapsing_merge_tree` \| `versioned_collapsing_merge_tree` \| `merge_tree`), `sign_column`, `order_by` |
| `doris` / `starrocks` | Batch | Yes | Source: `fe_mysql_addr`, `user`, `database`; Sink: `fe_http_addr`, `failover_fe_http_addrs`, `fe_mysql_port`, `user`, `database`, optional `partition_by_date: { column, granularity: day \| month, precreate_units, retention_units }` (full-row upsert only, no partial-column updates; rejects non-empty `write_mode: overwrite_table`) |
| `kafka` | Stream | Yes | `brokers`, `topics` (source) / `topic` (sink), `sasl_mechanism`, `format: { type: raw \| cdc_json \| jsonl \| csv \| arrow_ipc \| protobuf \| schema_registry, ... }`, optional `schema_registry: { urls, auth_mode, subject_strategy, auto_register, record_name, tls }` |
| `files` | Batch | Yes | Exactly one of `path` or `s3`, `format: parquet \| csv \| jsonl`; sink `compression` (`zstd` \| `snappy` \| `none`), Hive `partition_by`, `exclude_partition_cols` (append-only sink); source `infer_hive_partitions` |
| `elasticsearch` / `opensearch` | Batch | Yes | `endpoints: [...]`, `index`, `auth_mode` (`none` \| `basic` \| `api_key` \| `bearer` \| `sigv4`); source: `watermark_field`, `pit_keep_alive`, `slices`, `page_size`; sink: `id_columns`, `partial_update`, `refresh` (`false` \| `wait_for` \| `true`), `max_bulk_docs`, `max_bulk_bytes`, `parallel_workers` |
| `redis` | Batch / Stream | Yes | `host`, `port` (6379), `username`, `password`, `db`, `cluster_mode`, `pipeline_batch`; source: `mode` (`scan_hash` \| `scan_json` \| `stream_cdc`), `key_pattern`, `streams`, `op_field`; sink: `data_type` (`hash` \| `json_string` \| `stream`), `key_template`, `stream_key`, `ttl_seconds`, `stream_maxlen` (rejects `write_mode: overwrite_table`) |
| `nats` | Yes | Yes | `servers: [...]`, `stream`, `subject`, `auth_mode` (`none` \| `user_pass` \| `token`), `format` (`raw` \| `cdc_json` \| `jsonl` \| `csv` \| `arrow_ipc` \| `protobuf`); source requires `durable_consumer`, optional `batch_size`, `ack_wait_ms`; sink optional `key_columns` |
| `bigquery` | Batch | Yes | `project_id`, `dataset`, `location` (`US`), `auth_mode` (`service_account` \| `gce_metadata` \| `bearer_token`), `credentials_path` / `credentials_json` / `bearer_token`; source: `table`, `watermark_column` (required for `incremental_batch`), `page_rows`, `split_rows`; sink: `table_name`, `load_format` (`parquet` \| `ndjson`), `write_strategy` (`load_job` for `upsert`/deletes \| `streaming_insert` append-only), `staging_expiration_secs` |
| `snowflake` | Batch | Yes | `account` (`[A-Za-z0-9._-]+`, no leading/trailing punctuation or `..`), `user`, `role`, `warehouse`, `database`, `schema` (`PUBLIC`), `private_key_path` / `private_key_pem` (RS256 JWT); source: `table`, `watermark_column` (required for `incremental_batch`), `split_rows`; sink: `table_name`, `load_mode` (`direct_sql` \| `external_s3_stage`), `external_stage` (1–3 Snowflake identifier segments + optional safe `/prefix`), `s3`, `max_sql_rows_per_stmt` |
| `http` | No | Yes | `url`, `health_url`, `method` (`post` \| `put`), `body_format` (`json_array` \| `ndjson` \| `cdc_json`), `auth_mode` (`none` \| `basic` \| `bearer` \| `api_key` \| `hmac_sha256`), `api_key_header`, `hmac_secret`, `hmac_header`, `idempotency_header`, `headers`, `max_batch_rows`, `max_batch_bytes`, `parallel_workers` (`1..=64`), `retry_statuses`, `max_retries` (`<= 64`); rejects `write_mode: overwrite_table` / `overwrite_partition:<value>` |
| `mongodb` | Yes | Yes | `host`, `port` (27017), `database`, `sidecar_bin`, `schema_mode`, `full_document_update_lookup` |
| `oracle` / `mssql` | Yes | Yes | `uri` + ADBC/IPC `sidecar_limits` config |
| `sidecar` | Yes | Yes | `program`, optional `args`, `env`, and `limits` (`SidecarLimitsConfig`) |

### Unified `s3:` Endpoint Block (`iceberg`, `iceberg_rest`, `files`, `snowflake`, `checkpoint_mirror`)

```yaml
s3:
  endpoint: "https://s3.us-east-1.amazonaws.com"      # AWS S3, Aliyun OSS, Tencent COS, Cloudflare R2, MinIO, SeaweedFS
  bucket: "${ENV:S3_BUCKET}"
  prefix: warehouse/orders
  region: us-east-1
  addressing_style: auto                              # auto | path | virtual_hosted
  auth_mode: auto                                     # auto | static | env | web_identity | ecs | imdsv2 | profile | anonymous
  access_key: "${ENV:AWS_ACCESS_KEY_ID}"              # Required when auth_mode: static
  secret_key: "${ENV:AWS_SECRET_ACCESS_KEY}"
  cas_header_mode: auto                               # auto | if_none_match | oss_forbid_overwrite
  tls:
    mode: verify_full
```

Working production templates for all 12 major pairs live in [examples/jobs/](https://github.com/kannon007/deltaring/tree/main/examples/jobs).

---

## `transform:` (Optional)

```yaml
transform:
  table: public.trades                                # Optional target table scope
  sql: "SELECT id, price * qty AS notional FROM trades WHERE qty > 0"
  watermark:
    event_time_column: event_ts
    max_out_of_orderness_ms: 5000
  wasm:                                               # Stateless Arrow C ABI v2 Wasm
    path: /etc/deltaring/transforms/enrich.wasm
    input_columns: ["price", "qty"]
    output_columns: [{ name: "fee", type: "float64" }]
    max_memory_mb: 64
  privacy:                                            # C2 zero-copy cross-table masking
    key: "${ENV:PRIVACY_HMAC_KEY}"                    # Must be `${ENV:VAR}` when using `deltaring eject` (plaintext rejected)
    default_domain: prod_v1
    new_column_policy: mask_default                   # allow | mask_default | pause_table
    rules: { ... }
  callout:                                            # P4 micro-batch HTTPS enrichment
    url: "https://risk-api.internal/v1/score"
    input_columns: ["symbol", "notional"]
    output_column: risk_score
    output_type: float64                              # float64 | int64 | utf8_view | binary_view
    batch_size: 64
    max_in_flight_batches: 4
    batch_timeout_ms: 3000
    max_session_calls: 10000
    max_session_items: 500000
    degrade_policy: mark_dlq                          # mark_dlq | null_fallback
```

---

## `compact:`, `reconcile:`, `state:`, `limits:`, `observability:`

```yaml
compact:                                              # Iceberg v2 sink compaction (C4)
  auto_trigger_small_files: 64                        # Optional automatic post-commit trigger
  target_file_mb: 128                                 # Default: 128
  small_file_mb: 64                                   # Default: 64
  min_input_files: 4                                  # Default: 4
  sort_by: ["created_at"]                             # Optional sort columns
  keep_snapshots: 5                                   # Default: 5
  gc_orphans: true                                    # Default: false
  orphan_min_age_ms: 86400000                         # Default: 24h

reconcile:                                            # Homomorphic VNode tracking (C1)
  track_fingerprints: true                            # Default: false
  vnode_buckets: 65536                                # 1..=65536 (default 65536)
  key_tracked_fingerprints: false
  checksum_columns: ["amount"]

state:
  checkpoint_dir: /var/lib/deltaring/ckpt/my_job      # Required
  dlq_dir: /var/lib/deltaring/dlq/my_job              # Default: <checkpoint_dir>/dlq
  max_dlq_bytes: 268435456                            # Default: 256 MiB (>= 4096)
  checkpoint_interval_ms: 1000                        # Default: 1000
  poll_interval_ms: 50                                # Default: 50
  retention:
    retain_checkpoints: 3                             # 1..=64
    gc_orphan_staging_tables: true                    # Cleans orphan PG UNLOGGED staging tables
  checkpoint_mirror:                                  # Optional: secondary disk or S3 mirror for read-repair
    use_sink_s3: true                                 # Choose one of: dir | s3 | use_sink_s3: true
    on_mirror_error: warn                             # warn (default, non-blocking) | fail_closed

limits:
  snapshot_parallelism: 4                             # 1..=64 (default 1)
  table_parallelism: 0                                # 0 = auto min(16, max(1, CPUs - 2)), 1 = serial, 2..=64 = parallel workers
  split_target_rows: 10000                            # Default: 10000
  max_rows_per_sec: 100000                            # Optional source protection throttle
  max_bytes_per_sec: 52428800                         # Optional source protection throttle
  max_txn_mem_bytes: 67108864                         # Default: 64 MiB before disk spill
  max_consecutive_table_errors: 3                     # Quarantines failing table without halting healthy ones
  max_retry_attempts: 5                               # Transient in-process backoff retries
  retry_initial_backoff_ms: 500
  retry_max_backoff_ms: 30000
  resource_guard:
    max_rss_bytes: 4294967296                         # Optional OS physical RSS ceiling
    min_free_disk_bytes: 268435456                    # Default: 256 MiB

observability:
  metrics_bind: "127.0.0.1:9101"                      # Exposes /metrics, /healthz, /readyz
  webhook_url: "https://alerts.internal/hook"
  webhook_auth_header: "${ENV:ALERT_WEBHOOK_AUTH}"
  webhook_dlq_threshold: 100
  webhook_lag_ms_threshold: 30000
  webhook_cooldown_ms: 60000
```
