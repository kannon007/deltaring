# `job.yaml` 配置参考

DeltaRing 的所有离线批作业与实时流作业统一使用严格 YAML 1.2 配置文件（`job.yaml`）。配置解析严格拒绝未知字段（`deny_unknown_fields`），所有密码与密钥统一通过 `${ENV:VAR_NAME}` 环境变量注入，禁止明文硬编码。

---

## 顶层结构

```yaml
version: 1                        # 必填，当前固定为 1
name: orders_cdc                  # 必填，非空作业名称
pipeline_id: 101                  # 可选（>= 1）；缺省按 name 计算确定性哈希
read_mode: snapshot_then_cdc      # full_snapshot | incremental_batch | snapshot_then_cdc | cdc_only
write_mode: upsert                # append | upsert | overwrite_table | overwrite_partition:<value>

source: { ... }                   # 必填，按 kind 区分源端类型
tables: { ... }                   # 可选，默认 include: ["*"]
transform: { ... }                # 可选：SQL、Wasm v2、C2 隐私脱敏、HTTPS 微批外呼
sink: { ... }                     # 必填，按 kind 区分目标端类型
compact: { ... }                  # 可选：Iceberg v2 自动合并策略
reconcile: { ... }                # 可选：65,536 分桶指纹与金额校验和追踪
state: { ... }                    # 必填：检查点目录、死信目录与提交间隔
limits: { ... }                   # 可选：并发、限速、重试、物理内存与磁盘余量上限
observability: { ... }            # 可选：Prometheus /metrics 与告警 Webhook
```

### `read_mode` 行为说明

| 取值 | 进程生命周期 | 支持的数据源 |
| :--- | :--- | :--- |
| `full_snapshot` | 拉取全量数据，核对五项账本，打印 JSON 结算单后立即 `exit(0)` | 全部数据源 |
| `incremental_batch` | 拉取上次检查点后的增量变更，打印 JSON 结算单后立即 `exit(0)` | 全部支持批读的数据源（`bigquery` 与 `snowflake` 必填 `watermark_column`） |
| `snapshot_then_cdc` | 并行分片拉全量，无缝衔接重叠窗口，随后前台持续消费实时流 | `postgres`、`mysql`、`mongodb`、`redis`（`mode: stream_cdc`）、`nats`、`oracle`、`mssql`、`sidecar` |
| `cdc_only` | 从当前位点或已有检查点前台持续消费实时变更流 | `postgres`、`mysql`、`kafka`、`redis`（`mode: stream_cdc`）、`nats`、`mongodb`、`oracle`、`mssql`、`sidecar` |

> `write_mode: overwrite_table` 与 `overwrite_partition:<value>` 仅适用于离线批模式（`full_snapshot`、`incremental_batch`），在实时流模式（`snapshot_then_cdc`、`cdc_only`）下会被启动预检直接拒收（请使用 `upsert` 或 `append`）。

---

## 环境变量与统一 TLS（`tls:`）

- **环境变量注入**：在任意字符串值中写 `"${ENV:MY_SECRET}"`。若环境变量缺失则启动立即失败；解析后的敏感值会自动在日志、`status.json` 和 `doctor` 报告中脱敏隐藏。
- **统一 `tls` 配置块**（原生纯 Rust `rustls` + `ring` 后端）：

```yaml
tls:
  mode: verify_full               # disable | prefer | require | verify_ca | verify_full | insecure_skip_verify
  ca_cert_path: /etc/deltaring/certs/ca.pem
  client_cert_path: /etc/deltaring/certs/client.pem   # 可选 mTLS（须与 client_key_path 成对配置）
  client_key_path: /etc/deltaring/certs/client.key
  server_name: db.internal                            # 仅 TCP 协议端点支持（SNI 覆盖）
```

> 在 HTTP/HTTPS 端点（`s3`、`clickhouse`、`doris`、`starrocks`、`iceberg_rest`、`elasticsearch`/`opensearch`、`schema_registry`、`bigquery`、`snowflake`、`http`、`callout`、`observability`）上配置 `prefer`、`verify_ca` 或 `server_name` 会在启动校验阶段直接拒收。`tls.mode: disable` 必须配 `http://`，启用 TLS 时必须配 `https://`（含 Doris/StarRocks 的 `failover_fe_http_addrs`）。HTTP 客户端无条件拒绝 `https -> http` 重定向降级，且默认拦截跨源重定向。

---

## `tables:` 表过滤

```yaml
tables:
  namespaces: ["public"]          # 可选：Schema / 库白名单
  include: ["public.orders", "public.order_*"]
  exclude: ["public.*_tmp"]
```

支持按完整路径、`schema.table` 或裸表名进行 `*` 通配符匹配；内部提交账本表 `_deltaring_sink_commits` 会自动排除。

---

## `source:` 与 `sink:` 类型速查

| `kind` | 源端 | 目标端 | 关键配置项 |
| :--- | :---: | :---: | :--- |
| `postgres` | 支持 | 支持 | `host`、`port`(5432)、`user`、`database`；可选 `flavor`（`auto` \| `postgres` \| `rds` \| `polardb` \| `supabase` \| `neon` \| `opengauss`）、`startup_options`；流模式必填 `slot_name`、`publication`（默认 `create_slot: false`）；目标端 `commit_mode`: `single_txn_ledger` \| `prepared_2pc` |
| `mysql` | 支持 | 支持 | `host`、`port`(3306)、`user`、`database`、`server_id`、`use_gtid`（自动识别 MySQL 8 / MariaDB 10–11 GTID / TiDB / OceanBase / PolarDB）；目标端 `commit_mode`: `single_txn_ledger` \| `xa_2pc` |
| `iceberg` | 批读 | 支持 | 本地 `path` 或统一 `s3:`（`endpoint`、`bucket`、`prefix`、`region`、`addressing_style`、`auth_mode`、`cas_header_mode`）；目标端支持 `partition_by: [{ column, transform }]`（`identity`/`bucket[N]`/`truncate[W]`/`year`/`month`/`day`/`hour`） |
| `iceberg_rest` | 批读 | 支持 | `uri`、`warehouse`、`auth_mode`（`none` \| `bearer` \| `basic` \| `oauth2` \| `sigv4`）、OAuth2（`oauth2_token_uri`、`oauth2_client_id`、`oauth2_client_secret`、`oauth2_scope`）、SigV4（`sigv4_service`、`sigv4_region`）、`vended_credentials`、`s3` 或 `local_warehouse_dir` |
| `clickhouse` | 批读 | 支持 | `endpoints: [...]`、`database`、`user`、`engine`（`replacing_merge_tree` \| `collapsing_merge_tree` \| `versioned_collapsing_merge_tree` \| `merge_tree`）、`sign_column`、`order_by` |
| `doris` / `starrocks` | 批读 | 支持 | 源端：`fe_mysql_addr`、`user`、`database`；目标端：`fe_http_addr`、`failover_fe_http_addrs`、`fe_mysql_port`、`user`、`database`，可选 `partition_by_date: { column, granularity: day \| month, precreate_units, retention_units }`（仅支持整行 Upsert、不支持局部列更新，且拒绝非空 `write_mode: overwrite_table`） |
| `kafka` | 流读 | 支持 | `brokers`、`topics`(源) / `topic`(汇)、`sasl_mechanism`、`format: { type: raw \| cdc_json \| jsonl \| csv \| arrow_ipc \| protobuf \| schema_registry, ... }`，可选 `schema_registry: { urls, auth_mode, subject_strategy, auto_register, record_name, tls }` |
| `files` | 批读 | 支持 | `path` 与 `s3` 二选一，`format: parquet \| csv \| jsonl`；目标端 `compression`（`zstd` \| `snappy` \| `none`）、Hive `partition_by`、`exclude_partition_cols`（仅追加写出）；源端 `infer_hive_partitions` |
| `elasticsearch` / `opensearch` | 批读 | 支持 | `endpoints: [...]`、`index`、`auth_mode`（`none` \| `basic` \| `api_key` \| `bearer` \| `sigv4`）；源端：`watermark_field`、`pit_keep_alive`、`slices`、`page_size`；目标端：`id_columns`、`partial_update`、`refresh`（`false` \| `wait_for` \| `true`）、`max_bulk_docs`、`max_bulk_bytes`、`parallel_workers` |
| `redis` | 批读 / 流读 | 支持 | `host`、`port`(6379)、`username`、`password`、`db`、`cluster_mode`、`pipeline_batch`；源端：`mode`（`scan_hash` \| `scan_json` \| `stream_cdc`）、`key_pattern`、`streams`、`op_field`；目标端：`data_type`（`hash` \| `json_string` \| `stream`）、`key_template`、`stream_key`、`ttl_seconds`、`stream_maxlen`（拒绝 `write_mode: overwrite_table`） |
| `nats` | 支持 | 支持 | `servers: [...]`、`stream`、`subject`、`auth_mode`（`none` \| `user_pass` \| `token`）、`format`（`raw` \| `cdc_json` \| `jsonl` \| `csv` \| `arrow_ipc` \| `protobuf`）；源端必填 `durable_consumer`，可选 `batch_size`、`ack_wait_ms`；目标端可选 `key_columns` |
| `bigquery` | 批读 | 支持 | `project_id`、`dataset`、`location`(`US`)、`auth_mode`（`service_account` \| `gce_metadata` \| `bearer_token`）、`credentials_path`/`credentials_json`/`bearer_token`；源端：`table`、`watermark_column`（`incremental_batch` 必填）、`page_rows`、`split_rows`；目标端：`table_name`、`load_format`（`parquet` \| `ndjson`）、`write_strategy`（`load_job` 支持 `upsert`/删除 \| `streaming_insert` 仅追加）、`staging_expiration_secs` |
| `snowflake` | 批读 | 支持 | `account`（仅 `[A-Za-z0-9._-]+`，禁止首尾标点与 `..`）、`user`、`role`、`warehouse`、`database`、`schema`(`PUBLIC`)、`private_key_path`/`private_key_pem`（RS256 JWT）；源端：`table`、`watermark_column`（`incremental_batch` 必填）、`split_rows`；目标端：`table_name`、`load_mode`（`direct_sql` \| `external_s3_stage`）、`external_stage`（1–3 段 Snowflake 标识符 + 可选安全 `/prefix`）、`s3`、`max_sql_rows_per_stmt` |
| `http` | 否 | 支持 | `url`、`health_url`、`method`（`post` \| `put`）、`body_format`（`json_array` \| `ndjson` \| `cdc_json`）、`auth_mode`（`none` \| `basic` \| `bearer` \| `api_key` \| `hmac_sha256`）、`api_key_header`、`hmac_secret`、`hmac_header`、`idempotency_header`、`headers`、`max_batch_rows`、`max_batch_bytes`、`parallel_workers`（`1..=64`）、`retry_statuses`、`max_retries`（`<= 64`）；拒绝 `write_mode: overwrite_table` 与 `overwrite_partition:<value>` |
| `mongodb` | 支持 | 支持 | `host`、`port`(27017)、`database`、`sidecar_bin`、`schema_mode`、`full_document_update_lookup` |
| `oracle` / `mssql` | 支持 | 支持 | `uri` + ADBC/IPC `sidecar_limits` 配置 |
| `sidecar` | 支持 | 支持 | `program`，可选 `args`、`env` 与 `limits`（`SidecarLimitsConfig`） |

### 统一 `s3:` 对象存储配置块（`iceberg` / `iceberg_rest` / `files` / `snowflake` / `checkpoint_mirror`）

```yaml
s3:
  endpoint: "https://s3.us-east-1.amazonaws.com"      # 兼容 AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO、SeaweedFS
  bucket: "${ENV:S3_BUCKET}"
  prefix: warehouse/orders
  region: us-east-1
  addressing_style: auto                              # auto | path | virtual_hosted
  auth_mode: auto                                     # auto | static | env | web_identity | ecs | imdsv2 | profile | anonymous
  access_key: "${ENV:AWS_ACCESS_KEY_ID}"              # auth_mode: static 时必填
  secret_key: "${ENV:AWS_SECRET_ACCESS_KEY}"
  cas_header_mode: auto                               # auto | if_none_match | oss_forbid_overwrite
  tls:
    mode: verify_full
```

覆盖全部 12 条主力链路的完整生产配置模板见 [examples/jobs/](https://github.com/kannon007/deltaring/tree/main/examples/jobs)。

---

## `transform:` 转换与脱敏（可选）

```yaml
transform:
  table: public.trades                                # 可选：限定生效的目标表
  sql: "SELECT id, price * qty AS notional FROM trades WHERE qty > 0"
  watermark:
    event_time_column: event_ts
    max_out_of_orderness_ms: 5000
  wasm:                                               # 无状态 Arrow C ABI v2 Wasm
    path: /etc/deltaring/transforms/enrich.wasm
    input_columns: ["price", "qty"]
    output_columns: [{ name: "fee", type: "float64" }]
    max_memory_mb: 64
  privacy:                                            # C2 零拷贝跨表脱敏
    key: "${ENV:PRIVACY_HMAC_KEY}"                    # 执行 `deltaring eject` 时必须为 `${ENV:VAR}` 占位符（严禁明文密钥）
    default_domain: prod_v1
    new_column_policy: mask_default                   # allow | mask_default | pause_table
    rules: { ... }
  callout:                                            # P4 HTTPS 微批外呼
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

## `compact:`、`reconcile:`、`state:`、`limits:`、`observability:`

```yaml
compact:                                              # Iceberg v2 碎文件合并（C4）
  auto_trigger_small_files: 64                        # 可选：提交后自动触发合并的碎文件数阈值
  target_file_mb: 128                                 # 默认 128
  small_file_mb: 64                                   # 默认 64
  min_input_files: 4                                  # 默认 4
  sort_by: ["created_at"]                             # 可选：合并时按列排序
  keep_snapshots: 5                                   # 默认 5
  gc_orphans: true                                    # 默认 false
  orphan_min_age_ms: 86400000                         # 默认 24 小时

reconcile:                                            # 同态分桶指纹追踪（C1）
  track_fingerprints: true                            # 默认 false
  vnode_buckets: 65536                                # 1..=65536（默认 65536）
  key_tracked_fingerprints: false
  checksum_columns: ["amount"]

state:
  checkpoint_dir: /var/lib/deltaring/ckpt/my_job      # 必填
  dlq_dir: /var/lib/deltaring/dlq/my_job              # 默认 <checkpoint_dir>/dlq
  max_dlq_bytes: 268435456                            # 默认 256 MiB（>= 4096）
  checkpoint_interval_ms: 1000                        # 默认 1000
  poll_interval_ms: 50                                # 默认 50
  retention:
    retain_checkpoints: 3                             # 1..=64
    gc_orphan_staging_tables: true                    # 自动清理 PG 孤儿 UNLOGGED 暂存表
  checkpoint_mirror:                                  # 可选：检查点双写镜像，主盘损坏时读时自动修复
    use_sink_s3: true                                 # 三选一：dir（本地副盘）| s3（独立对象存储）| use_sink_s3: true
    on_mirror_error: warn                             # warn（默认，告警不阻塞）| fail_closed（严格强一致）

limits:
  snapshot_parallelism: 4                             # 1..=64（默认 1）
  table_parallelism: 0                                # 0=自动 min(16, max(1, CPU核数 - 2))，1=串行，2..=64=按表并行工作线程数
  split_target_rows: 10000                            # 默认 10000
  max_rows_per_sec: 100000                            # 可选：源库保护限速（行/秒）
  max_bytes_per_sec: 52428800                         # 可选：源库保护限速（字节/秒）
  max_txn_mem_bytes: 67108864                         # 默认 64 MiB，超限自动溢写磁盘
  max_consecutive_table_errors: 3                     # 单表连续出错超限后隔离，不拖垮健康表
  max_retry_attempts: 5                               # 瞬态故障进程内退避重试次数
  retry_initial_backoff_ms: 500
  retry_max_backoff_ms: 30000
  resource_guard:
    max_rss_bytes: 4294967296                         # 可选：物理 RSS 内存上限保护
    min_free_disk_bytes: 268435456                    # 默认 256 MiB 磁盘余量下限

observability:
  metrics_bind: "127.0.0.1:9101"                      # 暴露 /metrics、/healthz、/readyz
  webhook_url: "https://alerts.internal/hook"
  webhook_auth_header: "${ENV:ALERT_WEBHOOK_AUTH}"
  webhook_dlq_threshold: 100
  webhook_lag_ms_threshold: 30000
  webhook_cooldown_ms: 60000
```
