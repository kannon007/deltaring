# 生产连接器接入指南

本文覆盖 DeltaRing 生产连接器生态所需的数据库前置参数、最小权限授权 SQL、云托管适配要点与配置模板。

---

## 1. PostgreSQL 16 -> Apache Iceberg v2（S3 HTTPS + 自动合并）

参考模板：[examples/jobs/pg_to_iceberg_tls.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)

### PostgreSQL 前置准备

1. 在 `postgresql.conf` 中开启逻辑复制（需重启数据库）：
   ```ini
   wal_level = logical
   max_replication_slots = 8
   max_wal_senders = 8
   ```
2. 创建最小权限同步账号（源表只需只读与复制权限，不需要任何写权限）：
   ```sql
   CREATE ROLE deltaring WITH LOGIN REPLICATION PASSWORD '<strong-password>';
   GRANT USAGE ON SCHEMA public TO deltaring;
   GRANT SELECT ON ALL TABLES IN SCHEMA public TO deltaring;
   ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO deltaring;
   ```
3. 配置 `REPLICA IDENTITY FULL`、Publication 与逻辑复制槽：
   ```sql
   ALTER TABLE public.orders REPLICA IDENTITY FULL;
   CREATE PUBLICATION orders_pub FOR TABLE public.orders, public.order_items;
   SELECT pg_create_logical_replication_slot('deltaring_orders_slot', 'pgoutput');
   ```
   > 为什么需要 `REPLICA IDENTITY FULL`？保证 `UPDATE` / `DELETE` 日志携带完整旧值和外部 TOAST 列，使 DeltaRing 能够直接生成精确的 Iceberg v2 Equality Delete，无需回查源库。
   > 生产环境建议保持 `create_slot: false`（默认值），由 DBA 显式提前建槽。

### S3 云对象存储、REST Catalog 与碎文件合并说明

- 统一 `s3:` 配置原生兼容 **AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO 与 SeaweedFS**，支持 `addressing_style`（`auto` / `path` / `virtual_hosted`）、云端 IAM 凭据链（`auth_mode: auto | static | env | web_identity | ecs | imdsv2 | profile | anonymous`）以及条件写头切换（`cas_header_mode: auto | if_none_match | oss_forbid_overwrite`）。
- **云原生 PostgreSQL 衍生库**：通过 `source.flavor`（`auto | postgres | rds | polardb | supabase | neon | opengauss`）与可选 `startup_options`（如 Neon `endpoint=ep-...`）一键适配；`deltaring doctor` 自动校验 `rds_replication` 角色权限与连接池端口。
- **Iceberg REST Catalog**：`kind: iceberg_rest` 原生支持 **AWS Glue、S3 Tables、Apache Polaris、Lakekeeper、Project Nessie 与 Unity Catalog**，内置 OAuth2 Client Credentials 自动刷新（`auth_mode: oauth2`）、AWS SigV4 REST 签名（`auth_mode: sigv4`、`sigv4_service: glue | s3tables`）及 `vended_credentials: true`。
- **Hive 分区文件湖（`kind: files`）**：支持本地盘或 S3 流式写出 Parquet（`zstd`/`snappy`/`none`）、JSONL 与 CSV，支持 Hive `col=val` 目录分区（`partition_by` + `exclude_partition_cols`）及源端分区列反推（`infer_hive_partitions`）。
- 可在 `job.yaml` 中开启 `compact:` 自动触发合并，或用 `cron` / `systemd` 定时器运行 `deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans`——全程无需 Spark 或 JVM。

---

## 2. MySQL 8.0 / PostgreSQL -> ClickHouse 24+

参考模板：[examples/jobs/mysql_to_clickhouse.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)

### MySQL 8.0 前置准备

1. 在 `my.cnf` 中启用完整行镜像 Binlog 与 GTID：
   ```ini
   server-id = 1
   log-bin = mysql-bin
   binlog_format = ROW
   binlog_row_image = FULL
   gtid_mode = ON
   enforce_gtid_consistency = ON
   ```
2. 授予最小同步与复制权限：
   ```sql
   CREATE USER 'deltaring'@'%' IDENTIFIED BY '<strong-password>';
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'deltaring'@'%';
   FLUSH PRIVILEGES;
   ```
3. 每个 DeltaRing 进程分配唯一的 `source.server_id`，并保持 `use_gtid: true`，主从切换后可自动按 GTID 续传；同时自动识别 **MariaDB 10/11**（`domain-server-seq` GTID）、**TiDB**、**OceanBase** 与 **PolarDB MySQL**（建议先运行 `deltaring doctor` 检查衍生库专属约束如 `xa_2pc` 或代理路由）。

### ClickHouse 表引擎选择

DeltaRing 通过原生 `FORMAT ArrowStream` HTTP/HTTPS 直写 ClickHouse，并自动执行 `CREATE TABLE IF NOT EXISTS` 与在线 `ALTER TABLE` 演进：

| `sink.engine` | 适用场景 | 推荐查询方式 |
| :--- | :--- | :--- |
| `collapsing_merge_tree` | 高频 `UPDATE`/`DELETE` 实时同步（DeltaRing 将 Z-set `+1`/`-1` 零哈希表直映 `sign` 列） | `SELECT ... FROM tbl FINAL` 或 `SUM(amount * sign)` |
| `versioned_collapsing_merge_tree` | 同上，额外携带单调 `_version` 保证顺序 | `SELECT ... FROM tbl FINAL` |
| `replacing_merge_tree` | 基于主键覆盖更新，并通过 `_version` 与 `_is_deleted` 标记逻辑删除 | `SELECT ... FROM tbl FINAL WHERE _is_deleted = 0` |
| `merge_tree` | 纯追加日志/事件流（配合 `write_mode: append`） | 直接 `SELECT` |

单机非复制表请保持默认 `non_replicated_deduplication_window: 1000`，确保重启重试时 `insert_deduplication_token` 自动去重生效。

---

## 3. MySQL 8.0 -> Apache Doris / StarRocks

参考模板：[examples/jobs/mysql_to_doris.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)

### Doris / StarRocks 前置准备

- 为目标库同步账号授予 `SELECT`、`LOAD`、`CREATE`、`ALTER` 权限。
- 填写 `fe_http_addr`（如 `https://doris-fe1.internal:8030`）与备节点 `failover_fe_http_addrs` 实现多 FE 自动故障切换，填写 `fe_mysql_port`（`9030`）用于实时 `DESCRIBE` 表结构反射与动态日期分区管理。
- DeltaRing 通过两阶段（`TwoPhase`）Stream Load 将 CDC 变更零哈希表直映 `__op` 列——单进程复用 1 条 Binlog 连接即可同时同步 200+ 张表，无需 JVM 与 Flink 集群，并通过 `limits.resource_guard.max_rss_bytes` 严格封顶物理内存。
- **目标端语义约束**：Doris / StarRocks 目标端仅支持整行 Upsert（不支持 `partial_column_update` 局部列更新），且在 2PC 下拒绝带写入数据的 `write_mode: overwrite_table`（请使用 `upsert`/`append`，或仅用 0 行 `overwrite_table` 执行延迟 `TRUNCATE`）。
- 配置 `partition_by_date`（`granularity: day | month`、`precreate_units`、`retention_units`）即可由 DeltaRing 自动预建并清理按日/月滚动分区。

---

## 4. 搜索、缓存与流式消息生态

- **Elasticsearch / OpenSearch（`kind: elasticsearch` 或 `kind: opensearch`）**：
  - 基于共享 `ureq` HTTPS 的并发 `_bulk` NDJSON 写入器（`+1` 写入/更新、`-1` 删除、`id_columns` 确定性 `_id`、`429` 局部重试、`partial_update`、`refresh: false | wait_for | true`），以及基于 PIT/`search_after` 分片的批读源（`watermark_field`、`slices`）；支持 `auth_mode: none | basic | api_key | bearer | sigv4`（`es` / `aoss`）。
  - 模板：[examples/jobs/pg_to_elasticsearch.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml)
- **Redis / Valkey（`kind: redis`）**：
  - 纯 Safe Rust 同步 RESP2/RESP3 流水线 TCP + `rustls` 客户端（零 `tokio`），支持 Redis Cluster CRC16 `-MOVED`/`-ASK` 路由。
  - 目标端支持 `data_type: hash | json_string | stream`、模板键名（`key_template: "orders:{order_id}"`）、`-1` 转 `DEL` 与 `ttl_seconds`（拒绝 `write_mode: overwrite_table`，请使用 `append` 或 `upsert`）；源端支持 `mode: scan_hash | scan_json` 全量快照与 `mode: stream_cdc`（`XREAD` 实时流位点检查点）。
  - 模板：[examples/jobs/pg_to_redis.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml)
- **Kafka Schema Registry（`kind: kafka` + `schema_registry:`）**：
  - 原生支持 Confluent / Redpanda / Karapace 5 字节线头（`0x00 + 4B schema_id`）、带缓存同步 HTTPS Schema Registry 客户端及纯 Rust **Avro**、**Protobuf**、**JSON Schema** 列式编解码（`format: { type: schema_registry, schema_type: auto | avro | protobuf | json_schema }`）。
  - 模板：[examples/jobs/kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)
- **NATS JetStream（`kind: nats`）**：
  - 纯 Rust 同步 TCP + `rustls` JetStream Pull 源（`stream`、`subject`、`durable_consumer`、`ack_wait_ms`）与 `Nats-Msg-Id` 去重写入目标。
  - 模板：[examples/jobs/nats_to_iceberg_rest.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)

---

## 5. 云数仓与通用 HTTP 批量写入（纯 HTTPS/REST，零 gRPC）

- **Google BigQuery（`kind: bigquery`）**：
  - 原生 RS256 Service Account JWT（`credentials_path` / `credentials_json`）、`gce_metadata` 或 `bearer_token` 认证（纯 `ureq` HTTPS，零 gRPC）。
  - 目标端支持免费多段/断点续传 **Parquet / NDJSON Load Job**（`write_strategy: load_job`，`jobId` 去重 + 暂存表原子 `MERGE INTO` 合并增删改）与 `write_strategy: streaming_insert`（仅追加，`upsert`/删除须使用 `load_job`）；源端支持并发 `tabledata.list` 与 `watermark_column` 分页查询（`read_mode: incremental_batch` 必填 `watermark_column`）。
  - 模板：[examples/jobs/pg_to_bigquery.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml)
- **Snowflake（`kind: snowflake`）**：
  - 基于 Key-Pair RS256 JWT（`private_key_path` / `private_key_pem`）直连 Snowflake SQL REST API v2（`requestId` 幂等去重 + `202` 异步轮询）。启动严格校验 `account`（仅 `[A-Za-z0-9._-]+` 并自动归一为 TLS 安全主机名）与 `external_stage`（及可选 `/prefix` 子路径，拦截非法标识符与 `..` 路径穿越）。
  - 目标端支持 `load_mode: direct_sql` 与高吞吐 `load_mode: external_s3_stage`（Parquet 落 `s3:` 后原子 `COPY INTO` / `MERGE INTO`）；源端支持 `watermark_column` 增量分片读（`read_mode: incremental_batch` 必填 `watermark_column`）。
  - 模板：[examples/jobs/pg_to_snowflake.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml)
- **通用 REST / Webhook 批量目标（`kind: http`）**：
  - 并发连接池 HTTPS 目标端，支持 `body_format: json_array | ndjson | cdc_json`、`auth_mode: none | basic | bearer | api_key | hmac_sha256`（`X-DeltaRing-Signature`）、`Idempotency-Key` 去重头与可配置退避重试状态码（`retry_statuses`）。拒绝 `write_mode: overwrite_table` / `overwrite_partition:<value>`（请用 `append`，或在 `body_format: cdc_json` 下使用 `upsert`），并无条件拒绝 `https -> http` 重定向降级。
  - 模板：[examples/jobs/kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)

---

## 6. 全部 12 套生产 YAML 模板

- **PostgreSQL 16（TLS）-> Apache Iceberg v2（S3 + 自动合并）**：[pg_to_iceberg_tls.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_iceberg_tls.yaml)
- **MySQL 8.0（GTID + TLS）-> ClickHouse 24（`CollapsingMergeTree`）**：[mysql_to_clickhouse.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_clickhouse.yaml)
- **MySQL 8.0 -> Apache Doris（2PC + 动态日期分区）**：[mysql_to_doris.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mysql_to_doris.yaml)
- **Kafka（TLS + SCRAM-SHA-256）-> PostgreSQL 2PC + `C2` 脱敏**：[kafka_to_postgres.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_to_postgres.yaml)
- **MongoDB 7（官方驱动独立 Sidecar + TLS）-> Iceberg v2**：[mongo_to_iceberg.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/mongo_to_iceberg.yaml)
- **PostgreSQL -> PostgreSQL（SQL 转换 + HTTPS 外呼 + `C1` 对账）**：[pg_reconcile_and_shadow.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_reconcile_and_shadow.yaml)
- **PostgreSQL -> Elasticsearch / OpenSearch（TLS + API Key 并发写入）**：[pg_to_elasticsearch.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_elasticsearch.yaml)
- **PostgreSQL -> Redis / Valkey（TLS + 流水线 Hash + TTL）**：[pg_to_redis.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_redis.yaml)
- **PostgreSQL -> Google BigQuery（Parquet Load / `MERGE`）**：[pg_to_bigquery.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_bigquery.yaml)
- **PostgreSQL -> Snowflake（`external_s3_stage` Parquet `COPY INTO` + RS256 JWT）**：[pg_to_snowflake.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/pg_to_snowflake.yaml)
- **Kafka（Schema Registry Avro/Protobuf/JSON）-> HTTP / Webhook HMAC 批量推送**：[kafka_sr_to_http.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/kafka_sr_to_http.yaml)
- **NATS JetStream -> Iceberg REST Catalog（OAuth2 + `vended_credentials`）**：[nats_to_iceberg_rest.yaml](https://github.com/kannon007/deltaring/blob/main/examples/jobs/nats_to_iceberg_rest.yaml)
- **Oracle / SQL Server（ADBC + IPC Sidecar）**：使用 `kind: oracle` / `kind: mssql` 并配置进程隔离限制 `sidecar_limits`，协议细则见 [docs/SIDECAR_PROTOCOL.md](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md)。
