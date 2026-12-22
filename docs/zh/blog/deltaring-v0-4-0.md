# DeltaRing v0.4.0 发布说明：16 个纯 Rust 连接器与核心升级

> **发布日期**：2026-12-21 · **版本标签**：[`v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0) · **开源协议**：Apache-2.0

**[DeltaRing `v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0)** 现已正式发布。本版本将内置纯 Rust 连接器扩展至 **16 个**，`Cargo.lock` 保持 **零新增第三方依赖**，并全面升级了云数据库兼容、Iceberg v2 字段演进、CDC 容错以及全链路凭据脱敏能力。

---

## 一、新增连接器与生态拓展

所有新增连接器均直接构建于 DeltaRing 现有纯 Rust 同步底座（`rustls` + `ring` TLS、连接池化 `ureq` HTTPS、同步 TCP 帧与 Apache Arrow `60.2`），不引入 `tokio`、`openssl-sys`、`aws-lc-sys`、`rdkafka-sys`、`tonic` 或 `arrow-flight`：

- **云对象存储与开放数据湖**：
  - 统一 `s3:` 客户端原生支持 **AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO 与 SeaweedFS**，支持路径/虚拟主机寻址、完整云端 IAM 凭据链（`static`、`env`、`web_identity`/IRSA、`ecs`、`imdsv2`、`profile`、`anonymous`）与原子条件写头切换（`If-None-Match` / `x-oss-forbid-overwrite`）。
  - **Iceberg REST Catalog（`kind: iceberg_rest`）**：支持 AWS Glue、S3 Tables、Apache Polaris、Lakekeeper、Project Nessie 与 Unity Catalog，内置 OAuth2 自动刷新、AWS SigV4 REST 签名、`vended_credentials` 临时凭据以及 Iceberg v2 `"overwrite"` 快照替换。
  - **对象存储与本地文件湖（`kind: files`）**：流式读写 Parquet（`zstd`/`snappy`/`none`）、JSONL 与 CSV，支持 Hive `col=val` 目录分区写出与分区列反推。
- **搜索、缓存与流消息**：
  - **Elasticsearch / OpenSearch（`kind: elasticsearch` | `opensearch`）**：支持 PIT + `search_after` 并发分片批读、并发 `_bulk` NDJSON 写入、可选局部列更新、`429` 重试及 AWS SigV4（`es` / `aoss`）。
  - **Redis / Valkey（`kind: redis`）**：纯 Rust 同步 RESP2/RESP3 流水线客户端，支持 Redis Cluster CRC16 `-MOVED`/`-ASK` 路由、Hash/JSON/Stream 目标端及 `XREAD` 流式 CDC。
  - **Apache Kafka + Schema Registry（`kind: kafka` + `schema_registry:`）**：支持 Confluent / Redpanda / Karapace 5 字节线头与纯 Rust **Avro**、**Protobuf**、**JSON Schema** 列式编解码。
  - **NATS JetStream（`kind: nats`）**：同步 Pull 消费与基于 `Nats-Msg-Id` 的去重发布。
- **云数仓与通用 HTTP 批量写入**：
  - **Google BigQuery（`kind: bigquery`）**：纯 HTTPS REST + RS256 Service Account JWT / GCE 元数据认证，支持免费 Parquet/NDJSON `load_job` + 暂存表原子 `MERGE INTO` 以及 `streaming_insert`。
  - **Snowflake（`kind: snowflake`）**：SQL REST API v2 + RS256 密钥对 JWT，支持 `direct_sql` 与 `external_s3_stage`（`COPY INTO` + `MERGE INTO`）。
  - **HTTP 批量写入 / Webhook（`kind: http`）**：支持 `json_array` / `ndjson` / `cdc_json`、`Idempotency-Key` 去重头与 `HMAC-SHA256` 请求签名。

完整参数表与配置模板请参阅 [连接器参考手册](/zh/guide/connectors)。

---

## 二、云数据库兼容、代码精简与基准补充

- **云原生 PostgreSQL 与 MySQL 适配**：
  - 新增 `source.flavor` 预设（`rds`、`polardb`、`supabase`、`neon`、`opengauss`）与 `startup_options`（如 Neon 端点参数）；`deltaring doctor` 自动核验 `rds_replication` 角色与连接池端口。
  - 升级 MySQL Binlog 校验和协商与 GTID 识别，完整兼容 **MariaDB 10/11、MySQL 5.7/8.0/8.4、TiDB、OceanBase 与 PolarDB**，并补全空间集合类型及高精度 `DECIMAL`（`scale > 30`）自动建表映射。
- **Iceberg 读写统一与减负**：将本地与 S3 Iceberg 实现统一至 `SyncIcebergV2Committer` / `SyncIcebergV2Source`，精简约 1,000 行历史冗余代码，并将日期与高精度小数格式化收口至 `deltaring-core`。
- **标准化压测与生产模板**：`benchmarks/run_bench.py` 新增 `mysql-to-clickhouse` 与 `pg-to-iceberg-s3` 赛道，[`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs) 新增 6 套生产配置模板。

---

## 三、稳定性、协议与安全升级

- **CDC `UPDATE` 异常行成对隔离**：在 `CdcJsonCodec`、MySQL Binlog `UPDATE_ROWS` 与 PostgreSQL `pgoutput` 中，`UPDATE` 任一半解析失败时将 `(-U, +U)` 原子成对隔离至 `dlq_mask`，防止孤立撤回误删正常行。
- **数据库与消息协议增强**：
  - PostgreSQL 强化 SCRAM-SHA-256 服务端双向签名校验、长尾扩展类型自动切换 SQL 类型强转，以及 `List`/`LargeList` 原生 `ARRAY[...]` 字面量写入。
  - MySQL `DECIMAL` 主键改用精确数值字面量输出，消除大整数/高精度主键比较时的浮点精度丢失。
  - Kafka 升级丢失 Produce ACK（`DUPLICATE_SEQUENCE_NUMBER=46`）恢复、重试前事务清理、31 位 KIP-98 序号回绕及 IPv6 地址兼容。
- **Iceberg v2 `field_id` 演进保护**：在线 `RenameColumn` 及同批次 `DropColumn + AddColumn` 严格维护 `PARQUET:field_id`，保证读取与合并过程中历史列值不丢失、已删列不串入新列。
- **流式校验、类型化死信重投与凭据脱敏**：
  - 预检阶段禁止流式作业配置 `overwrite_table` / `overwrite_partition`；`require_exact_once: true` 对全部 `AtLeastOnce` 目标生效；恢复作业首分片覆盖意图持久化落盘防中断翻倍。
  - `deltaring dlq replay` 按源端真实 Arrow 类型解码 JSON，确保时间列与 `transform.privacy`（如 `hmac_int64`）与实时链路结果一致。
  - 全面脱敏 `doctor`、CLI、Sidecar 及 `Debug` 输出中的内嵌 URI 密码与查询令牌。
- **测试覆盖**：自动化测试扩展至 **1,055 项全通过**，覆盖 Linux（`x86_64` / `aarch64`）与 Windows CI。

---

## 四、安装与升级

```bash
TAG=v0.4.0
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

- [3 分钟快速上手与 Docker Demo](/zh/guide/quickstart)
- [16 个连接器参考手册](/zh/guide/connectors)
- [性能测试报告与核心实现原理](/zh/blog/deltaring-v0-3-0)
