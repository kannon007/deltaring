# DeltaRing v0.4.0 发布：16 个纯 Rust 连接器、零新增依赖与 1,055 项严苛测试

> **发布日期**：2026-12-21 · **版本号**：[`v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0) · **协议**：Apache-2.0

在 `v0.3.0` 中，我们验证了基于 Safe Rust + Apache Arrow（`60.2`）+ DBSP Z-set（`+1/-1` 行权重）的单二进制引擎，能够在免 Kafka、免 Spark、免 JVM 的前提下，把 32 表 PostgreSQL → ClickHouse 推到 **150 万行/秒**（峰值内存 **325 MiB**），并让 MySQL 8.0 Binlog CDC 以 **14.3 MiB** 内存跑出 **90.4 万行/秒**。

今天正式发布 **[DeltaRing `v0.4.0`](https://github.com/kannon007/deltaring/releases/tag/v0.4.0)**。这一版本将连接器生态完整拓展至 **16 个纯 Rust 生产连接器**，`Cargo.lock` 保持 **零新增第三方依赖**，并在发布前完成了 **14 轮全仓多角度代码审查、修复与回归验证**，自动化测试规模从 538 项翻倍至 **1,055 项全绿通过**。

---

## 一、v0.4.0 核心亮点

### 1. 16 个纯 Rust 连接器，全栈零重型依赖

所有新增连接器均复用 DeltaRing 原有的纯 Rust 同步基础设施（`rustls` + `ring` TLS、`ureq` 连接池 HTTPS、同步 TCP 协议帧与 Apache Arrow `60.2`），微内核与连接器 crate 依然严格杜绝 `tokio`、`openssl-sys`、`aws-lc-sys`、`rdkafka-sys`、`tonic` 与 `arrow-flight`：

- **云对象存储与开放数据湖**：
  - 统一 `s3:` 配置原生兼容 **AWS S3、阿里云 OSS、腾讯云 COS、Cloudflare R2、MinIO 与 SeaweedFS**，支持路径/虚拟主机寻址、完整云端 IAM 凭据链（`static`、`env`、`web_identity`/IRSA、`ecs`、`imdsv2`、`profile`、`anonymous`）及原子条件写头切换（`If-None-Match` / `x-oss-forbid-overwrite`）。
  - **Iceberg REST Catalog（`kind: iceberg_rest`）**：原生对接 AWS Glue、S3 Tables、Apache Polaris、Lakekeeper、Project Nessie 与 Unity Catalog，支持 OAuth2 Client Credentials 自动刷新、AWS SigV4 REST 签名、`vended_credentials` 临时凭据以及 Iceberg v2 `"overwrite"` 快照替换。
  - **对象存储与本地文件湖（`kind: files`）**：流式读写 Parquet（`zstd`/`snappy`/`none`）、JSONL 与 CSV，支持 Hive `col=val` 分区写出与分区列自动反推。
- **搜索、缓存与流消息**：
  - **Elasticsearch / OpenSearch（`kind: elasticsearch` | `opensearch`）**：支持 PIT + `search_after` 并发分片批读、并发 `_bulk` NDJSON 写入、局部列更新、`429` 重试以及 AWS SigV4（`es` / `aoss`）。
  - **Redis / Valkey（`kind: redis`）**：纯 Rust 同步 RESP2/RESP3 流水线客户端，支持 Redis Cluster CRC16 `-MOVED`/`-ASK` 路由、Hash/JSON/Stream 写入及 `XREAD` 流式 CDC。
  - **Apache Kafka + Schema Registry（`kind: kafka` + `schema_registry:`）**：支持 Confluent / Redpanda / Karapace 5 字节线头与纯 Rust **Avro**、**Protobuf**、**JSON Schema** 列式编解码。
  - **NATS JetStream（`kind: nats`）**：同步 Pull 消费与基于 `Nats-Msg-Id` 的去重发布。
- **云数仓与通用 HTTP 批量写入**：
  - **Google BigQuery（`kind: bigquery`）**：纯 HTTPS REST + RS256 Service Account JWT / GCE 元数据认证，支持免费 Parquet/NDJSON `load_job` + 暂存表原子 `MERGE INTO`，也支持纯追加 `streaming_insert`。
  - **Snowflake（`kind: snowflake`）**：基于 SQL REST API v2 + RS256 密钥对 JWT，支持 `direct_sql` 与 `external_s3_stage`（`COPY INTO` + `MERGE INTO`）。
  - **HTTP 批量写入 / Webhook（`kind: http`）**：支持 `json_array` / `ndjson` / `cdc_json`、`Idempotency-Key` 去重头与 `HMAC-SHA256` 签名校验。

全部连接器的参数表与配置模板已整理进新版 [连接器参考手册](/zh/guide/connectors)。

---

### 2. 云数据库深度兼容与历史代码清债

- **云原生 PostgreSQL 与 MySQL 衍生库**：通过 `source.flavor`（`rds`、`polardb`、`supabase`、`neon`、`opengauss`）和 `startup_options`（如 Neon 端点参数）一键适配；修复 MySQL Binlog 校验和协商以兼容 **MariaDB 10/11、MySQL 5.7/8.0.0–8.0.25、TiDB、OceanBase 与 PolarDB**；`deltaring doctor` 自动校验云端复制角色、连接池端口与 GTID/Binlog 前置条件。
- **净删约 1,000 行历史冗余代码**：将本地与 S3 Iceberg 读写彻底统一到 `SyncIcebergV2Committer` / `SyncIcebergV2Source`，移除零调用旧 Trait，并将日期与高精度小数格式化收口至 `deltaring-core`。
- **标准化压测与模板补齐**：在 `benchmarks/run_bench.py` 中合入 `mysql-to-clickhouse` 与 `pg-to-iceberg-s3` 赛道，并在 [`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs) 新增 6 套生产配置模板。

---

## 二、14 轮全仓对抗审查：重点清掉了哪些隐蔽缺陷？

堆连接器数量并不难，难的是把异常路径、崩溃恢复和协议边界全部做扎实。在打 `v0.4.0` 标签之前，我们对微内核、流批执行器、CLI/Sidecar 与全部 16 个连接器执行了 **14 轮审查—修复—回归验证**，重点解决了一批高危生产隐患：

1. **CDC `UPDATE` 半脏对原子隔离**：在 `CdcJsonCodec`、MySQL Binlog `UPDATE_ROWS` 与 PostgreSQL `pgoutput`（快慢两条路径）中，若 `UPDATE` 仅 `after` 解析失败，此前可能只把 `+1` 写入死信而放行 `-1` 撤回行，导致静默删除目标表正常数据。现已全部改为 `(-U, +U)` 原子成对隔离。
2. **协议与安全加固**：堵住 PostgreSQL SCRAM-SHA-256 认证在提前收到 `ReadyForQuery` 时绕过服务端签名校验的漏洞；修复 MySQL `DECIMAL` 主键加引号触发隐式转 `DOUBLE` 丢精度导致误删/漏扫的问题；修复 Kafka 丢失 Produce ACK（`DUPLICATE_SEQUENCE_NUMBER=46`）卡死和重试泄漏未关闭事务的问题；全面脱敏 `doctor`、CLI、Sidecar 与 `Debug` 输出中的内嵌 URI 密码和查询参数令牌。
3. **Iceberg v2 在线改名与字段 ID 保护**：在线 `RenameColumn` 及同批次 `DropColumn + AddColumn` 现严格按 `PARQUET:field_id` 保留或分配全新字段 ID，杜绝已删列旧数据“复活”或改名后历史列变 `NULL`。
4. **流式安全校验与类型化死信重投**：预检阶段拒绝流式作业配置 `overwrite_table` / `overwrite_partition`；恢复作业的首分片覆盖意图持久化落盘防崩溃重跑翻倍；`require_exact_once: true` 对所有 `AtLeastOnce` 目标生效；`deltaring dlq replay` 改为按源端真实 Arrow 类型解码 JSON，彻底解决时间列重投失败和 `transform.privacy` `hmac_int64` 哈希不一致问题。

发布前最终实测数据：
- **1,055 项全仓自动化测试通过**（1,051 项标准测试 + 4 项端到端进程测试），**0 失败**
- **497 个生产 `.rs` 源码文件**全部满足 `<= 400` 生产行，0 处越界
- **10/10 单特性隔离编译** 与 **2/2 严格 Clippy（`-D warnings`）** 全部 **0 警告**
- **Linux（`x86_64` / `aarch64`）、Windows CI、多架构 GHCR `0.4.0` 与 GitHub Release** 全部绿灯

---

## 三、3 分钟上手 `v0.4.0`

下载 Linux 预编译 `release-max` 二进制（支持 `x86_64` 与 `aarch64`）或拉取多架构容器镜像：

```bash
TAG=v0.4.0
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

进一步查阅：
- [3 分钟快速上手与 Docker Demo](/zh/guide/quickstart)
- [16 个连接器完整参考手册](/zh/guide/connectors)
- [可复现性能基准与三机网络边界说明](/zh/guide/benchmarks)
