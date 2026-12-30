# DeltaRing

[English](README.md) | **简体中文**

[![CI](https://github.com/kannon007/deltaring/actions/workflows/ci.yml/badge.svg)](https://github.com/kannon007/deltaring/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/kannon007/deltaring)](https://github.com/kannon007/deltaring/releases)
[![Docs](https://img.shields.io/badge/docs-%E5%9C%A8%E7%BA%BF%E6%96%87%E6%A1%A3-0ea5e9.svg)](https://kannon007.github.io/deltaring/zh/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.95%2B-orange.svg)](rust-toolchain.toml)

**单个纯 Safe Rust 二进制文件，免 Kafka、免 Spark、免 JVM：把 PostgreSQL / MySQL 实时 CDC 直接同步到 Apache Iceberg v2、ClickHouse 与 Apache Doris / StarRocks。**

DeltaRing 是基于 **Safe Rust + Apache Arrow (`60.2`) + DBSP $\mathbb{Z}$-set 代数** 构建的零序列化流批一体增量同步与有状态计算引擎，单进程内置 **16 类纯 Rust 连接器**。

---

## 一键可复现的性能实测（`1,000` 万行全量 + `50` 万次实时 CDC）

![DeltaRing 与 Debezium + Kafka 端到端性能实测对比图](docs/public/images/benchmark-comparison.svg)

> 在 **8 核 `AMD EPYC 9754` / `30.5 GiB` 内存 Linux 云机**上各组件独立 Docker 容器隔离实测，每条赛道结束后均严格核对 `COUNT(*)` 与 `SUM(amount)` 精确一致；对照组分配充足 JVM 堆（`Kafka -Xmx2g`、`Connect -Xmx4g`、`tasks.max=4`）。一键复现：`python3 benchmarks/run_bench.py --preset prod --tracks all`，详见下方[完整实测明细](#原生-linux-云机实测对比1000-万行全量--50-万次实时-cdc)与 [benchmarks/README.md](benchmarks/README.md)。

---

## 为什么选择 DeltaRing？

![传统多组件 JVM 同步链路与 DeltaRing 单二进制架构对比图](docs/public/images/architecture-comparison.svg)

- **单二进制、多核多表高吞吐**：一份 `job.yaml` 直接拉起单个 OS 进程（`deltaring run job.yaml`），无需维护 JVM 堆内存、Kafka 集群或 Flink 作业集群。离线批作业跑完核对账本即 `exit(0)`；实时流作业单进程复用 1 条连接同步同库 `200+` 张表，内置按表并行准备 + Group-Commit 合并落盘（8 核实测提速 **`5.00x` 纯 CPU / `6.13x` 真实落盘**）。
- **免 JVM 直写 Iceberg v2 + 分区并行编码与合并**：直接向本地或 S3 HTTPS（`If-None-Match` 原子 CAS）并发编码写入多分区 Parquet（宽表 8 分区提速 **`4.13x` CPU / `3.13x` 落盘**）与 Equality Delete 文件，并用 `deltaring compact` 自动合并碎文件与清理过期孤儿文件，无需 Spark。
- **零哈希表直写 OLAP + 流批逐比特确定性**：DBSP Z-set `+1 / -1` 直接映射 ClickHouse `CollapsingMergeTree`（`ArrowStream`）与 Doris / StarRocks `__op` 两阶段 Stream Load。同一拓扑在流态（`batch=64`）与批态（`batch=16,384`）下输出逐字节一致。
- **检查点镜像自愈 + 600 组确定性仿真验证**：支持 `state.checkpoint_mirror` 将检查点双写至本地副盘或 S3，主盘损坏或清空时读时自动拉回修复；经 200 种子确定性仿真（600 组崩溃、盘损、掉应答故障注入）逐行核对 100% 通过。脏行通过 1-bit `dlq_mask` 隔离至滚动 Zstd Parquet 死信，每批次强制校验五项行数守恒账本，全链路内置纯 Rust `rustls` TLS 1.2/1.3 与 mTLS。

---

## 3 分钟快速体验

### 1. 直接下载预编译二进制或拉取镜像

```bash
# Linux x86_64 / aarch64 预编译包（兼容 glibc 2.36+，内含 deltaring / deltaringd / deltaring-mongo-sidecar）
TAG=v0.4.1
ARCH=$(uname -m)
curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz

# 或拉取多架构 GHCR 容器镜像（linux/amd64 + linux/arm64）
docker pull ghcr.io/kannon007/deltaring:latest
```

### 2. 本地一键运行实时 CDC Demo（Docker Compose）

**PostgreSQL 16 -> Apache Iceberg v2（零 JVM）：**

```bash
cd examples/quickstart/pg-to-iceberg
docker compose up -d

# 在 Postgres 插入数据，观察实时 Iceberg v2 写入与碎文件合并预演
docker compose exec postgres psql -U postgres -d postgres -c \
  "INSERT INTO public.orders (order_id, symbol, amount, status) VALUES (4, 'AVAX-USD', 310.0, 'filled');"
docker compose exec deltaring deltaring status /etc/deltaring/job.yaml --json
docker compose exec deltaring deltaring compact /etc/deltaring/job.yaml --dry-run --json
```

**PostgreSQL 16 -> ClickHouse 24（`CollapsingMergeTree`）：**

```bash
cd examples/quickstart/pg-to-clickhouse
docker compose up -d

docker compose exec clickhouse clickhouse-client --database analytics \
  --query "SELECT order_id, symbol, amount, status FROM orders FINAL ORDER BY order_id"
docker compose exec deltaring deltaring reconcile /etc/deltaring/job.yaml --format json
```

完整图文步骤见 [docs/zh/guide/quickstart.md](docs/zh/guide/quickstart.md) 或 [在线文档](https://kannon007.github.io/deltaring/zh/guide/quickstart)。

---

## 支持的数据源、目标与拓展能力

全部数据库、消息队列、湖仓、Webhook 与 HTTP 外呼均原生支持统一 **`rustls`（`ring` 后端）TLS 1.2/1.3 与 mTLS**、共享 Keep-Alive 连接池同步 HTTP/HTTPS（`ureq`）以及 `${ENV:...}` 凭据自动脱敏。

| 数据系统 / 协议 | 源端能力（Source） | 目标端能力与提交语义（Sink） | 接入方式 |
| :--- | :--- | :--- | :--- |
| **PostgreSQL 12–16+ 及云原生 PG** | TLS `SSLRequest` + `SCRAM-SHA-256`/`MD5`、RDS/PolarDB/Supabase/Neon/openGauss 适配与 `startup_options`、`pg_stats`/无主键分片、流式 `COPY BINARY/TEXT`、`pgoutput` v1/v2 二进制 OID 白名单、TOAST 缓存、`BufferedCdcStream` | 微批 SQL 与 `COPY BINARY` 暂存归并（`SingleTxnLedger` / `Prepared2Pc`）、长尾类型强转、孤儿 `UNLOGGED` 表回收 | 原生 Safe Rust |
| **MySQL 5.6–8.4 / MariaDB / 云原生 MySQL** | TLS `CLIENT_SSL` + `caching_sha2_password`、按握手能力协商兼容 MySQL 5.6+（不拖累 8.0+）、自动识别 MariaDB 10/11 GTID / TiDB / OceanBase / PolarDB、`O(1)` 范围分片、直写 Arrow Binlog Row v2 / GTID / Zstd、`BufferedCdcStream` | `ON DUPLICATE KEY UPDATE`、局部列更新、在线安全改表（`SingleTxnLedger` / `Xa2Pc`） | 原生 Safe Rust |
| **Apache Iceberg v2、REST 与 Hive 文件** | 本地盘与统一 S3/OSS/COS/R2/MinIO（IAM/IMDSv2/IRSA、path/virtual-hosted）、Iceberg REST（OAuth2/SigV4/vended creds：Glue/S3 Tables/Polaris/Lakekeeper/Nessie/Unity）、隐藏分区、MoR 读取、Hive Parquet/JSONL/CSV | 4 路流式 Parquet 与 Equality Delete 上传、`AtomicCas`（`If-None-Match` / OSS 禁止覆盖）、`deltaring compact`、Hive 分区 `files` 写出 | 原生 Safe Rust |
| **ClickHouse 22.8–24+** | 连接池 HTTPS 键集分片 `ClickHouseSource`（`FORMAT ArrowStream`），原生兼容 `C1` 对账 | 4 路并行 `ArrowStream` POST；Z-set `+1/-1` 零哈希表直映 `CollapsingMergeTree` / `VersionedCollapsingMergeTree`、`ReplacingMergeTree`、去重令牌防重 | 原生 Safe Rust |
| **Apache Doris / StarRocks** | 并行分片 `OlapSource`（TLS） | 多 FE 自动故障切换、实时 `DESCRIBE` 反射、自动动态日期分区、零哈希 `__op` 连接池 HTTP/HTTPS `TwoPhase` Stream Load | 原生 Safe Rust |
| **Apache Kafka 3.9+ 与 Schema Registry** | 纯 Rust 线协议 + TLS（零 `rdkafka`）、`SASL/PLAIN` 与 `SCRAM-SHA-256`、`None/Snappy/LZ4/Zstd`、`READ_COMMITTED`、5 类编解码 + Confluent/Redpanda/Karapace Schema Registry（纯 Rust Avro/Protobuf/JSON Schema） | 幂等与事务 `Produce`（`IdempotentReplay` + `InFlightEpochFence`）与 Schema Registry 编码 | 原生 Safe Rust |
| **Elasticsearch / OpenSearch** | PIT / `search_after` 切片 HTTPS 批读源（`watermark_field`、Basic / API Key / Bearer / SigV4 `es`/`aoss`） | 并发连接池 HTTPS `_bulk` NDJSON 写入（确定性 `_id`、`+1`/`-1` 增删改、`429` 局部重试） | 原生 Safe Rust |
| **Redis / Valkey** | 同步流水线 RESP2/RESP3 TCP+`rustls` 与 Cluster CRC16（`SCAN` 快照 + Redis Streams `XREAD` 实时 CDC） | 流水线 `HASH` / `JSON` 字符串 / `XADD` Stream 写入（`-1` 转 `DEL`、模板键名、可选 TTL） | 原生 Safe Rust |
| **NATS JetStream** | 同步 TCP+`rustls` JetStream Pull 源（`durable_consumer`、`ack_wait_ms`、列式编解码） | `Nats-Msg-Id` 去重 JetStream 写入 | 原生 Safe Rust |
| **Google BigQuery** | 纯 HTTPS REST（`tabledata.list` 并行偏移与 `watermark_column` 查询分页；RS256 SA JWT / GCE / Bearer；零 gRPC） | 免费多段/断点续传 Parquet 与 NDJSON Load Job（`jobId` 去重 + 暂存表 `MERGE INTO`）或 `streaming_insert`（仅追加） | 原生 Safe Rust |
| **Snowflake** | 纯 HTTPS SQL REST API v2（`watermark_column` 分片读；Key-Pair RS256 JWT；零 gRPC） | `direct_sql` 或高吞吐 `external_s3_stage` Parquet `COPY INTO` / `MERGE INTO`（`requestId` 去重） | 原生 Safe Rust |
| **HTTP / Webhook 批量推送** | — | 并发连接池 HTTPS `POST`/`PUT`（`json_array` / `ndjson` / `cdc_json`、Basic / Bearer / API Key / `HMAC-SHA256`、`Idempotency-Key`、重试） | 原生 Safe Rust |
| **MongoDB 7** | 独立 `deltaring-mongo-sidecar`（官方驱动 `mongodb = "=3.6.0"` + `bson 3.1`、TLS、`SCRAM-SHA-256`、ExtJSON v2 与 `Decimal128`、`--doctor`）、混合 `_id` 分片、Change Streams `resumeAfter` | 幂等有序 `bulkWrite` + `InFlightEpochFence` | 独立 IPC Sidecar |
| **Oracle / SQL Server** | `AdbcDialectSource`（子进程隔离）、Oracle `AS OF SCN`/`ROWID`、MSSQL `SNAPSHOT`/`MIN_ACTIVE_ROWVERSION()-1`、分块 LOB + 1-bit 死信、CDC Sidecar 协议 | 方言 `MERGE INTO` / `DELETE` / 暂存表（`AdbcDialectSink`） | ADBC + IPC Sidecar |

### 内置计算、合规与运维模块

- **有状态 ANSI `SELECT` SQL**：`INNER`/`LEFT JOIN`、防未来函数 `AS OF JOIN`（`t_right <= t_left`）、`TUMBLE`/`HOP` 事件时间窗口、`ROW_NUMBER() = 1` 去重、水位 State TTL 与 `deltaring eject` 一键导出纯 Safe Rust。
- **无状态多列 Wasm v2**：Arrow C ABI v2 零拷贝插件，支持 `SIGHUP` `< 5 ms` 热换（示例见 [examples/wasm-guest-v2](examples/wasm-guest-v2)）。
- **流式零拷贝隐私脱敏（`C2`）**：基于硬件加速 HMAC 的跨表外键一致令牌化、保格式掩码、JSON 路径脱敏与跨重启持久化 `NewColumnPolicy`（`allow | mask_default | pause_table`）。
- **HTTPS 微批外呼（`P4`）与影子对比沙盒（`C3`）**：64 行合批 Keep-Alive HTTPS 增广 + 单会话硬配额 + L0 录播缓存，支持 `deltaring shadow-diff` 零写生产表、零外呼扣费验证新版逻辑。

---

## 常用 CLI 命令

```bash
deltaring doctor job.yaml                          # 上线前预检 TLS、复制权限、槽位、主键与磁盘余量
deltaring dry-run job.yaml --limit 20              # 抽样试跑源端与转换逻辑（不写目标库、不改检查点）
deltaring run job.yaml                             # 启动批作业（跑完退出 0）或流作业（前台运行交由 systemd/Docker）
deltaring diff v1.yaml v2.yaml                     # 改版前离线检查配置与状态快照兼容性
deltaring status job.yaml --json                   # 读取原子 status.json 查看延迟与五项行数守恒账本
deltaring dlq list job.yaml --limit 50             # 查看滚动 Zstd Parquet 死信记录
deltaring dlq replay --job job.yaml --table t      # 修复下游后重投死信
deltaring recover-table job.yaml --table public.t  # 单表追平被隔离的故障表，免整库重导
deltaring reconcile job.yaml --format json --repair # 65,536 分桶同态指纹对账与单桶热修
deltaring compact job.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans
deltaring shadow-diff --baseline v1.yaml --candidate v2.yaml --fail-on-diff
```

生产 YAML 模板（12 套）：[pg_to_iceberg_tls.yaml](examples/jobs/pg_to_iceberg_tls.yaml) · [mysql_to_clickhouse.yaml](examples/jobs/mysql_to_clickhouse.yaml) · [mysql_to_doris.yaml](examples/jobs/mysql_to_doris.yaml) · [kafka_to_postgres.yaml](examples/jobs/kafka_to_postgres.yaml) · [mongo_to_iceberg.yaml](examples/jobs/mongo_to_iceberg.yaml) · [pg_reconcile_and_shadow.yaml](examples/jobs/pg_reconcile_and_shadow.yaml) · [pg_to_elasticsearch.yaml](examples/jobs/pg_to_elasticsearch.yaml) · [pg_to_redis.yaml](examples/jobs/pg_to_redis.yaml) · [pg_to_bigquery.yaml](examples/jobs/pg_to_bigquery.yaml) · [pg_to_snowflake.yaml](examples/jobs/pg_to_snowflake.yaml) · [kafka_sr_to_http.yaml](examples/jobs/kafka_sr_to_http.yaml) · [nats_to_iceberg_rest.yaml](examples/jobs/nats_to_iceberg_rest.yaml)。

---

## 原生 Linux 云机实测对比（`1,000` 万行全量 + `50` 万次实时 CDC）

以下端到端数据在 **8 核 `AMD EPYC 9754` / `30.5 GiB` 内存 Linux 云机**（`Ubuntu 24.04.5`、Linux `6.8.0-149`、Docker `29.10.2`、DeltaRing commit `ff05e76`、通用可移植构建 `TARGET_CPU=none` + `release-max` + `jemalloc`）上实测，覆盖 **PostgreSQL 16（`REPLICA IDENTITY FULL`）** 与 **MySQL 8.0（GTID Binlog）** `1,000` 万行全量快照 + `50` 万次混合 `INSERT`/`UPDATE`/`DELETE` 实时变更，并强制核对 `COUNT(*)` 与 `SUM(amount)` 精确一致。完整方法与一键复现脚本见 [benchmarks/README.md](benchmarks/README.md)。

| 跑道（`prod`：`1,000` 万快照 + `50` 万实时 CDC） | 容器数 | 冷启动 | 全量吞吐 | CDC 尾部追平延迟 | 峰值同步内存 | 均值同步内存 | 精确核对 |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **DeltaRing: PG -> Iceberg v2（32 表）** | `1` | `2.88 s` | **`1,892,251 rows/s`**（`5.29 s`，`252.1 MiB/s`） | **`1,638.3 ms`**（`109.8k/s`） | **`400.5 MiB`** | `258.0 MiB` | ✅ PASS（`compact 4.66 s`） |
| **DeltaRing: PG -> ClickHouse（32 表）** | `1` | `2.84 s` | **`1,679,256 rows/s`**（`5.96 s`，`223.7 MiB/s`） | **`1,995.5 ms`**（`104.2k/s`） | **`604.3 MiB`** | `328.0 MiB` | ✅ PASS（`reconcile 3.07 s`） |
| **Debezium 3.7 + Kafka 3.9 + CH 1.7（32 表，`tasks.max=4`）** | `2` | `15.67 s` | `51,762 rows/s`（`193.19 s`） | `8,160.9 ms`（`41.3k/s`） | `5,253.5 MiB` | `3,790.2 MiB` | ✅ PASS |
| **DeltaRing: PG -> Iceberg v2（单表）** | `1` | `4.18 s` | **`872,925 rows/s`**（`11.46 s`，`123.7 MiB/s`） | **`2,836.2 ms`**（`107.1k/s`） | **`414.6 MiB`** | `272.9 MiB` | ✅ PASS（`compact 4.63 s`） |
| **DeltaRing: PG -> ClickHouse（单表）** | `1` | **`0.67 s`** | **`789,260 rows/s`**（`12.67 s`，`111.8 MiB/s`） | **`2,761.8 ms`**（`109.4k/s`） | `1,406.0 MiB`* | **`309.9 MiB`** | ✅ PASS（`reconcile 6.57 s`） |
| **DeltaRing: MySQL 8.0 -> ClickHouse（单表）** | `1` | **`0.26 s`** | **`737,990 rows/s`**（`13.55 s`，`352.7 MiB/s`） | **`122.4 ms`**（`93.8k/s`） | `1,406.0 MiB`* | **`307.3 MiB`** | ✅ PASS（`reconcile 2.98 s`） |
| **DeltaRing: PG -> Iceberg S3（单表，SeaweedFS）** | `1` | **`0.67 s`** | **`707,164 rows/s`**（`14.14 s`，`100.2 MiB/s`） | **`3,118.4 ms`**（`100.5k/s`） | **`383.0 MiB`** | `215.5 MiB` | ✅ PASS（`compact 6.73 s`） |
| **Debezium 3.7 + Kafka 3.9 + CH 1.7（单表）** | `2` | `12.73 s` | `57,679 rows/s`（`173.38 s`） | `8,665.2 ms`（`45.3k/s`） | `5,424.1 MiB` | `4,583.6 MiB` | ✅ PASS |

<sub>同机 ClickHouse 对比（`ff05e76`）：32 表场景下 DeltaRing **全量吞吐快 `32.4x`、实时 CDC 追平快 `4.1x`、峰值内存省 `8.7x`**（`604.3` vs `5,253.5 MiB`）；65,536 分桶对账 `reconcile` 从 `v0.4.1` 的 `46.09 s` 降至 **`3.07 s`（快 `15.0x`）**。单表场景下 **全量吞吐快 `13.7x`、CDC 追平快 `3.1x`**，对账从 `70.70 s` 降至 **`6.57 s`（快 `10.8x`）**。<br/>**`*` 内存峰值如实说明**：单表 `1,000` 万行 ClickHouse 与 MySQL 跑道平均 RSS 仍仅 **`307–310 MiB`**，但 500 ms 采样抓到过一次 `1,405.95 MiB` 的瞬时峰值（仍比 Debezium+Kafka 峰值低 `3.9x`、均值低 `14.8x`）。<br/>**MySQL 8.0 -> ClickHouse 24**（`medium`：100 万全量快照 + 10 万混合 Binlog CDC）：**`671,565 rows/s`**（`1.49 s`，较 `v0.4.1` 的 `224,293 rows/s` 提速 **`3.0x`**），CDC **`124.1 ms`**，峰值内存 **`81.37 MiB`**，对账 **`0.64 s`**（较 `5.29 s` 快 **`8.3x`**）。<br/>**代码精简与安全指标（`ff05e76`）**：全仓 `570` 个源文件共 `154,055` 行生产代码（全部 `<= 400` 行），仅保留 **`1` 处 `unsafe`**（`crates/deltaring-state/src/prefetch.rs`，`48` 行；`deltaring-wasm` 已启用 `#![forbid(unsafe_code)]`）。</sub>

### 微内核、多核扩展与确定性仿真验证

| 测试与验证项 | 实测结果 | 说明 |
| :--- | :--- | :--- |
| **跨线程微批环网延迟**（`rtrb` SPSC，`batch=64`） | **`P50 = 4.10 µs`** · **`P99 = 4.70–5.30 µs`** | 红线 `< 2,000 µs` |
| **百万 Key 有状态算子单核吞吐**（`1,048,576` Key） | 中位数 **`5.73 M rows/s`**（峰值 **`6.17 M/s`**） | 单核 SoA 零序列化直算 |
| **32 组 `VNode` 页式 CoW 快照冻结**（百万 Key） | 冻结 **`5.3–6.7 µs`** · 页拷贝 **`2.73%`** | 强一致 `Read-Your-Writes` |
| **多表并行准备 + Group-Commit**（8 核 vs 单核） | **`5.00x`** 纯 CPU（200 表）· **`6.13x`** 真实落盘（64 表） | 零 `tokio` 同步线程池 + 2 次原子刷盘（[台账](docs/S0_PROFILING_LEDGER.md)） |
| **单大表 8 分区 Iceberg 并行编码**（8 核 vs 单核） | **`4.13x`** 纯 CPU · **`3.13x`** 真实落盘 | 零分配分区索引分组 + 并发 Parquet 编码 |
| **流批逐比特确定性**（`batch=64` vs `16,384`） | **`100%` 逐字节一致**（`0x9486fd006a4258e9`） | 含脏行、撤回、心跳与改表 |
| **确定性故障仿真（DST）**（`DELTARING_DST_SEEDS=200`） | **600 组故障场景 `4/4` 全通过**（`92.23s`） | 覆盖主盘损毁/清空、镜像断写、2PC/CAS 掉应答与重启（单种子 `0.42s` 复现） |
| **连接器热路径与 200 表 VOQ** | 直通 **`870 M/s`** · `__op` **`296 M/s`** · VOQ-200 **`141 M/s`** · PG 解码 **`8.50 M/s`** · C2 脱敏 **`8.83 M/s`** | 零拷贝 Arrow `StringView` / `BinaryView` |
| **长稳防泄漏压测**（`T4 --release`，322 批次） | **`RSS 11.49 → 12.47 MiB`** · `0` 账本错 | 200 表 VOQ + Ring + GC + Sidecar + 外呼 |

---

## 使用手册与开发者文档

### 使用手册（[在线中文文档站](https://kannon007.github.io/deltaring/zh/)）
- [快速安装与 3 分钟本地 Demo](docs/zh/guide/quickstart.md)
- [`job.yaml` 全字段配置参考](docs/zh/guide/job-yaml-reference.md)
- [生产连接器接入指南（数据库 / 湖仓 / 搜索 / 缓存 / 云数仓）](docs/zh/guide/connectors.md)
- [生产运维、`systemd` 部署与常见排障](docs/zh/guide/operations.md)

### 架构设计与贡献者指南
- [贡献指南](CONTRIBUTING.md) · [更新日志](CHANGELOG.md) · [内核不变量指南](AGENTS.md)
- [目录架构与依赖 DAG](docs/architecture/DIRECTORY_DESIGN.md) · [异构连接器架构](docs/architecture/CONNECTOR_ARCHITECTURE.md) · [需求规格与研发路线](docs/REQUIREMENTS_AND_ROADMAP.md)
- [Sidecar IPC 协议（`DIPC` v1）](docs/SIDECAR_PROTOCOL.md) · [真实集成测试方案](docs/REAL_INTEGRATION_TEST_PLAN.md)

```bash
# 从源码编译与全量自测（Rust 1.95+）
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar
```

**开源许可**：[Apache License, Version 2.0](LICENSE)
