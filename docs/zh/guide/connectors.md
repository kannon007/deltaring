# 连接器总览与能力矩阵

DeltaRing 在单个纯 Rust 二进制中开箱内置 **16 个生产连接器**（MongoDB 通过独立 `deltaring-mongo-sidecar` 进程隔离，Oracle / SQL Server 通过 ADBC/IPC Sidecar 隔离）。

每个连接器独立页面均采用统一结构：**核心能力 → 前置准备与权限 → Source 参数表与示例 → Sink 参数表与示例**，全部 YAML 字段与默认值均逐项核对自 `crates/deltaring-connector/src/job/*.rs`。

---

## 能力总览矩阵

| 分类 | 连接器 | `kind` | 源端 | 目标端 | 实时 CDC | 目标端交付等级 | 整表覆盖 | 局部列更新 | 在线 DDL |
| :--- | :--- | :--- | :---: | :---: | :---: | :--- | :---: | :---: | :---: |
| **数据库** | [PostgreSQL](/zh/connectors/postgres) | `postgres` | 是 | 是 | 逻辑复制 (`pgoutput`) | `SingleTxnLedger` / `Prepared2Pc` | 批模式 | 是 | 是 |
| **数据库** | [MySQL 与 MariaDB](/zh/connectors/mysql) | `mysql` | 是 | 是 | Binlog (GTID) | `SingleTxnLedger` / `Xa2Pc` | 批模式 | 是 | 是 |
| **数据库** | [MongoDB](/zh/connectors/mongodb) | `mongodb` | 是 | 是 | Change Streams | `IdempotentReplay` | 批模式 | 是 | 是 |
| **数据库** | [Oracle / SQL Server](/zh/connectors/oracle-mssql) | `oracle` / `mssql` | 是 | 是 | Sidecar / 水位 | `IdempotentReplay`（有主键） | 批模式 | 是（有主键） | 是 |
| **数据库** | [自定义 Sidecar](/zh/connectors/oracle-mssql#自定义-ipc-sidecar-kind-sidecar) | `sidecar` | 是 | 是 | 可配置 | `IdempotentReplay` / `AtLeastOnce` | 批模式 | 否 | 是 |
| **数据湖** | [Apache Iceberg v2](/zh/connectors/iceberg) | `iceberg` | 批 | 是 | 否 | `AtomicCas` | 批模式 | 否 | 是 |
| **数据湖** | [Iceberg REST Catalog](/zh/connectors/iceberg-rest) | `iceberg_rest` | 批 | 是 | 否 | `AtomicCas` | 批模式 | 否 | 是 |
| **数据湖** | [对象存储文件 (Files)](/zh/connectors/files) | `files` | 批 | 是 | 否 | `AtomicCas`（仅追加） | 否 | 否 | 是 |
| **OLAP / 数仓** | [ClickHouse](/zh/connectors/clickhouse) | `clickhouse` | 批 | 是 | 否 | `IdempotentReplay` | 批模式 | 否 | 是 |
| **OLAP / 数仓** | [Apache Doris / StarRocks](/zh/connectors/doris-starrocks) | `doris` / `starrocks` | 批 | 是 | 否 | `TwoPhase`（Stream Load） | 仅 0 行 | 否 | 是 |
| **OLAP / 数仓** | [Google BigQuery](/zh/connectors/bigquery) | `bigquery` | 批 | 是 | 否 | `IdempotentReplay` (`load_job`) / `AtLeastOnce` (`streaming_insert`) | 批模式 | 否 | 是 |
| **OLAP / 数仓** | [Snowflake](/zh/connectors/snowflake) | `snowflake` | 批 | 是 | 否 | `IdempotentReplay` | 批模式 | 否 | 是 |
| **流消息** | [Apache Kafka 与 SR](/zh/connectors/kafka) | `kafka` | 流 | 是 | 原生流 | `Idempotent` / `Transactional` | 否 | 否 | 是 |
| **流消息** | [NATS JetStream](/zh/connectors/nats) | `nats` | 是 | 是 | JetStream Pull | `IdempotentReplay`（`Nats-Msg-Id`） | 否 | 否 | 是 |
| **搜索** | [Elasticsearch / OpenSearch](/zh/connectors/elasticsearch) | `elasticsearch` / `opensearch` | 批 | 是 | 否 | `IdempotentReplay` | 批模式 | 可选 | 是 |
| **缓存** | [Redis 与 Valkey](/zh/connectors/redis) | `redis` | 批 / 流 | 是 | `stream_cdc` (`XREAD`) | `IdempotentReplay`（Hash/JSON）/ `AtLeastOnce`（Stream） | 否 | 仅 Hash | 是 |
| **HTTP** | [HTTP 批量写入 / Webhook](/zh/connectors/http) | `http` | 否 | 是 | — | `IdempotentReplay`（配去重头）/ `AtLeastOnce` | 否 | 否 | 是 |

---

## 目标端通用参数

所有 Sink 连接器均支持以下公共字段：

| 参数 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- |
| `drop_column_policy` | `string` | `keep_nullable` | 上游删列处理策略：`keep_nullable`（保留为可空列）、`drop_column`（同步删列）或 `fail`（报错停止）。 |
| `require_exact_once` | `bool` | `false` | 设为 `true` 时，预检阶段拒绝所有 `AtLeastOnce` 目标端（如 `bigquery` `streaming_insert`、`redis` `stream`、未配去重头的 `http` 或无主键 `SingleTxnLedger`）。 |
| `connect_timeout_ms` | `u64` | `5000` | 建立网络连接超时（毫秒，`> 0`）。 |
| `io_timeout_ms` | `u64` | `10000` / `30000` / `60000` | 读写 / HTTP 请求超时（毫秒，`> 0`）。 |
| `tls` | `object` | `null` | 统一纯 Rust `rustls` TLS 配置（见 [job.yaml 全局配置参考](/zh/guide/job-yaml-reference#环境变量与统一-tls-tls)）。 |

> **流式覆盖限制**：`write_mode: overwrite_table` 与 `overwrite_partition:<value>` 仅适用于批模式（`full_snapshot`、`incremental_batch`），在流式模式（`snapshot_then_cdc`、`cdc_only`）下会在预检阶段直接拒绝，请使用 `upsert` 或 `append`。

---

## 生产配置模板

仓库 [`examples/jobs/`](https://github.com/kannon007/deltaring/tree/main/examples/jobs) 与 [`.env.example`](https://github.com/kannon007/deltaring/blob/main/examples/jobs/.env.example) 提供 12 套可直接运行的常见端到端生产配置。
