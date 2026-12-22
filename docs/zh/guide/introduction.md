# 什么是 DeltaRing？

**DeltaRing** 是一个基于 Safe Rust、**Apache Arrow（`60.2`）**与 **DBSP $\mathbb{Z}$-set 代数**构建的单二进制流批一体实时同步与有状态计算引擎。

与需要部署多节点 Kafka + Debezium + Spark/Flink 集群的重型同步架构不同，DeltaRing 严格采用 **一作业 = 一进程** 模型：一份声明式 `job.yaml` 直接拉起单个 OS 进程，零 JVM、零外部消息队列依赖，常驻内存低且可预期。

---

## 核心数据链路

每个 DeltaRing 作业均遵循统一的四段列式流水线：

```text
  Source（全量快照 / 增量 / 实时 CDC）
        │  Arrow RecordBatch + Z-set 权重（+1 / -1）+ 1-bit dlq_mask
        ▼
  Transform（可选：SQL · 隐私脱敏 · Wasm v2 · HTTPS 外调）
        │  纯同步确定性算子（零 .await、零墙钟读取）
        ▼
  Lowering 与纪元协调器（VOQ + EpochBarrier）
        │  校核五项行数守恒账本
        ▼
  Sink（原子 CAS / 两阶段提交 / 幂等重放）+ 检查点与双写镜像
```

---

## 五项核心工程保证

| 工程保证 | 生产中的实际效果 |
| :--- | :--- |
| **流批逐字节确定性** | 核心算子严格同步执行且禁止读取系统墙钟（事件时间仅来自 `FrameEnvelope.watermark_ts`）。同一计算拓扑跑在流式小批（`batch=64`）与批量大批（`batch=16,384`）上输出逐字节一致。 |
| **零序列化列式热路径** | 全程使用 Apache Arrow 列式内存（`StringView` / `BinaryView`）与固定 `64 字节` `FrameEnvelope`，配合原生二进制协议（`COPY BINARY`、`pgoutput`、MySQL Binlog、ClickHouse `ArrowStream`、Parquet）省去 JSON/Avro 编解码膨胀。 |
| **五项行数守恒与 1-bit 死信隔离** | 单行解析错误、数值溢出或非法日期绝不拖垮整批写入，也不会静默丢行。脏行通过 `1-bit dlq_mask` 写入滚动 Zstd Parquet 死信文件，每个 `EpochBarrier` 严格校验：<br>`source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`。 |
| **零重型原生依赖** | 全部 TLS/HTTPS 采用纯 Rust `rustls`（`ring` 后端）与连接池化 `ureq`，无 `openssl-sys`、`aws-lc-sys`、`rdkafka-sys`、`tonic` 与 `arrow-flight`；官方 MongoDB 驱动严格隔离于独立进程 `deltaring-mongo-sidecar`。 |
| **单进程自愈与内建运维工具** | 支持检查点双写本地副盘或 S3 并在磁盘损坏时自动修复、单表异常隔离不阻塞健康表、`< 5 ms` `SIGHUP` 热重载，并内置 `doctor`、`reconcile`、`compact` 与 `shadow-diff`。 |

---

## 读取模式（`read_mode`）与写入模式（`write_mode`）

### `read_mode`
- **`full_snapshot`**：按主键范围并发扫描匹配表，提交并核对五项行数账本后打印 JSON 摘要并以 `0` 退出。
- **`incremental_batch`**：从上次保存的位点 / 水位列 / Iceberg 快照续跑增量，完成后以 `0` 退出。
- **`snapshot_then_cdc`**：先并行拉取初始快照，无缝过渡重叠窗口，再驻留前台持续消费实时 CDC。
- **`cdc_only`**：从当前位点或已保存检查点直接流式消费 CDC（双表 `transform.join_route` 必填此模式）。

### `write_mode`
- **`upsert`** *（默认）*：新增、按主键更新并应用删除（`-1` 权重）。
- **`append`**：纯追加正权重数据（适合日志表、纯追加 `files` 或 ClickHouse `merge_tree`）。
- **`overwrite_table`** *（仅批模式）*：在分片 0 清空/替换目标表，其余分片顺次写入不重复清空；流式模式（`snapshot_then_cdc` / `cdc_only`）在预检阶段直接拒绝。
- **`overwrite_partition:<value>`** *（仅批模式）*：仅在支持分区覆盖的目标端生效；不支持的目标端与流式模式均在预检阶段拒绝。

---

## 适用场景与选型边界

**非常适合：**
- 业务库直连湖仓、OLAP 或云数仓（`PostgreSQL`/`MySQL`/`MongoDB` → `Iceberg v2`、`ClickHouse`、`Doris/StarRocks`、`BigQuery`、`Snowflake`、`Elasticsearch`、`Redis`）。
- 希望大幅降低运维与机器成本（单作业仅占 `14–325 MiB` 内存），用 `systemd` / Docker / Kubernetes 直接托管，不愿养 Kafka + Connect + Spark 集群的团队。
- 对数据一致性、跨表确定性脱敏和金融级 65,536 分桶对账有刚性要求的业务。

**仍建议使用 Kafka + Debezium 的场景：**
- 需要一个长期留存变更日志的公共事件总线，供十几个独立业务消费组各自按需回溯重放。
- 团队已有成熟的托管 Kafka Connect 平台与 Web 控制面，希望统一沿用现有体系。

---

## 下一步
- 跟随 [3 分钟快速上手](/zh/guide/quickstart) 跑通本地 Docker 演示。
- 查阅 [16 个连接器总览与能力矩阵](/zh/guide/connectors)。
- 查看 [可复现性能基准与三机网络说明](/zh/guide/benchmarks)。
