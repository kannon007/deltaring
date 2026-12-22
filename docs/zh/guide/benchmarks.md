# 性能基准与适用边界

下方所有数据均可直接通过仓库 [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks) 中的脚本在 Linux 机器上一键复现。

---

## 独立容器隔离实测数据（`v0.4.1` 基线）

![DeltaRing 与 Debezium + Kafka 端到端性能实测对比图](/images/benchmark-comparison.svg)
<sub>上图展示的是 `v0.3.0`（`83e656a`）对比基线；下表已更新为同规格机器上最新实测通过的 `v0.4.1`（`a082821`，`release-max` + `jemalloc`，`TARGET_CPU=none`）数据。</sub>

**测试机器**：8 核 `AMD EPYC 9754` / `30.48 GiB` 内存，Ubuntu 24.04（Linux `6.8`），Docker `29.10.2`，各组件分别运行在独立 Docker 容器中。
- **PostgreSQL 16 跑道（`prod`）**：`1,000` 万行全量快照 + `50` 万次混合 `INSERT / UPDATE / DELETE` 实时 CDC，结束后严格比对总行数与金额汇总。
- **MySQL 8.0 跑道（`medium`）**：`MySQL 8.0` → `DeltaRing` → `ClickHouse 24` 独立 3 容器隔离，`100` 万行全量 + `10` 万次 Binlog CDC + 65,536 分桶指纹对账，与 Oracle 基线精确一致。

| 实测跑道 | 全量吞吐 | 全量耗时 | 实时 CDC 追平 | 同步容器峰值内存 | 对比与说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse（32 表）** | **`1,458,492 rows/s`** | **`6.86 s`** | **`604.1 ms`** | **`480.4 MiB`**（均值 `442.5 MiB`） | 比 Debezium+Kafka 全量快 **27.3x**、CDC 快 **11.8x**、内存省 **11.3x**；对账 `46.09 s` |
| Debezium + Kafka（32 表，`v0.3.0` 基线） | `53,414 rows/s` | `187.22 s` | `7,109.9 ms` | `5,425.4 MiB` | 对照组（充足 JVM 堆 + 多任务并行写入） |
| **PG → Iceberg v2（32 表）** | **`1,384,945 rows/s`** | **`7.22 s`** | **`636.9 ms`** | **`489.7 MiB`**（均值 `314.3 MiB`） | 免 JVM 原地碎文件合并耗时 **`5.47 s`** |
| **PG → ClickHouse（单表）** | **`666,077 rows/s`** | **`15.01 s`** | **`2,429.7 ms`** | **`213.6 MiB`**（均值 `90.8 MiB`） | 比 Debezium（`4,026.0 MiB`）快 **12.0x**、CDC 快 **3.3x**、内存省 **18.8x**；对账 `70.70 s` |
| **PG → Iceberg v2（单表）** | **`657,061 rows/s`** | **`15.22 s`** | **`2,314.8 ms`** | **`264.4 MiB`**（均值 `198.3 MiB`） | 峰值内存较 `v0.2.0`（`1,724 MiB`）降 **85%**；合并 **`5.00 s`** |
| **PG → Iceberg S3（单表，SeaweedFS）** | **`528,715 rows/s`** | **`18.91 s`** | **`2,341.6 ms`** | **`358.2 MiB`**（均值 `203.4 MiB`） | 对象存储碎文件合并耗时 **`7.89 s`**；核对一致 |
| **MySQL 8.0 → ClickHouse 24**（`medium`：100 万 + 10 万 CDC） | **`224,293 rows/s`** | **`4.46 s`** | **`117.7 ms`** | **`37.14 MiB`**（均值 `29.61 MiB`） | 对账 `5.29 s`，精确一致（`1,030,001` 行；早期 `v0.3.0` 100 万 + 5 万 CDC 结果为 `903,805 rows/s`、`14.3 MiB`） |

---

## 在自己的机器上复现

`v0.4.1` 已将 `mysql-to-clickhouse` 与 `pg-to-iceberg-s3`（MinIO / SeaweedFS / S3）正式纳入标准化压测脚本：

```bash
git clone https://github.com/kannon007/deltaring.git && cd deltaring
bash benchmarks/gcp_setup.sh

# 运行全量赛道
python3 benchmarks/run_bench.py --preset prod --tracks all

# 或单独运行指定赛道
python3 benchmarks/run_bench.py --preset prod --tracks mysql-to-clickhouse
python3 benchmarks/run_bench.py --preset prod --tracks pg-to-iceberg-s3
```

---

## 单机回环压测 vs 三机分离生产网络

单机容器压测走回环网卡，延迟低、带宽高；在真实的**源库 → 同步机 → 目标库/对象存储**三机分离部署中，吞吐上限最终取决于 1 Gbps / 10 Gbps 物理网卡速率。在真实生产网络里，DeltaRing 带来的四个确定收益是：

1. **省 2~4 倍跨机带宽**：用 `COPY BINARY`、`pgoutput` 二进制、MySQL 原生 Binlog、ClickHouse `ArrowStream` 和 Zstd Parquet 取代 JSON/Avro 文本膨胀，同等网卡带宽能传输更多有效行。
2. **抗跨可用区 RTT 抖动**：逻辑主键分段流式拉取与双线程有界队列 `BufferedCdcStream` 解耦网络收发与下游提交。
3. **同步机成本省约 80%**：`14–325 MiB` 的常驻进程只需 2 核 1 GiB 小规格虚机，替代 16 GiB+ JVM 集群。
4. **突增流量内存平稳**：有界队列、流式 Parquet 合并（1,000 万行单表峰值 `331 MiB`）和 `limits.resource_guard.max_rss_bytes` 避免 GC 卡顿与 OOM。

高吞吐与低内存的核心实现原理可参阅 [DeltaRing 性能测试报告与核心实现原理](/zh/blog/deltaring-v0-3-0)。
