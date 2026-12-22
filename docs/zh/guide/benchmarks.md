# 性能基准与适用边界

下方所有数据均可直接通过仓库 [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks) 中的脚本在 Linux 机器上一键复现。

---

## 独立容器隔离实测数据（`v0.3.0` / `v0.4.0` 基线）

![DeltaRing 与 Debezium + Kafka 端到端性能实测对比图](/images/benchmark-comparison.svg)

**测试机器**：8 核 `AMD EPYC 9754`，各组件分别运行在独立 Docker 容器中。
- **PostgreSQL 16 跑道**：`1,000` 万行全量快照 + `50` 万次混合 `INSERT / UPDATE / DELETE` 实时 CDC，结束后严格比对总行数与金额汇总。
- **MySQL 8.0 跑道**：`MySQL 8.0` → `DeltaRing` → `ClickHouse 24` 独立 3 容器隔离，`100` 万行全量 + `5` 万次 Binlog CDC，与 Oracle 基线精确一致。

| 实测跑道 | 全量吞吐 | 全量耗时 | 实时 CDC 追平 | 同步容器峰值内存 | 对比与说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse（32 表）** | **`1,503,146 rows/s`** | **`6.65 s`** | **`907 ms`** | **`325 MiB`** | 比 Debezium+Kafka 快 **28.1x**，内存省 **16.7x** |
| Debezium + Kafka（32 表） | `53,414 rows/s` | `187.22 s` | `7,110 ms` | `5,425 MiB` | 对照组（充足 JVM 堆 + 多任务并行写入） |
| **PG → Iceberg v2（32 表）** | **`1,421,607 rows/s`** | **`7.03 s`** | **`1,164.5 ms`** | **`372.8 MiB`** | 免 JVM 原地碎文件合并耗时 **`5.69 s`** |
| **PG → ClickHouse（单表）** | **`795,718 rows/s`** | **`12.57 s`** | **`3,109.9 ms`** | **`189.2 MiB`**（均值 `68.5 MiB`） | 比 Debezium（`4,026 MiB`）快 **14.4x**，内存省 **21.3x** |
| **PG → Iceberg v2（单表）** | **`646,891 rows/s`** | **`15.46 s`** | **`2,863.5 ms`** | **`330.8 MiB`** | 峰值内存较 `v0.2.0`（`1,724 MiB`）降 **81%**；合并 `5.31 s` |
| **MySQL 8.0 → ClickHouse 24**（100 万 + 5 万 CDC） | **`903,805 rows/s`** | **`1.11 s`** | **`110 ms`** | **`14.3 MiB`** | 3 容器独立隔离，结果精确一致 |

---

## 在自己的机器上复现

`v0.4.0` 已将 `mysql-to-clickhouse` 与 `pg-to-iceberg-s3`（MinIO / SeaweedFS / S3）正式纳入标准化压测脚本：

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
