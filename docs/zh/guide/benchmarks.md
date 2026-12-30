# 性能基准与适用边界

下方所有数据均可直接通过仓库 [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks) 中的脚本在 Linux 机器上一键复现。

---

## 独立容器隔离实测数据（`ff05e76`）

![DeltaRing 与 Debezium + Kafka 端到端性能实测对比图](/images/benchmark-comparison.svg)
<sub>上图与下表均基于同一台 8 核云机上的 `ff05e76`（`release-max` + `jemalloc`，`TARGET_CPU=none`，2026-12-30）实测结果。</sub>

**测试机器**：8 核 `AMD EPYC 9754` / `30.47 GiB` 内存，Ubuntu 24.04.5（Linux `6.8.0-149`），Docker `29.10.2`，各组件分别运行在独立 Docker 容器中。
- **PostgreSQL 16 跑道（`prod`）**：`1,000` 万行全量快照 + `50` 万次混合 `INSERT / UPDATE / DELETE` 实时 CDC，结束后严格比对总行数与金额汇总。
- **MySQL 8.0 跑道（`prod` 与 `medium`）**：`MySQL 8.0` → `DeltaRing` → `ClickHouse 24` 独立 3 容器隔离，分别跑通 `1,000` 万 + `50` 万及 `100` 万 + `10` 万 Binlog CDC + 65,536 分桶指纹对账，与源库精确一致。

| 实测跑道 | 全量吞吐 | 全量耗时 | 实时 CDC 追平 | 同步容器峰值内存（均值） | 对比与说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → Iceberg v2（32 表，1,000 万）** | **`1,892,251 rows/s`** | **`5.29 s`** | **`1,638.3 ms`** | **`400.5 MiB`**（`258.0 MiB`） | 较 `v0.4.1` 提速 **`+36.6%`**；免 JVM 合并 **`4.66 s`** |
| **PG → ClickHouse（32 表，1,000 万）** | **`1,679,256 rows/s`** | **`5.96 s`** | **`1,995.5 ms`** | **`604.3 MiB`**（`328.0 MiB`） | 比 Debezium+Kafka 全量快 **`32.4x`**、CDC 快 **`4.1x`**、峰值内存省 **`8.7x`**；对账 **`3.07 s`**（较 `46.09 s` 快 **`15.0x`**） |
| Debezium + Kafka（32 表，1,000 万） | `51,762 rows/s` | `193.19 s` | `8,160.9 ms` | `5,253.5 MiB`（`3,790.2 MiB`） | 同机对照组（`Kafka -Xmx2g`、`Connect -Xmx4g`、`tasks.max=4`） |
| **PG → Iceberg v2（单表，1,000 万）** | **`872,925 rows/s`** | **`11.46 s`** | **`2,836.2 ms`** | **`414.6 MiB`**（`272.9 MiB`） | 较 `v0.4.1` 提速 **`+32.9%`**；合并 **`4.63 s`** |
| **PG → ClickHouse（单表，1,000 万）** | **`789,260 rows/s`** | **`12.67 s`** | **`2,761.8 ms`** | `1,406.0 MiB`*（`309.9 MiB`） | 比 Debezium 快 **`13.7x`**、CDC 快 **`3.1x`**；对账 **`6.57 s`**（较 `70.70 s` 快 **`10.8x`**） |
| **MySQL 8.0 → ClickHouse（单表，1,000 万）** | **`737,990 rows/s`** | **`13.55 s`** | **`122.4 ms`** | `1,406.0 MiB`*（`307.3 MiB`） | `352.7 MiB/s`；实时 CDC `93.8k events/s`；对账 **`2.98 s`** |
| **PG → Iceberg S3（单表，1,000 万，SeaweedFS）** | **`707,164 rows/s`** | **`14.14 s`** | **`3,118.4 ms`** | **`383.0 MiB`**（`215.5 MiB`） | 较 `v0.4.1` 提速 **`+33.8%`**；对象存储合并 **`6.73 s`** |
| Debezium + Kafka（单表，1,000 万） | `57,679 rows/s` | `173.38 s` | `8,665.2 ms` | `5,424.1 MiB`（`4,583.6 MiB`） | 同机对照组（`Kafka -Xmx2g`、`Connect -Xmx4g`） |
| **MySQL 8.0 → ClickHouse（`medium`：100 万 + 10 万）** | **`671,565 rows/s`** | **`1.49 s`** | **`124.1 ms`** | **`81.37 MiB`**（`78.88 MiB`） | 较 `v0.4.1`（`224,293 rows/s`）提速 **`3.0x`**；对账 **`0.64 s`**（较 `5.29 s` 快 **`8.3x`**） |

<sub>`*` 内存峰值如实说明：单表 `1,000` 万行 ClickHouse 与 MySQL 跑道平均 RSS 仍仅 `307–310 MiB`，但 500 ms 采样抓到过一次 `1,405.95 MiB` 的瞬时峰值（仍比 Debezium+Kafka 峰值低 `3.9x`、均值低 `14.8x`）。</sub>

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
