# DeltaRing 性能测试报告与核心实现原理

> **测试环境**：8 核 `AMD EPYC 9754`，各组件运行于独立隔离的 Docker 容器中。  
> **数据集**：PostgreSQL 16（`1,000` 万行全量快照 + `50` 万次混合 `INSERT / UPDATE / DELETE` 实时 CDC）与 MySQL 8.0（独立 3 容器，`100` 万行全量 + `5` 万次 Binlog CDC），测试结束后逐项核对总行数与金额汇总完全一致。

---

## 一、实测结果（一键可复现）

![DeltaRing 与 Debezium + Kafka 端到端性能实测对比图](/images/benchmark-comparison.svg)

| 实测跑道 | 全量吞吐 | 全量耗时 | 实时 CDC 追平 | 同步容器峰值内存 | 对比与说明 |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse（32 表）** | **`1,503,146 rows/s`** | **`6.65 s`** | **`907 ms`** | **`325 MiB`** | 对比 Debezium+Kafka：全量快 **28.1x**，内存省 **16.7x** |
| Debezium + Kafka（32 表） | `53,414 rows/s` | `187.22 s` | `7,110 ms` | `5,425 MiB` | 对照组（充足 JVM 堆 + 多任务并行写入） |
| **PG → Iceberg v2（32 表）** | **`1,421,607 rows/s`** | **`7.03 s`** | **`1,164.5 ms`** | **`372.8 MiB`** | 免 JVM 原地碎文件合并耗时 **`5.69 s`** |
| **PG → ClickHouse（单表）** | **`795,718 rows/s`** | **`12.57 s`** | **`3,109.9 ms`** | **`189.2 MiB`**（均值 `68.5 MiB`） | 对比 Debezium（`4,026 MiB`）：全量快 **14.4x**，内存省 **21.3x** |
| **PG → Iceberg v2（单表）** | **`646,891 rows/s`** | **`15.46 s`** | **`2,863.5 ms`** | **`330.8 MiB`** | 流式碎文件合并耗时 **`5.31 s`** |
| **MySQL 8.0 → ClickHouse 24**（100 万 + 5 万 CDC） | **`903,805 rows/s`** | **`1.11 s`** | **`110 ms`** | **`14.3 MiB`** | 3 容器独立隔离，结果精确一致 |

完整压测脚本位于仓库 `benchmarks/` 目录，可在 Linux 机器直接复现：

```bash
git clone https://github.com/kannon007/deltaring.git && cd deltaring
bash benchmarks/gcp_setup.sh
python3 benchmarks/run_bench.py --preset prod --tracks all
```

---

## 二、核心实现原理

![传统多组件 JVM 同步链路与 DeltaRing 单二进制架构对比图](/images/architecture-comparison.svg)

DeltaRing 在单进程与 `14–325 MiB` 内存占用下实现高吞吐，主要依赖四项设计：

1. **列式零拷贝内存与 DBSP Z-set 模型**：
   - 数据从源端解码到目标端写入全程保持 Apache Arrow（`60.2`）列式布局（`StringView` / `BinaryView`），跳过逐行 JSON / Avro 对象分配与反序列化。
   - 变更事件携带 `+1 / -1` 权重，直接映射为 ClickHouse `CollapsingMergeTree(sign)`、Doris/StarRocks 两阶段 `__op` 以及 Iceberg v2 Equality Delete，无需在同步端维护中间哈希表。
2. **原生二进制协议直连**：
   - **PostgreSQL**：基于 `pg_stats` 直方图（无统计信息时退回 `MIN/MAX`）做零全表扫描的主键区间切分，按段执行短事务流式 `COPY BINARY`（不支持二进制的自定义列自动切 `COPY TEXT`）并逐段落盘检查点，不阻塞主库 `autovacuum` 且支持断点续传；实时流按列 OID 白名单启用 `pgoutput` 二进制解码。
   - **MySQL**：采用带服务端心跳的阻塞式 Binlog 长连接，直接将 Row-based Binlog 二进制字节解码写入 Arrow 数组，省去中间文本转换。
   - **ClickHouse 与 Iceberg**：分别使用 4 路并发 `FORMAT ArrowStream` HTTP 直写与 4 路并行流式 Parquet 编码。
3. **双线程有界队列解耦（`BufferedCdcStream`）**：
   - 在网络收包线程与下游批处理/提交线程之间设立有界队列，既保持高并发吞吐，又把内存占用严格封顶。
4. **单二进制免 JVM 架构与流式合并**：
   - 一作业一进程，去掉 JVM 堆内存、GC 停顿与外部消息代理转发；流式 Iceberg 碎文件合并在 1,000 万行单表上可将峰值内存控制在 `331 MiB`。

---

## 三、三机分离网络表现与适用边界

在**源库 → 同步机 → 目标库/对象存储**三机分离的真实生产环境中，吞吐上限最终取决于 1 Gbps / 10 Gbps 物理网卡速率。在此场景下上述架构带来三项直接收益：
- **省 2~4 倍跨机带宽**：原生二进制与列式传输避免了文本/JSON 膨胀，在相同网卡带宽下传输更多有效行。
- **抗跨可用区延迟抖动**：流式分段拉取与 `BufferedCdcStream` 解耦网络往返和目标写入。
- **更低同步机成本与平稳内存**：常驻内存 `14–325 MiB`，2 核 1 GiB 小规格机器即可稳定运行，突增流量下无 GC 抖动。

**适用边界**：如果需要供十几个独立业务团队各自订阅、独立留存与历史回溯的公共事件总线，或者已深度依赖托管 Kafka Connect 控制面，**Kafka + Debezium** 依然是更合适的选择；DeltaRing 专注于轻量、低成本、高可靠的点对点直连同步。

---

## 继续阅读
- 查看最新版本升级：[DeltaRing v0.4.0 发布说明](/zh/blog/deltaring-v0-4-0)
- 立即体验：[3 分钟快速上手](/zh/guide/quickstart) 或查阅 [16 个连接器参考手册](/zh/guide/connectors)
