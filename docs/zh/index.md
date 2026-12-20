---
layout: home

hero:
  name: DeltaRing
  text: 单二进制 Safe Rust 实时同步引擎
  tagline: 免 Kafka、免 Spark、免 JVM：把 PostgreSQL / MySQL 实时 CDC 直写 Apache Iceberg v2、ClickHouse 与 Apache Doris / StarRocks。
  actions:
    - theme: brand
      text: 3 分钟快速上手
      link: /zh/guide/quickstart
    - theme: alt
      text: job.yaml 配置参考
      link: /zh/guide/job-yaml-reference
    - theme: alt
      text: 访问 GitHub
      link: https://github.com/kannon007/deltaring

features:
  - title: 单二进制、多核多表高吞吐
    details: 一份声明式 job.yaml 拉起单个 OS 进程，零集群与零 JVM 调优；8 核实测 32 表 PG → ClickHouse 达 150 万行/秒（比 Debezium+Kafka 快 28.1x、峰值内存省 16.7x），PG 单表峰值内存 189 MiB，MySQL 8 → ClickHouse 达 90.4 万行/秒仅占 14.3 MiB 内存。
  - title: 免 JVM 直写 Iceberg v2 + 流式并发编码
    details: 采用 4 路并行流式 Parquet 编码（32 表达 142 万行/秒，单表峰值内存降至 331 MiB）与 Equality Delete 直写本地盘或 S3 HTTPS（If-None-Match CAS），内置有界内存 deltaring compact（5.3s–5.7s），无需 Spark。
  - title: 零哈希表直写 OLAP + 流批逐比特确定性
    details: DBSP Z-set +1/-1 直映 ClickHouse CollapsingMergeTree（4 路并发 ArrowStream）与 Doris/StarRocks __op 两阶段 Stream Load，流批结果逐字节一致。
  - title: 检查点镜像自愈 + 600 组确定性仿真验证
    details: 支持检查点双写本地副盘或 S3 并在主盘损坏时自动拉回修复，经 200 种子（600 组故障注入）崩溃重启确定性仿真全量通过，并内置 doctor、死信重投、对账热修与影子对比。
---
