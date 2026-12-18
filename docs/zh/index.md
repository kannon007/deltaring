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
    details: 一份声明式 job.yaml 拉起单个 OS 进程，零集群与零 JVM 调优；单连接复用同步 200+ 张表，内置按表并行准备与 Group-Commit 合并落盘（8 核提速 5.0x–6.1x）。
  - title: 免 JVM 直写 Iceberg v2 + 分区并行编码
    details: 支持单大表多分区并发 Parquet 编码（提速 3.1x–4.1x）与 Equality Delete 直写本地盘或 S3 HTTPS（If-None-Match CAS），内置 deltaring compact 自动合并，无需 Spark。
  - title: 零哈希表直写 OLAP + 流批逐比特确定性
    details: DBSP Z-set +1/-1 直映 ClickHouse CollapsingMergeTree（ArrowStream）与 Doris/StarRocks __op 两阶段 Stream Load，流批结果逐字节一致。
  - title: 检查点镜像自愈 + 600 组确定性仿真验证
    details: 支持检查点双写本地副盘或 S3 并在主盘损坏时自动拉回修复，经 200 种子（600 组故障注入）崩溃重启确定性仿真全量通过，并内置 doctor、死信重投、对账热修与影子对比。
---
