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
  - title: 单二进制、一作业一进程
    details: 一份声明式 job.yaml 拉起单个 OS 进程，零集群控制面与零 JVM 调优；单连接复用同步同库 200+ 张表，天然适配 systemd、Docker 与 Kubernetes。
  - title: 免 JVM 直写 Iceberg v2 + 内置合并
    details: 直接向本地或 S3 HTTPS（If-None-Match 原子 CAS）写入分区 Parquet 与 Equality Delete，内置 deltaring compact 自动合并碎文件与清理孤儿文件，无需 Spark。
  - title: 零哈希表直写 OLAP + 流批逐比特确定性
    details: DBSP Z-set +1/-1 直映 ClickHouse CollapsingMergeTree（ArrowStream）与 Doris/StarRocks __op 两阶段 Stream Load，流批结果逐字节一致。
  - title: 开箱即用的生产运维工具链
    details: 内置 doctor 预检、dry-run 试跑、Zstd Parquet 死信重投、65,536 分桶 reconcile 对账热修、shadow-diff 影子对比、C2 隐私脱敏与全链路 rustls TLS/mTLS。
---
