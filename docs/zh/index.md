---
layout: home

hero:
  name: DeltaRing
  text: 单二进制 Safe Rust 实时同步与批处理引擎
  tagline: 免 Kafka、免 Spark、免 JVM：单进程内置 16 个纯 Rust 生产连接器，打通数据库、数据湖、OLAP、云数仓与流消息系统。
  actions:
    - theme: brand
      text: 3 分钟快速上手
      link: /zh/guide/quickstart
    - theme: alt
      text: 16 个连接器手册
      link: /zh/guide/connectors
    - theme: alt
      text: 博客与技术复盘
      link: /zh/blog/
    - theme: alt
      text: GitHub 仓库
      link: https://github.com/kannon007/deltaring

features:
  - title: 单二进制、多核多表高吞吐
    details: 一份声明式 job.yaml 拉起单个 OS 进程，零集群与零 JVM 调优；8 核实测 32 表 PG → ClickHouse 达 150 万行/秒（比 Debezium+Kafka 快 28.1x、峰值内存省 16.7x），MySQL 8 → ClickHouse 达 90.4 万行/秒仅占 14.3 MiB 内存。
  - title: 16 个纯 Rust 连接器、零重型依赖
    details: 原生支持 PostgreSQL（RDS/PolarDB/Supabase/Neon）、MySQL/MariaDB/TiDB、MongoDB、Oracle/MSSQL、Iceberg v2 与 REST Catalog、S3/OSS/COS/R2 文件湖、ClickHouse、Doris/StarRocks、BigQuery、Snowflake、Kafka + Schema Registry、NATS、Elasticsearch/OpenSearch、Redis/Valkey 与 HTTP 批量写入。
  - title: 流批逐字节一致与五项行数守恒
    details: DBSP Z-set（+1/-1）直映 ClickHouse CollapsingMergeTree、Doris/StarRocks 2PC __op 与 Iceberg v2 Equality Delete；每个 EpochBarrier 严格校核五项行数守恒，异常行通过 1-bit dlq_mask 精准隔离不中断批次。
  - title: 开箱即用的生产运维工具链
    details: 内置检查点双写镜像与自动修复、免 JVM 的 Iceberg 碎文件合并、65,536 分桶指纹对账与定点热修、影子对比、doctor 预检与 < 5 ms SIGHUP 热重载。
---

<div class="dr-home-section">
  <h2>精选技术文章与版本发布</h2>
  <div class="dr-card-grid">
    <a class="dr-card" href="/deltaring/zh/blog/deltaring-v0-4-0">
      <span class="dr-card-meta">版本发布 · v0.4.0 · 2026-12-21</span>
      <span class="dr-card-title">DeltaRing v0.4.0 发布：16 个纯 Rust 连接器、零新增依赖与 1,055 项严苛测试</span>
      <span class="dr-card-desc">全面覆盖 S3/OSS/R2、Iceberg REST、Elasticsearch、Redis、Kafka Schema Registry、NATS、BigQuery、Snowflake 与 HTTP 批量写入，历经 14 轮全仓多角度审查与加固。</span>
    </a>
    <a class="dr-card" href="/deltaring/zh/blog/deltaring-v0-3-0">
      <span class="dr-card-meta">工程复盘 · v0.3.0 · 实测基准</span>
      <span class="dr-card-title">150 万行/秒、内存省 16.7 倍：聊聊我们为了不踩生产大坑主动拆掉的 3 个“跑分捷径”</span>
      <span class="dr-card-desc">8 核独立容器可复现压测数据、PG COPY BINARY / pgoutput 二进制 / MySQL Binlog 深度避坑复盘，以及三机真实网络下的价值与适用边界。</span>
    </a>
  </div>

  <h2>连接器生态总览</h2>
  <div class="dr-card-grid">
    <div class="dr-card">
      <span class="dr-card-meta">关系型与文档数据库</span>
      <span class="dr-card-title">核心业务库快照与实时 CDC</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/zh/connectors/postgres">PostgreSQL</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/mysql">MySQL / MariaDB</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/mongodb">MongoDB</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/oracle-mssql">Oracle / SQL Server</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">数据湖与对象存储</span>
      <span class="dr-card-title">开放表格式与分区文件湖</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/zh/connectors/iceberg">Apache Iceberg v2</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/iceberg-rest">Iceberg REST Catalog</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/files">S3 / OSS / COS / R2 文件</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">OLAP 与云数仓</span>
      <span class="dr-card-title">实时分析与云端数据仓库</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/zh/connectors/clickhouse">ClickHouse</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/doris-starrocks">Doris / StarRocks</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/bigquery">Google BigQuery</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/snowflake">Snowflake</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">流消息、搜索与缓存</span>
      <span class="dr-card-title">事件总线、检索、缓存与 Webhook</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/zh/connectors/kafka">Kafka + Schema Registry</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/nats">NATS JetStream</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/elasticsearch">Elasticsearch / OpenSearch</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/redis">Redis / Valkey</a>
        <a class="dr-pill" href="/deltaring/zh/connectors/http">HTTP 批量写入</a>
      </div>
    </div>
  </div>
</div>
