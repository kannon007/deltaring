---
layout: home

hero:
  name: DeltaRing
  text: 150 万行/秒单二进制 Rust 实时同步引擎
  tagline: 免 Kafka、免 Spark、免 JVM：14–325 MiB 内存打通 16 类数据库、数据湖、OLAP、云数仓与消息系统。
  actions:
    - theme: brand
      text: 3 分钟快速上手
      link: /zh/guide/quickstart
    - theme: alt
      text: 性能测试（快 28.1x）
      link: /zh/guide/benchmarks
    - theme: alt
      text: 16 个连接器手册
      link: /zh/guide/connectors
    - theme: alt
      text: GitHub 仓库
      link: https://github.com/kannon007/deltaring

features:
  - title: 吞吐快 28.1x、峰值内存省 16.7x
    details: 8 核独立容器实测：32 表 PG → ClickHouse 达 150 万行/秒（6.65 秒完成 1,000 万行，峰值内存 325 MiB）；MySQL 8 → ClickHouse 达 90.4 万行/秒仅占 14.3 MiB 内存。
  - title: 16 个纯 Rust 连接器、零重型依赖
    details: 原生支持 PostgreSQL（RDS/PolarDB/Supabase/Neon）、MySQL/MariaDB/TiDB、MongoDB、Oracle/MSSQL、Iceberg v2 与 REST Catalog、S3/OSS/COS/R2 文件湖、ClickHouse、Doris/StarRocks、BigQuery、Snowflake、Kafka + Schema Registry、NATS、Elasticsearch/OpenSearch、Redis/Valkey 与 HTTP 批量写入。
  - title: 零序列化 Arrow + DBSP 流批一致
    details: 原生二进制协议直入 Apache Arrow（60.2）列式内存，DBSP Z-set（+1/-1）直映 ClickHouse CollapsingMergeTree、Doris/StarRocks 2PC __op 与 Iceberg v2 Equality Delete，每批次校验五项行数守恒。
  - title: 开箱即用的生产运维工具链
    details: 内置检查点双写镜像与自动修复、免 JVM 的 Iceberg 碎文件合并（1,000 万行 5.3 秒）、65,536 分桶指纹对账、影子对比、doctor 预检与 < 5 ms SIGHUP 热重载。
---

<div class="dr-home-section">
  <h2>一键可复现的端到端性能实测（1,000 万行全量 + 50 万次实时 CDC）</h2>
  <div class="dr-bench-showcase">
    <p class="dr-bench-lead">
      在 8 核 <code>AMD EPYC 9754</code> Linux 机器上各组件独立容器隔离实测，每条赛道结束后均严格校验 SQL <code>COUNT(*)</code> 与 <code>SUM(amount)</code> 精确一致；对照组 Debezium + Kafka 分配充足 JVM 堆（<code>Kafka -Xmx2g</code>、<code>Connect -Xmx4g</code>、<code>tasks.max=4</code>）。
    </p>
    <a class="dr-chart-frame" href="/deltaring/zh/guide/benchmarks">
      <img src="/images/benchmark-comparison.svg" alt="DeltaRing 与 Debezium + Kafka 端到端性能实测对比图" />
    </a>
    <div class="dr-repro-bar">
      <span class="dr-repro-cmd">Linux 一键复现：<code>python3 benchmarks/run_bench.py --preset prod --tracks all</code></span>
      <div class="dr-repro-links">
        <a class="dr-repro-link" href="/deltaring/zh/guide/benchmarks">完整实测表与适用边界 →</a>
        <a class="dr-repro-link" href="/deltaring/zh/blog/deltaring-v0-3-0">查看 4 项核心实现原理 →</a>
      </div>
    </div>
  </div>

  <h2>单二进制架构 vs. 传统多组件 JVM 链路</h2>
  <div class="dr-bench-showcase">
    <p class="dr-bench-lead">
      去掉中间消息代理转发、逐行 JSON/Avro 序列化与多套 JVM 堆，通过原生二进制协议 + Apache Arrow 列式内存 + DBSP Z-set 直接完成端到端同步。
    </p>
    <a class="dr-chart-frame" href="/deltaring/zh/blog/deltaring-v0-3-0">
      <img src="/images/architecture-comparison.svg" alt="传统多组件 JVM 同步链路与 DeltaRing 单二进制架构对比图" />
    </a>
  </div>

  <h2>连接器生态总览（16 类纯 Rust 连接器）</h2>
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

  <h2>精选技术文章与版本发布</h2>
  <div class="dr-card-grid">
    <a class="dr-card" href="/deltaring/zh/blog/deltaring-v0-3-0">
      <span class="dr-card-meta">性能测试 · 核心原理</span>
      <span class="dr-card-title">DeltaRing 性能测试报告与核心实现原理</span>
      <span class="dr-card-desc">8 核独立容器实测数据（PG → ClickHouse 150 万行/秒、MySQL → ClickHouse 90.4 万行/秒）与零拷贝列式同步、原生二进制协议和有界内存核心原理说明。</span>
    </a>
    <a class="dr-card" href="/deltaring/zh/blog/deltaring-v0-4-0">
      <span class="dr-card-meta">版本发布 · v0.4.0 · 2026-12-21</span>
      <span class="dr-card-title">DeltaRing v0.4.0 发布说明：16 个纯 Rust 连接器与核心升级</span>
      <span class="dr-card-desc">新增 S3/OSS/R2、Iceberg REST、Hive 文件湖、Elasticsearch/OpenSearch、Redis/Valkey、Kafka Schema Registry、NATS、BigQuery、Snowflake 与 HTTP 批量写入，并升级云数据库兼容与安全稳定性。</span>
    </a>
  </div>
</div>
