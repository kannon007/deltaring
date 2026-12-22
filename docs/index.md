---
layout: home

hero:
  name: DeltaRing
  text: Single-Binary Safe Rust CDC & Batch Sync Engine
  tagline: Stream and sync data across 16 databases, lakehouses, OLAP engines, cloud data warehouses, and message brokers in one zero-JVM binary.
  actions:
    - theme: brand
      text: 3-Minute Quickstart
      link: /guide/quickstart
    - theme: alt
      text: Connectors (16)
      link: /guide/connectors
    - theme: alt
      text: Blog & Benchmarks
      link: /blog/
    - theme: alt
      text: GitHub
      link: https://github.com/kannon007/deltaring

features:
  - title: Single Binary, Multi-Core Speed
    details: "One declarative job.yaml starts one OS process with zero JVM or Kafka cluster. Verified on 8 vCPU: 1.50M rows/s 32-table PG -> ClickHouse (28.1x faster and 16.7x less peak RAM than Debezium+Kafka) and 904k rows/s MySQL 8 -> ClickHouse in 14.3 MiB RSS."
  - title: 16 Pure-Rust Connectors, Zero Heavy Dependencies
    details: "PostgreSQL (RDS/PolarDB/Supabase/Neon), MySQL/MariaDB/TiDB, MongoDB, Oracle/MSSQL, Iceberg v2 & REST Catalog, S3/OSS/COS/R2 Files, ClickHouse, Doris/StarRocks, BigQuery, Snowflake, Kafka + Schema Registry, NATS, Elasticsearch/OpenSearch, Redis/Valkey, and HTTP Bulk."
  - title: Bit-Exact Stream/Batch Determinism & Iron Ledger
    details: "DBSP Z-set (+1/-1) algebra maps directly to ClickHouse CollapsingMergeTree, Doris/StarRocks 2PC __op, and Iceberg v2 Equality Deletes. Every EpochBarrier enforces exact 5-term row conservation with 1-bit DLQ isolation."
  - title: Self-Healing Operations Built In
    details: "Dual-write checkpoint mirroring to disk or S3 with automatic read-repair, JVM-free Iceberg compaction, 65,536-VNode financial reconciliation, shadow-diff testing, doctor preflight checks, and < 5 ms SIGHUP reload."
---

<div class="dr-home-section">
  <h2>Featured Articles & Release Stories</h2>
  <div class="dr-card-grid">
    <a class="dr-card" href="/deltaring/blog/deltaring-v0-4-0">
      <span class="dr-card-meta">RELEASE · v0.4.0 · 2026-12-21</span>
      <span class="dr-card-title">DeltaRing v0.4.0: 16 Pure-Rust Connectors, Zero New Dependencies, and 1,055 Hardened Tests</span>
      <span class="dr-card-desc">Full ecosystem expansion across S3/OSS/R2, Iceberg REST, Elasticsearch, Redis, Kafka Schema Registry, NATS, BigQuery, Snowflake, and HTTP Bulk — backed by 14 rounds of adversarial hardening.</span>
    </a>
    <a class="dr-card" href="/deltaring/blog/deltaring-v0-3-0">
      <span class="dr-card-meta">ENGINEERING · v0.3.0 · BENCHMARKS</span>
      <span class="dr-card-title">1.5M rows/s PG &amp; 904k rows/s MySQL CDC — and 3 Benchmark Traps We Fixed Before Production</span>
      <span class="dr-card-desc">Reproducible 8-vCPU isolated container benchmarks, deep post-mortems on PG COPY BINARY / pgoutput OID checks / MySQL Binlog decoding, and honest 3-host network trade-offs.</span>
    </a>
  </div>

  <h2>Connector Ecosystem at a Glance</h2>
  <div class="dr-card-grid">
    <div class="dr-card">
      <span class="dr-card-meta">DATABASES</span>
      <span class="dr-card-title">Transactional &amp; Document Stores</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/connectors/postgres">PostgreSQL</a>
        <a class="dr-pill" href="/deltaring/connectors/mysql">MySQL / MariaDB</a>
        <a class="dr-pill" href="/deltaring/connectors/mongodb">MongoDB</a>
        <a class="dr-pill" href="/deltaring/connectors/oracle-mssql">Oracle / SQL Server</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">LAKEHOUSE &amp; FILES</span>
      <span class="dr-card-title">Open Table Formats &amp; Object Storage</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/connectors/iceberg">Apache Iceberg v2</a>
        <a class="dr-pill" href="/deltaring/connectors/iceberg-rest">Iceberg REST Catalog</a>
        <a class="dr-pill" href="/deltaring/connectors/files">S3 / OSS / COS / R2 Files</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">OLAP &amp; CLOUD DW</span>
      <span class="dr-card-title">Real-Time Analytics &amp; Warehouses</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/connectors/clickhouse">ClickHouse</a>
        <a class="dr-pill" href="/deltaring/connectors/doris-starrocks">Doris / StarRocks</a>
        <a class="dr-pill" href="/deltaring/connectors/bigquery">Google BigQuery</a>
        <a class="dr-pill" href="/deltaring/connectors/snowflake">Snowflake</a>
      </div>
    </div>
    <div class="dr-card">
      <span class="dr-card-meta">STREAMING, SEARCH &amp; CACHE</span>
      <span class="dr-card-title">Event Brokers, Search &amp; Webhooks</span>
      <div class="dr-pill-group">
        <a class="dr-pill" href="/deltaring/connectors/kafka">Kafka + Schema Registry</a>
        <a class="dr-pill" href="/deltaring/connectors/nats">NATS JetStream</a>
        <a class="dr-pill" href="/deltaring/connectors/elasticsearch">Elasticsearch / OpenSearch</a>
        <a class="dr-pill" href="/deltaring/connectors/redis">Redis / Valkey</a>
        <a class="dr-pill" href="/deltaring/connectors/http">HTTP Bulk</a>
      </div>
    </div>
  </div>
</div>
