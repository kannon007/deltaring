---
layout: home

hero:
  name: DeltaRing
  text: 1.5M rows/s Single-Binary Rust CDC Engine
  tagline: Stream PostgreSQL, MySQL, and 14 more sources to ClickHouse, Iceberg v2, and Cloud DWs in 14–325 MiB RAM. No Kafka. No Spark. No JVM.
  actions:
    - theme: brand
      text: 3-Minute Quickstart
      link: /guide/quickstart
    - theme: alt
      text: Benchmarks (28.1x vs Debezium)
      link: /guide/benchmarks
    - theme: alt
      text: 16 Connectors
      link: /guide/connectors
    - theme: alt
      text: GitHub
      link: https://github.com/kannon007/deltaring

features:
  - title: 28.1x Faster, 16.7x Less RAM
    details: "Verified on 8-vCPU isolated Docker containers: 1.50M rows/s 32-table PG -> ClickHouse in 6.65 s and 325 MiB peak RSS (vs. 53.4k rows/s and 5,425 MiB for Debezium + Kafka); 904k rows/s MySQL 8 -> ClickHouse in 14.3 MiB RSS."
  - title: 16 Pure-Rust Connectors, Zero Heavy Deps
    details: "PostgreSQL (RDS/PolarDB/Supabase/Neon), MySQL/MariaDB/TiDB, MongoDB, Oracle/MSSQL, Iceberg v2 & REST Catalog, S3/OSS/COS/R2 Files, ClickHouse, Doris/StarRocks, BigQuery, Snowflake, Kafka + Schema Registry, NATS, Elasticsearch/OpenSearch, Redis/Valkey, and HTTP Bulk."
  - title: Zero-SerDe Arrow + DBSP Z-Set Determinism
    details: "Direct binary wire protocols into Apache Arrow (60.2) columnar batches with DBSP (+1/-1) weights mapped to ClickHouse CollapsingMergeTree, Doris/StarRocks 2PC __op, and Iceberg v2 Equality Deletes. Every EpochBarrier enforces exact 5-term row conservation."
  - title: Self-Healing Operations Built In
    details: "Dual-write checkpoint mirroring to disk or S3 with automatic read-repair, JVM-free Iceberg compaction (5.3 s on 10M rows), 65,536-VNode reconciliation, shadow-diff testing, doctor preflight checks, and < 5 ms SIGHUP reload."
---

<div class="dr-home-section">
  <h2>Reproducible End-to-End Benchmarks (10M Rows + 500k Live CDC)</h2>
  <div class="dr-bench-showcase">
    <p class="dr-bench-lead">
      Measured on an isolated 8-vCPU <code>AMD EPYC 9754</code> Linux host with each component in its own Docker container. Every track verifies exact SQL <code>COUNT(*)</code> and <code>SUM(amount)</code> parity; the Debezium + Kafka baseline is configured with generous JVM heaps (<code>Kafka -Xmx2g</code>, <code>Connect -Xmx4g</code>, <code>tasks.max=4</code>).
    </p>
    <a class="dr-chart-frame" href="/deltaring/guide/benchmarks">
      <img src="/images/benchmark-comparison.svg" alt="DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison" />
    </a>
    <div class="dr-repro-bar">
      <span class="dr-repro-cmd">Reproduce on Linux: <code>python3 benchmarks/run_bench.py --preset prod --tracks all</code></span>
      <div class="dr-repro-links">
        <a class="dr-repro-link" href="/deltaring/guide/benchmarks">Full Benchmark Tables &amp; Trade-Offs →</a>
        <a class="dr-repro-link" href="/deltaring/blog/deltaring-v0-3-0">How It Works (4 Core Principles) →</a>
      </div>
    </div>
  </div>

  <h2>How a Single Binary Replaces a Multi-JVM Stack</h2>
  <div class="dr-bench-showcase">
    <p class="dr-bench-lead">
      DeltaRing removes intermediate broker hops, per-row JSON/Avro serialization, and JVM heaps by streaming native binary protocols directly through Apache Arrow columnar memory and DBSP Z-set algebra.
    </p>
    <a class="dr-chart-frame" href="/deltaring/blog/deltaring-v0-3-0">
      <img src="/images/architecture-comparison.svg" alt="Multi-JVM CDC Pipeline vs DeltaRing Single Binary Architecture" />
    </a>
  </div>

  <h2>Connector Ecosystem (16 Pure-Rust Connectors)</h2>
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

  <h2>Latest Release &amp; Technical Posts</h2>
  <div class="dr-card-grid">
    <a class="dr-card" href="/deltaring/blog/deltaring-v0-3-0">
      <span class="dr-card-meta">BENCHMARKS · ARCHITECTURE</span>
      <span class="dr-card-title">DeltaRing Benchmarks &amp; Core Architecture</span>
      <span class="dr-card-desc">Reproducible 8-vCPU container benchmark results (1.50M rows/s PG → ClickHouse, 904k rows/s MySQL → ClickHouse) and a concise overview of the zero-copy columnar pipeline.</span>
    </a>
    <a class="dr-card" href="/deltaring/blog/deltaring-v0-4-0">
      <span class="dr-card-meta">RELEASE · v0.4.0 · 2026-12-21</span>
      <span class="dr-card-title">DeltaRing v0.4.0 Release: 16 Pure-Rust Connectors &amp; Production Upgrades</span>
      <span class="dr-card-desc">Adds S3/OSS/R2 IAM, Iceberg REST, Hive Files, Elasticsearch/OpenSearch, Redis/Valkey, Kafka Schema Registry, NATS, BigQuery, Snowflake, and HTTP Bulk — with zero new third-party dependencies.</span>
    </a>
  </div>
</div>
