---
layout: home

hero:
  name: DeltaRing
  text: Single-Binary Rust CDC for Iceberg, ClickHouse & Doris
  tagline: Stream PostgreSQL & MySQL changes directly to Apache Iceberg v2, ClickHouse, and Doris/StarRocks. No Kafka. No Spark. No JVM.
  actions:
    - theme: brand
      text: 3-Minute Quickstart
      link: /guide/quickstart
    - theme: alt
      text: job.yaml Reference
      link: /guide/job-yaml-reference
    - theme: alt
      text: View on GitHub
      link: https://github.com/kannon007/deltaring

features:
  - title: Single Binary, Multi-Core Multi-Table Speed
    details: "One declarative job.yaml runs one OS process with zero JVM or Kafka cluster. Verified on 8 vCPU: 1.50M rows/s 32-table PG -> ClickHouse (28.1x faster and 16.7x less peak RAM than Debezium+Kafka), 189 MiB single-table PG peak RSS, and 904k rows/s MySQL 8 -> ClickHouse in 14.3 MiB RSS."
  - title: JVM-Free Iceberg v2 + Streaming Writer
    details: 4-way parallel streaming Parquet writer (up to 1.42M rows/s on 32 tables, 331 MiB single-table peak RSS) and Equality Deletes straight to local FS or S3 HTTPS (If-None-Match CAS), with bounded-memory deltaring compact (5.3s–5.7s) and zero Spark cluster.
  - title: Zero-HashMap OLAP & Bit-Exact Determinism
    details: Map DBSP Z-set +1/-1 streams straight into ClickHouse CollapsingMergeTree (4-way ArrowStream POST) and Doris/StarRocks __op 2PC Stream Load. Streaming and batch runs produce bit-identical bytes.
  - title: Self-Healing Checkpoints & 600-Run DST Verified
    details: Dual-write checkpoints to local mirror or S3 with automatic read-repair on disk loss, verified across 200 seeds (600 fault-injection runs) of deterministic crash-restart simulation, plus doctor, DLQ replay, reconcile, and shadow-diff.
---
