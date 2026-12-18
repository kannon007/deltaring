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
    details: One declarative job.yaml runs one OS process with zero JVM or Kafka cluster. Multiplex 200+ tables over one replication connection with table-level parallel prepare + atomic Group-Commit (5.0x–6.1x faster on 8 cores).
  - title: JVM-Free Iceberg v2 + Parallel Encoding
    details: Write multi-partition Parquet data (3.1x–4.1x faster wide-table encode) and Equality Deletes straight to local FS or S3 HTTPS (If-None-Match CAS), and run deltaring compact with zero Spark cluster.
  - title: Zero-HashMap OLAP & Bit-Exact Determinism
    details: Map DBSP Z-set +1/-1 streams straight into ClickHouse CollapsingMergeTree (ArrowStream) and Doris/StarRocks __op 2PC Stream Load. Streaming and batch runs produce bit-identical bytes.
  - title: Self-Healing Checkpoints & 600-Run DST Verified
    details: Dual-write checkpoints to local mirror or S3 with automatic read-repair on disk loss, verified across 200 seeds (600 fault-injection runs) of deterministic crash-restart simulation, plus doctor, DLQ replay, reconcile, and shadow-diff.
---
