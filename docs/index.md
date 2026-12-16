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
  - title: Single Binary, One Job Per Process
    details: Run one declarative job.yaml with zero cluster control plane and zero JVM heap tuning. Multiplex 200+ tables over one replication connection under systemd, Docker, or Kubernetes.
  - title: JVM-Free Iceberg v2 + Compaction
    details: Write partitioned Parquet data and Equality Deletes directly to local FS or S3 HTTPS (If-None-Match CAS), and run deltaring compact with zero Spark cluster.
  - title: Zero-HashMap OLAP & Bit-Exact Determinism
    details: Map DBSP Z-set +1/-1 streams straight into ClickHouse CollapsingMergeTree (ArrowStream) and Doris/StarRocks __op 2PC Stream Load. Streaming and batch runs produce bit-identical bytes.
  - title: Production Ops Built In
    details: Includes doctor preflight, dry-run, rolling Zstd Parquet DLQ replay, 65,536-VNode reconcile --repair, zero-write shadow-diff, C2 privacy masking, and pure-Rust rustls TLS/mTLS.
---
