# DeltaRing Benchmarks and Core Architecture

> **Environment**: 8-vCPU `AMD EPYC 9754`, isolated Docker containers per component.  
> **Workloads**: PostgreSQL 16 (`10,000,000` snapshot rows + `500,000` mixed `INSERT`/`UPDATE`/`DELETE` live CDC) and MySQL 8.0 (`1,000,000` snapshot rows + `50,000` Binlog CDC across 3 isolated containers), verified for exact row-count and numeric sum parity.

---

## 1. Reproducible Benchmark Results

![DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison](/images/benchmark-comparison.svg)

| Workload | Snapshot Throughput | Snapshot Time | Live CDC Catch-Up | Peak Sync RSS | Notes / vs Baseline |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse (32 tables)** | **`1,503,146 rows/s`** | **`6.65 s`** | **`907 ms`** | **`325 MiB`** | **28.1x** faster snapshot, **16.7x** less RAM vs Debezium+Kafka |
| Debezium + Kafka (32 tables) | `53,414 rows/s` | `187.22 s` | `7,110 ms` | `5,425 MiB` | Baseline (adequate JVM heaps, multi-task sink) |
| **PG → Iceberg v2 (32 tables)** | **`1,421,607 rows/s`** | **`7.03 s`** | **`1,164.5 ms`** | **`372.8 MiB`** | JVM-free compaction: **`5.69 s`** |
| **PG → ClickHouse (1 table)** | **`795,718 rows/s`** | **`12.57 s`** | **`3,109.9 ms`** | **`189.2 MiB`** (`68.5 MiB` avg) | **14.4x** faster snapshot, **21.3x** less peak RAM vs Debezium (`4,026 MiB`) |
| **PG → Iceberg v2 (1 table)** | **`646,891 rows/s`** | **`15.46 s`** | **`2,863.5 ms`** | **`330.8 MiB`** | Streaming compaction: **`5.31 s`** |
| **MySQL 8.0 → ClickHouse 24** (`1M` + `50k` CDC) | **`903,805 rows/s`** | **`1.11 s`** | **`110 ms`** | **`14.3 MiB`** | 3 isolated containers; exact parity |

Reproduce on Linux:

```bash
git clone https://github.com/kannon007/deltaring.git && cd deltaring
bash benchmarks/gcp_setup.sh
python3 benchmarks/run_bench.py --preset prod --tracks all
```

---

## 2. How It Works (Core Principles)

![Multi-JVM CDC Pipeline vs DeltaRing Single Binary Architecture](/images/architecture-comparison.svg)

DeltaRing reaches high throughput with a `14–325 MiB` memory footprint through four straightforward architectural choices:

1. **Zero-SerDe Columnar Pipeline (`Apache Arrow 60.2` + `DBSP Z-set`)**:
   - Every batch moves from source decoder to sink writer as Apache Arrow columnar arrays (`StringView` / `BinaryView`) with `+1/-1` Z-set weights — avoiding per-row JSON/Avro object allocation and serialization.
   - Z-set `+1/-1` streams map directly into ClickHouse `CollapsingMergeTree(sign)`, Doris/StarRocks `__op` 2PC Stream Load, and Iceberg v2 Equality Deletes without maintaining an intermediate in-memory HashMap.
2. **Native Binary Wire Protocols**:
   - **PostgreSQL**: Uses `pg_stats` histograms (falling back to `MIN`/`MAX`) for zero-scan logical PK range splitting, short-lived streaming `COPY BINARY` chunks (auto-falling back to `COPY TEXT` for unsupported custom types) with per-range checkpoints so primary `autovacuum` stays unblocked, and strict column-OID-allowlisted `pgoutput` binary decoding.
   - **MySQL**: Uses a persistent blocking Binlog connection with server heartbeats and decodes Row-based Binlog binary payloads directly into Arrow arrays without an intermediate text step.
   - **ClickHouse & Iceberg**: Streams 4-way parallel `FORMAT ArrowStream` HTTP POSTs to ClickHouse and 4-way parallel streaming Parquet encoding to Iceberg v2.
3. **Bounded Two-Thread I/O Decoupling (`BufferedCdcStream`)**:
   - A bounded queue separates network socket reads from downstream transformation and sink commits, keeping memory flat while saturating network and disk pipelines.
4. **Streaming Compaction & Single-Process Execution**:
   - Running one Safe Rust binary per job eliminates JVM heap overhead, GC pauses, and inter-broker network hops; streaming Iceberg compaction bounds peak RSS to `331 MiB` on a 10M-row table.

---

## 3. Multi-Host Production Networks & Scope

On a real 3-host deployment (`Source DB` → `Sync Node` → `ClickHouse / S3`) over 1 Gbps or 10 Gbps links, physical NIC bandwidth determines the upper bound. In multi-host production, the same design provides:
- **2–4x lower network wire bytes** compared to JSON/text pipelines, raising effective throughput on 1 Gbps/10 Gbps links.
- **Resilience to cross-AZ RTT** through streaming range reads and decoupled `BufferedCdcStream` batching.
- **~80% lower sync-node compute cost**, running comfortably on a 2-vCPU / 1 GiB VM with predictable memory under bursts.

**When Kafka + Debezium remains the better fit**: if you need a shared multi-consumer event bus where 10+ independent teams subscribe with separate retention and historical replay, or if you rely on an existing managed Kafka Connect platform and Web UI.

---

## Next Steps
- Read the latest [DeltaRing v0.4.0 Release Notes](/blog/deltaring-v0-4-0).
- Try the [3-Minute Quickstart](/guide/quickstart) or browse all [16 Connectors](/guide/connectors).
