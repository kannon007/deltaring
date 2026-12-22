# Benchmarks & Production Trade-Offs

All benchmark numbers below are reproducible from the repository scripts in [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks).

---

## Reproducible Isolated-Container Results (`v0.3.0` / `v0.4.0` Baseline)

![DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison](/images/benchmark-comparison.svg)

**Hardware**: 8-vCPU `AMD EPYC 9754`, isolated Docker containers per component.
- **PostgreSQL 16 tracks**: `10,000,000` snapshot rows + `500,000` mixed `INSERT` / `UPDATE` / `DELETE` live CDC mutations, verified for exact row-count and numeric sum parity.
- **MySQL 8.0 track**: 3 isolated containers (`MySQL 8.0` → `DeltaRing` → `ClickHouse 24`), `1,000,000` snapshot rows + `50,000` live Binlog CDC mutations, verified for exact Oracle parity.

| Workload | Snapshot Throughput | Snapshot Time | Live CDC Catch-Up | Peak Sync RSS | Comparison & Notes |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse (32 tables)** | **`1,503,146 rows/s`** | **`6.65 s`** | **`907 ms`** | **`325 MiB`** | **28.1x** faster snapshot, **16.7x** less RAM vs Debezium+Kafka |
| Debezium + Kafka (32 tables) | `53,414 rows/s` | `187.22 s` | `7,110 ms` | `5,425 MiB` | Baseline with generous JVM heaps & multi-task sink |
| **PG → Iceberg v2 (32 tables)** | **`1,421,607 rows/s`** | **`7.03 s`** | **`1,164.5 ms`** | **`372.8 MiB`** | JVM-free compaction: **`5.69 s`** |
| **PG → ClickHouse (1 table)** | **`795,718 rows/s`** | **`12.57 s`** | **`3,109.9 ms`** | **`189.2 MiB`** (`68.5 MiB` avg) | **14.4x** faster snapshot, **21.3x** less peak RAM vs Debezium (`4,026 MiB`) |
| **PG → Iceberg v2 (1 table)** | **`646,891 rows/s`** | **`15.46 s`** | **`2,863.5 ms`** | **`330.8 MiB`** | Peak RAM **-81%** vs `v0.2.0` (`1,724 MiB`); compaction `5.31 s` |
| **MySQL 8.0 → ClickHouse 24** (`1M` + `50k` CDC) | **`903,805 rows/s`** | **`1.11 s`** | **`110 ms`** | **`14.3 MiB`** | 3 isolated containers; exact Oracle parity |

---

## Reproduce on Your Own Machine

`v0.4.0` includes standardized benchmark tracks covering PostgreSQL → ClickHouse, PostgreSQL → Iceberg (local & S3/MinIO/SeaweedFS), and MySQL 8.0 → ClickHouse:

```bash
git clone https://github.com/kannon007/deltaring.git && cd deltaring
bash benchmarks/gcp_setup.sh

# Run full suite
python3 benchmarks/run_bench.py --preset prod --tracks all

# Or target individual tracks
python3 benchmarks/run_bench.py --preset prod --tracks mysql-to-clickhouse
python3 benchmarks/run_bench.py --preset prod --tracks pg-to-iceberg-s3
```

---

## Single-Host Loopback vs. 3-Host Production Networks

Single-host container tests run over loopback with sub-millisecond latency. On a real 3-host deployment (`Source DB` → `Sync Node` → `Target / S3`) over 1 Gbps or 10 Gbps links, physical NIC bandwidth determines the upper bound. In real multi-host networks, DeltaRing's architecture delivers four concrete advantages:

1. **2–4x lower wire traffic**: Native binary protocols (`COPY BINARY`, `pgoutput` binary, MySQL Binlog binary, ClickHouse `ArrowStream`, Zstd Parquet) eliminate JSON/Avro text overhead so more rows fit through the same 1 Gbps / 10 Gbps link.
2. **Resilience to cross-AZ RTT**: Streaming PK-range chunking paired with bounded two-thread `BufferedCdcStream` decouples network reads from downstream commits.
3. **~80% lower sync-node cost**: A `14–325 MiB` process runs comfortably on a 2-vCPU / 1 GiB VM instead of a multi-node 16 GiB+ JVM cluster.
4. **Flat memory under bursts**: Bounded queues, streaming Parquet compaction (`331 MiB` peak on 10M rows), and `limits.resource_guard.max_rss_bytes` prevent JVM GC stalls and OOM kills.

See [DeltaRing Benchmarks & Core Architecture](/blog/deltaring-v0-3-0) for a concise overview of how these throughput and memory characteristics are achieved.
