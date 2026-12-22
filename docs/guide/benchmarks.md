# Benchmarks & Production Trade-Offs

All benchmark numbers below are reproducible from the repository scripts in [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks).

---

## Reproducible Isolated-Container Results (`v0.4.1` Baseline)

![DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison](/images/benchmark-comparison.svg)
<sub>Chart above plots the `v0.3.0` (`83e656a`) head-to-head comparison; the table below reports the latest verified `v0.4.1` (`a082821`, `release-max` + `jemalloc`, `TARGET_CPU=none`) cloud run on the same host class.</sub>

**Hardware**: 8-vCPU `AMD EPYC 9754` / `30.48 GiB` RAM, Ubuntu 24.04 (`Linux 6.8`), Docker `29.10.2`, isolated Docker containers per component.
- **PostgreSQL 16 tracks (`prod`)**: `10,000,000` snapshot rows + `500,000` mixed `INSERT` / `UPDATE` / `DELETE` live CDC mutations, verified for exact row-count and numeric sum parity.
- **MySQL 8.0 track (`medium`)**: 3 isolated containers (`MySQL 8.0` → `DeltaRing` → `ClickHouse 24`), `1,000,000` snapshot rows + `100,000` live Binlog CDC mutations + 65,536-VNode reconciliation, verified for exact Oracle parity.

| Workload | Snapshot Throughput | Snapshot Time | Live CDC Catch-Up | Peak Sync RSS | Comparison & Notes |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse (32 tables)** | **`1,458,492 rows/s`** | **`6.86 s`** | **`604.1 ms`** | **`480.4 MiB`** (`442.5 MiB` avg) | **27.3x** faster snapshot, **11.8x** faster CDC, **11.3x** less RAM vs Debezium+Kafka; reconcile `46.09 s` |
| Debezium + Kafka (32 tables, `v0.3.0` run) | `53,414 rows/s` | `187.22 s` | `7,109.9 ms` | `5,425.4 MiB` | Baseline with generous JVM heaps & multi-task sink |
| **PG → Iceberg v2 (32 tables)** | **`1,384,945 rows/s`** | **`7.22 s`** | **`636.9 ms`** | **`489.7 MiB`** (`314.3 MiB` avg) | JVM-free compaction: **`5.47 s`** |
| **PG → ClickHouse (1 table)** | **`666,077 rows/s`** | **`15.01 s`** | **`2,429.7 ms`** | **`213.6 MiB`** (`90.8 MiB` avg) | **12.0x** faster snapshot, **3.3x** faster CDC, **18.8x** less RAM vs Debezium (`4,026.0 MiB`); reconcile `70.70 s` |
| **PG → Iceberg v2 (1 table)** | **`657,061 rows/s`** | **`15.22 s`** | **`2,314.8 ms`** | **`264.4 MiB`** (`198.3 MiB` avg) | Peak RAM **-85%** vs `v0.2.0` (`1,724 MiB`); compaction **`5.00 s`** |
| **PG → Iceberg S3 (1 table, SeaweedFS)** | **`528,715 rows/s`** | **`18.91 s`** | **`2,341.6 ms`** | **`358.2 MiB`** (`203.4 MiB` avg) | S3-backed compaction: **`7.89 s`**; exact parity |
| **MySQL 8.0 → ClickHouse 24** (`medium`: `1M` + `100k` CDC) | **`224,293 rows/s`** | **`4.46 s`** | **`117.7 ms`** | **`37.14 MiB`** (`29.61 MiB` avg) | Reconcile `5.29 s`; exact Oracle parity (`1,030,001` rows; earlier `v0.3.0` `1M+50k` run reported `903,805 rows/s`, `14.3 MiB`) |

---

## Reproduce on Your Own Machine

`v0.4.1` includes standardized benchmark tracks covering PostgreSQL → ClickHouse, PostgreSQL → Iceberg (local & S3/MinIO/SeaweedFS), and MySQL 8.0 → ClickHouse:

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
