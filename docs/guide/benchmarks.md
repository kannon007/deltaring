# Benchmarks & Production Trade-Offs

All benchmark numbers below are reproducible from the repository scripts in [`benchmarks/`](https://github.com/kannon007/deltaring/tree/main/benchmarks).

---

## Reproducible Isolated-Container Results (`ff05e76`)

![DeltaRing vs Debezium and Kafka End-to-End Benchmark Comparison](/images/benchmark-comparison.svg)
<sub>Measured on `ff05e76` (`release-max` + `jemalloc`, `TARGET_CPU=none`) on 2026-12-30 with every component in its own Docker container.</sub>

**Hardware**: 8-vCPU `AMD EPYC 9754` / `30.47 GiB` RAM, Ubuntu 24.04.5 (`Linux 6.8.0-149`), Docker `29.10.2`, isolated Docker containers per component.
- **PostgreSQL 16 tracks (`prod`)**: `10,000,000` snapshot rows + `500,000` mixed `INSERT` / `UPDATE` / `DELETE` live CDC mutations, verified for exact row-count and numeric sum parity.
- **MySQL 8.0 tracks (`prod` & `medium`)**: 3 isolated containers (`MySQL 8.0` → `DeltaRing` → `ClickHouse 24`), `10M + 500k` and `1M + 100k` live Binlog CDC mutations + 65,536-VNode reconciliation, verified for exact Oracle parity.

| Workload | Snapshot Throughput | Snapshot Time | Live CDC Catch-Up | Peak Sync RSS (Avg) | Comparison & Notes |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → Iceberg v2 (32 tables, `10M`)** | **`1,892,251 rows/s`** | **`5.29 s`** | **`1,638.3 ms`** | **`400.5 MiB`** (`258.0 MiB`) | `+36.6%` vs `v0.4.1`; JVM-free compaction **`4.66 s`** |
| **PG → ClickHouse (32 tables, `10M`)** | **`1,679,256 rows/s`** | **`5.96 s`** | **`1,995.5 ms`** | **`604.3 MiB`** (`328.0 MiB`) | **`32.4x`** faster snapshot, **`4.1x`** faster CDC, **`8.7x`** less peak RAM vs Debezium+Kafka; reconcile **`3.07 s`** (`15.0x` vs `46.09 s`) |
| Debezium + Kafka (32 tables, `10M`) | `51,762 rows/s` | `193.19 s` | `8,160.9 ms` | `5,253.5 MiB` (`3,790.2 MiB`) | Baseline (`Kafka -Xmx2g`, `Connect -Xmx4g`, `tasks.max=4`) |
| **PG → Iceberg v2 (1 table, `10M`)** | **`872,925 rows/s`** | **`11.46 s`** | **`2,836.2 ms`** | **`414.6 MiB`** (`272.9 MiB`) | `+32.9%` vs `v0.4.1`; compaction **`4.63 s`** |
| **PG → ClickHouse (1 table, `10M`)** | **`789,260 rows/s`** | **`12.67 s`** | **`2,761.8 ms`** | `1,406.0 MiB`* (`309.9 MiB`) | **`13.7x`** faster snapshot, **`3.1x`** faster CDC vs Debezium; reconcile **`6.57 s`** (`10.8x` vs `70.70 s`) |
| **MySQL 8.0 → ClickHouse (1 table, `10M`)** | **`737,990 rows/s`** | **`13.55 s`** | **`122.4 ms`** | `1,406.0 MiB`* (`307.3 MiB`) | `352.7 MiB/s`; CDC `93.8k events/s`; reconcile **`2.98 s`** |
| **PG → Iceberg S3 (1 table, `10M`, SeaweedFS)** | **`707,164 rows/s`** | **`14.14 s`** | **`3,118.4 ms`** | **`383.0 MiB`** (`215.5 MiB`) | `+33.8%` vs `v0.4.1`; S3 compaction **`6.73 s`** |
| Debezium + Kafka (1 table, `10M`) | `57,679 rows/s` | `173.38 s` | `8,665.2 ms` | `5,424.1 MiB` (`4,583.6 MiB`) | Baseline (`Kafka -Xmx2g`, `Connect -Xmx4g`) |
| **MySQL 8.0 → ClickHouse (`medium`: `1M` + `100k`)** | **`671,565 rows/s`** | **`1.49 s`** | **`124.1 ms`** | **`81.37 MiB`** (`78.88 MiB`) | **`3.0x`** faster vs `v0.4.1` (`224,293/s`); reconcile **`0.64 s`** (`8.3x` vs `5.29 s`) |

<sub>`*` On 1-table `10M` ClickHouse and MySQL runs, average RSS remained `307–310 MiB`, while a single transient `500 ms` `docker stats` sample peaked at `1,405.95 MiB` (still `3.9x` lower peak / `14.8x` lower avg than Debezium+Kafka).</sub>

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
