# DeltaRing v0.3.0: 1.5M rows/s PG & 904k rows/s MySQL CDC — and 3 Production Traps We Fixed

> **Published**: 2026-12-20 · **Release**: [`v0.3.0`](https://github.com/kannon007/deltaring/releases/tag/v0.3.0)  
> All numbers below were measured on an **8-vCPU `AMD EPYC 9754`** host in isolated Docker containers (`10M` snapshot + `500k` mixed CDC for PostgreSQL 16; `1M` snapshot + `50k` Binlog CDC across 3 isolated containers for MySQL 8.0).

DeltaRing is a single-binary Safe Rust CDC and batch sync engine built on **Apache Arrow `60.2`** and **DBSP Z-set algebra** (`+1/-1` row weights) — no Kafka, no JVM, and no Spark cluster required for Apache Iceberg v2 compaction.

In **`v0.3.0`**, we pushed 32-table PostgreSQL → ClickHouse throughput to **1.50M rows/s** (**28.1x faster** and **16.7x less RAM** than Debezium + Kafka), cut single-table Iceberg peak RAM by **81%**, and shipped native binary **MySQL 8.0 Binlog CDC** running at **904k rows/s** in **14.3 MiB RSS**.

More importantly, getting there meant catching and undoing **three nasty shortcuts** that would have looked great on a benchmark chart and broken badly in production. Below are the reproducible numbers, the three engineering post-mortems, and an honest look at what changes on a real 3-host production network.

---

## 1. Reproducible Benchmarks (`v0.3.0`)

Hardware: **8-vCPU `AMD EPYC 9754`**, isolated Docker containers.
- **PostgreSQL 16 tracks**: `10,000,000` snapshot rows + `500,000` mixed `INSERT`/`UPDATE`/`DELETE` live CDC mutations, verified for exact row-count and sum parity.
- **MySQL 8.0 track**: 3 isolated containers (`MySQL 8.0` → `DeltaRing` → `ClickHouse 24`), `1,000,000` snapshot rows + `50,000` live Binlog CDC mutations, verified for exact Oracle parity.

| Workload | Snapshot Throughput | Snapshot Time | Live CDC Catch-Up | Peak Sync RSS | Notes / vs Baseline |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **PG → ClickHouse (32 tables)** | **`1,503,146 rows/s`** | **`6.65 s`** | **`907 ms`** | **`325 MiB`** | **28.1x** faster snapshot, **16.7x** less RAM vs Debezium+Kafka |
| Debezium + Kafka (32 tables) | `53,414 rows/s` | `187.22 s` | `7,110 ms` | `5,425 MiB` | Baseline (adequate JVM heaps, multi-task sink) |
| **PG → Iceberg v2 (32 tables)** | **`1,421,607 rows/s`** | **`7.03 s`** | **`1,164.5 ms`** | **`372.8 MiB`** | JVM-free compaction: **`5.69 s`** |
| **PG → ClickHouse (1 table)** | **`795,718 rows/s`** | **`12.57 s`** | **`3,109.9 ms`** | **`189.2 MiB`** (`68.5 MiB` avg) | **14.4x** faster snapshot, **21.3x** less peak RAM vs Debezium (`4,026 MiB`) |
| **PG → Iceberg v2 (1 table)** | **`646,891 rows/s`** | **`15.46 s`** | **`2,863.5 ms`** | **`330.8 MiB`** | Peak RAM **-81%** vs `v0.2.0` (`1,724 MiB`); compaction `14.70 s → 5.31 s` |
| **MySQL 8.0 → ClickHouse 24** (`1M` + `50k` CDC) | **`903,805 rows/s`** | **`1.11 s`** | **`110 ms`** | **`14.3 MiB`** | 3 isolated containers; exact Oracle parity |

Reproduce locally on Linux:

```bash
git clone https://github.com/kannon007/deltaring.git && cd deltaring
bash benchmarks/gcp_setup.sh
python3 benchmarks/run_bench.py --preset prod --tracks all
```

---

## 2. Three Traps We Undid Before Production

### Trap 1: Ditching long-lived `EXPORTED SNAPSHOT` transactions and crash-and-`TRUNCATE` restarts
- **The trap**: Opening one `REPEATABLE READ` + `EXPORTED SNAPSHOT` transaction across parallel readers is the easiest way to get fast numbers on 10M rows, and wiping the target table on failure (`TRUNCATE` + restart from zero) saves a lot of state-machine code. On a real 500 GiB production table, a multi-hour open snapshot pins PostgreSQL's `xmin` horizon, stalls `autovacuum`, bloats dead tuples on the primary, and throws away hours of progress if a network blip hits at 90%.
- **The fix**: We replaced it with zero-scan logical primary-key range splitting using `pg_stats` histograms (falling back to `MIN`/`MAX`), short-lived streaming `COPY BINARY` chunks (auto-falling back to `COPY TEXT` when a table has custom or unsupported column types), and per-range checkpointing. Primary `autovacuum` stays unblocked, and a crash at 90% on a 500 GiB table resumes from the last completed range.

### Trap 2: Silent data corruption in `pgoutput binary=true`
- **The trap**: Turning on `binary=true` unconditionally on PostgreSQL's `pgoutput` logical replication stream gave a nice speed bump — until we tested tables with unconstrained `NUMERIC`, array columns, and `INET`. When `pgoutput` sends binary wire bytes for types not handled by the binary parser, routing them through a UTF-8 text fallback does not always throw an error; it can silently write corrupted values into the sink.
- **The fix**: We added strict per-table column OID allowlist checks before opting into `binary=true`, and unified the binary decoding logic across both the fast path and the slow path. If any column OID on a table is not explicitly supported in binary mode, that table stays on safe text decoding — zero silent corruption.

### Trap 3: MySQL `BINLOG_DUMP_NON_BLOCK` reconnect churn and binary → text → Arrow double conversion
- **The trap**: Two things slowed down our first MySQL CDC prototype. First, using `BINLOG_DUMP_NON_BLOCK` caused MySQL to return EOF the moment the reader caught up during idle periods, triggering constant reconnects. Second, decoding MySQL row-based binlog binary bytes into intermediate strings only to parse them back into Arrow arrays burned CPU and allocated unnecessary buffers.
- **The fix**: We switched to a blocking persistent binlog connection with server heartbeats, wrote a direct binary-to-columnar Arrow decoder (skipping the text round-trip completely), and placed a generic two-thread bounded queue (`BufferedCdcStream`) between network reads and downstream batching. That brought the 1M + 50k MySQL → ClickHouse run down to `1.11 s` snapshot, `110 ms` CDC catch-up, and `14.3 MiB` RSS.

---

## 3. Single-Box Benchmarks vs. Real 3-Host Production Networks

Single-host container benchmarks have loopback bandwidth and sub-millisecond latency. On a real 3-host setup (`Source DB` → `Sync Node` → `ClickHouse / S3`) over 1 Gbps or 10 Gbps links, you will not exceed your NIC line rate. Here is where zero-copy columnar pipelines and native binary wire protocols actually matter in production:

1. **2–4x less cross-host network traffic**: Avoiding JSON/Avro/text serialization bloat cuts wire bytes between source, sync node, and sink — raising your effective throughput ceiling on 1 Gbps/10 Gbps links.
2. **Tolerating cross-AZ RTT**: Streaming `COPY BINARY` chunks and the bounded two-thread `BufferedCdcStream` pipeline keep the wire full instead of stalling on per-row or per-microbatch round-trips.
3. **~80% lower sync-node infrastructure cost**: A `14–325 MiB` Rust process runs comfortably on a small 2-vCPU / 1 GiB VM instead of a multi-node 16 GiB+ JVM cluster.
4. **Predictable memory under traffic spikes**: Bounded queues and streaming compaction (down to `331 MiB` peak on 10M-row single-table Iceberg, vs. `1,724 MiB` in `v0.2.0`) keep RSS flat during bursty writes rather than triggering JVM GC pauses or OOM kills.

### When you should still use Kafka + Debezium
- You need a durable multi-consumer event bus where 10+ independent teams subscribe to the same change stream with separate retention and historical replay.
- You already run a managed Kafka + Schema Registry + Connect platform and rely on a centralized distributed control plane and Web UI.
- DeltaRing is a single-node multi-core engine built for direct, low-footprint sync — not a replacement for an enterprise message broker.

---

## Next Steps
- See what shipped next in [DeltaRing v0.4.0](/blog/deltaring-v0-4-0) (16 pure-Rust connectors & 1,055 hardened tests).
- Try the [3-Minute Quickstart](/guide/quickstart) or explore the [Connectors Reference](/guide/connectors).
