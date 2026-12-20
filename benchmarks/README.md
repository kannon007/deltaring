# DeltaRing Reproducible End-to-End Benchmarks

Zero-dependency Python 3 benchmark suite measuring **end-to-end throughput, live CDC catch-up latency, cold-start time, peak sync-engine RSS memory, and exact data parity** on real containerized databases.

---

## 1. Benchmark Tracks

| Track | Source -> Sync Engine -> Destination | What It Measures |
| :--- | :--- | :--- |
| **`pg-to-iceberg`** | PostgreSQL 16 (1 table) -> **DeltaRing** -> Apache Iceberg v2 | Full snapshot throughput, live `INSERT`/`UPDATE`/`DELETE` CDC catch-up (`confirmed_flush_lsn`), JVM-free `deltaring compact`, 5-term Iron Ledger balance, and peak RSS |
| **`pg-to-clickhouse`** | PostgreSQL 16 (1 table) -> **DeltaRing** -> ClickHouse 24 (`CollapsingMergeTree`) | Full snapshot throughput, live CDC catch-up via sentinel row, 65,536-VNode `deltaring reconcile`, exact SQL `COUNT(*)`/`SUM(amount)` parity, and peak RSS |
| **`baseline-debezium-clickhouse`** | PostgreSQL 16 (1 table) -> **Apache Kafka 3.9 KRaft + Debezium 3.7.1 + ClickHouse Kafka Connect 1.7.0** -> ClickHouse 24 (`ReplacingMergeTree`) | Fair head-to-head single-table baseline on the **exact same schema, seed SQL, and live CDC mutation workload**, summing peak RSS across `kafka` + `connect` containers |
| **`pg-to-iceberg-multi`** | PostgreSQL 16 (**32 tables**, 1 slot) -> **DeltaRing** (`table_parallelism: 0` S1 parallel + Group-Commit) -> Apache Iceberg v2 | Multi-table parallel prepare + atomic Group-Commit throughput, interleaved CDC catch-up across 32 tables, JVM-free compaction, and peak RSS |
| **`pg-to-clickhouse-multi`** | PostgreSQL 16 (**32 tables**, 1 slot) -> **DeltaRing** (`table_parallelism: 0`) -> ClickHouse 24 (`CollapsingMergeTree`) | Multi-table parallel ClickHouse `ArrowStream` sync, 32-table `reconcile`, aggregate exact parity, and peak RSS |
| **`baseline-debezium-clickhouse-multi`** | PostgreSQL 16 (**32 tables**) -> **Kafka 3.9 KRaft + Debezium 3.7.1 + ClickHouse Connect 1.7.0 (`tasks.max=4`)** -> ClickHouse 24 (`ReplacingMergeTree`) | Fair multi-table head-to-head baseline (32 topics, 4 parallel sink tasks) on identical interleaved multi-table CDC workload |
| **`mysql-to-clickhouse`** (`extra`) | MySQL 8.0 (GTID Binlog, 1 table) -> **DeltaRing** -> ClickHouse 24 (`CollapsingMergeTree`) | Full `O(1)`-range snapshot throughput, live mixed Binlog CDC catch-up via sentinel row, 65,536-VNode `deltaring reconcile`, exact MySQL vs ClickHouse `COUNT(*)`/`SUM(amount)` parity, and peak RSS |
| **`pg-to-iceberg-s3`** (`extra`) | PostgreSQL 16 (1 table) -> **DeltaRing** -> Apache Iceberg v2 on **SeaweedFS S3** | Full snapshot + live CDC over S3 (`If-None-Match` CAS), WAL LSN flush (`confirmed_flush_lsn`), JVM-free S3 `deltaring compact`, S3 Iceberg metadata verification, 5-term Iron Ledger balance, and peak RSS |

> **Track group aliases (`--tracks`)**: `all` runs the 6 core PostgreSQL/Debezium tracks (`single` + `multi`); `extra` runs `mysql-to-clickhouse` and `pg-to-iceberg-s3`; or pass any comma-separated subset of track names.

---

## 2. Presets & Recommended Hardware

| Preset | Snapshot Rows | Live CDC Mutations | Intended Host |
| :--- | :---: | :---: | :--- |
| `smoke` | `100,000` | `20,000` | Local laptop (4–8 GB Docker) — script & correctness check |
| `medium` | `1,000,000` | `100,000` | Native Linux 8C / 32 GB NVMe (`c3-standard-8`) |
| `prod` | `10,000,000` | `500,000` | Native Linux 8–16C / 32–64 GB NVMe (`c3-standard-8` / `c3-standard-16`) |

---

## 3. Running Locally (Smoke Check)

Requires Docker and Python 3.9+ (standard library only, no `pip install`):

```bash
# Run DeltaRing tracks locally (100k snapshot + 20k live CDC mutations)
python3 benchmarks/run_bench.py --preset smoke --tracks pg-to-iceberg,pg-to-clickhouse

# Run the MySQL 8.0 -> ClickHouse and PostgreSQL -> Iceberg on S3 tracks
python3 benchmarks/run_bench.py --preset smoke --tracks extra

# Optional: include the Debezium + Kafka + ClickHouse baseline (requires >= 6 GB RAM for Docker)
python3 benchmarks/run_bench.py --preset smoke --tracks all
```

---

## 4. Running on GCP Compute Engine (Publication-Grade Numbers)

Provision an Ubuntu 24.04 LTS VM (`c3-standard-8` or `c3-standard-16` with `>= 150 GB` SSD, dedicated vCPUs—avoid burstable `e2` instances):

```bash
git clone https://github.com/kannon007/deltaring.git
cd deltaring

# Install Docker Engine + pre-pull pinned images
bash benchmarks/gcp_setup.sh
newgrp docker

# Run single-table + 32-table core tracks (or select --tracks single / --tracks multi)
python3 benchmarks/run_bench.py --preset prod --tracks all

# Run MySQL 8.0 -> ClickHouse and PostgreSQL -> Iceberg on S3 tracks
python3 benchmarks/run_bench.py --preset medium --tracks extra

# Or run only the 32-table head-to-head comparison (faster one-shot run)
python3 benchmarks/run_bench.py --preset medium --tracks multi --multi-tables 32
```

Outputs are written to `benchmarks/results/<timestamp>_<preset>/`:
- `REPORT.md` — full hardware/version disclosure, summary comparison table, and per-track oracle verification.
- `results.json` — machine-readable raw metrics and per-container peak RSS breakdown.

Every track runs sequentially in isolation and cleans up all containers, networks, and volumes on completion or `Ctrl+C`.

---

## 5. Published `v0.3.0` Reference Results (`prod`, 8-vCPU `AMD EPYC 9754` / `30.5 GiB` RAM)

Measured on Ubuntu 24.04 (`Linux 6.8.0-138-generic x86_64`, Docker `29.10.2`, DeltaRing `v0.3.0` commit `83e656a`, portable `TARGET_CPU=none` container build — tagged internally as `0.3.2` during pre-release validation) with `10,000,000` snapshot rows + `500,000` mixed live CDC mutations. Same-host Debezium + Kafka + ClickHouse baselines were measured on the identical VM & workload using the exact commands above (local run outputs under `benchmarks/results/` are gitignored):

| Track (`prod`) | Sync Containers | Cold Start | Snapshot Throughput | Snapshot Time | CDC Catch-Up Latency | Peak Sync RSS | Avg Sync RSS | Peak CPU | Exact Parity |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **deltaring: pg-to-iceberg (1 table)** | `1` | `4.18 s` | **`646,891 rows/s`** (`91.63 MiB/s`) | `15.46 s` | `2,863.5 ms` | `330.80 MiB` | `199.69 MiB` | `137.2%` | ✅ PASS (`compact 5.31 s`) |
| **deltaring: pg-to-clickhouse (1 table)** | `1` | **`0.67 s`** | **`795,718 rows/s`** (`112.71 MiB/s`) | `12.57 s` | `3,109.9 ms` | **`189.20 MiB`** | **`68.47 MiB`** | `117.1%` | ✅ PASS (`reconcile 34.60 s`) |
| **baseline: debezium+kafka+clickhouse (1 table)** | `2` | `11.95 s` | `55,366 rows/s` | `180.62 s` | `8,108.1 ms` | `4,026.03 MiB` | `3,404.49 MiB` | `704.9%` | ✅ PASS |
| **deltaring: pg-to-iceberg (32 tables)** | `1` | `2.87 s` | **`1,421,607 rows/s`** (`189.39 MiB/s`) | `7.03 s` | `1,164.5 ms` | `372.80 MiB` | `178.03 MiB` | `381.9%` | ✅ PASS (`compact 5.69 s`) |
| **deltaring: pg-to-clickhouse (32 tables)** | `1` | `2.82 s` | **`1,503,146 rows/s`** (`200.26 MiB/s`) | **`6.65 s`** | **`907.0 ms`** | **`325.40 MiB`** | `228.63 MiB` | `249.3%` | ✅ PASS (`reconcile 22.33 s`) |
| **baseline: debezium+kafka+clickhouse (32 tables, `tasks.max=4`)** | `2` | `12.00 s` | `53,414 rows/s` | `187.22 s` | `7,109.9 ms` | `5,425.44 MiB` | `3,838.43 MiB` | `677.8%` | ✅ PASS |

- **MySQL 8.0 -> ClickHouse 24 (isolated 3-container E2E, `1,000,000` snapshot rows + `50,000` mixed Binlog CDC)**: **`903,805 rows/s`** (`1.11 s`), CDC catch-up **`110.1 ms`**, RSS **`14.3 MiB`**, Oracle exact match (`1,015,001 rows, sum=50,009,801.00`).

---

## 6. Fairness & Scope Disclosure

- Both DeltaRing and the Debezium+Kafka+ClickHouse baseline receive matching fetch/batch sizes (`16,384` snapshot fetch, `4,096` CDC batch) and identical PostgreSQL `shared_buffers` / WAL tuning.
- On `prod` preset, Kafka receives `-Xmx2g -Xms1g` and Debezium/ClickHouse Kafka Connect receives `-Xmx4g -Xms2g` so JVM heaps are never artificially starved.
- On `*-multi` tracks (32 tables), DeltaRing multiplexes all tables over 1 PostgreSQL replication slot using `limits.table_parallelism: 0` (auto `min(16, max(1, CPUs - 2))`), while ClickHouse Kafka Connect receives `tasks.max = 4` across the 32 topics for fair multi-core sink parallelism.
- DeltaRing is a single-node multi-core engine (no distributed cluster control plane or Web UI); Kafka + Debezium additionally provides a durable multi-consumer message broker. Both trade-offs should be noted alongside throughput and RSS numbers.
