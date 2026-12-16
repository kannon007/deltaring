# DeltaRing Reproducible End-to-End Benchmarks

Zero-dependency Python 3 benchmark suite measuring **end-to-end throughput, live CDC catch-up latency, cold-start time, peak sync-engine RSS memory, and exact data parity** on real containerized databases.

---

## 1. Benchmark Tracks

| Track | Source -> Sync Engine -> Destination | What It Measures |
| :--- | :--- | :--- |
| **`pg-to-iceberg`** | PostgreSQL 16 -> **DeltaRing** (`0.1.0`) -> Apache Iceberg v2 | Full snapshot throughput, live `INSERT`/`UPDATE`/`DELETE` CDC catch-up (verified via PG `confirmed_flush_lsn`), JVM-free `deltaring compact`, 5-term Iron Ledger balance, and peak RSS |
| **`pg-to-clickhouse`** | PostgreSQL 16 -> **DeltaRing** (`0.1.0`) -> ClickHouse 24 (`CollapsingMergeTree`) | Full snapshot throughput, live CDC catch-up via sentinel row, 65,536-VNode `deltaring reconcile`, exact SQL `COUNT(*)`/`SUM(amount)` parity, and peak RSS |
| **`baseline-debezium-clickhouse`** | PostgreSQL 16 -> **Apache Kafka 3.9 KRaft + Debezium 3.7.1 + ClickHouse Kafka Connect 1.7.0** -> ClickHouse 24 (`ReplacingMergeTree`) | Fair head-to-head baseline on the **exact same schema, seed SQL, and live CDC mutation workload**, summing peak RSS across `kafka` + `connect` containers |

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

# Run full side-by-side suite and generate Markdown + JSON report
python3 benchmarks/run_bench.py --preset prod --tracks all
```

Outputs are written to `benchmarks/results/<timestamp>_<preset>/`:
- `REPORT.md` — full hardware/version disclosure, summary comparison table, and per-track oracle verification.
- `results.json` — machine-readable raw metrics and per-container peak RSS breakdown.

Every track runs sequentially in isolation and cleans up all containers, networks, and volumes on completion or `Ctrl+C`.

---

## 5. Fairness & Scope Disclosure

- Both DeltaRing and the Debezium+Kafka+ClickHouse baseline receive matching fetch/batch sizes (`16,384` snapshot fetch, `4,096` CDC batch) and identical PostgreSQL `shared_buffers` / WAL tuning.
- On `prod` preset, Kafka receives `-Xmx2g -Xms1g` and Debezium/ClickHouse Kafka Connect receives `-Xmx4g -Xms2g` so JVM heaps are never artificially starved.
- DeltaRing is a single-node multi-core engine (no distributed cluster control plane or Web UI); Kafka + Debezium additionally provides a durable multi-consumer message broker. Both trade-offs should be noted alongside throughput and RSS numbers.
