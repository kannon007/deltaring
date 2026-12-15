# Quickstart & Installation

DeltaRing runs strictly as **one job per OS process**—no JVM, no Kafka broker, and no cluster control plane required.

---

## 1. Install DeltaRing

### Option A: Prebuilt Linux Binaries (x86_64 & aarch64)

Each release archive bundles `deltaring` (CLI + runner), `deltaringd` (minimal runner), and `deltaring-mongo-sidecar`, built with `--profile release-max` and Linux `jemalloc` (glibc 2.36+ compatible: Debian 12+, Ubuntu 24.04+, Fedora/Arch).

```bash
# Replace TAG with a release tag from https://github.com/kannon007/deltaring/releases
TAG=v0.1.0-rc.1
ARCH=$(uname -m)   # x86_64 or aarch64

curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

### Option B: Multi-Arch Container Image (GHCR)

```bash
# Multi-arch manifest supporting linux/amd64 and linux/arm64
docker pull ghcr.io/kannon007/deltaring:latest
docker run --rm ghcr.io/kannon007/deltaring:latest --version
```

> During prerelease testing before `v0.1.0`, pass `DELTARING_IMAGE=ghcr.io/kannon007/deltaring:0.1.0-rc.1`.

### Option C: Build From Source (Rust 1.95+)

```bash
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar
```

---

## 2. 3-Minute Demo A: PostgreSQL 16 -> Apache Iceberg v2 (Zero JVM)

This demo starts PostgreSQL 16 (`wal_level=logical`) and DeltaRing via Docker Compose, takes an initial snapshot of `public.orders`, switches seamlessly into live logical CDC, and writes Iceberg v2 Parquet data + Equality Delete files locally with built-in compaction.

```bash
cd examples/quickstart/pg-to-iceberg

# Start Postgres + DeltaRing (use DELTARING_IMAGE=ghcr.io/kannon007/deltaring:0.1.0-rc.1 for prerelease)
docker compose up -d
```

1. **Check live status and 5-term Iron Ledger**:
   ```bash
   docker compose exec deltaring deltaring status /etc/deltaring/job.yaml --json
   ```
   You should see `source_rows: 3`, `sink_committed_rows: 3`, and `ledger_balanced: true`.

2. **Stream live `INSERT`, `UPDATE`, and `DELETE` changes from Postgres**:
   ```bash
   docker compose exec postgres psql -U postgres -d postgres -c "
     INSERT INTO public.orders (order_id, symbol, amount, status) VALUES (4, 'AVAX-USD', 310.0, 'filled');
     UPDATE public.orders SET amount = 455.0, status = 'filled' WHERE order_id = 2;
     DELETE FROM public.orders WHERE order_id = 3;
   "
   ```

3. **Inspect Iceberg v2 metadata, Parquet files, and dry-run JVM-free compaction**:
   ```bash
   docker compose exec deltaring ls -la /var/lib/deltaring/warehouse/lake/orders/metadata
   docker compose exec deltaring deltaring compact /etc/deltaring/job.yaml --dry-run --json
   curl -s http://127.0.0.1:9101/metrics | head -n 20
   ```

4. **Clean up**:
   ```bash
   docker compose down -v
   ```

---

## 3. 3-Minute Demo B: PostgreSQL 16 -> ClickHouse 24 (`CollapsingMergeTree`)

This demo streams Postgres inserts, updates, and deletes directly into ClickHouse `CollapsingMergeTree(sign)` using zero-HashMap DBSP Z-set `+1 / -1` rows and verifies zero drift with 65,536-VNode reconciliation.

```bash
cd examples/quickstart/pg-to-clickhouse
docker compose up -d
```

1. **Query initial snapshot rows in ClickHouse**:
   ```bash
   docker compose exec clickhouse clickhouse-client --database analytics \
     --query "SELECT order_id, symbol, amount, status FROM orders FINAL ORDER BY order_id"
   ```

2. **Mutate rows in Postgres and verify sub-second CDC in ClickHouse**:
   ```bash
   docker compose exec postgres psql -U postgres -d postgres -c "
     INSERT INTO public.orders (order_id, symbol, amount, status) VALUES (4, 'LINK-USD', 199.5, 'filled');
     UPDATE public.orders SET amount = 500.0, status = 'filled' WHERE order_id = 2;
     DELETE FROM public.orders WHERE order_id = 3;
   "

   sleep 2
   docker compose exec clickhouse clickhouse-client --database analytics \
     --query "SELECT order_id, symbol, amount, status FROM orders FINAL ORDER BY order_id"
   ```

3. **Run 65,536-VNode fingerprint reconciliation**:
   ```bash
   docker compose exec deltaring deltaring reconcile /etc/deltaring/job.yaml --format json
   ```

4. **Clean up**:
   ```bash
   docker compose down -v
   ```

---

## Next Steps

- Full YAML schema: [job.yaml Reference](job-yaml-reference.md)
- Production Postgres / MySQL / Iceberg / ClickHouse / Doris setup: [Connector Setup Guide](connectors.md)
- `systemd`, `doctor`, DLQ replay, `compact`, and troubleshooting: [Operations & Troubleshooting](operations.md)
