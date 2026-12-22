# What is DeltaRing?

**DeltaRing** is a single-binary, Safe Rust streaming and batch data synchronization and stateful compute engine built on **Apache Arrow (`60.2`)** and **DBSP $\mathbb{Z}$-set algebra**.

Instead of deploying a multi-node Kafka + Debezium + Spark/Flink stack for direct data movement, DeltaRing runs one declarative `job.yaml` in one OS process — with zero JVM, zero external message broker, and predictable low memory usage.

---

## Pipeline Model

Every DeltaRing job follows a clean four-stage columnar pipeline:

```text
  Source (Snapshot / CDC)
        │  Arrow RecordBatch + Z-set weights (+1 / -1) + 1-bit dlq_mask
        ▼
  Transform (Optional: SQL · Privacy Masking · Wasm v2 · HTTP Callout)
        │  Synchronous, deterministic ring operators (zero .await / wall clock)
        ▼
  Lowering & Epoch Coordinator (VOQ + EpochBarrier)
        │  Verify 5-term Iron Ledger row conservation
        ▼
  Sink (Atomic CAS / 2PC / Idempotent Replay) + Checkpoint & Mirror
```

---

## Five Core Guarantees

| Guarantee | What It Means in Practice |
| :--- | :--- |
| **Bit-Exact Stream/Batch Determinism** | Operator execution is strictly synchronous with zero wall-clock reads (event time comes solely from `FrameEnvelope.watermark_ts`). Running the same topology at `batch=64` (streaming) or `batch=16,384` (batch) produces bit-identical output bytes. |
| **Zero-SerDe Columnar Hot Path** | Every batch travels in Apache Arrow (`StringView` / `BinaryView`) with a fixed `64-byte` `FrameEnvelope`. Native binary wire protocols (`COPY BINARY`, `pgoutput`, MySQL Binlog, ClickHouse `ArrowStream`, Parquet) avoid JSON/Avro text round-trips. |
| **5-Term Iron Ledger & 1-Bit DLQ** | Per-row parse failures, numeric overflows, or invalid dates never kill a healthy batch or silently drop rows. Dirty rows are isolated via a `1-bit dlq_mask` to rolling Zstd Parquet DLQ files, and every `EpochBarrier` verifies:<br>`source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`. |
| **Zero Heavy Native Dependencies** | All TLS/HTTPS uses pure-Rust `rustls` (`ring`) and pooled sync `ureq`. No `openssl-sys`, `aws-lc-sys`, `rdkafka-sys`, `tonic`, or `arrow-flight`. Official MongoDB driver isolation lives strictly in `deltaring-mongo-sidecar`. |
| **Self-Healing Single-Process Ops** | Dual-write checkpoint mirroring (local secondary disk or S3) with automatic read-repair on disk corruption, per-table quarantine without halting healthy tables, `< 5 ms` `SIGHUP` reload, and built-in `doctor`, `reconcile`, `compact`, and `shadow-diff`. |

---

## Read Modes & Write Modes

### `read_mode`
- **`full_snapshot`**: Scans matched tables in parallel PK ranges, commits, verifies the 5-term ledger, prints a JSON summary, and exits `0`.
- **`incremental_batch`**: Resumes from the saved cursor / watermark / Iceberg snapshot, syncs new changes, and exits `0`.
- **`snapshot_then_cdc`**: Runs a parallel initial snapshot, bridges the overlap window cleanly, then stays in the foreground streaming live CDC.
- **`cdc_only`**: Streams live CDC directly from the current or checkpointed cursor (required for 2-table `transform.join_route`).

### `write_mode`
- **`upsert`** *(default)*: Inserts new rows, updates existing keys, and applies deletes (`-1` Z-set weights).
- **`append`**: Appends positive rows (ideal for log tables, append-only `files`, or `merge_tree`).
- **`overwrite_table`** *(batch modes only)*: Truncates/replaces the target table on split 0, then writes remaining splits without re-truncating. Rejected at preflight on streaming modes (`snapshot_then_cdc`, `cdc_only`).
- **`overwrite_partition:<value>`** *(batch modes only)*: Replaces a target partition on sinks with `supports_partition_overwrite: true` (rejected at preflight on unsupported sinks and streaming modes).

---

## When to Use DeltaRing — and When Not To

**Great fit:**
- Direct database-to-lakehouse/OLAP/warehouse sync (`PostgreSQL`/`MySQL`/`MongoDB` → `Iceberg v2`, `ClickHouse`, `Doris/StarRocks`, `BigQuery`, `Snowflake`, `Elasticsearch`, `Redis`).
- Teams wanting low infrastructure cost (`14–325 MiB` RSS per job) and simple `systemd` / Docker / Kubernetes supervision without running Kafka + Connect + Spark.
- Regulated workloads needing deterministic cross-table privacy masking, 5-term row accounting, and zero-scan 65,536-VNode financial reconciliation.

**Keep Kafka + Debezium when:**
- You need a shared multi-tenant event bus where 10+ independent consumer groups replay historical streams with separate retention policies.
- Your organization already operates a managed Kafka Connect cluster with a centralized Web UI and wants to keep that control plane.

---

## Next Steps
- Follow the [3-Minute Quickstart](/guide/quickstart) to run a live local Docker demo.
- Explore the [16-Connector Capability Matrix](/guide/connectors).
- Review [Reproducible Benchmarks](/guide/benchmarks).
