# CLI Reference (`deltaring`)

DeltaRing ships three binaries in every release archive:
- **`deltaring`**: Full-featured single-job runner, preflight doctor, DLQ, reconciliation, compaction, shadow-diff, and topology compiler.
- **`deltaringd`**: Lightweight daemon runner (`deltaringd --self-check` verifies the microkernel invariants).
- **`deltaring-mongo-sidecar`**: Isolated MongoDB sidecar spawned automatically by `kind: mongodb` jobs.

---

## Subcommands Overview

| Subcommand | Purpose |
| :--- | :--- |
| `deltaring run <JOB.yaml\|JOB.pb>` | Execute a batch or streaming job in the foreground. |
| `deltaring doctor <JOB.yaml\|JOB.pb> [--json]` | Run read-only preflight checks (network, TLS, auth, replication roles, slot/GTID/binlog, sink settings). |
| `deltaring dry-run <JOB.yaml\|JOB.pb> [--limit <N>] [--table <name>] [--inspect-sink] [--json]` | Sample rows, validate schema evolution & capabilities, and preview output without writing to the sink. |
| `deltaring diff <OLD.yaml> <NEW.yaml> [--json]` | Check whether config changes are `SIGHUP`-reloadable or require a restart. |
| `deltaring status <JOB.yaml\|CKPT_DIR> [--json]` | Inspect live or last-run state, per-table phases, stage timings, and the 5-term Iron Ledger from atomic `status.json`. |
| `deltaring recover-table <JOB.yaml\|JOB.pb> --table <ns.name> [--online] [--force] [--json]` | Re-snapshot and recover a single `Quarantined` table without rescanning healthy tables. |
| `deltaring dlq list <JOB.yaml\|DLQ_DIR> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--limit <N>] [--json]` | List dead-letter entries stored in rolling Zstd Parquet DLQ files. |
| `deltaring dlq export <JOB.yaml\|DLQ_DIR> --format jsonl\|csv\|parquet -o <OUT> [--table <t>] [--from-epoch <N>] [--to-epoch <M>]` | Export DLQ rows for inspection or offline data repair. |
| `deltaring dlq replay --job <JOB.yaml\|JOB.pb> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--input <FIXED.jsonl>] [--force] [--json]` | Replay repaired DLQ rows through the pre-transform source schema (including privacy masking parity) into the sink. |
| `deltaring reconcile <JOB.yaml\|JOB.pb> [--table <t>] [--mode auto\|checkpoint\|live] [--buckets <N>] [--checksum-col <c>]... [--format json\|csv] [--out <PATH>] [--repair]` | Run 65,536-VNode homomorphic fingerprint & numeric checksum reconciliation, optionally repairing drifted buckets. |
| `deltaring compact <JOB.yaml\|JOB.pb> [--table <ns.name>] [--target-file-mb <N>] [--sort-by <c1,c2>] [--keep-snapshots <N>] [--gc-orphans] [--dry-run] [--json]` | JVM-free Iceberg v2 small-file & Equality Delete compaction plus snapshot expiry and orphan file GC (local/S3 `kind: iceberg`). |
| `deltaring shadow-diff --baseline <OLD.yaml> --candidate <NEW.yaml> [--snapshot-dir <DIR>] [--sample-source <PATH>] [--callout-cache <L0.bin>] [--format text\|json] [--out <PATH>] [--fail-on-diff] [--allow-live-snapshot-copy]` | Fork checkpoint state & L0 callout cache to compare two configs zero-write before production rollout. |
| `deltaring compile <JOB.yaml> -o <JOB.pb> [--schema <FILE.json> \| --table <name>:<col:type,...>]... [--discover-schemas] [--embed-wasm]` | Precompile a job (including SQL topologies and optional embedded Wasm) into a portable `JOB.pb` artifact. |
| `deltaring inspect <PLAN.pb\|JOB.pb> [--json]` | Inspect compiled topology operators, schemas, and metadata. |
| `deltaring eject (--plan <PLAN.pb> \| --sql <SQL_OR_PATH> ...) [-o <OUT.rs>]` | Code-generate a standalone Rust pipeline from a compiled topology (rejects plaintext privacy keys; requires `${ENV:...}`). |
| `deltaring validate-wasm <FILE.wasm\|.wat> [--max-memory-mb <u32>] [--json]` | Verify Wasm module exports, ABI v2 contract, and memory bounds before deploying. |

---

## Common Workflows

### Pre-Flight Before Starting Production Sync

```bash
deltaring doctor /etc/deltaring/orders.yaml
deltaring dry-run /etc/deltaring/orders.yaml --limit 20 --inspect-sink
deltaring run /etc/deltaring/orders.yaml
```

### Safe Config Rollout

```bash
deltaring diff /etc/deltaring/orders_v1.yaml /etc/deltaring/orders_v2.yaml
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff
```

### Inspecting and Replaying Dead-Letter Rows

```bash
deltaring dlq list /etc/deltaring/orders.yaml --limit 50
deltaring dlq export /etc/deltaring/orders.yaml --format jsonl -o dirty.jsonl
# Edit dirty.jsonl to fix invalid rows, then replay:
deltaring dlq replay --job /etc/deltaring/orders.yaml --table public.orders --input dirty.jsonl
```
