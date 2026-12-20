# Operations & Troubleshooting

DeltaRing follows a **single-job process model**:
- Batch jobs (`full_snapshot`, `incremental_batch`) run to completion, verify the 5-term Iron Ledger (`source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`), print a JSON exit summary to `stdout`, and exit `0`.
- Streaming jobs (`snapshot_then_cdc`, `cdc_only`) run in the foreground for `systemd`, Docker, or Kubernetes supervision.

---

## 1. Production Deployment with `systemd`

A hardened unit template ships in [deploy/systemd/deltaring@.service](https://github.com/kannon007/deltaring/blob/main/deploy/systemd/deltaring@.service).

```bash
# 1. Create service user and directories
sudo useradd --system --home-dir /var/lib/deltaring --create-home --shell /usr/sbin/nologin deltaring
sudo install -d -o deltaring -g deltaring -m 0750 /etc/deltaring /var/lib/deltaring

# 2. Place job config and secrets (chmod 0600)
sudo cp examples/jobs/pg_to_iceberg_tls.yaml /etc/deltaring/orders_cdc.yaml
sudo install -o deltaring -g deltaring -m 0600 orders_cdc.env /etc/deltaring/orders_cdc.env

# 3. Preflight-check and sample dry-run before enabling
sudo -u deltaring env $(cat /etc/deltaring/orders_cdc.env | xargs) \
  deltaring doctor /etc/deltaring/orders_cdc.yaml
sudo -u deltaring env $(cat /etc/deltaring/orders_cdc.env | xargs) \
  deltaring dry-run /etc/deltaring/orders_cdc.yaml --limit 20

# 4. Install and start systemd unit
sudo cp deploy/systemd/deltaring@.service /etc/systemd/system/deltaring@.service
sudo systemctl daemon-reload
sudo systemctl enable --now deltaring@orders_cdc
```

### Graceful Stop & `< 5 ms` Hot-Reload

- **Stop (`SIGTERM` / `SIGINT`)**: `systemctl stop deltaring@orders_cdc` stops pulling new rows, drains in-flight batches, commits the checkpoint cleanly, and exits `0`.
- **Hot-reload (`SIGHUP`)**: `systemctl reload deltaring@orders_cdc` reloads `job.yaml` at the next `EpochBarrier` (`< 5 ms`).
  - Allowed live changes: `tables` filters (`namespaces` / `include` / `exclude`) and `transform.wasm` artifact swap.
  - Restart-required changes: `limits`, `observability`, `reconcile`, `compact`, non-Wasm `transform` edits, and immutable fields (`pipeline_id`, `read_mode`, `write_mode`, `source`, `sink`, `state.checkpoint_dir` — verify impact first with `deltaring diff`).

---

## 2. Day-2 Operations CLI Cheat Sheet

```bash
# Live / last job status & 5-term Iron Ledger from atomic status.json
deltaring status /etc/deltaring/orders_cdc.yaml --json

# Check config & state snapshot compatibility before rolling out a new YAML
deltaring diff orders_v1.yaml orders_v2.yaml

# Inspect, export, or replay rolling Zstd Parquet Dead-Letter Queue (DLQ) rows
deltaring dlq list /etc/deltaring/orders_cdc.yaml --limit 50
deltaring dlq export /etc/deltaring/orders_cdc.yaml --format jsonl -o dirty.jsonl
deltaring dlq replay --job /etc/deltaring/orders_cdc.yaml --table public.orders

# Recover a single Quarantined table without rescanning healthy tables
deltaring recover-table /etc/deltaring/orders_cdc.yaml --table public.orders

# Zero-scan 65,536-VNode financial reconciliation & targeted single-bucket repair
deltaring reconcile /etc/deltaring/orders_cdc.yaml --format json --out report.json --repair

# JVM-free Iceberg v2 small-file & Equality Delete compaction + orphan GC
deltaring compact /etc/deltaring/orders_cdc.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans

# Fork production checkpoint + L0 callout cache for zero-write shadow testing
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff
```

---

## 3. Monitoring, Stage Profiling & Checkpoint Mirror Alerts

When `observability.metrics_bind` is configured (e.g., `"127.0.0.1:9101"`), DeltaRing exposes a synchronous zero-`tokio` HTTP server:
- `GET /metrics` — Prometheus text exposition:
  - Core throughput & health: `deltaring_sink_committed_rows_total`, `deltaring_aux_dlq_rows_total`, `deltaring_event_lag_ms`, `deltaring_committed_epoch`, `deltaring_process_rss_bytes`.
  - 7-stage microsecond breakdown: `deltaring_stage_duration_microseconds_total{stage="source_decode|voq_dequeue|ring_compute|lowering|fingerprint|sink_prepare|commit_ack"}` and `deltaring_stage_epochs_timed_total` (also available per-table in `status.json`).
  - Checkpoint mirror health: `deltaring_checkpoint_repairs_total`, `deltaring_checkpoint_mirror_lagging`, and `deltaring_checkpoint_mirror_write_errors_total`.
- `GET /healthz` — Liveness probe (`200 OK` while process loop is healthy).
- `GET /readyz` — Readiness probe (`200 OK` while in `Backfilling`, `Streaming`, or `Completed` state; `503` during `Starting`, `Reconnecting`, `PausedBackpressure`, or `Failed`).

Configure `observability.webhook_url` with `webhook_dlq_threshold` and `webhook_lag_ms_threshold` for push alerts over HTTPS.

> **Tip**: If `deltaring_checkpoint_repairs_total` increments after a restart, DeltaRing detected a corrupted or wiped local checkpoint file and automatically restored it from `state.checkpoint_mirror` (inspect local disk health promptly).

---

## 4. Common Troubleshooting

| Symptom / Error | Cause | Fix |
| :--- | :--- | :--- |
| Exit code `2`: missing replication slot | `source.create_slot` defaults to `false` to prevent accidental unmanaged slots on prod Postgres | Create the slot via `SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput');` (or set `create_slot: true` in dev/staging) |
| Exit code `2`: `REPLICA IDENTITY FULL` required | Target sink (`iceberg` / `clickhouse` `collapsing_merge_tree`) needs full before-images for exact `UPDATE`/`DELETE` | Run `ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;` on the source Postgres table |
| Startup fails: `tls.mode='verify_full' requires an https:// URL` | TLS mode conflicts with `http://` endpoint (or `mode: disable` with `https://`) | Match scheme and TLS mode: `https://` + `verify_full` in production, or `http://` + `disable` for local dev |
| `deltaring doctor` warns `non_replicated_deduplication_window = 0` | Existing standalone ClickHouse table disables token deduplication | Run `ALTER TABLE <db>.<table> MODIFY SETTING non_replicated_deduplication_window = 1000;` |
| Single table marked `Quarantined` while others keep syncing | Repeated per-table schema/sink error exceeded `limits.max_consecutive_table_errors` | Fix downstream DDL or inspect `deltaring dlq list`, then run `deltaring recover-table <job.yaml> --table <ns.name>` |
| `SIGHUP reload rejected: immutable fields` | Changed `source`, `sink`, `read_mode`, `write_mode`, `pipeline_id`, or `checkpoint_dir` during live reload | Stop cleanly (`SIGTERM`), verify with `deltaring diff`, and start the updated config |
