# 生产运维与常见排障

DeltaRing 坚持 **单作业单进程** 运行模型：
- 离线批作业（`full_snapshot`、`incremental_batch`）跑完并校验五项行数守恒账本（`source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`），在 `stdout` 输出 JSON 结算单后立即 `exit(0)`。
- 实时流作业（`snapshot_then_cdc`、`cdc_only`）前台阻塞运行，直接交给 `systemd`、Docker 或 Kubernetes 托管常驻与拉起。

---

## 1. 使用 `systemd` 部署生产流作业

仓库内置了已加固的 `systemd` 服务模板：[deploy/systemd/deltaring@.service](https://github.com/kannon007/deltaring/blob/main/deploy/systemd/deltaring@.service)。

```bash
# 1. 创建专用系统用户与目录
sudo useradd --system --home-dir /var/lib/deltaring --create-home --shell /usr/sbin/nologin deltaring
sudo install -d -o deltaring -g deltaring -m 0750 /etc/deltaring /var/lib/deltaring

# 2. 放置作业配置与仅属主可读的密钥文件（chmod 0600）
sudo cp examples/jobs/pg_to_iceberg_tls.yaml /etc/deltaring/orders_cdc.yaml
sudo install -o deltaring -g deltaring -m 0600 orders_cdc.env /etc/deltaring/orders_cdc.env

# 3. 上线前先跑 doctor 预检与 dry-run 抽样试跑
sudo -u deltaring env $(cat /etc/deltaring/orders_cdc.env | xargs) \
  deltaring doctor /etc/deltaring/orders_cdc.yaml
sudo -u deltaring env $(cat /etc/deltaring/orders_cdc.env | xargs) \
  deltaring dry-run /etc/deltaring/orders_cdc.yaml --limit 20

# 4. 注册并启动服务
sudo cp deploy/systemd/deltaring@.service /etc/systemd/system/deltaring@.service
sudo systemctl daemon-reload
sudo systemctl enable --now deltaring@orders_cdc
```

### 优雅停机与 `< 5 ms` 热重载

- **优雅停机（`SIGTERM` / `SIGINT`）**：执行 `systemctl stop deltaring@orders_cdc` 后，进程停止拉取新数据、刷完在途批次并原子落盘检查点后 `exit(0)` 退出。
- **在线热重载（`SIGHUP`）**：执行 `systemctl reload deltaring@orders_cdc`，在下一个 `EpochBarrier`（`< 5 ms`）完成重载。
  - 支持热改项：`tables` 表过滤（`namespaces` / `include` / `exclude`）与 `transform.wasm` 插件包热替换。
  - 需重启生效项：`limits`、`observability`、`reconcile`、`compact`、非 Wasm `transform` 变更以及不可热改字段（`pipeline_id`、`read_mode`、`write_mode`、`source`、`sink`、`state.checkpoint_dir`，变更前可先执行 `deltaring diff` 预检）。

---

## 2. 日常运维 CLI 速查

```bash
# 读取原子 status.json 查看延迟、吞吐与五项行数守恒账本
deltaring status /etc/deltaring/orders_cdc.yaml --json

# 上线改版前离线对比新旧配置及已有检查点状态快照兼容性
deltaring diff orders_v1.yaml orders_v2.yaml

# 查看、导出或在修表后重投滚动 Zstd Parquet 死信（DLQ）
deltaring dlq list /etc/deltaring/orders_cdc.yaml --limit 50
deltaring dlq export /etc/deltaring/orders_cdc.yaml --format jsonl -o dirty.jsonl
deltaring dlq replay --job /etc/deltaring/orders_cdc.yaml --table public.orders

# 单独追平被隔离的故障表，无需重导其余健康表
deltaring recover-table /etc/deltaring/orders_cdc.yaml --table public.orders

# 零扫库 65,536 分桶财务对账单与秒级单桶热修
deltaring reconcile /etc/deltaring/orders_cdc.yaml --format json --out report.json --repair

# 免 JVM Iceberg v2 碎文件与 Equality Delete 合并 + 孤儿文件安全清理
deltaring compact /etc/deltaring/orders_cdc.yaml --target-file-mb 128 --keep-snapshots 5 --gc-orphans

# 分叉线上检查点与录制外呼缓存做新旧逻辑影子对比（零写生产表、零外呼扣费）
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff
```

---

## 3. 监控指标、分段耗时与检查点镜像告警

配置 `observability.metrics_bind`（如 `"127.0.0.1:9101"`）后，进程内置零 `tokio` 同步 HTTP 端点：
- `GET /metrics`：Prometheus 文本指标：
  - 核心吞吐与健康：`deltaring_sink_committed_rows_total`、`deltaring_aux_dlq_rows_total`、`deltaring_event_lag_ms`、`deltaring_committed_epoch`、`deltaring_process_rss_bytes`。
  - 7 段微秒耗时：`deltaring_stage_duration_microseconds_total{stage="source_decode|voq_dequeue|ring_compute|lowering|fingerprint|sink_prepare|commit_ack"}` 与 `deltaring_stage_epochs_timed_total`（`status.json` 同步输出按表明细）。
  - 检查点镜像状态：`deltaring_checkpoint_repairs_total`（自动修复次数）、`deltaring_checkpoint_mirror_lagging`（副盘落后标志）与 `deltaring_checkpoint_mirror_write_errors_total`。
- `GET /healthz`：存活探针（主循环正常时返回 `200 OK`）。
- `GET /readyz`：就绪探针（作业处于 `Backfilling`、`Streaming` 或 `Completed` 状态时返回 `200 OK`；`Starting`、`Reconnecting`、`PausedBackpressure` 或 `Failed` 时返回 `503`）。

配置 `observability.webhook_url` 与 `webhook_dlq_threshold`、`webhook_lag_ms_threshold` 可在异常时推送 HTTPS 告警。

> **运维提示**：若重启后 `deltaring_checkpoint_repairs_total` 增长，说明本地主盘检查点出现损坏或丢失，DeltaRing 已自动从 `state.checkpoint_mirror` 校验拉回并修复，建议及时排查本地磁盘健康状态。

---

## 4. 常见报错与处理

| 现象 / 报错 | 原因 | 处理方式 |
| :--- | :--- | :--- |
| 退出码 `2`：找不到逻辑复制槽 | `source.create_slot` 默认为 `false`，避免在生产 Postgres 意外建出无人管理的复制槽 | 在源库执行 `SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput');`（测试环境可改 `create_slot: true`） |
| 退出码 `2`：提示需要 `REPLICA IDENTITY FULL` | 目标端（如 `iceberg`、`clickhouse` `collapsing_merge_tree`）需要完整旧值生成精确更新/删除 | 在源库表上执行 `ALTER TABLE <schema>.<table> REPLICA IDENTITY FULL;` |
| 启动报错：`tls.mode='verify_full' requires an https:// URL` | TLS 模式与目标 URL 协议不匹配（或 `https://` 配了 `disable`） | 保持协议与模式一致：生产统一 `https://` + `verify_full`，本地测试用 `http://` + `disable` |
| `deltaring doctor` 提示 `non_replicated_deduplication_window = 0` | 存量 ClickHouse 单机表关闭了插入令牌去重窗口 | 执行 `ALTER TABLE <db>.<table> MODIFY SETTING non_replicated_deduplication_window = 1000;` |
| 单表进入 `Quarantined` 隔离状态，其余表正常 | 该表连续出错次数超过 `limits.max_consecutive_table_errors` | 检查下游表结构或 `deltaring dlq list` 修复问题后，运行 `deltaring recover-table <job.yaml> --table <ns.name>` |
| `SIGHUP reload rejected: immutable fields` | 热重载时改动了 `source`、`sink`、`read_mode`、`write_mode`、`pipeline_id` 或 `checkpoint_dir` | 先用 `deltaring diff` 确认变更，再通过 `SIGTERM` 优雅停机后用新配置重启 |
