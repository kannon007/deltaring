# CLI 命令行参考（`deltaring`）

每个正式发布包包含三个二进制文件：
- **`deltaring`**：全功能单作业执行器与预检、死信、对账、合并、影子对比、编译工具链。
- **`deltaringd`**：轻量执行器（`deltaringd --self-check` 可验证微内核全部不变量）。
- **`deltaring-mongo-sidecar`**：供 `kind: mongodb` 作业自动拉起的隔离进程。

---

## 子命令一览

| 子命令 | 用途 |
| :--- | :--- |
| `deltaring run <JOB.yaml\|JOB.pb>` | 前台运行批处理或实时流作业。 |
| `deltaring doctor <JOB.yaml\|JOB.pb> [--json]` | 只读预检网络、TLS、认证、数据库复制角色、复制槽 / GTID / Binlog 与目标端设置。 |
| `deltaring dry-run <JOB.yaml\|JOB.pb> [--limit <N>] [--table <name>] [--inspect-sink] [--json]` | 抽样试跑并校验表结构演进与目标能力，零写入目标端。 |
| `deltaring diff <OLD.yaml> <NEW.yaml> [--json]` | 对比两份配置，判断变更能否通过 `SIGHUP` 热重载还是需要重启。 |
| `deltaring status <JOB.yaml\|CKPT_DIR> [--json]` | 读取原子 `status.json`，查看运行阶段、每表状态、分阶段耗时与五项行数守恒账本。 |
| `deltaring recover-table <JOB.yaml\|JOB.pb> --table <ns.name> [--online] [--force] [--json]` | 对单张被隔离（`Quarantined`）的表重拉快照恢复，不影响其余健康表。 |
| `deltaring dlq list <JOB.yaml\|DLQ_DIR> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--limit <N>] [--json]` | 查看滚动 Zstd Parquet 死信队列中的异常行记录。 |
| `deltaring dlq export <JOB.yaml\|DLQ_DIR> --format jsonl\|csv\|parquet -o <OUT> [--table <t>] [--from-epoch <N>] [--to-epoch <M>]` | 导出死信数据用于排查或离线修复。 |
| `deltaring dlq replay --job <JOB.yaml\|JOB.pb> [--table <t>] [--from-epoch <N>] [--to-epoch <M>] [--input <FIXED.jsonl>] [--force] [--json]` | 按源端真实 Arrow 类型解码并重投修复后的死信数据（与实时隐私脱敏规则严格一致）。 |
| `deltaring reconcile <JOB.yaml\|JOB.pb> [--table <t>] [--mode auto\|checkpoint\|live] [--buckets <N>] [--checksum-col <c>]... [--format json\|csv] [--out <PATH>] [--repair]` | 执行 65,536 分桶同态指纹与数值校验和对账，加 `--repair` 可定点热修漂移分桶。 |
| `deltaring compact <JOB.yaml\|JOB.pb> [--table <ns.name>] [--target-file-mb <N>] [--sort-by <c1,c2>] [--keep-snapshots <N>] [--gc-orphans] [--dry-run] [--json]` | 免 JVM 合并 Iceberg v2 碎文件与 Equality Delete，并支持快照过期和孤儿文件清理（本地 / S3 `kind: iceberg`）。 |
| `deltaring shadow-diff --baseline <OLD.yaml> --candidate <NEW.yaml> [--snapshot-dir <DIR>] [--sample-source <PATH>] [--callout-cache <L0.bin>] [--format text\|json] [--out <PATH>] [--fail-on-diff] [--allow-live-snapshot-copy]` | 派生生产检查点与外调缓存，对新旧配置执行零写入影子对比。 |
| `deltaring compile <JOB.yaml> -o <JOB.pb> [--schema <FILE.json> \| --table <name>:<col:type,...>]... [--discover-schemas] [--embed-wasm]` | 将作业（含 SQL 拓扑与可选内嵌 Wasm）预编译为便携 `JOB.pb` 制品。 |
| `deltaring inspect <PLAN.pb\|JOB.pb> [--json]` | 查看预编译拓扑算子、输出表结构与元数据。 |
| `deltaring eject (--plan <PLAN.pb> \| --sql <SQL_OR_PATH> ...) [-o <OUT.rs>]` | 从编译拓扑生成独立 Rust 源码（拒绝明文脱敏密钥，必须使用 `${ENV:...}`）。 |
| `deltaring validate-wasm <FILE.wasm\|.wat> [--max-memory-mb <u32>] [--json]` | 上线前校验 Wasm 模块导出函数、ABI v2 契约与内存上限。 |

---

## 常用运维流程

### 上线前预检与试跑

```bash
deltaring doctor /etc/deltaring/orders.yaml
deltaring dry-run /etc/deltaring/orders.yaml --limit 20 --inspect-sink
deltaring run /etc/deltaring/orders.yaml
```

### 配置升级变更校验

```bash
deltaring diff /etc/deltaring/orders_v1.yaml /etc/deltaring/orders_v2.yaml
deltaring shadow-diff --baseline orders_v1.yaml --candidate orders_v2.yaml --fail-on-diff
```

### 死信查看、导出与重投

```bash
deltaring dlq list /etc/deltaring/orders.yaml --limit 50
deltaring dlq export /etc/deltaring/orders.yaml --format jsonl -o dirty.jsonl
# 修复 dirty.jsonl 中的异常行后重投：
deltaring dlq replay --job /etc/deltaring/orders.yaml --table public.orders --input dirty.jsonl
```
