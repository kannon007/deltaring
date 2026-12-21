# 快速安装与 3 分钟 Demo

DeltaRing 严格采用 **一作业 = 一进程** 模型——不需要 JVM、不需要 Kafka，也不需要额外维护集群控制面。

---

## 1. 安装 DeltaRing

### 方式一：下载 Linux 预编译二进制（x86_64 / aarch64）

每个发布压缩包内含 `deltaring`（全功能 CLI 与执行器）、`deltaringd`（轻量执行器）以及 `deltaring-mongo-sidecar`，统一使用 `--profile release-max` 构建（其中 `deltaring` 与 `deltaringd` 在 Linux 默认启用 `jemalloc`；兼容 glibc 2.36+：Debian 12+、Ubuntu 24.04+、Fedora、Arch）。

```bash
# 可在 https://github.com/kannon007/deltaring/releases 查看最新版本号
TAG=v0.4.0
ARCH=$(uname -m)   # x86_64 或 aarch64

curl -fL "https://github.com/kannon007/deltaring/releases/download/${TAG}/deltaring-${TAG}-${ARCH}-unknown-linux-gnu.tar.gz" | tar -xz
sudo install -m 0755 "deltaring-${TAG}-${ARCH}-unknown-linux-gnu"/deltaring* /usr/local/bin/

deltaring --version
deltaringd --self-check
```

### 方式二：拉取多架构容器镜像（GHCR）

```bash
# 自动匹配 linux/amd64 与 linux/arm64
docker pull ghcr.io/kannon007/deltaring:latest
docker run --rm ghcr.io/kannon007/deltaring:latest --version
```

### 方式三：从源码编译（Rust 1.95+）

```bash
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar
```

---

## 2. 3 分钟 Demo A：PostgreSQL 16 -> Apache Iceberg v2（免 JVM）

本示例通过 Docker Compose 启动本地 PostgreSQL 16（已开启 `wal_level=logical`）和 DeltaRing：先完成 `public.orders` 全量快照，再自动切入实时逻辑复制，将 Parquet 数据与 Equality Delete 文件直写本地 Iceberg v2 仓库，并内置碎文件合并能力。

```bash
cd examples/quickstart/pg-to-iceberg
docker compose up -d
```

1. **查看作业状态与五项行数守恒账本**：
   ```bash
   docker compose exec deltaring deltaring status /etc/deltaring/job.yaml --json
   ```
   输出中 `live_status.iron_ledger` 下可以看到 `source_rows: 3`、`sink_committed_rows: 3` 与 `aux_dlq_rows: 0`（满足五项行数守恒账本）。

2. **在 Postgres 实时写入 `INSERT` / `UPDATE` / `DELETE`**：
   ```bash
   docker compose exec postgres psql -U postgres -d postgres -c "
     INSERT INTO public.orders (order_id, symbol, amount, status) VALUES (4, 'AVAX-USD', 310.0, 'filled');
     UPDATE public.orders SET amount = 455.0, status = 'filled' WHERE order_id = 2;
     DELETE FROM public.orders WHERE order_id = 3;
   "
   ```

3. **检查 Iceberg v2 元数据、试运行免 JVM 碎文件合并与 Prometheus 指标**：
   ```bash
   docker compose exec deltaring ls -la /var/lib/deltaring/warehouse/lake/orders/metadata
   docker compose exec deltaring deltaring compact /etc/deltaring/job.yaml --dry-run --json
   curl -s http://127.0.0.1:9101/metrics | head -n 20
   ```

4. **清理环境**：
   ```bash
   docker compose down -v
   ```

---

## 3. 3 分钟 Demo B：PostgreSQL 16 -> ClickHouse 24（`CollapsingMergeTree`）

本示例将 Postgres 实时增删改通过零哈希表 DBSP Z-set `+1 / -1` 直写 ClickHouse `CollapsingMergeTree(sign)`，并用 65,536 分桶同态指纹校验两端零漂移。

```bash
cd examples/quickstart/pg-to-clickhouse
docker compose up -d
```

1. **在 ClickHouse 查询初始全量同步结果**：
   ```bash
   docker compose exec clickhouse clickhouse-client --database analytics \
     --query "SELECT order_id, symbol, amount, status FROM orders FINAL ORDER BY order_id"
   ```

2. **在 Postgres 修改数据并验证 ClickHouse 秒级同步**：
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

3. **执行 65,536 分桶指纹对账**：
   ```bash
   docker compose exec deltaring deltaring reconcile /etc/deltaring/job.yaml --format json
   ```

4. **清理环境**：
   ```bash
   docker compose down -v
   ```

---

## 下一步

- 完整字段说明：[`job.yaml` 配置参考](job-yaml-reference.md)
- PG / MySQL / Iceberg / ClickHouse / Doris 生产配置：[生产连接器接入指南](connectors.md)
- `systemd`、`doctor`、死信重投、`compact` 与常见排障：[生产运维与常见排障](operations.md)
