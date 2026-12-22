# Oracle、SQL Server 与自定义 Sidecar（`oracle` / `mssql` / `sidecar`）

为保证主进程严格 `#![forbid(unsafe_code)]` 且内存可控，专有 C / OCI / ODBC 驱动通过 DeltaRing 零拷贝 Arrow IPC 协议（`DIPC` v1）隔离在独立子进程中运行。

---

## 核心能力

| 连接器 | `kind` | Source 能力 | Sink 交付等级 |
| :--- | :--- | :--- | :--- |
| **Oracle Database** | `oracle` | `AS OF SCN` 一致性快照、无主键 `ROWID` 分段续传（跨重启保持）、ADBC/CDC Sidecar | `IdempotentReplay`（有主键）/ `AtLeastOnce`（无主键），有主键支持局部更新 |
| **SQL Server** | `mssql` | `SNAPSHOT` 隔离级别快照、`rowversion` 增量水位（跨重启锁定 `(low, high)` 区间）、ADBC/CDC Sidecar | `IdempotentReplay`（有主键）/ `AtLeastOnce`（无主键），有主键支持局部更新 |
| **自定义 Sidecar** | `sidecar` | 任意语言实现 [`DIPC` v1 协议](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md) | 可配置（`supports_upsert` / `supports_delete_by_key`） |

---

## Oracle 参数（`kind: oracle`）

### Source 与 Sink 通用参数

| 参数 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :---: | :--- | :--- |
| `uri` | `string` | 是 | — | Oracle 连接 URI（内嵌密码自动脱敏）。 |
| `driver_path` | `string` | 否 | `null` | ADBC 动态库路径（`.so` / `.dll`）。 |
| `entrypoint` | `string` | 否 | `null` | 可选 ADBC 入口符号名。 |
| `user` / `password` | `string` | 否 | `null` | 独立凭据（请使用 `${ENV:ORACLE_PASSWORD}`）。 |
| `session_timezone` | `string` | 否 | `UTC` | 建连后校验并应用的会话时区。 |
| `stmt_cache_cap` | `usize` | 否 | `64` | 预编译语句缓存上限（`> 0`）。 |
| `lob_chunk_bytes` / `max_lob_bytes` | `usize` | 否 | `65536` / `16 MiB` | CLOB/BLOB 分块大小（`>= 1024`）与上限（`>= lob_chunk_bytes`）。 |
| `sidecar_bin` / `sidecar_args` | `string` / `list` | 否 | `null` / `[]` | Sidecar 路径与启动参数。 |
| `sidecar_limits` | `object` | 否 | 默认值 | `rpc_timeout_ms`（`30000`）、`max_frame_bytes`、`max_memory_mb`（`512`）、`max_respawns`、`env_allowlist`。 |
| `options` | `map<string, string>` | 否 | `{}` | 透传给驱动的额外键值对。 |

**Oracle Source 专属**：`service_name`（`string`）、`snapshot_scn`（`u64`，显式固定闪回 SCN）。  
**Oracle Sink 专属**：`target_namespace`、`table_name`、`drop_column_policy`、`require_exact_once`。

---

## SQL Server 参数（`kind: mssql`）

共享与 Oracle 完全一致的 `uri`、`driver_path`、`entrypoint`、`user`、`password`、`session_timezone`、`stmt_cache_cap`、`lob_chunk_bytes`、`max_lob_bytes`、`sidecar_bin`、`sidecar_args`、`sidecar_limits`、`options`，并额外支持：

| 参数 | 作用域 | 类型 | 默认值 | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| `database` | Source & Sink | `string` | `null` | 源/目标数据库名。 |
| `snapshot_isolation` | Source | `bool` | `true` | 要求开启 `ALLOW_SNAPSHOT_ISOLATION`（`deltaring doctor` 自动校验）。 |
| `rowversion_column` | Source | `string` | `null` | 基于 `rowversion` / `timestamp` 列进行增量同步。 |
| `target_namespace` / `table_name` | Sink | `string` | 同源 | 目标 Schema 与表名覆写。 |
| `drop_column_policy` / `require_exact_once` | Sink | — | `keep_nullable` / `false` | 目标端通用策略。 |

### 配置示例

```yaml
source:
  kind: mssql
  uri: "${ENV:MSSQL_URI}"
  database: core_erp
  snapshot_isolation: true
  rowversion_column: rv_ver
  session_timezone: UTC
  sidecar_bin: /usr/local/bin/deltaring-adbc-sidecar
  sidecar_limits:
    rpc_timeout_ms: 30000
    max_memory_mb: 512
```

---

## 自定义 IPC Sidecar（`kind: sidecar`）

接入任何实现 [`DIPC` v1 二进制协议](https://github.com/kannon007/deltaring/blob/main/docs/SIDECAR_PROTOCOL.md) 的外部进程：

| 参数 | 作用域 | 类型 | 必填 | 默认值 | 说明 |
| :--- | :--- | :--- | :---: | :--- | :--- |
| `program` | Source & Sink | `string` | 是 | — | Sidecar 可执行文件路径或命令名。 |
| `args` | Source & Sink | `list<string>` | 否 | `[]` | 传给子进程的命令行参数。 |
| `env` | Source & Sink | `map<string, string>` | 否 | `{}` | 附加环境变量（全部值自动纳入凭据脱敏列表）。 |
| `limits` | Source & Sink | `object` | 否 | 默认值 | `SidecarLimitsConfig` 进程隔离上限。 |
| `supports_cdc` | Source | `bool` | 否 | `true` | 声明是否支持流式 CDC。 |
| `emits_full_before_image` | Source | `bool` | 否 | `false` | 声明 `UPDATE`/`DELETE` 是否携带完整前镜像。 |
| `target_namespace` / `table_name` | Sink | `string` | 否 | 同源 | 目标命名空间与表名覆写。 |
| `supports_upsert` / `supports_delete_by_key` | Sink | `bool` | 否 | `true` | 能力声明（`supports_upsert: false` 时交付等级降级为 `AtLeastOnce`）。 |
| `drop_column_policy` / `require_exact_once` | Sink | — | 否 | `keep_nullable` / `false` | 目标端通用策略。 |
