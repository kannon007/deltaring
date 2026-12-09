# Phase-0 微内核减法审查与一手基准证伪门控（deltaring）

> **需求规格**：[docs/REQUIREMENTS_AND_ROADMAP.md](REQUIREMENTS_AND_ROADMAP.md) · **架构原稿**：[docs/architecture/deltaring_v3_0.md](architecture/deltaring_v3_0.md)
> **门控结论**：**`PASSED（Gate 0.1 ~ Gate 0.4 本机实测全部通过，正式解锁 Phase-1A）`**
> **复现命令**：`cargo test --workspace` · `cargo bench -p deltaring-ring --bench phase0_gates`

---

## 1. Phase-0 架构可行性与减法审查记录

1. **真需求与最小验证闭环（用 ~1,600 行纯安全微内核验证 `80%` 核心假设）**
   - **已验证成立**。未引入任何外部数据库/消息队列驱动，仅依靠 `deltaring-core` + `deltaring-state` + `deltaring-ring` 单套 `Arrow / Parquet v60.2` 底座，即完整跑通流批逐比特一致、1-bit 死信隔离、铁账守恒（`Source + Synthesized == SinkCommitted + Filtered + AuxDLQ`）、零停机在线加列（`SchemaEvolution`）与百万活跃 Key 向量化状态更新。
   - **Phase-0 已隔离/延后项**：`mysql_cdc`、`pg_replicate`、`rdkafka`、`SlateDB`、`fjall`、`vortex`、`arrow-adbc`、`wasmtime`、PG Wire 网关。
2. **最强反方事前验尸（已闭环修复的原稿隐患）**
   - `FrameEnvelope` 隐式 `8B` 尾部未初始化 Padding $\rightarrow$ 已在 [envelope.rs](../crates/deltaring-core/src/envelope.rs) 显式满配 `64B` 并通过编译期静态断言与编解码单测。
   - `VNodePagedColumn::write` 快照期仅写 `delta_stash` 而 `get()` 读旧页破坏逐比特确定性 $\rightarrow$ 已在 [paged_column.rs](../crates/deltaring-state/src/paged_column.rs) 改为单次堆直分配 `Arc<[T; 4096]>` 页级 CoW，确保 `Read-Your-Writes` 100% 强一致。
   - 单一依赖栈防分裂 $\rightarrow$ `cargo tree -d` 核验全仓 `arrow-*` / `parquet` 唯一锁定 `v60.2`。
3. **二阶维护与防过拟合边界**
   - `deltaring-ring` 计算核完全移除 `.await` 与系统物理墙钟调用，`EvalContext` 仅暴露逻辑 `watermark_ts` 与 `epoch_id`。
   - 全仓生产 `.rs` 单文件均控制在 `<= 350` 行以内；仅 [prefetch.rs](../crates/deltaring-state/src/prefetch.rs)（`67` 行）受控封装 `x86_64::_mm_prefetch` 硬件缓存预取提示。

---

## 2. Phase-0 物理实测核验台账（本机 Release `-O3` 实测值）

| 门控编号 | 核验项 | 硬性通过标准（Pass Criteria） | 本机实测结果（`rustc 1.99.1` Release） | 状态 |
| :---: | :--- | :--- | :--- | :---: |
| **Gate 0.1** | **零填充信封与全列 $\mathbb{Z}$-set 抵消契约** | `size_of::<FrameEnvelope>() == 64` 无隐式填充；`StringView` 过滤零堆重分配；全列同元组 `+1/-1` 自动抵消且不误消异值更新 | `FrameEnvelope = 64B`（精确对齐）；`StringView` 过滤底层 `Buffer` 指针零拷贝复用；全列撤回风暴抵消率 **`99.99%`**（`16,382 / 16,384`），单核全列抵消吞吐 **`4.89 M rows/s`** | [x] |
| **Gate 0.2** | **流批 100% 逐比特确定性 & 五项铁账** | 含脏数据、乱序撤回、空闲心跳、在线加列的输入集在 `batch=64` 与 `batch=16,384` 下输出字节哈希 `100%` 一致；算子级与纪元级铁账零误差 | `batch=64` 与 `batch=16,384` 导出 Zstd Parquet 字节哈希同为 **`0xa5a2294fd3d8d8a3`（`100%` 逐字节一致）**；`EpochIronLedger` 严格满足 `65,536 + 0(Synth) == 65,520(Committed) + 0(Filtered) + 16(AuxDLQ)`，全仓 10 个算子全部通过算子级局部守恒门控 | [x] |
| **Gate 0.3** | **`VNode` 32 组错峰快照一致性与跨线程尾延迟** | 快照并发高频读写零旧值回退；真实百万注册 Key 冻结保持 `O(num_pages)`；快照期内存波动 `< 3%`；跨线程 `64` 行微批环网端到端 `P99 < 2 ms` | 跨线程绑核 `rtrb` SPSC 环网端到端延迟 **`P50 = 5.30 µs`、`P99 = 18.20 µs`（`0.018 ms`，优于 `2 ms` 红线 `100+` 倍）、`P99.9 = 82.70 µs`**；真实注册 `1,048,576` 个 Key 后单组（`32,768` 活跃 Key）页式 CoW 冻结耗时 **`8.50 µs`**，并发随机写 CoW 页开销 **`2.73%`**（`7 / 256` 页，严格 `< 3%`） | [x] |
| **Gate 0.4** | **FastLanes 1024 对齐与 ROF 预取吞吐基线** | `1,048,576` 活跃 Key 在线 VWAP 状态更新单核吞吐显著优于行序列化对照组；`deltaringd` 边缘静态裁剪体积 `< 25 MB` | DeltaRing SoA + 内联 `KeyEntry` + ROF 预取单核吞吐 **`4.66 M rows/s`（`225.2 ms`）** vs 文本行序列化 `HashMap` **`0.51 M rows/s`（`2,073.4 ms`，`9.21x` 加速比）**、vs 16B 二进制行 `HashMap` **`2.86 M rows/s`（`366.6 ms`，`1.63x` 加速比）**；含 Arrow/Parquet `60.2` 的 `deltaringd` 边缘静态裁剪体积 **`9.96 MB`**（远低于 `< 25 MB` 红线） | [x] |

---

## 3. 验证代码与基准索引

- 确定性与混沌对账测试：[crates/deltaring-ring/tests/phase0_determinism.rs](../crates/deltaring-ring/tests/phase0_determinism.rs)
- Release 硬件基准压测：[crates/deltaring-ring/benches/phase0_gates.rs](../crates/deltaring-ring/benches/phase0_gates.rs)
