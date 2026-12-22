# AGENTS.md — DeltaRing Architecture & Contributor Guide

> **DeltaRing** is a full-speed, zero-serialization, streaming + batch incremental sync and stateful compute microkernel built on Safe Rust, Apache Arrow (`60.2`), and DBSP $\mathbb{Z}$-set algebra (`deltaring`, `deltaringd`, and `deltaring-mongo-sidecar`).

---

## 1. Document-First Authority (SSOT)

1. Always keep authoritative architecture specifications aligned before modifying wire protocols, state formats, or crate boundaries:
   - Requirements & Roadmap (incl. Phase-0 Gate Summary): [docs/REQUIREMENTS_AND_ROADMAP.md](docs/REQUIREMENTS_AND_ROADMAP.md)
   - Workspace Layout & Dependency DAG: [docs/architecture/DIRECTORY_DESIGN.md](docs/architecture/DIRECTORY_DESIGN.md)
   - Heterogeneous Connector Architecture: [docs/architecture/CONNECTOR_ARCHITECTURE.md](docs/architecture/CONNECTOR_ARCHITECTURE.md)
   - Sidecar IPC Protocol (`DIPC` v1): [docs/SIDECAR_PROTOCOL.md](docs/SIDECAR_PROTOCOL.md)
   - Historical v3.0 Design RFC (archived; superseded by the specs above): [docs/architecture/deltaring_v3_0.md](docs/architecture/deltaring_v3_0.md)
2. Keep temporary scripts, flamegraphs, and local benchmark datasets inside `scratch/` and `data/` (both gitignored) — never pollute `crates/` or `bins/`.

---

## 2. Five Non-Negotiable Microkernel Invariants

1. **Bit-Exact Stream/Batch Determinism**:
   - Inside `deltaring-ring`, operator execution is strictly synchronous: **zero `.await`** and **zero wall-clock reads** (`SystemTime::now` / `Instant::now` are forbidden in business logic; event time comes exclusively from `FrameEnvelope.watermark_ts`).
   - `VNodePagedColumn<T>` must preserve `Read-Your-Writes` consistency via page-level CoW (`Arc::make_mut`) during 32-group staggered snapshots.
   - Identical operator topologies running at `batch=64` (streaming) and `batch=16,384` (batch) must produce bit-identical output bytes and state bit patterns.

2. **Zero-SerDe Hot Path & Single Locked Arrow Stack**:
   - `FrameEnvelope` is compile-time asserted to exact `64 Bytes` (`#[repr(C, align(64))]`, zero implicit tail padding); variable-length strings and bytes use Arrow `StringViewArray` / `BinaryViewArray`.
   - Root `Cargo.toml` `[workspace.dependencies]` locks **one single version** of `arrow-*`, `parquet`, `datafusion-*`, and `object_store`. Always verify zero core columnar version splits with `cargo tree -d --workspace --all-features`.
   - Workspace `--all-features` must stay strictly free of `aws-lc-rs`, `aws-lc-sys`, `openssl-sys`, `rdkafka-sys`, `tonic`, and `arrow-flight`. All TLS/HTTPS uses pure-Rust `rustls` (`ring` backend) + pooled sync `ureq`; official `mongodb = "=3.6.0"` is strictly isolated inside `bins/deltaring-mongo-sidecar`.

3. **Five-Term Iron Ledger Conservation & 1-Bit DLQ Bypass**:
   - Per-row parse failures, numeric overflows, or invalid dates must never return a batch-killing `Err` or silently drop rows. Isolate dirty rows via `1-bit dlq_mask` to the dead-letter bus and verify exact conservation on every `EpochBarrier`:
     `source_rows + synthesized_rows == sink_committed_rows + filtered_rows + aux_dlq_rows`.

4. **Strict Modularity, Layered DAG & 2-Point `unsafe` Isolation**:
   - **File Size Budget**: Target `<= 400` production lines per `.rs` file (hard cap `700` lines excluding `#[cfg(test)]`; `verify_release_gates.ps1` enforces `OVER_400_COUNT=0`).
   - **One-Way Dependency DAG**:
     `deltaring-core (L0) <- deltaring-state / deltaring-ring (L1) <- deltaring-plan / deltaring-wasm / deltaring-connector / deltaring-connectors / deltaring-gateway (L2) <- bins/* (L3)`.
     `deltaring-core`, `deltaring-ring`, `deltaring-connector`, `deltaring-connectors`, `deltaring-gateway`, and `deltaringd --no-default-features --features wasm-jit,callout` must stay strictly free of `tokio`, `mongodb`, `tonic`, and `arrow-flight`; default `deltaringd` & `deltaring-cli` stay strictly free of `mongodb`, `tonic`, and `arrow-flight`.
   - **`unsafe` Policy**: `#![forbid(unsafe_code)]` is mandatory across `deltaring-core`, `deltaring-ring`, `deltaring-plan`, `deltaring-connector`, `deltaring-connectors`, `deltaring-gateway`, and `bins/*`. Controlled `unsafe` is permitted only inside the two isolated `<= 150`-line modules (`crates/deltaring-state/src/prefetch.rs` and `crates/deltaring-wasm/src/ffi_guard.rs`), each with `// SAFETY:` proofs and unit tests.

5. **Causal Truncation & Bounded External Callouts**:
   - Vectorized `AS OF JOIN`, event-time windows, and factor backfills must strictly enforce `t_right <= t_left` with zero lookahead leakage.
   - `AsyncBatchOperator` and synchronous `http_callout` must enforce bounded concurrency, timeout degradation to `dlq_mask`, and hard session call quotas.

---

## 3. Speed-First Release Profile, Cross-Platform Parity & Zero Plaintext Credentials

1. Production binaries (`deltaring`, `deltaringd`, `deltaring-mongo-sidecar`) are built with `--profile release-max` (`opt-level=3`, `lto="thin"`, `codegen-units=1`, `panic="abort"`, `strip="symbols"`; override `CARGO_PROFILE_RELEASE_MAX_LTO=fat` on 32 GiB+ hosts) prioritizing runtime throughput over artificial binary-size caps, with Linux default `tikv-jemallocator` behind `#[cfg(all(target_os = "linux", feature = "jemalloc"))]`.
2. Platform-specific features (`tikv-jemallocator`, CPU pinning, prefetch intrinsics) must compile cleanly behind `#[cfg(...)]` with safe fallbacks so both Linux and Windows pass:
   - `cargo test --workspace --all-features`
   - `cargo clippy --workspace --all-targets --all-features -- -D warnings`
3. Never commit passwords, API tokens, private keys, or hardcoded local user directory paths in code, tests, or documentation. Use `${ENV:VAR}`, `.env` (gitignored), or runtime-generated ephemeral test tokens only.

---

## 4. Testing, Mock Discipline & Dead-Code Policy

1. **No Fake Servers Masquerading as Real E2E**:
   - Files named `real_*` must talk to real ephemeral containers/subprocesses/OS sockets (or real loopback TLS/HTTP/blackhole endpoints when testing transport behavior itself), never fake database/catalog wire responders pretending to prove server compatibility.
   - Any connector with an open-source container image (`postgres`, `mysql`, `mariadb`, `redis`, `nats`, `elasticsearch`, `redpanda`, `iceberg-rest`, `kafka`, `clickhouse`, `mongo`, `seaweedfs`) must pass live-container verification (`scripts/run_all_local_real_tests.ps1` and `scripts/verify_wave_ab_real.py`, wired into `.github/workflows/real-containers.yml` on `workflow_dispatch` and `v*` tags) before release.
2. **Permitted Scope for In-Memory Mocks**:
   - Keep mocks strictly for deterministic fault injection (`409`/`401`/`403`/`429`/`503`, timeouts, disconnects, DST crash recovery), malformed-frame/overflow/DoS guards, and cloud-only SaaS signing/retry paths without free local containers (`bigquery`, `snowflake`, AWS IMDSv2/STS/Glue). Do not duplicate pure happy-path tests already covered by live containers.
3. **Zero Dead Code & Horizontal Sweeps**:
   - Delete unused code, imports, and `let _ = foo;` placeholders instead of silencing warnings. When adding a faster/safer API or fixing a bug class (e.g., streaming reads, `ORDER BY` alias binding, `-1` snapshot sentinels), sweep all sibling callers in the repo before finishing.
