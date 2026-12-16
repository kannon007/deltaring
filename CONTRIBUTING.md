# Contributing to DeltaRing

Thanks for your interest in contributing to DeltaRing!

---

## Development Setup

- **Rust toolchain**: Rust `1.95+` (CI builds and checks with `1.99.1`, `clippy`, and `rustfmt`).
- **Docs site (optional)**: Node.js `22+`.

```bash
# Run workspace tests
cargo test --workspace --all-features

# Run strict Clippy checks (must pass with zero warnings)
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p deltaringd --no-default-features --features wasm-jit,callout --all-targets -- -D warnings

# Verify single locked Arrow / DataFusion / object_store stack
cargo tree -d --workspace --all-features

# Build release-max binaries and run microkernel self-check
cargo build --profile release-max -p deltaring-cli -p deltaringd -p deltaring-mongo-sidecar
./target/release-max/deltaringd --self-check
```

### Previewing Documentation Locally

```bash
cd docs
npm ci
npm run dev
```

---

## Core Engineering Invariants

Before opening a PR, please check these rules (full specification in [AGENTS.md](AGENTS.md)):

1. **Bit-exact determinism**: Inside `deltaring-ring`, operator execution is strictly synchronous—zero `.await` and zero wall-clock reads (`SystemTime::now` / `Instant::now`).
2. **Single locked columnar stack & clean dependencies**: Never introduce duplicate `arrow-*`, `parquet`, `datafusion-*`, or `object_store` versions, and keep the workspace free of `aws-lc-rs`, `aws-lc-sys`, `openssl-sys`, `rdkafka-sys`, `tonic`, and `arrow-flight`.
3. **Strict `unsafe` isolation**: `#![forbid(unsafe_code)]` applies everywhere outside the two audited `<= 150`-line modules (`crates/deltaring-state/src/prefetch.rs` and `crates/deltaring-wasm/src/ffi_guard.rs`).
4. **Small, focused files**: Target `<= 400` production lines per `.rs` file.
5. **Zero plaintext credentials**: Never commit passwords, API tokens, private keys, or local absolute user paths. Use `${ENV:VAR}` in config templates and ephemeral runtime values in tests.
6. **1-bit DLQ isolation**: Per-row dirty values must be isolated via `dlq_mask` rather than failing the whole batch or silently dropping rows.

---

## Pull Request Process

1. Open an issue first for major architecture changes, new connectors, or wire-format modifications.
2. Keep PRs focused and include unit or integration tests covering the behavior change.
3. Ensure both `ubuntu-latest` and `windows-latest` CI checks pass.
4. All contributions are licensed under the [Apache License, Version 2.0](LICENSE).
