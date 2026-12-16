## Summary

- What changed and why?

## Verification

- [ ] `cargo clippy --workspace --all-targets --all-features -- -D warnings`
- [ ] `cargo clippy -p deltaringd --no-default-features --features wasm-jit,callout --all-targets -- -D warnings`
- [ ] `cargo test --workspace --all-features`
- [ ] Zero plaintext secrets or local absolute paths added
- [ ] Documentation / `job.yaml` examples updated if user-facing behavior changed
