# syntax=docker/dockerfile:1.7

ARG BUILDER_IMAGE=rust:1.85-bookworm
FROM ${BUILDER_IMAGE} AS builder

# Optional microarchitecture tuning for x86_64 hosts (override with --build-arg TARGET_CPU=none for generic portability).
ARG TARGET_CPU=x86-64-v3
WORKDIR /src

COPY Cargo.toml Cargo.lock README.md LICENSE ./
COPY proto ./proto
COPY crates ./crates
COPY bins ./bins

RUN set -eux; \
    ARCH="$(uname -m)"; \
    if [ "${ARCH}" = "aarch64" ]; then \
        export JEMALLOC_SYS_WITH_LG_PAGE="${JEMALLOC_SYS_WITH_LG_PAGE:-16}"; \
    fi; \
    if [ -n "${TARGET_CPU}" ] && [ "${TARGET_CPU}" != "none" ]; then \
        if [ "${TARGET_CPU}" = "x86-64-v3" ] && [ "${ARCH}" != "x86_64" ]; then \
            echo "Skipping x86-64-v3 TARGET_CPU on ${ARCH}"; \
        else \
            export RUSTFLAGS="${RUSTFLAGS:-} -C target-cpu=${TARGET_CPU}"; \
        fi; \
    fi; \
    for pkg in deltaring-cli deltaringd deltaring-mongo-sidecar; do \
        cargo build --locked --profile release-max -p "${pkg}"; \
    done; \
    mkdir -p /out; \
    cp /src/target/release-max/deltaring /src/target/release-max/deltaringd /src/target/release-max/deltaring-mongo-sidecar /out/; \
    rm -rf /src/target /usr/local/cargo/registry/src

FROM debian:bookworm-slim AS runtime

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates tzdata; \
    rm -rf /var/lib/apt/lists/*; \
    groupadd --system --gid 10001 deltaring; \
    useradd --system --uid 10001 --gid deltaring \
        --home-dir /var/lib/deltaring --create-home \
        --shell /usr/sbin/nologin deltaring; \
    mkdir -p /etc/deltaring /etc/deltaring/certs /var/lib/deltaring; \
    chown -R deltaring:deltaring /etc/deltaring /var/lib/deltaring

COPY --from=builder /out/deltaring /usr/local/bin/deltaring
COPY --from=builder /out/deltaringd /usr/local/bin/deltaringd
COPY --from=builder /out/deltaring-mongo-sidecar /usr/local/bin/deltaring-mongo-sidecar

USER deltaring:deltaring
WORKDIR /var/lib/deltaring

RUN /usr/local/bin/deltaringd --self-check \
    && /usr/local/bin/deltaring --version \
    && /usr/local/bin/deltaring-mongo-sidecar --version

ENTRYPOINT ["/usr/local/bin/deltaring"]
CMD ["--help"]
