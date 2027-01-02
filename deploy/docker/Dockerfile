# syntax=docker/dockerfile:1.7
# Multi-stage source build for ZeroMetrics 0.8.2 (Rust + Zerolang kernels + ZeroAgent + Go zmmigrate)

ARG RUST_IMAGE=rust:1.95-bookworm
ARG GO_IMAGE=golang:1.24-bookworm
ARG RUNTIME_IMAGE=debian:bookworm-slim
ARG ZERO_VERSION=0.18.2

FROM ${RUST_IMAGE} AS rust-builder
ARG TARGETARCH
ARG ZERO_VERSION

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        pkg-config \
        protobuf-compiler \
    && rm -rf /var/lib/apt/lists/*

# Install pinned Zerolang static verifier/packer (matches scripts/tools.py)
RUN set -eu; \
    case "${TARGETARCH}" in \
        arm64) ZERO_ARCH="arm64"; ZERO_SHA="6abdebd769530d73e44a60bc43b7a3b20fb0a272e3a51cb3639efa083802ba8b" ;; \
        amd64) ZERO_ARCH="x64";   ZERO_SHA="adcc07325ce762a45d3f6f5f8b1c156a964884b7fab65f35f2f23bef5dfc4f84" ;; \
        *) echo "Unsupported TARGETARCH: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    curl -fsSL --retry 3 "https://github.com/vercel-labs/zerolang/releases/download/v${ZERO_VERSION}/zero-linux-${ZERO_ARCH}" -o /usr/local/bin/zero; \
    echo "${ZERO_SHA}  /usr/local/bin/zero" | sha256sum -c -; \
    chmod 0755 /usr/local/bin/zero; \
    zero version

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY src ./src
COPY kernels ./kernels
COPY proto ./proto
COPY bench/fixture.rs bench/leaves.rs ./bench/

RUN cargo build --release --locked \
        --bin zerometrics \
        --bin zm-storage \
        --bin zm-insert \
        --bin zm-select \
        --bin zm-ops \
        --bin zeroagent && \
    mkdir -p /out/bin && \
    cp target/release/zerometrics \
       target/release/zm-storage \
       target/release/zm-insert \
       target/release/zm-select \
       target/release/zm-ops \
       target/release/zeroagent \
       /out/bin/

FROM ${GO_IMAGE} AS go-builder
ARG TARGETARCH
WORKDIR /src/bench
COPY bench/go.mod bench/go.sum ./
RUN go mod download
COPY bench/ ./
RUN CGO_ENABLED=0 GOOS=linux GOARCH="${TARGETARCH}" \
    go build -mod=readonly -buildvcs=false -trimpath -o /out/zmmigrate ./cmd/zmmigrate

FROM ${RUNTIME_IMAGE} AS runtime
LABEL org.opencontainers.image.title="ZeroMetrics" \
      org.opencontainers.image.description="High-performance Prometheus & OTLP time-series database with native Linux io_uring, Zerolang kernels, and ZeroAgent" \
      org.opencontainers.image.version="0.8.2" \
      org.opencontainers.image.source="https://github.com/SamuelSupe/zerometrics" \
      org.opencontainers.image.licenses="Apache-2.0"

RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 zerometrics \
    && useradd --system --uid 10001 --gid zerometrics \
        --home-dir /var/lib/zerometrics --no-create-home \
        --shell /usr/sbin/nologin zerometrics \
    && install -d -m 0750 -o zerometrics -g zerometrics \
        /var/lib/zerometrics \
        /var/lib/zerometrics/state \
        /var/log/zerometrics \
        /var/lib/zeroagent \
        /var/lib/zeroagent/spool \
    && install -d -m 0750 -o zerometrics -g zerometrics \
        /etc/zerometrics \
        /etc/zerometrics/auth \
        /etc/zeroagent

COPY --from=rust-builder --chmod=0755 /out/bin/* /usr/bin/
COPY --from=go-builder --chmod=0755 /out/zmmigrate /usr/bin/zmmigrate
COPY --chown=zerometrics:zerometrics packaging/systemd/zerometrics.yaml /etc/zerometrics/zerometrics.yaml
COPY --chown=zerometrics:zerometrics packaging/systemd/zeroagent.yaml /etc/zeroagent/zeroagent.yaml

ENV ZM_IO_ENGINE=auto \
    RUST_LOG=info

USER zerometrics:zerometrics
WORKDIR /var/lib/zerometrics
VOLUME ["/var/lib/zerometrics"]
EXPOSE 8428 4317

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8428/-/healthy || exit 1

ENTRYPOINT ["/usr/bin/zerometrics"]
CMD ["--config", "/etc/zerometrics/zerometrics.yaml"]
