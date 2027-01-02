[English](README.en.md) | [简体中文](README.md)

# ZeroMetrics 0.8.0 + ZeroAgent 0.8.0

[![Release v0.8.0](https://img.shields.io/badge/release-v0.8.0-2356eb.svg)](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.0)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![ZeroAgent v0.8.0](https://img.shields.io/badge/ZeroAgent-11.52%20MiB%20Rust-0f766e.svg)](docs/en/zeroagent.md)
[![Rust](https://img.shields.io/badge/built%20with-Rust%20%2B%20Zerolang-0f172a.svg)](docs/en/architecture.md)
[![PromQL](https://img.shields.io/badge/PromQL-Prometheus%203.17.0%200--ULP-059669.svg)](https://samuelsupe.github.io/zerometrics/en/promql.html)
[![Linux io_uring](https://img.shields.io/badge/Linux-native%20io__uring-1e3a8a.svg)](https://samuelsupe.github.io/zerometrics/en/deploy.html#io-uring-ops)
[![Docs](https://img.shields.io/badge/docs-samuelsupe.github.io%2Fzerometrics%2Fen-2356eb.svg)](https://samuelsupe.github.io/zerometrics/en/)

> **[Official Site & Docs](https://samuelsupe.github.io/zerometrics/en/)** · **[Full Comparison vs VictoriaMetrics + vmagent](docs/en/vs-victoriametrics.md)** · **[ZeroAgent 0.8.0 Collector Guide](docs/en/zeroagent.md)** · **[9-Page Benchmark Report (PDF)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)** · **[Packaging & Deployment](https://samuelsupe.github.io/zerometrics/en/deploy.html)** · **[Engineering Mandates (`AGENTS.md`)](AGENTS.md)**

ZeroMetrics is a high-performance, multi-tenant time-series database built in **Rust** (zero Go / zero CGO), featuring pure-`libc` native Linux **`io_uring`** asynchronous I/O, **61×2** statically verified dual-architecture [zerolang](https://github.com/vercel-labs/zerolang) native leaf kernels, and a unified SoA vectorized PromQL engine (**0-ULP compatible with Prometheus 3.17.0**)—paired with **ZeroAgent 0.8.0**, a standalone 11.52 MiB pure-Rust metric collector with zero TSDB/PromQL dependencies. Both standalone instances and Shared Nothing clusters ship built-in Exemplars, a single-binary zero-CDN Web UI, granular cardinality limits, OIDC/JWKS zero-bypass label-scoped RBAC, 6 cloud object storage backends with Ambient IAM, online minimal-movement auto-resharding, a pure-Go Kubernetes Operator, `SIGHUP`/`/-/reload` live hot reload, and a permanent **`>= v0.7.0` on-disk storage upgrade compatibility guarantee**.

## ZeroMetrics 0.8.0 vs VictoriaMetrics v1.159.0 Bare-Metal Benchmark

Evaluated with the unmodified bare-metal **`ninedb-bench`** suite (OrbStack Linux `7.2.12-orbstack` aarch64, 17 vCPU / 31.36 GiB RAM, full process restart and genuine `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold-query category). Four v0.8.0 heuristic generalizations (`490faf7`) further cut Cold Total latency by **-16.3%** on `medium` and **-15.9%** on `highcard-1.14m` while slashing million-series query peak RSS by **-117.4 MiB**. See the **[Full-Stack Comparison Guide](docs/en/vs-victoriametrics.md)** and the **[9-Page Baseline PDF Report](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)**.

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **On-Disk Footprint (B/sample)** | 1.9204 vs **1.725** | **2.106** vs 3.720 (**-43.4%**) | **3.91** vs 6.56 (**-40.4%**) |
| **Cold Total Latency (ms)** | **280.60** vs 847.4 (**3.02×**) | **389.3** vs 3,183.3 (**8.18×**) | **428.03** vs 6,617.7 (**15.46×**) |
| **NoCache-Warm Total (ms)** | **53.36** vs 487.9 (**9.14×**) | **149.7** vs 1,981.7 (**13.24×**) | **231.51** vs 4,898.9 (**21.16×**) |
| **Cached-Warm Total (ms)** | **23.39** vs 198.9 (**8.50×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Query Peak RSS (NoCache-Warm)** | 681.1 vs **261 MiB** | 990 vs **783 MiB** | **1,028.8** vs 1,484 MiB (**-30.7%**) |
| **Cold `syscr` Read Syscalls** | **54** vs 2,232 (**-97.6%**) | **134** vs 3,340 (**-96.0%**) | **131** vs 3,007 (**-95.6%**) |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 diffs) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 diffs) | 160 queries total: **ZM 0 real diffs** vs **VM 54 diffs** |

## ZeroAgent 0.8.0 vs `vmagent-prod v1.159.0` Bare-Metal Benchmark

Measured on the identical OrbStack Linux `aarch64` host (4 agent threads, `queues=8`, `max_block_samples=10000`; full tables in the [Full-Stack Comparison Guide](docs/en/vs-victoriametrics.md) and [ZeroAgent Guide](docs/en/zeroagent.md)):

| Scenario / Metric | `vmagent-prod v1.159.0` (RW v1 Snappy) | `ZeroAgent 0.8.0` (RW v1 Snappy) | `ZeroAgent 0.8.0` (RW v2 Zstd) |
| --- | ---: | ---: | ---: |
| **Stripped Binary Size** | 20.93 MiB | **11.52 MiB (-45%)** | **11.52 MiB (-45%)** |
| **B1 50k Pull · Peak RSS / Outbound Wire** | 86.68 MiB · 17.27 B/s | **46.35 MiB (-47%)** · **5.77 B/s (3.0×)** | **52.96 MiB (-39%)** · **0.87 B/s (19.7× less)** |
| **B2 Push Relay · Rate / Peak RSS / Wire** | **10.04M s/s** · 123.93 MiB · 19.36 B/s | 5.81M s/s · **33.25 MiB (3.7× less)** · 19.43 B/s | 5.69M s/s · **28.00 MiB (4.4× less)** · **7.05 B/s (2.75× less)** |
| **B3 4s Outage · RSS / Spool / Drain** | 89.53 MiB · 17.30 MiB · 3.13s (0 lost) | **21.61 MiB (4.1×)** · 16.28 MiB · **1.000s (instant)** | **19.77 MiB (4.5×)** · **5.85 MiB (3.0×)** · **1.000s (3.1× faster)** |

> **Objective Notes**: VictoriaMetrics v1.159.0 leads on `medium` static disk footprint (`1.725` vs `1.9204 B/sample`), `medium` and `500k` query peak RSS, `500k` Flush+Compact, and `1.14m` cold-restart P50. `vmagent` leads on 4-thread pull-scrape CPU (`1.10s` vs `2.23–2.28s`), 4-thread RW v1 push relay throughput (`10.04M` vs `5.81M s/s`), and proprietary cloud SD breadth.

## v0.8.0 Highlights & Engineering Hardening

- **ZeroAgent 0.8.0 Edge Collector**: Standalone 11.52 MiB pure-Rust binary depending solely on `zm-core`, shipping 6 SDs (Static/File/HTTP/DNS/Kubernetes 6 roles/Consul), Pull Scraper (Text 0.0.4/OpenMetrics/Native Histograms/Exemplars/consistent-hash sharding), 6 Push protocols (RW v1/v2, OTLP HTTP+gRPC `:4317`, InfluxDB, Graphite, OpenTSDB), all 15 Relabel actions + `/relabel-debug`, edge stream aggregation/dedup/cardinality protection, `ZMSPOOL1` `io_uring` disk spooling, and default RW v2 + Zstd outbound compression.
- **Four Generalized Engine Optimizations & Permanent Storage Compatibility**: Core-aware memory-bounded Morsel waves, continuous-write L0 age compaction, 64-pt byte-budgeted `MIN2` MiniPages, and arrival-order-robust coarse-tiered clustering—backed by permanent `>= v0.7.0` on-disk compatibility (`MINI`/`MIN2` dual-read, transparent compaction upgrade, and golden binary upgrade tests per [AGENTS.md](AGENTS.md)).
- **Cloud-Native & Enterprise Governance**: Built-in Exemplars (`ZMEX0001`), single-binary zero-CDN Web UI (strict SHA-256 CSP) + Cardinality Analyzer (`/api/v1/status/tsdb` & `/cardinality`), per-series isolated cardinality limiter, OIDC/JWKS + zero-bypass label-scoped RBAC, 6 cloud object stores (`fs`/`s3`/`gcs`/`azblob`/`oss`/`cos`) + Ambient IAM, dynamic discovery + minimal-movement RF3 online auto-resharding, pure-Go Kubernetes Operator (`deploy/operator` with native `spec.agent` orchestration), `SIGHUP`/`POST /-/reload` atomic hot reload, and bounded streaming Zstd Remote Write ingestion.
- **Red-Team Security Hardening & Verification**: 492 Rust unit tests (incl. `zm-agent` 68/68), 490 `--no-default-features` pure-Rust tests, 1,191 seeded property/fuzz runs, 36 Operator `-race` tests (86 cases), `2,977 + 660 + 681` PromQL 3.17.0 compatibility checks, 13/13 crash-fault stages, and live zero-loss `ZeroAgent → ZeroMetrics` E2E recovery.

## Quick Installation & Production Deployment

ZeroMetrics 0.8.0 ships production packages bundling `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zeroagent`, and `zmmigrate` (see the [Packaging & Deployment Guide](https://samuelsupe.github.io/zerometrics/en/deploy.html) for full configuration and `io_uring` tuning):

```bash
# 1. One-line installer (automatic SHA-256 verification; supports --version v0.8.0 / --systemd / --from-tar / --uninstall)
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.0 --systemd

# 2. Debian / Ubuntu (.deb) including standalone ZeroAgent package
sudo dpkg -i "zerometrics_0.8.0_$(dpkg --print-architecture).deb"
sudo dpkg -i "zeroagent_0.8.0_$(dpkg --print-architecture).deb"
sudo systemctl enable --now zerometrics zeroagent

# 3. RHEL / Rocky / Alma / Fedora (.rpm)
sudo dnf install -y "./zerometrics-0.8.0-1.$(uname -m).rpm" "./zeroagent-0.8.0-1.$(uname -m).rpm"

# 4. Docker Compose (standalone + Grafana / ZeroMetrics + ZeroAgent E2E stack / 3-node HA cluster)
docker compose -f deploy/docker/docker-compose.yml up -d
docker compose -f deploy/docker/docker-compose.agent.yml up -d
docker compose -f deploy/docker/docker-compose.cluster.yml up -d

# 5. Kubernetes Helm v3 Charts & Pure-Go Operator
helm upgrade --install zm deploy/helm/zerometrics --namespace monitoring --create-namespace
helm upgrade --install zeroagent deploy/helm/zeroagent --namespace monitoring --set mode=statefulset --set replicas=3

# 6. Homebrew (Linux) and local multi-arch packaging
brew install --formula packaging/homebrew/zerometrics.rb
make pkg-all && make pkg-helm
```

## Documentation Map

| Task | Guides & Examples |
| --- | --- |
| Full-stack comparison & verification | [ZeroMetrics + ZeroAgent 0.8.0 vs VictoriaMetrics + vmagent v1.159.0](docs/en/vs-victoriametrics.md) · [9-Page PDF Report](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf) · [Engineering Mandates (`AGENTS.md`)](AGENTS.md) |
| ZeroAgent 0.8.0 collector | [ZeroAgent 0.8.0 Operations Guide](docs/en/zeroagent.md) · [Docker Compose Stack](deploy/docker/docker-compose.agent.yml) · [Helm Chart](deploy/helm/zeroagent/values.yaml) |
| Packaging, Web UI, hot reload & `io_uring` | [Packaging & Deployment](https://samuelsupe.github.io/zerometrics/en/deploy.html) · [Standalone Operations](docs/en/operations.md) · [Basic Config](examples/standalone.yaml) · [Local Tiering](examples/tiers.yaml) |
| Multi-tenancy, OIDC/RBAC, multi-cloud IAM & tiering | [Multi-Tenancy & Tiered Storage Operations](docs/en/tenancy.md) · [S3 / MinIO Config](examples/object-storage.yaml) |
| Cluster deployment, auto-resharding & K8s Operator | [Cluster Architecture & Consistency](docs/en/cluster-design.md) · [Cluster Operations & Operator](docs/en/cluster.md) · [Fault Isolation & Online Changes](docs/en/cluster-publication.md) · [Operator Sample CR](deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml) |
| Migration, storage compatibility & query governance | [Storage Upgrade Compatibility & Rolling Upgrades](docs/en/upgrade.md) · [Data Migration & Recovery](docs/en/migration.md) · [Slow Queries, Cancellation & Governance](docs/en/queries.md) |
| Internals & build/test verification | [Data Path, Workspace & Zerolang](docs/en/architecture.md) · [Build & Verification](docs/en/testing.md) · [Zerolang SIMD Evaluation Report (PDF)](docs/zerolang-optimization-report-en.pdf) |

## Standalone & ZeroAgent Walkthrough (Portable `.tar.gz` or Source)

Run all commands below inside Linux (or local OrbStack Linux). When using the portable release tarball, download and verify the archive for your architecture:

```bash
pkg="zerometrics-0.8.0-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0"
curl -fLsS -O "$url/$pkg.tar.gz" && curl -fLsS -O "$url/$pkg.tar.gz.sha256"
sha256sum --check "$pkg.tar.gz.sha256"
tar xzf "$pkg.tar.gz"
cd "$pkg"
sha256sum --check --quiet SHA256SUMS
bin=./zerometrics
```

When building from source, production Rust binaries require only Rust 1.95+, `protoc`, Make, and the pinned version of `zerolang` (zero Go / CGO dependencies; Go is only required for `deploy/operator`, `bench/`, and upstream Prometheus differential tests):

```bash
make tools
make build-all
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
bin="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"
agent="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zeroagent"
```

Issue short-lived local walkthrough credentials and start a standalone instance (data directory `run/local/node`, synchronous WAL, `io_engine: auto`, embedded Web UI on `http://127.0.0.1:8428/`):

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

In another terminal, verify readiness, PromQL, TSDB/cardinality status, runtime telemetry, and ZeroAgent 0.8.0 config validation:

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tsdb"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" | grep -E '^zerometrics_(io_uring|zerolang)_'
"$agent" --check-config --config packaging/systemd/zeroagent.yaml
```

## Running a Shared Nothing Cluster

**The 0.8.0 cluster continues using v6 signed configurations (`zerometrics/v6`), ShardGroup segmented WAL, and CAS Blob Pool lightweight manifest snapshots (`ROUTING_VERSION = 5`), while adding dynamic peer discovery, minimal-movement RF3 online auto-resharding (`POST /api/v1/admin/cluster/scale`), and the pure-Go Kubernetes Operator.** Only three resident roles—`zm-insert`, `zm-select`, and `zm-storage`—are required, supporting `quorum` (default), `all`, `fast`, and `async` acknowledgment modes.

```bash
export ZM_BIN="$bin"
export ZM_PYTHON="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh
```

The HTTP ingest gateway listens on `8428`, OTLP/gRPC on `4317`, and the query gateway on `8429`, with `--indexed`, `--tiered`, and `--async` modes supported. See the [Cluster Operations Guide](docs/en/cluster.md) and [Cluster Architecture & Consistency](docs/en/cluster-design.md).

## Connecting Clients

| Client | Endpoints & Examples |
| --- | --- |
| **ZeroAgent 0.8.0** | 11.52 MiB pure-Rust edge collector with RW v2 + Zstd outbound, 6 SDs + 6 Push protocols, `ZMSPOOL1` `io_uring` spool, and `/relabel-debug`—see the [ZeroAgent Guide](docs/en/zeroagent.md) |
| Prometheus Remote Write | `POST /api/v1/write`, supporting v1/v2 with **Snappy or bounded Zstd** (`Content-Encoding: snappy \| zstd`), Native Histograms, and Exemplars (`store`/`drop`/`reject`). [Sample config](examples/prometheus.yaml) |
| OTLP Metrics | HTTP `POST /v1/metrics` or gRPC `MetricsService/Export`, binary Protobuf, supporting gzip, Delta/Cumulative temporality, Exemplars, and unified HA deduplication. [Collector config](examples/collector.yaml) |
| Prometheus Remote Read | `POST /api/v1/read`, supporting Snappy `SAMPLES` and CRC32C-framed `STREAMED_XOR_CHUNKS` (enforcing label-scoped RBAC) |
| PromQL & Exemplars | `GET` / `POST /api/v1/query`, `/api/v1/query_range`, `/api/v1/query_exemplars`, `/api/v1/format_query`, `/api/v1/parse_query`, plus label, series, and metadata endpoints; supports `U__` UTF-8 labels and `X-Prometheus-Use-Start-Timestamps` with 0-ULP Prometheus 3.17.0 parity |
| Grafana & Embedded Web UI | Launch the zero-CDN embedded Web UI at `http://127.0.0.1:8428/`, or connect Grafana via [datasource.yaml](examples/grafana/datasource.yaml) / `deploy/docker/docker-compose.yml` |

## Build & Full Verification

Run inside OrbStack Linux:

```bash
make cluster-setup
make lint
make leaves
make unit
make zeroagent && make test-zeroagent
make compat
make verify-05
make pkg-all
```

For prerequisites, golden storage upgrade tests (`upgrade_compat`), Operator `-race` tests, Helm linting, and seeded property-test stress runs, see [Build & Verification](docs/en/testing.md).

## License

ZeroMetrics and ZeroAgent are licensed under the [Apache License, Version 2.0](LICENSE).
