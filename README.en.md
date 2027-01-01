[English](README.en.md) | [简体中文](README.md)

# ZeroMetrics 0.7.0

[![Release v0.7.0](https://img.shields.io/badge/release-v0.7.0-2356eb.svg)](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.7.0)
[![Rust](https://img.shields.io/badge/built%20with-Rust%20%2B%20Zerolang-0f172a.svg)](docs/en/architecture.md)
[![PromQL](https://img.shields.io/badge/PromQL-Prometheus%203.17.0%200--ULP-059669.svg)](https://samuelsupe.github.io/zerometrics/en/promql.html)
[![Linux io_uring](https://img.shields.io/badge/Linux-native%20io__uring-1e3a8a.svg)](https://samuelsupe.github.io/zerometrics/en/deploy.html#io-uring-ops)
[![Docs](https://img.shields.io/badge/docs-samuelsupe.github.io%2Fzerometrics%2Fen-2356eb.svg)](https://samuelsupe.github.io/zerometrics/en/)

> **[Official Site & Docs](https://samuelsupe.github.io/zerometrics/en/)** · **[Full Comparison vs VictoriaMetrics](https://samuelsupe.github.io/zerometrics/en/benchmarks.html)** · **[9-Page Benchmark Report (PDF)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)** · **[Packaging & Deployment](https://samuelsupe.github.io/zerometrics/en/deploy.html)** · **[Quick Start](https://samuelsupe.github.io/zerometrics/en/start.html)** · **[PromQL Compatibility](https://samuelsupe.github.io/zerometrics/en/promql.html)**

ZeroMetrics is a high-performance, multi-tenant time-series database built in **Rust** (zero Go / zero CGO), featuring pure-`libc` native Linux **`io_uring`** asynchronous I/O and **61** statically verified dual-architecture [zerolang](https://github.com/vercel-labs/zerolang) native leaf kernels. Both standalone instances and Shared Nothing distributed clusters share the same multi-tenant API and unified SoA vectorized PromQL engine (**0-ULP compatible with Prometheus 3.17.0**), supporting Prometheus Remote Write / Read, OpenTelemetry (OTLP HTTP/gRPC), per-tenant quotas, UTC downsampling tiers (`<metric>:zm:<tier>:<stat>`), and OpenDAL hot/cold object storage tiering.

## ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 Bare-Metal Benchmark

Evaluated with the unmodified bare-metal **`ninedb-bench`** suite (OrbStack Linux `7.2.12-orbstack` aarch64, 17 vCPU / 31.36 GiB RAM, run back-to-back on the same host, with full process restart and `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold-query category). Full vector charts, 14 representative queries, and reproduction details are available in the **[9-Page Full Benchmark Report (PDF)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)** and the **[interactive benchmark page](https://samuelsupe.github.io/zerometrics/en/benchmarks.html)**.

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **Flush + Compact (s)** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **On-Disk Footprint (MiB · B/sample)** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720, **-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556, **-40.5%**) |
| **Cold Total Latency (ms)** | **335.4** vs 847.4 (**2.53×**) | **389.3** vs 3,183.3 (**8.18×**) | **508.9** vs 6,617.7 (**13.00×**) |
| **NoCache-Warm Total (ms)** | **56.1** vs 487.9 (**8.70×**) | **149.7** vs 1,981.7 (**13.24×**) | **289.5** vs 4,898.9 (**16.92×**) |
| **Cached-Warm Total (ms)** | **23.8** vs 198.9 (**8.35×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Cold `syscr` Read Syscalls** | **54** vs 2,232 (**-97.6%**) | **134** vs 3,340 (**-96.0%**) | **131** vs 3,007 (**-95.6%**) |
| **Peak RSS (Ingest / Cold / NoCache-Warm)** | 911 / 357 / 718 vs **818 / 161 / 261 MiB** | **1,160** / 722 / 990 vs 1,352 / **466 / 783 MiB** | **1,366 / 791 / 1,146** vs 1,847 / 1,039 / 1,484 MiB |
| **252-Query Cold Win/Loss (±5%)** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** (Total **245W / 5L / 2T**) |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 deviations) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 deviations) | 160 queries total: **ZM 0 deviations** vs **VM 54 deviations** |

> **Objective Notes**: VictoriaMetrics v1.159.0 leads on `medium` static disk footprint (`1.725` vs `1.921 B/sample`), `medium` and `500k` query peak RSS, `500k` Flush+Compact (`1.70s` vs `1.77s`), `1.14m` cold-restart P50 (`103.8` vs `133.2 ms`), and 5 Cold / 12 NoCache-Warm individual queries out of 252. At million-series scale (`1.14m`), ZeroMetrics leads across query latency, ingest throughput, disk footprint, and peak RSS across all three states.

## v0.7.0 Architectural Evolution & Engineering Hardening

- **P0 Unified SoA Vectorized Engine**: Completed `SeriesBatch` dynamic scalars, `timestamp()` sibling nodes, and native histogram operators; retired the legacy scalar fallback path completely, trimming repository-wide Rust production code by **-30.2%** (`93,174 → 65,010` LOC, `-27.5%` `unsafe`).
- **P1 Persistent Index (`ZMPS0003`)**: Persisted Roaring postings, 16-shard `MmapTrigram`, and lazy-loaded `CatalogSnapshot` to disk, accelerating high-cardinality metadata queries by up to **52.43×** and eliminating full index rebuilds on cold restarts.
- **P2 Compact Columnar Segments (`ZMSEG007`)**: Introduced 0-ULP exact `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock encodings, tiered L0 LZ4 / L1+ parallel Zstd compression (`--segment-compression auto`), and on-demand per-column page cache decoding. At million-series scale compared to v0.6.0, cold queries are **14.04×** faster, disk footprint drops by **63.2%**, and cold-query RSS drops by **77.5%**.
- **Native Linux `io_uring`**: Pure-`libc` implementation with zero external dependencies, featuring double-buffered wave read pipelines and chained WAL syncs. Across all three benchmark scales, cold queries report `enabled=1`, `fallbacks=0`, and batch submission ratios of `2.62×–4.02×`; configurable via `--io-engine auto|uring|posix` or `ZM_IO_ENGINE`.
- **Systematic Reliability Verification**: Found and fixed **74** critical/high-severity bugs and formally verified/closed **34** core invariants; expanded Rust unit and deterministic shrinking property tests to **335** tests (**100% kill rate** under full mutation testing); `crash.py` passes **13/13** on both `uring` and `posix` engines. See [v0.7.0 Architecture Evolution & Verification Summary](docs/en/vs-victoriametrics.md).

## Quick Installation & Production Deployment

ZeroMetrics 0.7.0 ships a complete production packaging suite (bundling `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, and `zmmigrate`; see the [Packaging & Deployment Guide](https://samuelsupe.github.io/zerometrics/en/deploy.html) for full configuration and `io_uring` tuning):

```bash
# 1. One-line installer (automatic SHA-256 verification; supports --version v0.7.0 / --systemd / --from-tar / --uninstall)
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.7.0 --systemd

# 2. Debian / Ubuntu (.deb)
sudo dpkg -i "zerometrics_0.7.0_$(dpkg --print-architecture).deb"
sudo systemctl enable --now zerometrics

# 3. RHEL / Rocky / Alma / Fedora (.rpm)
sudo dnf install -y "./zerometrics-0.7.0-1.$(uname -m).rpm"

# 4. Docker Compose (standalone + pre-provisioned Grafana / 3-node HA cluster)
docker compose -f deploy/docker/docker-compose.yml up -d
docker compose -f deploy/docker/docker-compose.cluster.yml up -d

# 5. Kubernetes Helm v3 Chart (supports mode=standalone / cluster + ServiceMonitor / PDB / NetworkPolicy)
helm upgrade --install zm deploy/helm/zerometrics --namespace monitoring --create-namespace

# 6. Homebrew (Linux) and local multi-arch packaging
brew install --formula packaging/homebrew/zerometrics.rb
make pkg-all && make pkg-helm
```

## Documentation Map

| Task | Guides & Examples |
| --- | --- |
| Packaging, Docker, Helm & `io_uring` tuning | [Packaging & Deployment](https://samuelsupe.github.io/zerometrics/en/deploy.html) · [Standalone Operations](docs/en/operations.md) · [Basic Config](examples/standalone.yaml) · [Local Tiering](examples/tiers.yaml) |
| Benchmarks & architectural evolution | [ZeroMetrics vs VictoriaMetrics Online](https://samuelsupe.github.io/zerometrics/en/benchmarks.html) · [9-Page Benchmark Report (PDF)](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf) · [v0.7.0 Architecture & Verification Summary](docs/en/vs-victoriametrics.md) |
| Tenant lifecycle, quotas, auth, backup & deletion | [Multi-Tenancy & Tiered Storage Operations](docs/en/tenancy.md) · [S3 / MinIO Config](examples/object-storage.yaml) |
| Cluster deployment, recovery & scaling | [Cluster Architecture & Consistency](docs/en/cluster-design.md) · [Cluster Operations](docs/en/cluster.md) · [Fault Isolation & Online Changes](docs/en/cluster-publication.md) · [64-Range Example](examples/cluster.yaml) · [6-Node 3-Domain Example](examples/cluster-indexed.yaml) |
| Operational tooling & query governance | [Data Migration & Recovery](docs/en/migration.md) · [Rolling Upgrades & Rollback](docs/en/upgrade.md) · [Slow Queries, Cancellation & Governance](docs/en/queries.md) |
| Internals & build/test verification | [Data Path & Zerolang](docs/en/architecture.md) · [Build & Verification](docs/en/testing.md) · [Zerolang SIMD Evaluation Report (PDF)](docs/zerolang-optimization-report-en.pdf) |

## Standalone Walkthrough (Portable `.tar.gz` or Source)

Run all commands below inside Linux (or local OrbStack Linux). When using the portable release tarball, download and verify the archive for your architecture:

```bash
pkg="zerometrics-0.7.0-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.7.0"
curl -fLsS -O "$url/$pkg.tar.gz" && curl -fLsS -O "$url/$pkg.tar.gz.sha256"
sha256sum --check "$pkg.tar.gz.sha256"
tar xzf "$pkg.tar.gz"
cd "$pkg"
sha256sum --check --quiet SHA256SUMS
bin=./zerometrics
```

When building from source, production binaries require only Rust 1.95+, `protoc`, Make, and the pinned version of `zerolang` (zero Go / CGO dependencies; Go is only required to run `bench/` and upstream Prometheus differential tests):

```bash
make tools
make build-all
export ZMBASE="${ZMBASE:-$HOME/.cache/zerometrics}"
bin="${CARGO_TARGET_DIR:-$ZMBASE/target}/release/zerometrics"
```

Issue short-lived local walkthrough credentials and start a standalone instance (data directory `run/local/node`, synchronous WAL and `io_engine: auto` by default):

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
"$bin" --config examples/standalone.yaml --check-config
"$bin" --config examples/standalone.yaml
```

In another terminal, verify readiness, PromQL evaluation, and runtime metrics:

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/usage"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" | grep -E '^zerometrics_(io_uring|zerolang)_'
```

## Running a Shared Nothing Cluster

**The 0.7.0 cluster continues using v6 signed configurations (`zerometrics/v6`), ShardGroup segmented WAL, and CAS Blob Pool lightweight manifest snapshots, keeping the `ROUTING_VERSION = 5` consistent-hashing domain unchanged.** A cluster only requires three resident roles—`zm-insert`, `zm-select`, and `zm-storage` (runnable via the unified `zerometrics --role ...` binary or dedicated per-role binaries)—supporting four acknowledgment modes (`quorum` default, `all` for three synchronous copies, `fast`, and `async`), online scaling, and per-slot corruption isolation.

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
| Prometheus Remote Write | `POST /api/v1/write`, supporting v1/v2 regular mode and Snappy block framing. The [sample config](examples/prometheus.yaml) uses separate write and platform monitoring tokens |
| OTLP Metrics | HTTP `POST /v1/metrics` or gRPC `MetricsService/Export`, binary Protobuf, supporting gzip, Delta/Cumulative temporality, and unified HA deduplication. The [Collector config](examples/collector.yaml) reads `ZM_WRITE_TOKEN` |
| Prometheus Remote Read | `POST /api/v1/read`, supporting Snappy `SAMPLES` and CRC32C-framed `STREAMED_XOR_CHUNKS` |
| PromQL | `GET` / `POST /api/v1/query`, `/api/v1/query_range`, `/api/v1/format_query`, `/api/v1/parse_query`, plus label, series, and metadata endpoints; supports `U__` UTF-8 labels and `X-Prometheus-Use-Start-Timestamps`, aligned 0-ULP with Prometheus 3.17.0 (`2,977` corpus tests + `660` compliance with 0 skipped + `681` live differential with 0 failures + `160/160` bare-metal Oracle semantic parity) |
| Grafana | [Prometheus datasource config](examples/grafana/datasource.yaml) reads `ZM_READ_TOKEN`, or launch a pre-provisioned Grafana stack via `deploy/docker/docker-compose.yml` |

## Build & Full Verification

Run inside OrbStack Linux:

```bash
make cluster-setup
make lint
make leaves
make unit
make compat
make verify-05
make pkg-all
```

For prerequisites, seeded property-test stress runs (`ZM_PROP_SEED` / `ZM_PROP_CASES`), and targeted regression commands, see [Build & Verification](docs/en/testing.md).
