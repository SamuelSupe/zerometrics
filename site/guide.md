---
description: Documentation index for ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 covering quick installation, 73×2 verified Zerolang SIMD kernels, built-in Web UI, Exemplars, Cardinality Limiter, multi-cloud Ambient IAM, OIDC/JWKS Label RBAC, K8s Operator auto-resharding, 13 adversarial workloads, and bare-metal benchmarks.
---

# Documentation Guide

**ZeroMetrics 0.8.2 + ZeroAgent 0.8.2** deliver an end-to-end pure-Rust observability stack—covering edge collection, standalone TSDB nodes, and Shared Nothing distributed clusters—released under the [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE).

Building on native Linux `io_uring`, adaptive 64-point byte-budgeted `MIN2` columnar storage, and the v0.8.1 13-workload adversarial breakthroughs (TSDB `W6` late writes `+26.2×`, `W2 limit=100` `+17.0×`, `stats=all` `+46.7×`, `W3` RSS `-80.3%`, 0 false OOMs on 100k–500k streaming queries, ZeroAgent RW v1 `34.58M` / RW v2 `37.90M s/s`, Pull CPU `2.5–3.4×` lower than `vmagent`, 100-tenant RSS `-24.3×`), **v0.8.2** expands statically verified dual-architecture [Zerolang](https://github.com/vercel-labs/zerolang) SIMD to **73×2 = 146 native leaf kernels** (`+12` new leaves per arch, `12×2 = 24` Guard-Page C suites) accelerating **both ZeroMetrics and ZeroAgent** (`MIN2` finish `4.31×–5.15×`, `MIN2` decode `1.43×–2.15×`, `SCALED_DOD` `1.10×–1.60×`, PromQL `dense_welford_finite` `1.78×`, `accumulate_extrema` `5.4 G/s`, Native Histogram Kahan `2.08×–2.71×`, ZeroAgent Graphite `1.55×–1.99×` / Influx `1.27×–1.30×` / PromText `1.20×` — all 0-ULP bit-exact), alongside full enterprise capabilities: **embedded zero-CDN Web UI** (`/` & `/ui/`), **native persistent Exemplars** (`ZMEX0001`), **per-metric Cardinality Limiter**, **multi-cloud Ambient IAM** (S3/GCS/Azure/OSS/COS), **OIDC/JWKS + zero-bypass AST Label RBAC**, **minimal-movement RF3 online auto-resharding & pure-Go Kubernetes Operator**, **atomic `SIGHUP`/`POST /-/reload` hot reload**, and **permanent v0.7.0+ storage upgrade compatibility**.

## Run Your First Metric

1. [Quick Start](./start.md) — Launch standalone ZeroMetrics 0.8.2 via the one-line installer, `.deb`/`.rpm`, Docker Compose, or portable `.tar.gz`, open the built-in Web UI (`/`), run `vector(1)`, and test hot reload.
2. [ZeroAgent 0.8.2 Overview](./zeroagent.md) — Deploy the 11.52 MiB pure-Rust collector with Zerolang SIMD parsers, `34.58M–37.90M s/s` RW forwarding, `2.5–3.4×` lower Pull CPU than `vmagent`, RW v2 + Zstd wire savings, and `ZMSPOOL1` zero-loss disk buffering.
3. [Connect & Grafana](./connect.md) — Ingest live samples from ZeroAgent, Prometheus Remote Write v1/v2 (Zstd/Snappy + Exemplars), or OpenTelemetry OTLP/gRPC (`:4317`), and explore them in the built-in Web UI or Grafana.
4. [PromQL, Exemplars & Parity](./promql.md) — Query with 160/160 Prometheus 3.17.0 0-ULP semantic parity, 0-OOM high-cardinality streaming, trace-linked `/api/v1/query_exemplars`, TSDB cardinality status, and label-level RBAC isolation.

## Choose Components & Deployment Modes

| Dimension | [Standalone TSDB](./docs/operations.md) | [Shared Nothing Cluster](./docs/cluster.md) | [ZeroAgent 0.8.2 Collector](./zeroagent.md) |
| --- | --- | --- | --- |
| Processes | Single `zerometrics` binary | `zm-insert`, `zm-select`, `zm-storage` | Single `zeroagent` (11.52 MiB, pure `zm-core`) |
| Default ports | HTTP `8428` (with Web UI) · OTLP/gRPC `4317` | Write `8428` / `4317` · Query `8429` (with Web UI) | HTTP `8429` (UI + `/relabel-debug`) · optional OTLP `4317` |
| Durability | Sync WAL (`io_uring` chained sync) + `v0.7.0+` dual-read | `quorum` / `all` RF3 + minimal-movement online resharding | Per-URL isolated `ZMSPOOL1` disk spool (CRC32 + `io_uring`) |
| Distribution | Install script / `.deb` / `.rpm` / Docker / Helm | Role systemd / Cluster Compose / Helm / **`zm-operator` CRD** | Standalone `.deb` / `.rpm` / Docker / Helm `zeroagent` / Operator `spec.agent` |
| Hot reload & controls | `SIGHUP` / `POST /-/reload`, Exemplars, Cardinality Limiter | Operator `/-/reload` + drain-before-shrink safety | `SIGHUP` / `POST /-/reload`, 6 SDs, StreamAggr, edge cardinality guard |

## Day-2 Operational Tasks

- **Production installs, Operator & zero-downtime upgrades**: Select your deployment method in [Deploy, Packaging & K8s Operator](./deploy.md); configure built-in Web UI, Exemplars, cardinality limits, and hot reload in [Standalone Ops, Web UI & Reload](./docs/operations.md); review permanent `v0.7.0+` on-disk compatibility and rolling upgrades in [v0.7.0+ Upgrade Compat & Rollback](./docs/upgrade.md).
- **Multi-cloud object storage & zero-trust access**: Configure secretless S3/GCS/Azure/OSS/COS archival (`credential_mode: ambient`), OIDC/JWKS verification, and zero-bypass AST label-level RBAC in [Ambient IAM, OIDC RBAC & Tiering](./docs/tenancy.md).
- **Edge collection & governance**: Follow the [ZeroAgent 0.8.2 Operations Guide](./docs/zeroagent.md) for all 6 service discoveries, consistent-hash scrape sharding, 6 push protocols, 15 relabel actions, stream aggregation, and `zeroagent_*` alerting rules.
- **Query diagnostics & elastic scaling**: Inspect `/api/v1/status/tsdb`, `/api/v1/status/cardinality`, and [Slow Queries & Resource Governance](./docs/queries.md); scale clusters online with `POST /api/v1/admin/cluster/scale`, `zm-operator`, or [Fault Isolation & Online Scaling](./docs/cluster-publication.md); migrate across legacy versions with [Import & Export Data](./docs/migration.md).

## Architecture, Benchmarks & Verification

- **Storage & cluster architecture**: Read [Data Path & Storage Engine](./docs/architecture.md) for the Rust engine, `ZMSEG007` (`MINI`/`MIN2`) columnar layout, and 73×2 (146) dual-architecture Zerolang native kernels; review RF3 routing and visibility guarantees in [Cluster Routing & Consistency](./docs/cluster-design.md).
- **TSDB + ZeroAgent benchmarks**: Explore [ZeroMetrics & ZeroAgent vs VictoriaMetrics + vmagent](./benchmarks.md) (with interactive four-suite charts including v0.8.2 73×2 Zerolang SIMD and downloadable PDF reports) and [v0.8.2 Architecture & Verification](./docs/vs-victoriametrics.md).
- **Build & testing**: Follow [Build & Verification](./docs/testing.md) for reproducible commands covering unit, property, golden upgrade compatibility, Prometheus 3.17.0 parity, dual-engine (`uring`/`posix`) crash recovery, and dual-architecture kernel tests.
