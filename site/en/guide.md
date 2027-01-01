---
description: Documentation index for ZeroMetrics 0.7.0 covering quick installation, production packaging, Prometheus/OpenTelemetry/Grafana integration, cluster operations, and bare-metal benchmarks.
---

# Documentation Guide

ZeroMetrics 0.7.0 delivers both standalone and Shared Nothing distributed cluster deployments behind a single multi-tenant interface. Version 0.7.0 introduces the unified SoA vectorized query engine, `ZMPS0003` persistent inverted index and `MmapTrigram`, `ZMSEG007` compact columnar segments, native Linux `io_uring` async I/O, and production-ready multi-format packaging.

## Run Your First Metric

1. [Quick Start](./start.md) — Launch a standalone instance with the one-line installer, `.deb`/`.rpm`, or portable `.tar.gz`, issue local tenant credentials, and verify readiness with `vector(1)`.
2. [Deployment & Packaging](./deploy.md) — Production systemd units, Docker Compose (with Grafana and a 3-node HA cluster), Kubernetes Helm v3 Chart, Homebrew, and Linux `io_uring` tuning.
3. [Connect Prometheus](./connect.md#prometheus) or [OpenTelemetry](./connect.md#opentelemetry) — Ingest live samples and confirm collectors are delivering batches cleanly.
4. [Query with PromQL](./promql.md) — Pick time windows, steps, and storage tiers, then [configure a Grafana datasource](./connect.md#grafana) to chart your series.

## Choose a Deployment Mode

| Dimension | [Standalone](./docs/operations.md) | [Shared Nothing Cluster](./docs/cluster.md) |
| --- | --- | --- |
| Processes | Single `zerometrics` binary | `zm-insert`, `zm-select`, `zm-storage` |
| Local example ports | Shared HTTP `8428` for read/write | Write `8428`, Query `8429` |
| Write durability | Synchronous WAL by default (supports chained `io_uring` sync) | `quorum` by default (2 replicas), optional `all` / `fast` / `async` |
| Packaging & ops | Install script / `.deb` / `.rpm` / Docker / Helm | Dedicated role systemd units / Cluster Compose / Helm `mode=cluster` |
| Recovery | Checkpoints and local WAL (`footer_and_index` fast verification) | Replica repair, corrupted slot isolation, node replacement, or backup restore |

Both examples accept OTLP/gRPC on port `4317`. Every business request carries a single tenant's identity and scoped permission. Deploy separate instances or clusters when physical isolation is required.

## Day-2 Operational Tasks

- **Production installation & upgrades**: Pick your target platform in [Deployment & Packaging](./deploy.md), tune `io_uring`, compression, and segment verification in [Standalone Configuration & Ops](./docs/operations.md), and review [Rolling Upgrade & Rollback](./docs/upgrade.md) before upgrading.
- **Tenant policies & storage tiering**: Configure read/write permissions, ingest quotas, and OpenDAL object storage archival in [Tenancy & Storage Tiering](./docs/tenancy.md), plus downsampling tiers in [Standalone Configuration & Ops](./docs/operations.md).
- **Troubleshooting requests**: Inspect service metrics (including `zerometrics_io_uring_*`) and overload/retry status in [Standalone Configuration & Ops](./docs/operations.md), and diagnose slow queries or resource limits in [Slow Queries & Resource Governance](./docs/queries.md).
- **Topology changes & data migration**: Plan replica placement in [Cluster Routing & Consistency](./docs/cluster-design.md), adjust live nodes with [Fault Isolation & Online Scaling](./docs/cluster-publication.md), move data across versions with [Import & Export Data](./docs/migration.md), and restore single-tenant or full-cluster backups via [Tenancy & Storage Tiering](./docs/tenancy.md) or [Cluster Deployment & Recovery](./docs/cluster.md).

## Architecture, Benchmarks & Verification

- **Architecture & consistency**: Read [Data Path & Storage Engine](./docs/architecture.md) to understand how the Rust engine and 61 dual-architecture Zerolang native kernels work together; for clusters, review [Cluster Routing & Consistency](./docs/cluster-design.md) and deployment boundaries in [Tenancy & Storage Tiering](./docs/tenancy.md).
- **Benchmarks & v0.7.0 evolution**: Explore the full [ZeroMetrics vs VictoriaMetrics Bare-Metal Benchmark](./benchmarks.md) (with the 9-page PDF report and interactive 3-scale comparison) and [v0.7.0 Architecture & Engineering Verification](./docs/vs-victoriametrics.md).
- **Build & testing**: Follow [Build & Verification](./docs/testing.md) for reproducible commands covering 335 unit/property tests, Prometheus 3.17.0 parity, dual-engine (`uring`/`posix`) crash recovery, and dual-architecture kernel verification.
