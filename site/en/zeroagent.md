---
description: ZeroAgent 0.8.0 product overview — 11.52 MiB pure-Rust metric collector with 6 service discoveries, drop-in prometheus.yml compatibility, 6 push protocols, StreamAggr, ZMSPOOL1 zero-loss spool, /relabel-debug UI, and vmagent benchmarks.
---

# ZeroAgent 0.8.0 Edge Metric Collector

`zeroagent` is the lightweight, high-throughput metric collection and multi-protocol forwarding agent for **ZeroMetrics 0.8.0** (matching and advancing beyond `vmagent`), built for large-scale Prometheus scraping, multi-protocol push ingestion, edge stream aggregation, cardinality isolation, and zero-loss outage buffering under the [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE).

`zeroagent` depends strictly on the leaf crate `zm-core`—with **zero** dependency on `zm-storage`, `zm-promql`, `zm-cluster`, or `zm-http`—producing a compact **11.52 MiB** standalone binary (**45% smaller** than `vmagent-prod v1.159.0` at `20.93 MiB`) with ultra-low RSS and predictable GC-free tail latency across edge nodes, DaemonSets, and high-cardinality Kubernetes clusters.

## End-to-End Pipeline {#architecture}

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                    Pull Scraping & Multi-Protocol Push                  │
  │  Pull (6 SDs: Static/File/HTTP/DNS/K8s/Consul + Consistent-Hash Shard)  │
  │  Push (RW v1/v2 · OTLP HTTP/gRPC · InfluxDB · Graphite TCP · OpenTSDB)  │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Stage 1/2 Relabeling (relabel_configs -> metric_relabel_configs)       │
  │  All 15 actions + ReDoS cap + live /relabel-debug step-by-step tracer   │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Edge Governance: StreamAggr (9 outputs) · Dedup · Cardinality Guard    │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Stage 3 Per-URL Isolated Fanout (write_relabel_configs + tenant_label) │
  │    [Bounded Memory Queue] ──spill──> [ZMSPOOL1 Disk Spool (io_uring)]   │
  │  Wire Protocol: Prometheus Remote Write v2 (symbols + Zstd) / v1 Snappy │
  └─────────────────────────────────────────────────────────────────────────┘
```

## Core Capabilities {#capabilities}

### 1. Six Service Discoveries & Zero-Config Scrape Sharding
- **All 6 live-reloading SDs**: `static_configs`, `file_sd_configs`, `http_sd_configs`, `dns_sd_configs`, `kubernetes_sd_configs` (`node`, `service`, `endpoints`, `endpointslice`, `pod`, `ingress`), and `consul_sd_configs`.
- **Consistent-hash horizontal sharding**: Configure `cluster.members_count` and `cluster.replication_factor` for coordinator-free scrape sharding; in Kubernetes StatefulSets, injecting `POD_NAME` automatically derives each replica's `member_num` ordinal with zero per-pod config files.

### 2. Drop-In `prometheus.yml` Pull Scraper + 6 Push Protocols
- **Pull scraping**: Directly reuses `prometheus.yml` `global`, `scrape_configs`, `relabel_configs`, `metric_relabel_configs`, and `remote_write` sections.
- **6 push ingest protocols**: **Prometheus Remote Write v1/v2** (Snappy/Zstd, `POST /api/v1/write`), **OTLP/HTTP** (`POST /v1/metrics`), **OTLP/gRPC** (`:4317`), **InfluxDB Line Protocol** (`POST /write` & `/api/v2/write`), **Graphite Plaintext** (TCP `:2003`), and **OpenTSDB HTTP** (`POST /api/put`).

### 3. Edge Stream Aggregation (`StreamAggr`), Dedup & Cardinality Guard
- **Edge pre-aggregation**: `stream_aggr` computes 9 output families (`sum_samples`, `avg`, `min`, `max`, `count_samples`, `count_series`, `increase`, `total`, and `quantiles(phi1,phi2,...)`), with `drop_input: true` to trim WAN traffic and downstream cardinality at the edge.
- **Dedup & cardinality isolation**: Built-in `dedup_min_scrape_interval` deduplication plus per-metric/per-label `cardinality` limits that reject runaway series without starving healthy metrics in the same batch.

### 4. `ZMSPOOL1` Persistent Disk Spool & Remote Write v2 + Zstd
- **First-class RW v2 + Zstd**: Deduplicated `symbols` string tables preserve `start_timestamp`, Native Histograms, Exemplars, and metric metadata while shrinking Pull wire bandwidth to **`0.87 B/sample`** (**19.7× less** than `vmagent`'s `17.27 B/sample`).
- **Zero-loss outage resilience**: Every destination URL owns an isolated bounded memory queue and `ZMSPOOL1` segmented disk spool (per-frame `CRC32`, `O_NOFOLLOW`, `max_disk_usage` eviction, native Linux `io_uring` with automatic POSIX fallback, and explicit `ack`/`nack` confirmation). Across a 4-second full downstream outage at 200k samples/s, ZeroAgent delivers **1.398M / 0 lost** with **`<1 ms` net drain**.

### 5. Built-In Web UI, `/relabel-debug` & Zero-Downtime Reload
- **Zero-CDN Diagnostic UI (`:8429`)**: Ships `/`, `/ui/`, `/targets`, `/service-discovery`, `/api/v1/status/remotewrite`, redacted `/api/v1/status/config`, and the interactive **`/relabel-debug`** 3-stage step-by-step tracer supporting all 15 actions (including `keep_metrics`, `drop_metrics`, `keep_if_equal`, `drop_if_equal`).
- **Atomic hot reload**: Send `SIGHUP` (`systemctl reload zeroagent`) or `POST /-/reload` to validate and swap configurations atomically without dropping active scrapes or queues.

## Benchmarks vs `vmagent-prod v1.159.0` {#vs-vmagent}

Back-to-back 4-thread benchmarks on the same Linux host (`a95e0e1`) comparing **ZeroAgent 0.8.0** (RW v1 Snappy / RW v2 Zstd) against **vmagent-prod v1.159.0**:

| Benchmark Dimension | ZeroAgent 0.8 (RW v1 Snappy) | ZeroAgent 0.8 (RW v2 Zstd) | `vmagent-prod v1.159.0` | Summary |
| --- | ---: | ---: | ---: | --- |
| **Binary Footprint** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | **45% smaller** |
| **Bench 1 (50k/s Pull) Peak RSS** | **46.35 MiB** | **52.96 MiB** | 86.68 MiB | **39%–47% lower** |
| **Bench 1 (50k/s Pull) Wire Bandwidth** | **5.77 B/s** | **0.87 B/s** | 17.27 B/s | **19.7× less (RW v2 Zstd)** |
| **Bench 1 (50k/s Pull) Startup WaitReady** | **13.6 ms** | **26.7 ms** | 44.3 ms | **1.7×–3.3× faster** |
| **Bench 2 (Push 16c×2k) Peak RSS** | **33.25 MiB** | **28.00 MiB** | 123.93 MiB | **3.7×–4.4× lower** |
| **Bench 2 (Push 16c×2k) Wire Bandwidth** | 19.43 B/s | **7.05 B/s** | 19.36 B/s | **2.75× less (RW v2 Zstd)** |
| **Bench 3 (4s Outage @ 200k/s) Peak RSS** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **4.1×–4.5× lower** |
| **Bench 3 (4s Outage) Disk Spool Size** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **3.0× smaller (RW v2 Zstd)** |
| **Bench 3 (4s Outage) Total Drain Time** | **1.000s (`<1ms` net)** | **1.000s (`<1ms` net)** | 3.13s (`2.13s` net) | **3.1× faster total · 0 lost** |

::: info Objective Trade-Offs
In the same benchmark runs, `vmagent-prod v1.159.0` uses less process CPU on Bench 1 and Bench 3 (`1.10s` vs `2.23–2.28s`, and `1.05s` vs `1.53–1.59s`) and reaches a higher peak synthetic Push ceiling in Bench 2 (`10.04M` vs `5.81M/5.69M samples/s`). See the full tables and analysis in [ZeroMetrics & ZeroAgent vs VM Benchmarks](./benchmarks.md#zeroagent-bench).
:::

## Quick Start & Production Deployment {#quickstart}

::: code-group

```bash [Standalone .deb / .rpm]
# Debian / Ubuntu
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0/zeroagent_0.8.0_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.0_${ARCH}.deb"
sudo systemctl enable --now zeroagent

# RHEL / Rocky / Fedora
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0/zeroagent-0.8.0-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.0-1.${ARCH}.rpm"
```

```bash [Docker Compose Full Stack]
# Launch ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 (RW v2 Zstd + persistent ZMSPOOL1 volume)
docker compose -f deploy/docker/docker-compose.agent.yml up -d
curl -fsS http://127.0.0.1:8429/-/ready
# Open the built-in diagnostic UI and /relabel-debug at http://127.0.0.1:8429/
```

```bash [Helm v3 Chart]
# StatefulSet consistent-hash scrape sharding (auto POD_NAME + PVC disk spool)
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset --set replicas=3 --set otlpGrpc.enabled=true
```

```yaml [Kubernetes Operator (spec.agent)]
apiVersion: zerometrics.io/v1alpha1
kind: ZeroMetricsCluster
metadata:
  name: prod-metrics
spec:
  hotReload:
    enabled: true
  agent:
    enabled: true
    replicas: 2
    protocol: v2
    compression: zstd
    enableOtlpGrpc: true
    spoolVolumeSize: 20Gi
```

:::

### Next Steps

- [ZeroAgent 0.8.0 Collector & Operations Guide](./docs/zeroagent.md): Complete CLI flags, YAML schema, all 6 service discoveries, least-privilege RBAC, all 15 relabel actions, and alerting rules.
- [ZeroMetrics & ZeroAgent vs VM Benchmarks](./benchmarks.md): Full interactive charts and bare-metal tables for both TSDB and collector suites.
- [Deploy, Packaging & K8s Operator](./deploy.md): Production systemd, Docker Compose, Helm Charts, and `ZeroMetricsCluster` Operator workflows.
