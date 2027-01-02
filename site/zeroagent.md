---
description: ZeroAgent 0.8.1 product overview — 11.52 MiB pure-Rust metric collector with FlatBatch zero-alloc arena, 34.58M–37.90M s/s Remote Write forwarding, 2.5–3.4× lower Pull CPU than vmagent, OTLP/Influx/OpenTSDB lead, -24.3× 100-tenant RSS, and 0-storm 20k target hot reload.
---

# ZeroAgent 0.8.1 Edge Metric Collector

`zeroagent` is the lightweight, ultra-high-throughput metric collection and multi-protocol forwarding agent for **ZeroMetrics 0.8.1**—built for large-scale Prometheus scraping, multi-protocol push ingestion, edge stream aggregation, cardinality isolation, and zero-loss outage buffering under the [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE).

`zeroagent` depends strictly on the leaf crate `zm-core`—with **zero** dependency on `zm-storage`, `zm-promql`, `zm-cluster`, or `zm-http`—producing a compact **11.52 MiB** standalone binary (**45% smaller** than `vmagent-prod v1.159.0` at `20.93 MiB`). In **v0.8.1**, its flat byte-arena `FlatBatch` + `mimalloc`, zero-`prost` streaming codecs, and parity-checked RW pass-through pipeline cut Pull CPU to **2.5×–3.4× lower than `vmagent`**, surge RW v1 / RW v2 throughput to **34.58M / 37.90M s/s**, and beat `vmagent` across OTLP/HTTP, InfluxDB, and OpenTSDB.

## End-to-End Pipeline {#architecture}

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                    Pull Scraping & Multi-Protocol Push                  │
  │  Pull (6 SDs: Static/File/HTTP/DNS/K8s/Consul + Consistent-Hash Shard)  │
  │  Push (RW v1/v2 Pass-Through · OTLP HTTP/gRPC · Influx · Graphite · TS) │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  FlatBatch Byte-Arena (0 allocs/sample) + Stage 1/2 Relabeling          │
  │  15 actions + literal/exact fast paths + ReDoS cap + /relabel-debug UI  │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Edge Governance: Sharded StreamAggr (SplitMix64) · Dedup · Guard       │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Stage 3 Shared-Encode Fanout (write_relabel + Bounded Tenant -24.3×)   │
  │    [Bounded Memory Queue] ──spill──> [ZMSPOOL1 Disk Spool (io_uring)]   │
  │  Wire Protocol: Prometheus Remote Write v2 (symbols + Zstd) / v1 Snappy │
  └─────────────────────────────────────────────────────────────────────────┘
```

## v0.8.1 Breakthroughs & Core Capabilities {#capabilities}

### 1. Flat Byte-Arena `FlatBatch`, Zero-`prost` Codecs & Validated Pass-Through
- **Zero-allocation hot path**: v0.8.1 replaces per-sample heap allocations with a reusable flat byte-arena `FlatBatch` + `mimalloc`, dropping RW v2 decode allocations from `13.25` to **`0.00`/sample** and cutting RW v1 decode latency from `128.5 ns` to **`18.9 ns` (6.80×)**.
- **Strict parity-checked RW pass-through (`d698e14`)**: For pass-through RW v1→v1 and RW v2→v2 forwarding without edge mutations, validated frames skip re-encoding while honoring micro-batch coalescing thresholds and falling back seamlessly on custom-bucket histograms, unsorted/duplicate labels, or over-limit exemplars—achieving **`34.58M s/s`** (RW v1) and **`37.90M s/s`** (RW v2 Zstd).

### 2. Six Service Discoveries, 0-Storm 20k Reload & Zero-Config Sharding
- **All 6 live-reloading SDs**: `static_configs`, `file_sd_configs`, `http_sd_configs`, `dns_sd_configs`, `kubernetes_sd_configs` (`node`, `service`, `endpoints`, `endpointslice`, `pod`, `ingress`), and `consul_sd_configs`.
- **Zero `STALE_NAN` storm on 20k target reload**: v0.8.1 preserves active provider targets across `SIGHUP` / `POST /-/reload` until fresh discovery converges (`active_after_reload` `0 → 2,523`), accelerates `/api/v1/targets` by **5.1×** (`76.3 → 14.8 ms`), and trims SD RSS by **33%–39%**.
- **Consistent-hash horizontal sharding**: Set `cluster.members_count` and `cluster.replication_factor` for coordinator-free scrape sharding; Kubernetes StatefulSets derive `member_num` automatically from `POD_NAME`.

### 3. Drop-In `prometheus.yml` Pull Scraper + 6 Push Protocols
- **Pull scraping**: Directly reuses `prometheus.yml` `global`, `scrape_configs`, `relabel_configs`, `metric_relabel_configs`, and `remote_write`. Pull CPU runs **`2.53×–3.37×` lower than `vmagent`** across 50k–400k workloads, and inline exemplar encoding drops OpenMetrics + Exemplars RW v2 CPU by **`2.76×`**.
- **6 push ingest protocols**: **Prometheus Remote Write v1/v2** (`POST /api/v1/write`), **OTLP/HTTP** (`11.72M s/s`, `POST /v1/metrics`), **OTLP/gRPC** (`4.56M s/s`, `:4317`), **InfluxDB Line Protocol** (`11.80M s/s`), **Graphite Plaintext** (TCP `:2003`), and **OpenTSDB HTTP** (`10.94M s/s`).

### 4. Sharded `StreamAggr`, Bounded 100-Tenant Split & Cardinality Guard
- **Edge pre-aggregation**: `stream_aggr` supports 9 output families (including `quantiles(phi1,phi2,...)`, upgraded in v0.8.1 with sharded zero-alloc group hashing and **SplitMix64** unbiased reservoir sampling), cutting 100k/s CPU by **1.98×**, max flush latency by **4.1×**, and RSS by **54%**.
- **Bounded multi-tenant routing**: Global uncompressed buffer caps + off-lock concurrent encoding slash 100-tenant `tenant_label` peak RSS from `1,500 MiB` to **`61.8 MiB` (`-24.3×`)**, lifting throughput **3.40×** and P99 latency **19.0×**.
- **Dedup & cardinality isolation**: Built-in `dedup_min_scrape_interval` (with off-lock drop) plus per-metric/per-label `cardinality` limits that protect healthy metrics.

### 5. `ZMSPOOL1` Persistent Disk Spool, Shared-Encode Fanout & `/relabel-debug`
- **Native RW v2 + Zstd & O(1) shared fan-out**: Equivalent destinations encode and compress once into shared `Bytes`, speeding 1→4 fan-out by **2.31×**; when 1 of 4 targets returns 503, healthy targets retain **99.1%** throughput (0 HOL loss) and paced 500k HOL P50 drops **7.88×** (`5.72×` less CPU).
- **Zero-loss outage resilience**: Per-URL `ZMSPOOL1` segmented disk spool (per-frame `CRC32`, `O_NOFOLLOW`, `max_disk_usage` eviction, native Linux `io_uring` + POSIX fallback, explicit `ack`/`nack`) delivers **1.398M / 0 lost** across a 4s outage @ 200k/s with **`<1 ms` net drain**.
- **Zero-CDN Diagnostic UI (`:8429`)**: Ships `/`, `/ui/`, `/targets`, `/service-discovery`, `/api/v1/status/remotewrite`, redacted `/api/v1/status/config`, and the interactive **`/relabel-debug`** 3-stage step-by-step tracer.

## Benchmarks vs `vmagent-prod v1.159.0` (v0.8.1, 4 Threads) {#vs-vmagent}

Back-to-back 4-thread benchmarks on the same Linux host (`2263390` + `d698e14`) comparing **ZeroAgent 0.8.1** against **vmagent-prod v1.159.0** and **v0.8.0**:

| Benchmark Dimension | ZeroAgent 0.8.0 | **ZeroAgent 0.8.1** | `vmagent-prod v1.159.0` | Summary |
| --- | ---: | ---: | ---: | --- |
| **Standalone Binary Size** | 11.52 MiB | **11.52 MiB** | 20.93 MiB | **45% smaller** |
| **A1a Pull 50k@1s Raw CPU / RSS** | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | **2.53× lower CPU than `vmagent`** |
| **A1b Pull 400k@2s (`v2` Zstd) CPU / Wire** | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | **3.37× lower CPU · 11.2× less wire** |
| **A2 Push RW v1→v1 sps / CPU** | 9.09M / 26.5s | **34.58M / 12.9s** | 39.74M / 21.2s | **3.80× vs 0.8.0 · 1.64× lower CPU vs `vmagent`** |
| **A2 Push RW v2→v2 Zstd sps / RSS** | 7.57M / 22.8 MiB | **37.90M / 19.7 MiB** | — | **5.01× vs 0.8.0 · P99 4.2 ms** |
| **A2 Push OTLP/HTTP sps / RSS** | 2.75M / 56.4 MiB | **11.72M / 38.5 MiB** | 9.15M / 105.8 MiB | **+28% faster · 2.75× lower RSS** |
| **A2 Push InfluxDB sps / RSS** | 3.40M / 40.3 MiB | **11.80M / 38.3 MiB** | 11.46M / 86.3 MiB | **+3% faster · 2.25× lower RSS** |
| **A2 Push OpenTSDB sps / RSS** | 3.02M / 37.8 MiB | **10.94M / 32.6 MiB** | 7.14M / 84.2 MiB | **+53% faster · 2.58× lower RSS** |
| **A3 100-Tenant Split sps / RSS / P99** | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **24.3× less RSS · 3.40× sps · 19.0× P99** |
| **A6 20k Target `/targets` & Reload** | 76.3ms · `active=0` | **14.8ms · `active=2,523`** | — | **5.14× faster · 0 `STALE_NAN` storm** |
| **4s Outage @ 200k/s RSS / Drain / Lost** | 19.77M / 1.000s / 0 | **19.77M / 1.000s (`<1ms` net) / 0** | 89.53M / 3.13s / 0 | **4.5× lower RSS · 3.1× drain · 0 lost** |

::: info Objective Trade-Offs
In the same 4-thread runs, `vmagent-prod v1.159.0` holds an edge on synthetic raw RW v1→v1 peak ceiling (`39.74M` vs `34.58M s/s`, though ZeroAgent uses 1.64× less CPU), Graphite TCP throughput (`11.24M` vs `5.01M s/s`, where ZeroAgent uses 3.56× less RSS), and 400k@2s Pull RSS (`99.0` vs `110.8 MiB`, where ZeroAgent uses 3.25×–3.37× less CPU). See full tables in [ZeroMetrics & ZeroAgent vs VM Benchmarks](./benchmarks.md#zeroagent-bench).
:::

## Quick Start & Production Deployment {#quickstart}

::: code-group

```bash [Standalone .deb / .rpm]
# Debian / Ubuntu
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zeroagent_0.8.1_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.1_${ARCH}.deb"
sudo systemctl enable --now zeroagent

# RHEL / Rocky / Fedora
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zeroagent-0.8.1-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.1-1.${ARCH}.rpm"
```

```bash [Docker Compose Full Stack]
# Launch ZeroMetrics 0.8.1 + ZeroAgent 0.8.1 (RW v2 Zstd + persistent ZMSPOOL1 volume)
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

- [ZeroAgent 0.8.1 Collector & Operations Guide](./docs/zeroagent.md): Complete CLI flags, YAML schema, all 6 service discoveries, least-privilege RBAC, all 15 relabel actions, and alerting rules.
- [ZeroMetrics & ZeroAgent vs VM Benchmarks](./benchmarks.md): Full interactive charts and bare-metal tables across `ninedb-bench` and all 13 adversarial workloads.
- [Deploy, Packaging & K8s Operator](./deploy.md): Production systemd, Docker Compose, Helm Charts, and `ZeroMetricsCluster` Operator workflows.
