<div align="center">

<img src="site/public/logo.svg" width="84" height="84" alt="ZeroMetrics" />

# ZeroMetrics

**High-Performance Multi-Tenant Rust Time-Series Database & Edge Collector**

*Zero Go · Zero CGO · Native Linux `io_uring` · 73×2 Verified Zerolang Kernels · 0-ULP Prometheus 3.17.0 PromQL*

**English** · [简体中文](README.zh-CN.md)

[![Release v0.8.2](https://img.shields.io/badge/release-v0.8.2-2356eb?style=flat-square)](https://github.com/SamuelSupe/zerometrics/releases/tag/v0.8.2)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-2563eb?style=flat-square)](LICENSE)
[![Rust + Zerolang](https://img.shields.io/badge/built%20with-Rust%20%2B%20Zerolang-0f172a?style=flat-square)](docs/en/architecture.md)
[![Linux io_uring](https://img.shields.io/badge/Linux-native%20io__uring-1e3a8a?style=flat-square)](https://samuelsupe.github.io/zerometrics/deploy.html#homebrew)
[![PromQL 0-ULP](https://img.shields.io/badge/PromQL-Prometheus%203.17.0%200--ULP-059669?style=flat-square)](https://samuelsupe.github.io/zerometrics/promql.html)
[![ZeroAgent 0.8.2](https://img.shields.io/badge/ZeroAgent-11.52%20MiB%20Rust-0f766e?style=flat-square)](docs/en/zeroagent.md)
[![Docs](https://img.shields.io/badge/docs-samuelsupe.github.io%2Fzerometrics-2356eb?style=flat-square)](https://samuelsupe.github.io/zerometrics/)

[Official Website & Docs](https://samuelsupe.github.io/zerometrics/) ·
[Quick Start](#quick-start) ·
[Benchmarks](#benchmarks) ·
[ZeroAgent 0.8.2](docs/en/zeroagent.md) ·
[9-Page PDF Report](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf) ·
[Deployment Guide](https://samuelsupe.github.io/zerometrics/deploy.html) ·
[Engineering Mandates](AGENTS.md)

</div>

---

**ZeroMetrics 0.8.2** is a production-grade, multi-tenant time-series database built in pure **Rust** (zero Go / zero CGO), combining pure-`libc` native Linux **`io_uring`** asynchronous I/O, **73×2** (**146**) statically verified dual-architecture [zerolang](https://github.com/vercel-labs/zerolang) native leaf kernels, and a unified SoA vectorized PromQL engine (**0-ULP compatible with Prometheus 3.17.0**). It ships alongside **ZeroAgent 0.8.2**, a standalone **11.52 MiB** pure-Rust edge collector with Zerolang SIMD parser acceleration and zero TSDB or PromQL dependencies.

## At a Glance

<table>
  <tr>
    <td width="50%" valign="top">
      <strong>Bare-Metal Speed &amp; Compact Storage</strong><br/>
      Up to <strong>2.27×</strong> faster ingest, <strong>15.46×</strong> faster cold queries, <strong>53.60×</strong> faster cached queries, and <strong>-43.4%</strong> smaller disk footprint on high-cardinality workloads vs VictoriaMetrics v1.159.0 (<code>ninedb-bench</code>).
    </td>
    <td width="50%" valign="top">
      <strong>Prometheus 3.17.0 0-ULP Accuracy</strong><br/>
      Unified SoA vectorized PromQL engine with <strong>0 real diffs</strong> across 160 <code>ninedb-bench</code> oracle queries (vs 54 for VM) and <strong>2,977 + 660 + 681</strong> upstream differential &amp; compliance checks.
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <strong>ZeroAgent 0.8.2 Edge Collector</strong><br/>
      Standalone <strong>11.52 MiB</strong> stripped Rust binary (-45% vs <code>vmagent</code>), Zerolang SIMD parsers (Graphite <strong>1.99×</strong>, Influx <strong>1.30×</strong>, PromText <strong>1.20×</strong>), zero-alloc <code>FlatBatch</code> arena, <strong>37.90M s/s</strong> RW v2 Zstd push, <strong>2.5×–3.4×</strong> less scrape CPU, <strong>11.2×</strong> less wire traffic, and <code>ZMSPOOL1</code> <code>io_uring</code> spool.
    </td>
    <td width="50%" valign="top">
      <strong>Native Linux <code>io_uring</code> + 73×2 Zerolang Kernels</strong><br/>
      Pure-<code>libc</code> async I/O cuts cold <code>syscr</code> read syscalls by <strong>-95.6% to -97.6%</strong> with automatic POSIX fallback, paired with <strong>73×2</strong> (146) statically verified <code>aarch64</code> / <code>x86_64</code> <a href="docs/en/architecture.md">Zerolang SIMD kernels</a> (up to <strong>5.15×</strong> <code>MIN2</code> encode &amp; <strong>2.71×</strong> histogram Kahan sum).
    </td>
  </tr>
  <tr>
    <td width="50%" valign="top">
      <strong>Enterprise Cloud-Native Governance</strong><br/>
      Shared Nothing HA cluster with minimal-movement RF3 online resharding, pure-Go K8s Operator, zero-CDN SHA-256 CSP Web UI, Exemplars (<code>ZMEX0001</code>), per-series cardinality limits, OIDC/JWKS label-scoped RBAC, 6-cloud OpenDAL + Ambient IAM, and <code>SIGHUP</code> / <code>/-/reload</code>.
    </td>
    <td width="50%" valign="top">
      <strong>Permanent <code>&gt;= v0.7.0</code> Compatibility &amp; Apache-2.0</strong><br/>
      Bit-exact dual-read (<code>MINI</code>/<code>MIN2</code>) plus transparent background compaction upgrades for all persisted <code>&gt;= v0.7.0</code> storage artifacts, enforced by golden binary upgrade tests (<a href="AGENTS.md">AGENTS.md</a>) under <a href="LICENSE">Apache-2.0</a>.
    </td>
  </tr>
</table>

## End-to-End Architecture

```mermaid
flowchart LR
  subgraph Sources["Metric Sources"]
    S1["Pull: 6 Service Discoveries"]
    S2["Push: 6 Protocols (RW v1/v2, OTLP, Influx, Graphite, OpenTSDB)"]
  end

  subgraph Agent["ZeroAgent 0.8.2 (11.52 MiB Rust · Zerolang SIMD)"]
    A1["Zerolang SIMD Parsers, FlatBatch Arena & Relabeling"]
    A2["stream_aggr & 32-Shard HA Dedup"]
    A3["ZMSPOOL1 io_uring Spool & RW v2 Zstd"]
    A1 --> A2 --> A3
  end

  subgraph TSDB["ZeroMetrics 0.8.2 (Standalone / Shared Nothing Cluster)"]
    T1["Ingest, HA Dedup & Per-Series Cardinality Limiter"]
    T2["Native io_uring MIN2 Storage & ZMEX0001 Exemplars"]
    T3["Vectorized 0-ULP PromQL & 73x2 Zerolang Kernels"]
    T4["Zero-CDN Web UI, OIDC/JWKS Label RBAC & K8s Operator"]
    T5["6-Cloud OpenDAL Tiering & Ambient IAM"]
    T1 --> T2
    T2 --> T3
    T2 --> T5
    T3 --> T4
  end

  subgraph Consumers["Consumers & Observability"]
    C1["Grafana & Embedded Web UI"]
    C2["Alerting & Recording Rules"]
    C3["Traces via Exemplars & Remote Read"]
  end

  S1 --> A1
  S2 --> A1
  S2 -.->|"Direct RW v1/v2 or OTLP"| T1
  A3 --> T1
  T4 --> C1
  T3 --> C2
  T3 --> C3
```

> [!IMPORTANT]
> **Permanent Storage Upgrade Compatibility Mandate (`>= v0.7.0` Onward)**: Codified in [AGENTS.md](AGENTS.md), every release of ZeroMetrics preserves seamless on-disk dual-read compatibility (`MINI`/`MIN2` segments, postings, WALs, manifests, rollups, `ZMEX0001` exemplars) with **0-ULP bit-exact IEEE-754 parity**, transparent background compaction upgrades, and automated golden binary upgrade tests (`upgrade_compat`).

## Benchmarks

### ZeroMetrics 0.8.2 vs VictoriaMetrics v1.159.0 (`ninedb-bench`)

Evaluated with the unmodified bare-metal **`ninedb-bench`** suite (OrbStack Linux `7.2.12-orbstack` `aarch64`, 17 vCPU / 31.36 GiB RAM, full process restart and genuine `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold-query category). See the **[Full-Stack Comparison Guide](docs/en/vs-victoriametrics.md)** and the **[9-Page Baseline PDF Report](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)** for complete per-query breakdowns.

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

### ZeroAgent 0.8.x vs `vmagent-prod v1.159.0` (A1–A6 Multi-Workload)

Measured on the identical OrbStack Linux `aarch64` host (4 agent threads `TOKIO_WORKER_THREADS=4` / `GOMAXPROCS=4`, `queues=8`, `max_block_samples=10000`; full tables in the [Full-Stack Comparison Guide](docs/en/vs-victoriametrics.md) and [ZeroAgent Guide](docs/en/zeroagent.md)):

| Scenario / Metric | `vmagent-prod v1.159.0` | `ZeroAgent 0.8.0` (`197ae34`) | `ZeroAgent 0.8.1` (`2263390`+) |
| --- | ---: | ---: | ---: |
| **Stripped Binary Size** | 20.93 MiB | **11.52 MiB (-45%)** | **11.52 MiB (-45%)** |
| **A1a 50k@1s Raw Pull · CPU / RSS** | 0.81s · 69.7 MiB | 0.50s · 67.5 MiB | **0.32s (2.53× less CPU)** · **52.8 MiB** |
| **A1b 400k@2s Pull (RW v2 Zstd) · CPU / Wire** | 2.63s · 20.74 B/s (RW v1) | 2.04s · 1.85 B/s | **0.78s (3.37× less CPU)** · **1.85 B/s (11.2× less wire)** |
| **A2 Push RW v1→v1 · Rate / CPU / RSS** | **39.74M s/s** · 21.2s · 35.6 MiB | 9.09M s/s · 26.5s · 24.5 MiB | **34.58M s/s (3.80×)** · **12.9s (1.64× less CPU)** · **29.4 MiB** |
| **A2 Push RW v2→v2 Zstd · Rate / CPU / RSS / p99** | — | 7.57M s/s · 27.9s · 22.8 MiB · 9.4ms | **37.90M s/s (5.01×)** · **14.2s** · **19.7 MiB** · **4.2ms** |
| **A2 Multi-Proto Push (OTLP HTTP / Influx / OpenTSDB)** | 9.15M / 11.46M / 7.14M s/s | 2.75M / 3.40M / 3.02M s/s | **11.72M (+28%) / 11.80M (+3%) / 10.94M (+53%) s/s** (**2.25×–2.75×** less RSS) |
| **A3 100-Tenant Split · Rate / Peak RSS / p99** | — | 1.95M s/s · 1,500 MiB · 319ms | **6.61M s/s (3.40×)** · **61.8 MiB (-24.3× RSS)** · **16.8ms (19×)** |
| **A6 20k Target `file_sd` Hot Reload / `/targets`** | — | `active=0` on reload · 76.3ms | **`active=2,523` (0 `STALE_NAN` storm)** · **14.8ms (5.14×)** |

> [!NOTE]
> **Objective Trade-Offs**: VictoriaMetrics v1.159.0 leads on `medium` static disk footprint (`1.725` vs `1.9204 B/sample`), `medium`/`500k` query peak RSS, `500k` Flush+Compact, and `1.14m` cold-restart P50. `ZeroAgent 0.8.2` decisively outperforms `vmagent v1.159.0` on pull-scrape CPU (**2.5×–3.4× less CPU**), OTLP/HTTP (+28%), InfluxDB (+3%), and OpenTSDB (+53%) push throughput, memory footprint, and outbound bandwidth; `vmagent` still leads on peak 4-thread RW v1→v1 push RPS (`39.74M` vs `34.58M s/s`, though ZeroAgent uses `1.64×` less CPU), Graphite TCP push throughput (`11.24M` vs `5.01M s/s` in the v0.8.1 A2 benchmark—now further accelerated by v0.8.2's **1.55×–1.99×** SIMD Graphite parser while using `3.56×` less RSS), and vendor-specific cloud SD breadth.

### v0.8.2 Zerolang SIMD Expansion (73×2 = 146 Leaves)

**v0.8.2** (`a1990e7`) expands the statically verified dual-architecture Zerolang leaf kernel library from **61×2 (122)** to **73×2 (146)** native `aarch64` / `x86_64` leaves (+12 dual-arch leaves, **12×2 = 24** Guard-Page C verification suites in `tests/leaves.sh`), bringing **ZeroAgent's first Zerolang SIMD acceleration** alongside storage, codec, PromQL SoA, and Native Histogram speedups—all **0-ULP bit-exact** on OrbStack Linux `aarch64` (`--release --locked`):

| Group | New Zerolang Leaves (+12×2) | Accelerated Hot Paths | Verified Release A/B Speedup (`aarch64`, 0-ULP) |
| --- | --- | --- | --- |
| **#1 `MIN2` Byte-Plane Transpose** | `transpose_u32`, `untranspose_u32`, `transpose_u64`, `untranspose_u64` | `MiniPageBuilder::finish` & `MiniPageView::decode` (`zm-storage`) | Finish **4.31×–5.15×** (`458.8–541.6 M/s`); Decode **1.43×–2.15×** (`362.7–760.9 M/s`) |
| **#2 `ZeroAgent` SIMD Parsers** | `find_delim4`, `parse_u64_digits` + existing `zm_ascii` | First Zerolang SIMD acceleration in `crates/zm-agent` parsers | Graphite **1.55×–1.99×** (`783.1+ MiB/s`); Influx **1.27×–1.30×** (`472.3 MiB/s`); PromText **1.20×** (`9.48 → 7.92 ms` / 50k lines); OpenTSDB **1.10×**; RW v1 proto **1.01×** |
| **#3 `SCALED_DOD` Float Codec** | `scaled_dod_check`, `scaled_dod_reconstruct` | 1,024-pt `SCALED_DOD` decimal/integer column codec (`zm-storage`) | Encode **1.13×–1.31×** (`286.6 M/s`); Decode **1.10×–1.60×** (`237.0 M/s`) |
| **#4 `PromQL` SoA Dense** | `dense_extrema`, `dense_binop_f64`, `dense_welford` (+ zero-copy `dense_welford_finite`) | Vectorized dense aggregations & pointwise ops (`zm-promql`) | `dense_welford_finite` **1.78×** (`1,650 → 925 µs` on 4,096×240, end-to-end `stddev` **1.26×** vs v0.8.1); `accumulate_extrema` **1.24×–1.48×** (`5.4 G/s`); `m*2.5+1.0` / `a/b` **1.00×–1.07×** (zero FFI tax) |
| **#5 Native Histogram** | `hist_combine_kahan` | `HistAccumulator::add` (Kahan `sum`/`avg`) + inline uncompensated fast path (`zm-promql`) | Kahan `sum` **2.08×–2.71×** (`130–145 µs` on 2k×160 buckets); Kahan `avg` **1.41×–1.42×**; uncompensated `FloatHistogram::add`/`sub` **1.00×** (zero regressions) |

- **OrbStack Linux Verification (`a1990e7`)**: `tests/leaves.sh` **146/146** leaves + **24/24** Guard-Page C suites PASS, `clippy -D warnings` **0** warnings, **557/557** default & **555/555** `--no-default-features` workspace lib tests PASS, `upgrade_compat` **2/2** PASS, `ZM_PROP_SEED=1..2` **30/30** + `ZM_PROP_CASES=2000` dual-arch 0-ULP PASS, and `x86_64` cross-check PASS.

<details>
<summary><strong>Prior 0.8.x Foundation: v0.8.1 (19 TSDB/Agent Optimizations, W1–W7 &amp; A1–A6) &amp; v0.8.0 Generalizations</strong></summary>

Building on v0.8.0's four heuristic generalizations (`490faf7`, cutting Cold Total by **-16.3%** on `medium` and **-15.9%** on `highcard-1.14m` with **-117.4 MiB** peak RSS), **v0.8.1** delivered 19 general-purpose optimizations across 7 challenging TSDB probes (W1–W7) and 6 collector workloads (A1–A6):

- **TSDB Engine Breakthroughs (W1–W7) & Deadlock-Free Concurrency (`a5e6c8d`, `29f4d87`, `2263390`, `050e27c`)**:
  - **Zero False 422 OOM & Adaptive Wave Sizing**: Streaming wave memory refund + Wave-1 empirical adaptive sizing across `eval_fused_morsel_agg` and `eval_fused_morsel_topk` eliminates false HTTP 422 OOMs under default `256 MiB` budgets on 100k–500k `sum`/`avg`/`quantile`/`topk`, W1 33.3h dense history, and all 3 W4 60-step Native Histogram range queries (cutting W1–W4 query peak RSS by **-42.4% to -80.3%**).
  - **High-Stress Workload Speedups**: W6 15%-late out-of-order ingest **+26.2×** (`0.13 → 3.41 M/s`, **13.2× less CPU**, late-sample rate `0.02 → 1.65 M/s`, overlapping segments consolidated `10 → 2`); W2 `/label/pod/values?limit=100` warm **+17.0×** (`6.11 → 0.36 ms`, cold **2.9×**); `stats=all` preserves fused columnar fast paths, accelerating W3 `neg_ns` **+46.7×** (`406.9 → 8.7 ms`) and W2 **21.5×**; W3 300k-series peak RSS **-80.3%** (`1,113.4 → 219.0 MiB`, exact `17× → 1×` singleflight dedup); isolated HTTP metadata & exemplar lane `meta_queries` (W7 meta QPS **3.81×**, `label/pod/values` p50 **10.5×**).
  - **Deadlock-Free Singleflight & Multi-Core Scaling**: Eliminated cross-wave `Blocks` singleflight AB-BA and Rayon work-stealing deadlocks (`2263390`) and scaled `Blocks::decode_pool()` cleanly above 8 cores (`(n/2).clamp(8, 32)`, `050e27c`).
- **ZeroAgent 0.8.1 Zero-Alloc Rewrite & Strict Parity (A1–A6, `26556f0`, `d698e14`)**:
  - Flat byte-arena SoA `FlatBatch` (**0 heap allocs/sample** on hot path), zero-`prost` streaming RW v2/OTLP codecs, validated zero-reencode RW v1/v2 pass-through with micro-batch coalescing (`direct_encode_threshold`) and exact RW v1/v2 fallback parity (custom-bucket histogram `schema=-53`, unsorted/duplicate labels, `MAX_PUSH_EXEMPLARS`), and 32-shard `StreamAggregator`/`Deduplicator` with SplitMix64 quantile reservoir RNG.
  - Lock-free tenant partitioning with global uncompressed memory cap (**-24.3×** 100-tenant RSS: `1,500 → 61.8 MiB`), shared `EncodeSpec` multi-URL fanout (`O(1)` `Bytes::clone()`) + async spool offload (0 HOL loss with 1 of 4 targets down), 256 KiB `ZMSPOOL1` sequential read-ahead + single durable cursor fsync, and dynamic SD snapshot preservation across reload (**0 `STALE_NAN` storm** on 20k targets).

</details>

## Quick Start

ZeroMetrics 0.8.2 ships production packages bundling `zerometrics`, `zm-storage`, `zm-insert`, `zm-select`, `zm-ops`, `zeroagent`, and `zmmigrate` (see the [Packaging & Deployment Guide](https://samuelsupe.github.io/zerometrics/deploy.html) for full configuration and `io_uring` tuning):

```bash
# 1. One-line installer (automatic SHA-256 verification; supports --version v0.8.2 / --systemd / --from-tar / --uninstall)
curl -fsSL https://raw.githubusercontent.com/SamuelSupe/zerometrics/main/scripts/install.sh \
  | sudo sh -s -- --version v0.8.2 --systemd

# 2. Debian / Ubuntu (.deb) including standalone ZeroAgent package
sudo dpkg -i "zerometrics_0.8.2_$(dpkg --print-architecture).deb"
sudo dpkg -i "zeroagent_0.8.2_$(dpkg --print-architecture).deb"
sudo systemctl enable --now zerometrics zeroagent

# 3. RHEL / Rocky / Alma / Fedora (.rpm)
sudo dnf install -y "./zerometrics-0.8.2-1.$(uname -m).rpm" "./zeroagent-0.8.2-1.$(uname -m).rpm"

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

<details>
<summary><strong>Portable <code>.tar.gz</code> Archive, Build from Source &amp; Standalone Walkthrough</strong></summary>

Run all commands below inside Linux (or local OrbStack Linux). When using the portable release tarball, download and verify the archive for your architecture:

```bash
pkg="zerometrics-0.8.2-linux-$(uname -m)"
url="https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.2"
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

In another terminal, verify readiness, PromQL, TSDB/cardinality status, runtime telemetry, and ZeroAgent 0.8.2 config validation:

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/ready"
curl -fsSG -H @run/local/auth/101.read.headers "$base/api/v1/query" --data-urlencode 'query=vector(1)'
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tsdb"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics" | grep -E '^zerometrics_(io_uring|zerolang)_'
"$agent" --check-config --config packaging/systemd/zeroagent.yaml
```

</details>

<details>
<summary><strong>Running a Shared Nothing HA Cluster (<code>--smoke</code> Walkthrough)</strong></summary>

The 0.8.2 cluster uses v6 signed configurations (`zerometrics/v6`), ShardGroup segmented WAL, and CAS Blob Pool lightweight manifest snapshots (`ROUTING_VERSION = 5`), with built-in dynamic peer discovery, minimal-movement RF3 online auto-resharding (`POST /api/v1/admin/cluster/scale`), and the pure-Go Kubernetes Operator. Only three resident roles—`zm-insert`, `zm-select`, and `zm-storage`—are required, supporting `quorum` (default), `all`, `fast`, and `async` acknowledgment modes.

```bash
export ZM_BIN="$bin"
export ZM_PYTHON="${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python"
bash scripts/cluster-dev.sh --bootstrap --smoke
bash scripts/cluster-dev.sh
```

The HTTP ingest gateway listens on `8428`, OTLP/gRPC on `4317`, and the query gateway on `8429`, with `--indexed`, `--tiered`, and `--async` modes supported. See the [Cluster Operations Guide](docs/en/cluster.md) and [Cluster Architecture & Consistency](docs/en/cluster-design.md).

</details>

<details>
<summary><strong>Build &amp; Full Verification Suite (OrbStack Linux)</strong></summary>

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

</details>

## Client Protocols & Integrations

| Client / Protocol | Endpoints & Capabilities |
| --- | --- |
| **ZeroAgent 0.8.2** | 11.52 MiB pure-Rust edge collector with Zerolang SIMD parsers + zero-alloc `FlatBatch` + RW v2 Zstd outbound (37.90M s/s), 6 SDs + 6 Push protocols, `ZMSPOOL1` `io_uring` spool, and `/relabel-debug` — [ZeroAgent Guide](docs/en/zeroagent.md) |
| **Prometheus Remote Write** | `POST /api/v1/write`, supporting v1/v2 with **Snappy or bounded Zstd** (`Content-Encoding: snappy \| zstd`), Native Histograms, and Exemplars (`store`/`drop`/`reject`) — [Sample config](examples/prometheus.yaml) |
| **OTLP Metrics** | HTTP `POST /v1/metrics` or gRPC `MetricsService/Export`, binary Protobuf, gzip, Delta/Cumulative temporality, Exemplars, and unified HA deduplication — [Collector config](examples/collector.yaml) |
| **Prometheus Remote Read** | `POST /api/v1/read`, supporting Snappy `SAMPLES` and CRC32C-framed `STREAMED_XOR_CHUNKS` (enforcing label-scoped RBAC) |
| **PromQL & Exemplars** | `GET` / `POST /api/v1/query`, `/api/v1/query_range`, `/api/v1/query_exemplars`, `/api/v1/format_query`, `/api/v1/parse_query`, plus label/series/metadata APIs; `U__` UTF-8 labels & `X-Prometheus-Use-Start-Timestamps`, 0-ULP Prometheus 3.17.0 parity |
| **Grafana & Embedded Web UI** | Launch the zero-CDN embedded Web UI at `http://127.0.0.1:8428/`, or connect Grafana via [datasource.yaml](examples/grafana/datasource.yaml) / `deploy/docker/docker-compose.yml` |

## Documentation Map

| Area | Guides, Reports & Examples |
| --- | --- |
| **Benchmarks & Mandates** | [Full-Stack Comparison vs VictoriaMetrics + vmagent v1.159.0](docs/en/vs-victoriametrics.md) · [9-Page PDF Report](docs/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf) · [Engineering Mandates (`AGENTS.md`)](AGENTS.md) |
| **ZeroAgent 0.8.2 Collector** | [ZeroAgent 0.8.2 Operations Guide](docs/en/zeroagent.md) · [Docker Compose Stack](deploy/docker/docker-compose.agent.yml) · [Helm Chart](deploy/helm/zeroagent/values.yaml) |
| **Packaging, Web UI & `io_uring`** | [Packaging & Deployment](https://samuelsupe.github.io/zerometrics/deploy.html) · [Standalone Operations](docs/en/operations.md) · [Basic Config](examples/standalone.yaml) · [Local Tiering](examples/tiers.yaml) |
| **Multi-Tenancy, OIDC & Tiering** | [Multi-Tenancy & Tiered Storage Operations](docs/en/tenancy.md) · [S3 / MinIO Config](examples/object-storage.yaml) |
| **HA Cluster & K8s Operator** | [Cluster Architecture & Consistency](docs/en/cluster-design.md) · [Cluster Operations & Operator](docs/en/cluster.md) · [Fault Isolation & Online Changes](docs/en/cluster-publication.md) · [Operator Sample CR](deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml) |
| **Upgrades, Migration & Queries** | [Storage Upgrade Compatibility & Rolling Upgrades](docs/en/upgrade.md) · [Data Migration & Recovery](docs/en/migration.md) · [Slow Queries, Cancellation & Governance](docs/en/queries.md) |
| **Internals & Verification** | [Data Path, Workspace & Zerolang](docs/en/architecture.md) · [Build & Verification](docs/en/testing.md) · [Zerolang SIMD Evaluation Report (PDF)](docs/zerolang-optimization-report-en.pdf) |

## License

ZeroMetrics and ZeroAgent are open-source software licensed under the [Apache License, Version 2.0](LICENSE).

---

<div align="center">

[Official Docs](https://samuelsupe.github.io/zerometrics/) ·
[Releases](https://github.com/SamuelSupe/zerometrics/releases) ·
[Benchmarks](https://samuelsupe.github.io/zerometrics/benchmarks.html) ·
[简体中文 README](README.zh-CN.md)

</div>
