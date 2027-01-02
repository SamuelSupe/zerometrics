[English](vs-victoriametrics.md) | [简体中文](../vs-victoriametrics.md)

# ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics v1.159.0 + vmagent v1.159.0 Full-Stack Comparison

This technical report compares **ZeroMetrics 0.8.2 + ZeroAgent 0.8.2** (`main` @ `a1990e7`, expanding the v0.8.1 13-workload verified baseline `2263390` / `050e27c` / `d698e14` with 5 groups of 12 new dual-arch statically verified Zerolang SIMD leaf kernels to **73×2 = 146** leaves and ZeroAgent's first Zerolang SIMD parser acceleration) against **VictoriaMetrics v1.159.0 + vmagent-prod v1.159.0** (and the **Prometheus 3.17.0** Oracle) across full-stack capabilities, bare-metal TSDB and collector benchmarks, v0.8.2 73×2 SIMD speedups, objective trade-offs, security and concurrency hardening, permanent storage upgrade compatibility, and end-to-end engineering verification.

- **9-Page Vector Chart PDF Baseline Report (v0.7.0 `ninedb-bench`)**: [ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 Bare-Metal Benchmark Report (PDF)](../zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)
- **Historical v0.7 61×2 Zerolang Native Kernel Report**: [Zerolang SIMD Kernel Optimization & Performance Report (PDF)](../zerolang-optimization-report-en.pdf)
- **Related Manuals**: [ZeroAgent 0.8.2 Collector Guide](zeroagent.md) · [Storage Upgrade Compatibility](upgrade.md) · [Permanent Engineering Mandates (`AGENTS.md`)](../../AGENTS.md)

---

## 1. Full-Stack Architecture & Capability Matrix (`ZeroMetrics + ZeroAgent 0.8.2` vs `VictoriaMetrics + vmagent v1.159.0`)

### 1.1 TSDB Engine Comparison (`ZeroMetrics 0.8.2` vs `VictoriaMetrics v1.159.0`)

| Capability | ZeroMetrics 0.8.2 | VictoriaMetrics v1.159.0 |
| --- | --- | --- |
| **Language & Runtime** | Pure **Rust** (zero Go / zero CGO) + **73×2** (146) statically verified Zerolang native SIMD leaf kernels; zero GC pauses | Go (garbage-collected runtime) |
| **Strict PromQL 3.17.0 Compatibility** | **100% semantic parity**: `2,977/2,977` `promqltest` corpus, `660/660` upstream compliance (0 skipped), `681/681` live differential (0 failures), `160/160` bare-metal Oracle semantic parity | Rich MetricsQL extensions, but **54 substantive deviations** across 160 Prometheus 3.17.0 Oracle queries in `ninedb-bench` |
| **Prometheus 3.x Advanced Features** | Native support for **Native Histograms**, **Start Timestamps** (`X-Prometheus-Use-Start-Timestamps`), `U__` UTF-8 label decoding, `/api/v1/format_query`, and `/api/v1/parse_query` | Partial Prometheus compatibility plus proprietary extensions |
| **Exemplars Engine** | Built-in bounded circular `ExemplarStore` with atomic `exemplars.bin` (`ZMEX0001`) snapshots (safe degradation on corruption), RW v1/v2 + OTLP ingestion (`store`/`drop`/`reject`), and `/api/v1/query_exemplars` | No built-in standalone exemplar store in OSS |
| **Embedded Web UI & Cardinality Analyzer** | Single-binary zero-CDN Web UI (strict SHA-256 CSP, zero `'unsafe-inline'`) with PromQL Explorer, Cardinality Analyzer (`/api/v1/status/tsdb` + `/api/v1/status/cardinality`), active/slow query cancellation, Cluster/Archive view, and live Config Reload | Built-in `vmui` and cardinality explorer |
| **Granular Cardinality Limiter** | Built-in per-metric and per-label limits (`max_series_per_metric`, `max_values_per_label`, `max_label_names_per_series`, `max_label_value_len`, plus `metric_limits`/`label_limits` overrides) with strict per-series isolation—never starving healthy metrics in the same batch | Full cardinality limiter primarily in Enterprise edition |
| **OIDC/JWKS & Zero-Bypass Label RBAC** | Native **OIDC/JWKS** (`RS256/384/512`, `ES256/384`, `EdDSA`) + **zero-bypass label-scoped RBAC** injected into the PromQL AST before `RangeCache` lookup, enforced uniformly across queries, series, labels, metadata, exemplars, Remote Read, and writes | Multi-tenant auth/RBAC relies on `vmauth` or Enterprise components |
| **Multi-Cloud Object Storage & Ambient IAM** | Unified OpenDAL support for **6 backends** (`fs`, `s3`/`minio`, `gcs`, `azblob`, `oss`, `cos`) + **Ambient IAM** (AWS IRSA/IMDSv2, GCP Workload Identity, Azure Managed Identity, Alibaba RRSA, Tencent CAM)—zero static credentials | Object-storage cold tiering is limited in OSS (selected features Enterprise-only) |
| **Cluster & Elastic Scaling** | Shared Nothing RF3 cluster + dynamic discovery (`static`/`seeds`/`dns_srv`) + minimal-movement online auto-resharding (`ReshardCoordinator`, `POST /api/v1/admin/cluster/scale`) + **pure-Go zero-dependency Kubernetes Operator** (`deploy/operator`) | `vminsert`/`vmselect`/`vmstorage` cluster + mature `victoriametrics-operator` |
| **Live Hot Reload** | Native `SIGHUP` + `POST /-/reload` (validate-before-swap with serialized mutex; hot-reloads `log_level`, cardinality rules, exemplars, OIDC/RBAC verifiers, and query limits) | `SIGHUP` / `/-/reload` for selected settings |
| **Native Linux Async I/O** | Pure-`libc` native Linux **`io_uring`** (double-buffered wave cold reads + linked WAL sync + automatic POSIX fallback), reducing cold-query `syscr` syscalls by **95.6%–97.6%** vs VM | Standard POSIX / `pread` + OS page cache |
| **Storage Upgrade Compatibility** | **Permanent `>= v0.7.0` on-disk compatibility mandate** (`MINI`/`MIN2` dual-read, transparent background compaction upgrade, automated golden binary upgrade tests) | Mature cross-version on-disk backward compatibility |
| **Remote Write Protocol & Compression** | Native **RW v1/v2** + **Snappy and bounded streaming Zstd** (`Content-Encoding: snappy \| zstd`, HTTP 413 bomb protection, HTTP 415 on unsupported encodings) | RW v1 (Snappy) and VM-extended Zstd protocol |

### 1.2 Edge Collector Comparison (`ZeroAgent 0.8.2` vs `vmagent v1.159.0`)

| Capability | ZeroAgent 0.8.2 | `vmagent` v1.159.0 |
| --- | --- | --- |
| **Binary & Runtime** | Single **11.52 MiB** (stripped) pure-Rust binary depending solely on `zm-core` + Zerolang SIMD parser kernels (zero GC, zero TSDB/PromQL deps) | **20.93 MiB** (stripped) Go binary (garbage-collected) |
| **Service Discovery (SD)** | **6 core SDs**: Static, File, HTTP, DNS, Kubernetes (all 6 roles: `node`, `service`, `endpoints`, `endpointslice`, `pod`, `ingress`), Consul | Extensive catalog (including EC2, GCE, Azure, DigitalOcean, etc.) |
| **Pull Scraper** | Text 0.0.4 + OpenMetrics + Exemplars + Protobuf Native Histograms + `STALE_NAN` + consistent-hash Rendezvous sharding (auto `POD_NAME` ordinal in StatefulSets) | High-throughput Prometheus scraper + `-promscrape.cluster.*` sharding |
| **Push Protocols** | **6 push protocols**: Remote Write v1/v2, OTLP HTTP + gRPC (`:4317`), InfluxDB v1/v2, Graphite TCP, OpenTSDB HTTP | Broad multi-protocol push ingestion |
| **Relabel Engine & Debugger** | **All 15 actions** (11 standard + `keep_metrics`/`drop_metrics`/`keep_if_equal`/`drop_if_equal`), ReDoS-bounded regexes, interactive `/relabel-debug` trace | Extended relabeling + `/target-relabel-debug` |
| **Edge Governance** | Native `stream_aggr` (9 outputs incl. `quantiles` + `drop_input`), `dedup_min_scrape_interval`, and per-metric/per-label `CardinalityGuard` | `-streamAggr.*`, deduplication, and cardinality limiter |
| **Persistent Disk Spool** | **`ZMSPOOL1`** segmented disk queue (per-frame CRC32, `O_NOFOLLOW`, explicit `ack`/`nack`, native Linux `io_uring` + automatic POSIX fallback) | `persistentqueue` (POSIX file I/O) |
| **Outbound Wire Efficiency** | Default **Remote Write v2 + Zstd** (symbol-table deduplication cutting wire bytes up to **19.7×** vs RW v1 Snappy) with zero-loss HTTP 415 `Zstd → Snappy` auto-downgrade | Primarily RW v1 Snappy / VM-proprietary extensions |
| **Web UI, Reload & Operator** | Strict SHA-256 CSP Web UI, `SIGHUP` + `POST /-/reload`, native `ZeroMetricsCluster` `spec.agent` orchestration | Built-in Web UI, `SIGHUP`/`/-/reload`, separate `VMAgent` CRD |

---

## 2. Bare-Metal TSDB Engine Benchmark (`ninedb-bench` vs VictoriaMetrics v1.159.0 & Prometheus 3.17.0)

All measurements ran back-to-back on **OrbStack Linux** (`ubuntu`, `7.2.12-orbstack` `aarch64`, 17 vCPU / 31.36 GiB RAM, native Linux filesystem) using the unmodified `ninedb-bench` suite, performing a full process restart and genuine `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold-query category.

### 2.1 Three-Scale Headline Comparison (ZeroMetrics 0.8.x vs VictoriaMetrics v1.159.0)

> Note: Query latency, peak query RSS, and disk footprint for `medium` and `highcard-1.14m` below reflect the **v0.8.0 post-heuristic-generalization (`490faf7`)** bare-metal measurements; `highcard-500k` along with ingest throughput, syscall, and `io_uring` telemetry reflect the verified baseline run on the identical host.

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **Flush + Compact (s)** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **On-Disk Footprint (B/sample)** | 1.9204 vs **1.725** | **2.106** vs 3.720 (**-43.4%**) | **3.91** vs 6.56 (**-40.4%**) |
| **Cold Restart WaitReady P50 (ms)** | **103.3** vs 104.6 | **102.8** vs 103.3 | 133.2 vs **103.8** |
| **Cold Total (ms)** | **280.60** vs 847.4 (**3.02×**) | **389.3** vs 3,183.3 (**8.18×**) | **428.03** vs 6,617.7 (**15.46×**) |
| **NoCache-Warm Total (ms)** | **53.36** vs 487.9 (**9.14×**) | **149.7** vs 1,981.7 (**13.24×**) | **231.51** vs 4,898.9 (**21.16×**) |
| **Cached-Warm Total (ms)** | **23.39** vs 198.9 (**8.50×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Cold Disk Reads / `syscr`** | **305.8 MiB / 54** vs 309.5 MiB / 2,232 (**-97.6%**) | **253.0 MiB / 134** vs 429.5 MiB / 3,340 (**-96.0%**) | **224.3 MiB / 131** vs 474.3 MiB / 3,007 (**-95.6%**) |
| **Query Peak RSS (NoCache-Warm)** | 681.1 vs **261 MiB** | 990 vs **783 MiB** | **1,028.8** vs 1,484 MiB (**-30.7%**) |
| **Per-Query Cold Win/Loss (v0.7 baseline ±5%)** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** (Total **245W / 5L / 2T**) |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 substantive diffs) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 diffs) | 160 queries total: **ZM `156/160` exact · `160/160` semantic (0 real diffs)** vs **VM 54 diffs** |
| **`io_uring` Cold-Query Telemetry** | `enabled=1`, 1,477/392 (**3.77×**), `fallbacks=0` | `enabled=1`, 1,283/360 (**3.56×**), `fallbacks=0` | `enabled=1`, 1,075/410 (**2.62×**), `fallbacks=0` |

### 2.2 v0.8.0 Post-Heuristic-Generalization Gains (`v0.7.0 → v0.8.0` @ `490faf7`)

In v0.8.0, four fixed v0.7.0 heuristics were replaced with strictly general-purpose mechanisms—core-aware and memory-bounded Morsel waves, continuous-write L0 age-based compaction (`30s`), byte-budgeted `MIN2` MiniPages (up to 64 points within 512 B/series), and arrival-order-robust coarse-tiered clustering—delivering substantial latency and RSS reductions with zero workload specialization:

| Scale & Metric | v0.7.0 Baseline | v0.8.0 (Post `490faf7`) | Delta vs v0.7.0 | vs VictoriaMetrics v1.159.0 |
| --- | ---: | ---: | ---: | --- |
| **`medium` (68q) Cold Total** | 335.39 ms | **280.60 ms** | **-16.3%** | **3.02×** (vs 847.4 ms) |
| **`medium` (68q) Cold P99** | 47.53 ms | **26.16 ms** | **-45.0%** | Sharply tightened tail latency |
| **`medium` (68q) NoCache-Warm** | 56.09 ms | **53.36 ms** | **-4.9%** | **9.14×** (vs 487.9 ms) |
| **`medium` (68q) Cached-Warm** | 23.81 ms | **23.39 ms** | **-1.8%** | **8.50×** (vs 198.9 ms) |
| **`medium` (68q) Disk / Query Peak RSS** | 1.9212 B/s · 718.1 MiB | **1.9204 B/s · 681.1 MiB** | **-0.04% · -36.9 MiB** | VM 1.725 B/s · 261 MiB |
| **`highcard-1.14m` (92q) Cold Total** | 508.94 ms | **428.03 ms** | **-15.9%** | **15.46×** (vs 6,617.7 ms) |
| **`highcard-1.14m` (92q) Cold P99** | 82.10 ms | **70.61 ms** | **-14.0%** | Lower high-cardinality tail |
| **`highcard-1.14m` (92q) NoCache-Warm** | 289.45 ms | **231.51 ms** | **-20.0%** | **21.16×** (vs 4,898.9 ms) |
| **`highcard-1.14m` (92q) NoCache-Warm P99** | 72.01 ms | **48.03 ms** | **-33.3%** | — |
| **`highcard-1.14m` Worst-Tail `Q86` Cold** | 82.10 ms | **42.09 ms** | **-48.7%** | Nearly 2× faster |
| **`highcard-1.14m` Other Heavy Queries Cold** | `Q76` 53.62 / `Q82` 46.13 / `Q83` 41.91 ms | **`Q76` 38.50 / `Q82` 34.78 / `Q83` 33.27 ms** | **-28.2% / -24.6% / -20.6%** | Broad speedup across heavy scans |
| **`highcard-1.14m` Disk / Query Peak RSS** | 3.9013 B/s · 1,146.2 MiB | **3.9109 B/s · 1,028.8 MiB** | +0.25% · **-117.4 MiB** | Disk **-40.4%** · RSS **-30.7%** (vs VM 1,484 MiB) |

### 2.3 Multi-Release Progression (`v0.6.0 → v0.7.0 → v0.8.0`)

| Scale | Metric | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | ZeroMetrics 0.8.0 | Total Gain vs 0.6.0 |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium` | Cold / NoCache-Warm (ms) | 1,069.9 / 588.9 | 335.4 / 56.1 | **280.60 / 53.36** | **3.81× / 11.04×** |
| | On-Disk Footprint (B/sample) | 6.04 | 1.9212 | **1.9204** | **-68.2%** |
| `highcard-500k` | Cold / NoCache-Warm (ms) | 3,553.6 / 2,862.5 | 389.3 / 149.7 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | On-Disk Footprint (B/sample) | 8.60 | 2.106 | **2.106** | **-75.5%** |
| `highcard-1.14m` | Cold / NoCache-Warm (ms) | 7,144.7 / 6,653.3 | 508.9 / 289.5 | **428.03 / 231.51** | **16.69× / 28.74×** |
| | On-Disk (B/sample) / Query Peak RSS | 10.59 B/s · 3,507.7 MiB (Cold) | 3.90 B/s · 1,146.2 MiB (Warm) | **3.91 B/s · 1,028.8 MiB (Warm)** | Disk **-63.1%** |

### 2.4 v0.8.1 Multi-Workload Deep Optimization (TSDB W1–W7: `v0.8.0` `197ae34` → `v0.8.1` `2263390` + `050e27c`)

Beyond `ninedb-bench`, v0.8.1 applies 10 strictly general-purpose engine optimizations (`a5e6c8d`, `29f4d87`, `2263390`, `050e27c`) targeting 7 demanding production workload shapes (long-horizon dense history, 300k ephemeral pod churn, 300k complex regex & negative matchers, classic + Native Histograms, heavy PromQL operators + 3M-point JSON, 15% late/out-of-order writes, and 15s concurrent mixed ingest/read/metadata/exemplars). Re-benchmarked on the identical host with query result caching disabled: **0 timeouts, 0 deadlocks, and 0 false HTTP 422 OOMs across all 7 workloads**:

| Workload / Metric | v0.8.0 Baseline (`197ae34`) | v0.8.1 Verified (`2263390`) | Key Improvement & Root Cause Eliminated |
| --- | ---: | ---: | --- |
| **W1 Long-Horizon Dense** (10k×2,000 pts, 33.3h, default `256 MiB`) `full33h sum(rate)` | **HTTP 422 False OOM** | **200 OK** (cold **153.39ms** / warm **17.44ms** / `stats=all` **19.6ms**) | Streaming wave memory refund + Wave-1 adaptive sizing (`eval_fused_morsel_agg`/`topk`) |
| **W1** QueryPeak RSS / `stats=all` (`avg_6h` / `deriv_1h`) | 697.34 MiB · 37.0 / 22.7 ms | **393.23 MiB (-43.6%)** · **3.6 / 3.3 ms** | **-43.6%** RSS; `stats=all` **10.2× / 7.0× faster** |
| **W2 Extreme Churn** (300k, 90% dead) `/label/pod/values?limit=100` (warm / cold) | 6.11 / 7.68 ms | **0.36 / 2.63 ms** | **17.0× warm / 2.9× cold** (streaming early-cutoff scan) |
| **W2** `stats=all` (`instant_rate` / `range_rate`) / QueryPeak RSS | 79.0 / 122.0 ms · 369.52 MiB | **3.7 / 6.5 ms** · **212.72 MiB (-42.4%)** | `stats=all` **21.5× / 18.8× faster** |
| **W3 300k Complex Regex & Negation** QueryPeak RSS / Cold `cache_misses` | 1,113.37 MiB · **4,981** (`293×17`) | **219.03 MiB (-80.3%, 5.1× less)** · **293** | Exact **`17× → 1×`** singleflight dedup + clustered-page morsels + deadlock fix (`2263390`) |
| **W3** `stats=all` (`neg_ns` / `multibranch` / `50way` / `neg_pod`) | 406.9 / 172.1 / 144.7 / 441.1 ms | **8.7 / 6.2 / 6.4 / 20.9 ms** | Up to **46.7× faster** (`21.1×–46.7×` preserving fused columnar fast paths) |
| **W4 Native Histograms** (10k native + 100k classic, `256 MiB`) 60-step `q99`/`frac`/`avg` | **All 3 HTTP 422 False OOM** | **All 3 200 OK** (cold **104.5–115.2ms** / warm **102.8–116.1ms**) | QueryPeak RSS `643.4 → 323.5 MiB` (**-49.7%**); parallel `fold_mixed` |
| **W5 Heavy PromQL** `topk(10)` 60-step (warm / cold / `stats=all`) / `join` & `label_replace` | 14.74 / 18.00 / 81.5 ms · 25.27 / 14.06 ms | **10.15 / 11.12 / 9.8 ms** · **21.12 / 11.71 ms** | Fused wave-local `topk` + parallel `join`/`label_replace`/JSON sorting; RSS **-13.8%** |
| **W6 15% Late/Out-of-Order Writes** (50k×150 = 7.5M pts) Rate / Wall / CPU / Segs | 0.13 M/s · 58.82s · 53.6s · 10 segs | **3.41 M/s · 2.20s · 4.07s · 2 segs** | **+26.2× throughput / 13.2× less CPU** (late subset `0.02 → 1.65 M/s`), overlapping `late` segments compacted; Query RSS **-33.6%** |
| **W7 15s Mixed Concurrency** Isolated `meta_queries` Lane (QPS / p50 / p99; 0 errs) | 60.25 qps · 22.24 / 123.68 ms | **229.52 qps · 3.50 / 47.26 ms** | **3.81× QPS / 6.35× p50**; `label_pod_values` p50 **10.5×** (`36.15 → 3.44ms`), `query_exemplars` p50 **2.68×** (`43.19 → 16.09ms`) |

> Note: Commit `050e27c` also replaced the hardcoded `.min(8)` cap in `Blocks::decode_pool()` with `decode_pool_threads(n)` (`<=1 → 0`, `2..=8 → n`, `>8 → (n/2).clamp(8, 32)`), preserving leaf-only deadlock freedom while scaling cold decompression cleanly across high-core-count hosts, and wired `eval_fused_morsel_topk` into the same Wave-1 adaptive sizing loop as `eval_fused_morsel_agg`.

### 2.5 v0.8.2 Zerolang SIMD Expansion (73×2 = 146 Leaves, `a1990e7`)

Building on v0.8.1's 19 general-purpose optimizations, **v0.8.2** (`7d75347..a1990e7`) expands the statically verified dual-architecture Zerolang leaf kernel library from **61×2 (122)** to **73×2 (146)** native `aarch64`/`x86_64` leaves (+12 dual-arch leaves across 5 acceleration groups, **12×2 = 24** guard-page C suites in `tests/leaves.sh`), including **ZeroAgent's first Zerolang SIMD acceleration**. All results below are interleaved **0-ULP bit-exact** release-mode A/B benchmarks on OrbStack Linux `aarch64` (`--release --locked`):

| Group | New Leaves (+12×2) | Accelerated Hot Paths | Verified Release A/B Speedup (`aarch64`, 0-ULP) |
| --- | --- | --- | --- |
| **#1 `MIN2` Byte-Plane SIMD Transpose** | `transpose_u32`, `untranspose_u32`, `transpose_u64`, `untranspose_u64` | `MiniPageBuilder::finish`, `MiniPageView::decode` (`zm-storage`) | `finish` **4.31×–5.15×** (`458.8–541.6 M/s`); `decode` **1.43×–2.15×** (`362.7–760.9 M/s`) |
| **#2 `ZeroAgent` SIMD Parsers** | `find_delim4`, `parse_u64_digits` + existing `zm_ascii` | `parse_graphite_lines`, `parse_influx_lines`, `parse_text_exposition`, `parse_opentsdb_telnet`, `decode_rw_v1_proto` (`zm-agent`) | Graphite **1.55×–1.99×** (`783.1+ MiB/s`); Influx **1.27×–1.30×** (`472.3 MiB/s`); PromText **1.20×** (`9.48 → 7.92 ms` on 50k lines); OpenTSDB **1.10×**; RW v1 proto **1.01×** |
| **#3 `SCALED_DOD` Float Codec** | `scaled_dod_check`, `scaled_dod_reconstruct` | 1,024-pt `SCALED_DOD` decimal/integer column codec (`zm-storage`) | Encode **1.13×–1.31×** (`286.6 M/s`); Decode **1.10×–1.60×** (`237.0 M/s`) |
| **#4 `PromQL` SoA Dense** | `dense_extrema`, `dense_binop_f64`, `dense_welford` (+ zero-copy `dense_welford_finite`) | `dense_welford_finite`, `accumulate_extrema`, pointwise binary ops (`zm-promql`) | `dense_welford_finite` **1.78×** (`1,650 → 925 µs` on 4,096×240, end-to-end `stddev` **1.26×** vs v0.8.1 baseline); `accumulate_extrema` **1.24×–1.48×** (`5.4 G/s`); `m*2.5+1.0` / `a/b` **1.00×–1.07×** (zero FFI tax) |
| **#5 Native Histogram** | `hist_combine_kahan` | `HistAccumulator::add` (Kahan `sum`/`avg`) + inline uncompensated fast path (`zm-promql`) | Kahan `sum` **2.08×–2.71×** (`130–145 µs` on 2k×160 buckets); Kahan `avg` **1.41×–1.42×**; uncompensated `FloatHistogram::add`/`sub` **1.00×** (zero regressions) |

---

## 3. Bare-Metal Collector Benchmark (`ZeroAgent 0.8.x` vs `vmagent-prod v1.159.0`)

Executed on the identical **OrbStack Linux `aarch64`** host (`v0.8.0` `197ae34` vs `v0.8.1` `2263390` vs `vmagent-prod v1.159.0`, followed by pass-through parity and SplitMix64 RNG hardening in `d698e14`), pinning both agents to **4 worker threads** (`GOMAXPROCS=4` / `TOKIO_WORKER_THREADS=4`), `queues=8`, and `max_block_samples=10000`. Peak RSS is read from `/proc/<pid>/status` (`VmHWM`) and CPU time from `/proc/<pid>/stat`.

### 3.1 v0.8.1 Six-Workload Collection & Forwarding Matrix (A1–A6)

| Workload / Case | `ZeroAgent 0.8.0` (`197ae34`) | `ZeroAgent 0.8.1` (`2263390`) | `vmagent-prod v1.159.0` | Key Takeaway (vs v0.8.0 / vs `vmagent`) |
| --- | ---: | ---: | ---: | --- |
| **Stripped Binary Size** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | **-45%** smaller binary |
| **A1a Pull 100×500 (50k@1s) Raw (v1) CPU / RSS** | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | **1.56× less CPU** vs v0.8.0; **2.53× less CPU** vs `vmagent` |
| **A1a Pull 100×500 Gzip (v1) CPU / RSS** | 0.54s / 65.0 MiB | **0.53s / 39.6 MiB** | 0.80s / 74.5 MiB | **-39% RSS**; **1.51× less CPU & 1.88× less RSS** vs `vmagent` |
| **A1b Pull 200×2k (400k@2s) v1 CPU / RSS** | 2.19s / 142.7 MiB | **0.81s / 110.8 MiB** | 2.63s / 99.0 MiB | **2.70× less CPU** vs v0.8.0; **3.25× less CPU** vs `vmagent` |
| **A1b Pull 400k@2s v2 Zstd CPU / Wire** | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | **3.37× less CPU & 11.2× less wire** vs `vmagent` |
| **A1c Pull OpenMetrics + Exemplars (v1 / v2) CPU** | 0.52s / 1.05s | **0.35s / 0.38s** | — | **1.49× / 2.76× less CPU** (fast-path inline exemplars) |
| **A2 Push RW v1→v1 Rate / CPU / RSS / p99** | 9.09M / 26.5s / 24.5M / 8.7ms | **34.58M / 12.9s / 29.4M / 5.3ms** | **39.74M** / 21.2s / 35.6M / 4.0ms | **3.80× rate, 2.05× less CPU**; **1.64× less CPU** & lower RSS vs `vmagent` |
| **A2 Push RW v1→v2 Zstd Rate / RSS / p99** | 8.37M / 23.1M / 10.4ms | **20.90M / 19.0M / 5.1ms** | — | **2.50× rate, 2.04× better p99** |
| **A2 Push RW v2→v2 Zstd Rate / CPU / RSS / p99** | 7.57M / 27.9s / 22.8M / 9.4ms | **37.90M / 14.2s / 19.7M / 4.2ms** | — | **5.01× rate, 1.97× less CPU, 2.25× better p99** |
| **A2 Push OTLP/HTTP Rate / RSS / p99** | 2.75M / 56.4M / 15.5ms | **11.72M / 38.5M / 2.9ms** | 9.15M / 105.8M / 5.5ms | **4.26×**; beats `vmagent` by **+28% rate & 2.75× less RSS** |
| **A2 Push OTLP/gRPC Rate / RSS / p99** | 2.36M / 49.8M / 16.6ms | **4.56M / 37.8M / 6.9ms** | — | **1.93× rate, 2.39× better p99** |
| **A2 Push InfluxDB Rate / RSS / p99** | 3.40M / 40.3M / 11.1ms | **11.80M / 38.3M / 2.9ms** | 11.46M / 86.3M / 5.3ms | **3.47×**; beats `vmagent` by **+3% rate & 2.25× less RSS** |
| **A2 Push OpenTSDB Rate / RSS / p99** | 3.02M / 37.8M / 8.4ms | **10.94M / 32.6M / 1.7ms** | 7.14M / 84.2M / 4.6ms | **3.62×**; beats `vmagent` by **+53% rate & 2.58× less RSS** |
| **A2 Push Graphite TCP Rate / RSS** | 4.07M / 32.2M | **5.01M / 18.5M** | **11.24M** / 65.9M | **+23% rate, -43% RSS** (**3.56× less RSS** vs `vmagent`) |
| **A3 20-Rule Relabel (1-tenant) Rate / p99** | 0.64M / 90.7ms | **1.85M / 31.8ms** | — | **2.88× rate, 2.85× better p99** |
| **A3 100-Tenant Split Rate / Peak RSS / p99** | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **3.40× rate, 24.3× less RSS (-95.9%), 19.0× p99** |
| **A3 20-Rule + 100-Tenant Rate / RSS / p99** | 0.47M / 589M / 288ms | **1.83M / 68.2M / 30.9ms** | — | **3.94× rate, 8.6× less RSS, 9.3× p99** |
| **A4 100k StreamAggr+Dedup CPU / RSS / p99 / max** | 1.25s / 260.7M / 13.6 / 28.5ms | **0.63s / 119.4M / 5.0 / 7.0ms** | — | **1.98× less CPU, -54% RSS, 2.7× p99, 4.1× max** |
| **A5 1→4 Fanout (all OK / 1 target 503, `uring`)** | 3.72M / 4.10M s/s | **8.60M / 8.52M s/s** (p99 16.4/19.4ms) | — | **2.31× / 2.08×**; **0 HOL loss** (99.1% of 4-healthy rate) |
| **A5 Paced 500k HOL Isolation (p50 / p99 / CPU)** | 7.41 / 11.98ms / 8.18s | **0.94 / 2.88ms / 1.43s** | — | **7.88× p50, 4.16× p99, 5.72× less CPU** |
| **A6 20k `file_sd` / `http_sd` (m8) RSS / `/targets` / Active After Reload** | 224/189M · 76.3/73.3ms · **0 / 0** | **149/115M · 14.8/14.3ms · 2,523 / 2,523** | — | **-33%/-39% RSS, 5.1× `/targets`, 0 `STALE_NAN` storm** |

> **Micro-Profiling & Hardening Notes (`26556f0`, `d698e14`)**: The flat byte-arena `FlatBatch` cut RW v1 decode from `128.5 → 18.9 ns/sample` (**6.80×**), batch drop from `85.0 → 0.02 ns`, RW v2 decode heap allocations from `13.25 → 0.00/sample`, and `StreamAggr` quantile flush from `5.01 → 0.44 ms` (**11.4×**). Commit `d698e14` further tightened RW v1/v2 pass-through parity (enforcing `obs >= direct_encode_threshold` so tiny micro-batches coalesce normally, and seamlessly falling back on custom-bucket `schema=-53` histograms, unsorted/duplicate labels, or over-limit exemplars) and upgraded the `stream_aggr` quantile reservoir RNG to unbiased **SplitMix64**. In the Bench 3 4s downstream outage comparison (200k/s), ZeroAgent maintains **0 lost samples**, **4.1×–4.5× lower outage RSS** (`19.77–21.61` vs `89.53 MiB`), **3.0× smaller disk spool** (`5.85` vs `17.30 MiB`), and `<1 ms` net post-recovery drain.

### 3.2 v0.8.2 ZeroAgent First Zerolang SIMD Parser Acceleration (`41b6e3c` + `a1990e7`)

Building atop v0.8.1's zero-alloc `FlatBatch` foundation, **ZeroAgent 0.8.2** integrates `zm-core`'s statically verified Zerolang SIMD leaves (`find_delim4`, `parse_u64_digits`, and `zm_ascii`) directly into its text and protocol parsers while keeping short-token scans inline (`UTF8_SIMD_MIN_BYTES = 64`) to avoid FFI tax. Verified 0-ULP sample-exact A/B results on OrbStack Linux `aarch64` (`--release --locked`):

- **`parse_graphite_lines`**: **1.55×–1.99×** (`783.1+ MiB/s`)
- **`parse_influx_lines`**: **1.27×–1.30×** (`472.3 MiB/s`)
- **`parse_text_exposition`** (50k lines): **1.20×** (`9.48 → 7.92 ms`)
- **`parse_opentsdb_telnet`**: **1.10×**; **`decode_rw_v1_proto`**: **1.01×** (zero regression)

---

## 4. Objective Boundaries (Where VictoriaMetrics / `vmagent` Still Leads)

We document every verified advantage of VictoriaMetrics and `vmagent` transparently:

### 4.1 TSDB Engine (Where VictoriaMetrics v1.159.0 Leads)

- **Medium-Scale Disk Footprint & Low/Medium-Scale Query RSS**: VictoriaMetrics achieves a smaller static disk footprint on `medium` (`1.725` vs `1.9204 B/sample`), lower peak RSS across all three states on `medium`, and lower query peak RSS on `highcard-500k` (at million-series `highcard-1.14m` scale, ZeroMetrics leads across query latency, ingest throughput, disk footprint, and query peak RSS).
- **Selected Operational Metrics & Individual Short Queries**: VM is slightly faster on `highcard-500k` Flush+Compact (`1.70s` vs `1.77s`) and `highcard-1.14m` cold-restart WaitReady P50 (`103.8 ms` vs `133.2 ms`), and wins 5 Cold, 12 NoCache-Warm (11 of which are sub-0.1 ms ultra-short queries), and 10 Cached-Warm queries out of 252 total.
- **MetricsQL Convenience & Ecosystem Maturity**: MetricsQL offers extensive non-standard convenience functions alongside a long-established third-party operational ecosystem.

### 4.2 Collector (Where `vmagent v1.159.0` Leads)

- **Peak 4-Thread RW v1→v1 Push RPS & Graphite TCP Push Throughput**: Following v0.8.1's zero-alloc rewrite and v0.8.2's SIMD parser expansion, ZeroAgent now decisively outperforms `vmagent` on pull-scrape CPU (**2.5×–3.4× less CPU**), OTLP/HTTP (**+28%**), InfluxDB (**+3%**), OpenTSDB (**+53%**), memory footprint, and outbound bandwidth; `vmagent v1.159.0` still leads on peak 4-thread RW v1→v1 push throughput (`39.74M` vs `34.58M s/s`, though ZeroAgent uses **1.64× less CPU** and lower RSS) and Graphite TCP push throughput (`11.24M` vs `5.01M s/s` in the v0.8.1 A2 benchmark—now further accelerated by v0.8.2's **1.55×–1.99×** SIMD Graphite parser while using **3.56× less RSS**).
- **Cloud-Specific SD Breadth**: `vmagent` bundles a wider catalog of vendor-specific cloud SD integrations (EC2, GCE, Azure, DigitalOcean, Nomad, etc.), whereas `ZeroAgent 0.8.2` focuses on the 6 universal/cloud-native SDs (Static, File, HTTP, DNS, Kubernetes, Consul).

---

## 5. Security Hardening, Storage Upgrade Compatibility & Engineering Verification (`v0.8.2`)

### 5.1 Permanent Storage Upgrade Compatibility (`>= v0.7.0`)

Codified permanently in [AGENTS.md](../../AGENTS.md), every release from **v0.7.0** onward enforces three simultaneous invariants for on-disk storage formats:

1. **Bit-Exact Dual-Read Compatibility**: Readers decode both legacy v0.7.0 `MINI` (`0x4D49_4E49`) and newer `MIN2` (`0x4D49_4E32`) MiniBlock pages—plus Standard pages, LZ4/Zstd pages, `ZMPS0003` postings snapshots, `MANIFEST` v3+, `ZMLAST03`, and `ZMEX0001` `exemplars.bin`—with 0-ULP IEEE-754 parity.
2. **Transparent Compaction Upgrade**: Background L0→L1 and leveled compaction automatically re-encode legacy `MINI` segments into `MIN2` on disk with zero downtime or manual export/import.
3. **Mandatory Golden Binary Upgrade Tests**: `crates/zm-storage/src/storage/tests/upgrade_compat.rs` opens authentic v0.7.0 binary fixtures under both `VerifySegments::Full` and `FooterAndIndex`, verifies exact queries, appends new samples, compacts legacy segments to `MIN2`, reopens, and asserts 0 data loss.

### 5.2 Red-Team Security & Stability Hardening Highlights (`65ff07d`, `73cf17b`, `8d6a479`, `2b1fef1`)

- **Auth, Zero-Bypass RBAC, Web UI & Hot Reload (`8d6a479`)**:
  - Closed cross-namespace exfiltration paths on `/api/v1/metadata`, Remote Write v1/v2, OTLP, and non-filterable tenant/platform admin endpoints; isolated `RangeCache` and `ShiftPrefix` sliding caches with canonical domain-separated `rbac_scope_hash`, balanced `O(log N)` OR-tree folding, and parenthesized matrix-selector unwrapping.
  - Hardened OIDC/JWKS with streaming 1 MiB body caps, 3s connect / 5s overall fetch timeouts, unknown-`kid` / dead-IdP backoff, 16 KiB JWT cap, and strict `sub`/`iss`/`aud`/`exp`/`nbf` validation.
  - Sanitized `/api/v1/status/config` across all credential paths, URL userinfo/query tokens, and tenant boundaries; eliminated `'unsafe-inline'` scripts in both ZeroMetrics and ZeroAgent Web UIs in favor of exact **SHA-256 CSP** + `object-src 'none'`.
  - Serialized concurrent `POST /-/reload` and `SIGHUP` behind a reload mutex with a 4 MiB body cap and blocked live `trusted_gateway_mtls` mode switches to prevent header-auth downgrade.
- **Storage Parsing, Exemplars, Bounded Zstd & Cloud Backends (`73cf17b`, `2b1fef1`)**:
  - Hardened `MINI`/`MIN2` parsing with strict ascending unique `series_ids`, exact block prefix sums, and `i128` timestamp overflow validation; replaced `ZMEX0001` deserialization with a streaming zero-OOM decoder, `O_NOFOLLOW | O_NONBLOCK` 64 MiB cap, 15-minute future-timestamp poisoning guard, and atomic `tempfile` persistence.
  - Added bounded streaming Zstd Remote Write decompression (`window_log_max` + `Read::take(max + 1)`) returning HTTP `413` on decompression bombs and HTTP `415` on unsupported/stacked encodings, paired with automatic zero-loss `Zstd → Snappy` downgrade in `ZeroAgent`.
  - Bounded cloud credential file reads to 1 MiB regular files and sanitized all 6 backend construction errors to `e.kind()` so cloud secrets never leak into logs.
- **Cluster Autoscale, Discovery & Kubernetes Operator (`65ff07d`)**:
  - Protected online resharding with an RAII `ReshardExecutionGuard` preventing concurrent reshard races and cancel/panic lock leaks; blocked CRLF HTTP smuggling and Slowloris on discovery probes (`MAX_PEERS = 4096`, `5s` DNS timeout, `64 KiB` cap).
  - Hardened the Go Operator with strict JSON-subset YAML escaping (`yamlSafeEnum`), 16 MiB bounded K8s API/Watch reads, DNS-1123 path-traversal blocking, and scale-in chaos safety so transient HTTP 500/503/timeout faults or stale `operation_id`s never shrink a `StatefulSet` prematurely.

- **v0.8.1 Concurrency Stability, Adaptive Waves & Pass-Through Parity (`2263390`, `050e27c`, `d698e14`)**:
  - **Deadlock-Free `Blocks` Singleflight & Multi-Core Decode Pool (`2263390`, `050e27c`)**: Never pre-claims Wave K+1 `LeaderGuard`s in `run_uring_waves` while Wave K has any `WaveItem::Wait`, and isolates non-Rayon cold page decompression onto a pure-CPU leaf `decode_pool()` (`<=1 → 0`, `2..=8 → n`, `>8 → (n/2).clamp(8, 32)`), eliminating both cross-wave AB-BA and Rayon work-stealing deadlocks.
  - **Unified Adaptive Wave Sizing (`050e27c`)**: Wired both `eval_fused_morsel_agg` and `eval_fused_morsel_topk` into `first_wave_probe_chunk` / `adapt_morsel_wave`, preserving 0-ULP parity under tight query memory budgets.
  - **ZeroAgent Pass-Through Parity & Unbiased Quantile RNG (`d698e14`)**: Enforces `obs >= direct_encode_threshold` to preserve micro-batch coalescing, transparently falls back on RW v1 custom-bucket histograms (`schema == -53`), unsorted/duplicate labels, and over-limit exemplars, and upgrades `stream_aggr`'s quantile reservoir RNG to **SplitMix64**.

### 5.3 Full OrbStack Linux Verification Matrix (`main` @ `a1990e7` + 0.8.x Baseline, `--locked`)

| Gate / Suite | Scope | Verified Result |
| --- | --- | --- |
| **73×2 Zerolang Leaves & Guard-Page C Suites** | `bash tests/leaves.sh` (`a1990e7`: **73×2 = 146** verified/linted/packed leaves + **12×2 = 24** guard-page C suites incl. 5 new `leaves_v8_{miniblock,agent,scaled_dod,promql_dense,hist_combine}.c`) | **146/146 leaves + 24/24 C suites PASS** |
| **Lint & Cross-Arch Build** | `cargo fmt --all -- --check` + `cargo clippy --locked --workspace --all-targets --features bench,fault-injection,profile-kernels -- -D warnings` + `cargo check --locked --workspace --target x86_64-unknown-linux-gnu` (`a1990e7`) | **ALL PASS (0 warnings, all 73 x86_64 leaves linked)** |
| **Default & Pure-Rust No-Kernel Unit Tests** | `a1990e7` workspace default lib tests (`--features bench`) and `--no-default-features` fallback lib tests; Go & Python utilities | **557/557 default & 555/555 no-default-features PASS + 3 Go + 27 Python PASS** |
| **Golden Upgrade & Singleflight Multi-Wave Stress** | `a1990e7` `upgrade_compat` (`>= v0.7.0` `MINI→MIN2`) + `blocks_singleflight_rayon_multiwave_stress` (16-thread Rayon + external threads, 327 pages × 10 cold rounds, `io_uring` & `posix`, exact `16× → 1×` dedup) | **`upgrade_compat` 2/2 PASS · Singleflight stress PASS** |
| **Seeded 0-ULP Property & Fuzz Stress** | `a1990e7` `ZM_PROP_SEED=1..2` (`zm-core prop` **30/30**) + `ZM_PROP_CASES=2000` dual-arch 0-ULP + v0.8.1 5-crate `ZM_PROP_SEED=1..3` (1,479 runs) | **30/30 + `ZM_PROP_CASES=2000` 0-ULP ALL PASS** |
| **PromQL 3.17.0 Compat Matrix** | `make compat`: `promqltest` corpus + upstream compliance + live Prometheus 3.17.0 differential | **`2,977/2,977` + `660/660` (0 skipped) + `681/681` (0 failures)** |
| **Crash Faults & API Suites** | `make faults` (`crash.py`) + `make api` (`e2e`, `columns`, `batch` 173,408 samples & 567 PromQL cases, `otlp`) | **13/13 crash stages PASS · 4/4 API suites PASS** |
| **Object, Tenancy & Cluster** | `make object-check` (8/8) + `make tenancy-check` (7/7) + `make cluster-check` (25/25 + `windows` 173,420 samples / 571 distributed queries) | **ALL PASS** |
| **Kubernetes Operator & Helm** | `deploy/operator` `gofmt` + `go vet` + `go test -count=1 -v -race ./...` + `go build`; `helm lint` (`zerometrics` + `zeroagent`) | **36 top-level tests (86 incl. subtests) `-race` PASS · Helm 0 errors** |
| **5-Group SIMD Release A/B & 13-Workload Suite** | `a1990e7` 5-group 0-ULP release A/B (`MIN2` up to 5.15×, ZeroAgent Graphite 1.99×, Kahan 2.71×) + v0.8.1 W1–W7 & A1–A6 | **0 regressions · 0 timeouts · 0 deadlocks · 0 false 422 · 0 lost** |
