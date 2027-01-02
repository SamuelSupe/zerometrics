[English](vs-victoriametrics.md) | [简体中文](../vs-victoriametrics.md)

# ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 vs VictoriaMetrics v1.159.0 + vmagent v1.159.0 Full-Stack Comparison

This technical report compares **ZeroMetrics 0.8.0 + ZeroAgent 0.8.0** (`main` @ `a95e0e1`) against **VictoriaMetrics v1.159.0 + vmagent-prod v1.159.0** (and the **Prometheus 3.17.0** Oracle) across full-stack capabilities, bare-metal TSDB and collector benchmarks, objective trade-offs, red-team security hardening, permanent storage upgrade compatibility, and end-to-end engineering verification.

- **9-Page Vector Chart PDF Baseline Report (v0.7.0 `ninedb-bench`)**: [ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 Bare-Metal Benchmark Report (PDF)](../zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)
- **Zerolang Native Kernel Report**: [Zerolang SIMD Kernel Optimization & Performance Report (PDF)](../zerolang-optimization-report-en.pdf)
- **Related Manuals**: [ZeroAgent 0.8.0 Collector Guide](zeroagent.md) · [Storage Upgrade Compatibility](upgrade.md) · [Permanent Engineering Mandates (`AGENTS.md`)](../../AGENTS.md)

---

## 1. Full-Stack Architecture & Capability Matrix (`ZeroMetrics + ZeroAgent 0.8.0` vs `VictoriaMetrics + vmagent v1.159.0`)

### 1.1 TSDB Engine Comparison (`ZeroMetrics 0.8.0` vs `VictoriaMetrics v1.159.0`)

| Capability | ZeroMetrics 0.8.0 | VictoriaMetrics v1.159.0 |
| --- | --- | --- |
| **Language & Runtime** | Pure **Rust** (zero Go / zero CGO) + **61×2** statically verified Zerolang native SIMD leaf kernels; zero GC pauses | Go (garbage-collected runtime) |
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

### 1.2 Edge Collector Comparison (`ZeroAgent 0.8.0` vs `vmagent v1.159.0`)

| Capability | ZeroAgent 0.8.0 | `vmagent` v1.159.0 |
| --- | --- | --- |
| **Binary & Runtime** | Single **11.52 MiB** (stripped) pure-Rust binary depending solely on `zm-core` (zero GC, zero TSDB/PromQL deps) | **20.93 MiB** (stripped) Go binary (garbage-collected) |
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

### 2.1 Three-Scale Headline Comparison (ZeroMetrics 0.8.0 vs VictoriaMetrics v1.159.0)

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

---

## 3. Bare-Metal Collector Benchmark (`ZeroAgent 0.8.0` vs `vmagent-prod v1.159.0`)

Executed on the identical **OrbStack Linux `aarch64`** host (`main` @ `a95e0e1`), pinning both agents to **4 worker threads** (`GOMAXPROCS=4` / `TOKIO_WORKER_THREADS=4`), `queues=8`, and `max_block_samples=10000`, with the Go HTTP sink and load generator isolated on the remaining 13 cores. Peak RSS is read from `/proc/<pid>/status` (`VmHWM`) and CPU time from `/proc/<pid>/stat`.

| Benchmark / Metric | `vmagent-prod v1.159.0` (RW v1 Snappy) | `ZeroAgent 0.8.0` (RW v1 Snappy) | `ZeroAgent 0.8.0` (RW v2 Zstd) | Key Takeaway |
| --- | ---: | ---: | ---: | --- |
| **Stripped Binary Size** | 20.93 MiB (21.95 MB) | **11.52 MiB** | **11.52 MiB** | **-45%** smaller binary |
| **Bench 1 · Pull Scrape (100 targets × 500 series = 50k @ 1s, 15s)** | | | | |
| Sustained Throughput | 50,686 s/s | **50,712 s/s** | **50,493 s/s** | Full target rate sustained, 0 lost |
| Peak RSS (`VmHWM`) | 86.68 MiB | **46.35 MiB (-47%)** | **52.96 MiB (-39%)** | **39%–47%** lower RSS |
| Startup `WaitReady` | 44.3 ms | **13.6 ms (3.26× faster)** | **26.7 ms (1.66× faster)** | Faster cold startup |
| Outbound Wire Bytes / Sample | 17.27 B/s | **5.77 B/s (3.0× less)** | **0.87 B/s (19.7× less)** | RW v2 symbols + Zstd cuts WAN traffic **19.7×** |
| 15s Window CPU Time | **1.10s** (1.58s total) | 2.23s | 2.28s | `vmagent` leads ~**2×** on scrape CPU |
| **Bench 2 · Push Relay (16c × 2k/req RW v1, 10s + drain)** | | | | |
| Drained Throughput | **10.04M s/s** (111.72M tot, 0 lost) | 5.81M s/s (65.91M tot, 0 lost) | 5.69M s/s (63.68M tot, 0 lost) | `vmagent` leads **1.7×** on 4-thread RW v1 push (0 lost across all) |
| Peak RSS (`VmHWM`) | 123.93 MiB | **33.25 MiB (3.7× less)** | **28.00 MiB (4.4× less)** | ZeroAgent uses only **22.6%** of `vmagent` RSS |
| Outbound Wire Bytes / Sample | 19.36 B/s | 19.43 B/s | **7.05 B/s (2.75× less)** | **2.75×** smaller outbound wire footprint |
| Total CPU Time | **27.58s** | 34.25s | 35.74s | Lower CPU in `vmagent` push relay |
| **Bench 3 · 4s Downstream Outage Disk Spool & Recovery (200k/s)** | | | | |
| Samples Delivered / Lost | 1.398M / **0 lost** | **1.398M / 0 lost** | **1.398M / 0 lost** | Zero-loss durability across all three |
| Peak RSS During Outage (`VmHWM`) | 89.53 MiB | **21.61 MiB (4.1× less)** | **19.77 MiB (4.5× less)** | **4.1×–4.5×** lower outage memory |
| Peak Disk Spool Size | 17.30 MiB | **16.28 MiB** | **5.85 MiB (3.0× less)** | **3.0×** smaller Zstd `ZMSPOOL1` footprint |
| Recovery Drain Time (incl. 1.00s post-restart push) | 3.13s (2.13s net post-push) | **1.000s (`<1 ms` net drain, 3.1× faster total)** | **1.000s (`<1 ms` net drain, 3.1× faster total)** | Instantaneous backlog drain upon recovery |
| Total CPU Time | **1.05s** | 1.53s | 1.59s | Slightly lower CPU in `vmagent` |

> **Engineering Impact (`a95e0e1`)**: Eliminating `O(N²)` batch-size re-scans, single-target deep cloning, and sender mutex contention boosted `ZeroAgent` push throughput by **+117×** (`49.6k → 5.81M s/s`), cut pull-scrape CPU by **7.3×**, and accelerated outage recovery drain by **10.6×** (reducing net post-push drain to `<1 ms`).

---

## 4. Objective Boundaries (Where VictoriaMetrics / `vmagent` Still Leads)

We document every verified advantage of VictoriaMetrics and `vmagent` transparently:

### 4.1 TSDB Engine (Where VictoriaMetrics v1.159.0 Leads)

- **Medium-Scale Disk Footprint & Low/Medium-Scale Query RSS**: VictoriaMetrics achieves a smaller static disk footprint on `medium` (`1.725` vs `1.9204 B/sample`), lower peak RSS across all three states on `medium`, and lower query peak RSS on `highcard-500k` (at million-series `highcard-1.14m` scale, ZeroMetrics leads across query latency, ingest throughput, disk footprint, and query peak RSS).
- **Selected Operational Metrics & Individual Short Queries**: VM is slightly faster on `highcard-500k` Flush+Compact (`1.70s` vs `1.77s`) and `highcard-1.14m` cold-restart WaitReady P50 (`103.8 ms` vs `133.2 ms`), and wins 5 Cold, 12 NoCache-Warm (11 of which are sub-0.1 ms ultra-short queries), and 10 Cached-Warm queries out of 252 total.
- **MetricsQL Convenience & Ecosystem Maturity**: MetricsQL offers extensive non-standard convenience functions alongside a long-established third-party operational ecosystem.

### 4.2 Collector (Where `vmagent v1.159.0` Leads)

- **Pull-Scrape CPU & 4-Thread RW v1 Push Peak Throughput**: `vmagent` uses ~**2×** less CPU on Bench 1 pull scraping (`1.10s` vs `2.23–2.28s`), sustains **1.7×** higher 4-thread RW v1 push relay throughput on Bench 2 (`10.04M` vs `5.81M s/s`, `27.58s` vs `34.25s` CPU), and uses slightly less CPU on Bench 3 (`1.05s` vs `1.53–1.59s`).
- **Cloud-Specific SD Breadth**: `vmagent` bundles a wider catalog of vendor-specific cloud SD integrations (EC2, GCE, Azure, DigitalOcean, Nomad, etc.), whereas `ZeroAgent 0.8.0` focuses on the 6 universal/cloud-native SDs (Static, File, HTTP, DNS, Kubernetes, Consul).

---

## 5. Security Hardening, Storage Upgrade Compatibility & Engineering Verification (`v0.8.0`)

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

### 5.3 Full OrbStack Linux Verification Matrix (`main` @ `a95e0e1`, `--locked`)

| Gate / Suite | Scope | Verified Result |
| --- | --- | --- |
| **Lint & Cross-Arch Build** | `make lint` (`fmt`, `clippy --all-targets --features bench,fault-injection,profile-kernels -D warnings`, `gofmt`, `vet.py`) + `x86_64-unknown-linux-gnu` check | **ALL PASS (0 warnings)** |
| **Rust / Go / Python Unit Tests** | `make unit` (`zm-agent` **68/68**, `zm-storage` 190, `zm-http` 22, `zm-cluster` 86, `zm-core` 87, `zm-promql` 36, root 3) + Go `bench` 3/3 + Python 27/27 | **492 Rust + 3 Go + 27 Python PASS** |
| **Pure-Rust No-Kernel Fallback** | `--no-default-features` clippy + workspace `--lib` tests | **490 PASS, 0 failed** |
| **Seeded Property & Fuzz Stress** | `ZM_PROP_SEED=1..3 ZM_PROP_CASES=256` across `zm-core`, `zm-storage`, `zm-promql`, `zm-cluster` (incl. `MINI`/`MIN2` & `ZMEX0001` untrusted fuzzing) | **1,191 crate-test runs (397×3) ALL PASS** |
| **PromQL 3.17.0 Compat Matrix** | `make compat`: `promqltest` corpus + upstream compliance + live Prometheus 3.17.0 differential | **`2,977/2,977` + `660/660` (0 skipped) + `681/681` (0 failures)** |
| **Crash Faults & API Suites** | `make faults` (`crash.py`) + `make api` (`e2e`, `columns`, `batch` 173,408 samples & 567 PromQL cases, `otlp`) | **13/13 crash stages PASS · 4/4 API suites PASS** |
| **Object, Tenancy & Cluster** | `make object-check` (8/8) + `make tenancy-check` (7/7) + `make cluster-check` (18/18 suites / 28/28 cases incl. `windows` 571 distributed queries) | **ALL PASS** |
| **Kubernetes Operator & Helm** | `deploy/operator` `gofmt` + `go vet` + `go test -count=1 -v -race ./...` + `go build`; `helm lint` (`zerometrics` + `zeroagent`) | **36 top-level tests (86 incl. subtests) `-race` PASS · Helm 0 errors** |
| **Live `ZeroAgent → ZeroMetrics` E2E** | Default RW v2 + Zstd + Exemplars delivery + `3.66s` downstream kill & `ZMSPOOL1` auto-recovery | **0 lost · `0.31s` auto-drain · SHA-256 CSP verified** |
