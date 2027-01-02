---
description: Full bare-metal benchmarks of ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 vs VictoriaMetrics v1.159.0 + vmagent v1.159.0 — TSDB 15.46× Cold / 21.16× Warm / 53.6× Cached & 160/160 0-ULP parity, plus ZeroAgent 11.52 MiB / 19.7× less wire / 1.9×–4.5× lower RSS / 0-loss instant drain.
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from '../.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 Baseline Report · 9-Page Vector Charts',
    title: 'ZeroMetrics vs VictoriaMetrics v1.159.0 Bare-Metal ninedb-bench Baseline Report',
    desc: 'Full three-scale breakdown (medium 68q / highcard-500k 92q / highcard-1.14m 92q), 252-query cold and warm details, native io_uring telemetry, and Prometheus 3.17.0 0-ULP verification (v0.8.0 advances this baseline by a further 15.9%–48.7%).',
    url: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf'),
    zhUrl: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf'),
    open: false,
  },
  {
    featured: false,
    tag: 'SIMD Kernel Evaluation · 8 Pages',
    title: 'Zerolang SIMD Native Kernel Optimization & Performance Report',
    desc: 'Three-build comparison, microbenchmark speedups, and zero-specialization fallback checks across all 122 statically verified Zerolang leaf kernels (61 per architecture on ARM64 and x86_64).',
    url: withBase('/reports/zerolang-optimization-report-en.pdf'),
    zhUrl: withBase('/reports/zerolang-optimization-report.pdf'),
    open: false,
  },
])
</script>

# ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 vs VictoriaMetrics + vmagent

This page reports two complete same-host bare-metal back-to-back benchmark suites: the **TSDB engine** (**ZeroMetrics 0.8.0** `490faf7` vs **VictoriaMetrics v1.159.0** on unmodified 3-scale `ninedb-bench`, 252 queries) and the **edge collector** (**ZeroAgent 0.8.0** `a95e0e1` vs **vmagent-prod v1.159.0** across 4-thread Pull, Push, and 4s Outage workloads).

- **TSDB query & RSS leap (v0.8.0 `490faf7`)**: On `highcard-1.14m`, Cold total drops to **`428.0 ms`** (-15.9% vs v0.7, **15.46× faster** vs VM), Uncached-Warm drops to **`231.5 ms`** (-20.0%, **21.16× faster** vs VM), Cached-Warm stays **`66.6 ms`** (**53.6× faster** vs VM), `Q86` drops to **`42.1 ms`** (-48.7%), and Uncached-Warm peak RSS falls by `117.4 MiB` to **`1,028.8 MiB`** (**-30.7%** vs VM). On `medium`, Cold drops to **`280.6 ms`** (-16.3%, **3.02×** vs VM), Cold P99 drops to **`26.2 ms`** (-45.0%), and Uncached-Warm hits **`53.4 ms`** (**9.14×** vs VM).
- **TSDB high-cardinality disk & 0-ULP Oracle parity**: High-cardinality on-disk storage shrinks by **43.4%** at 500k (`2.106 B/s`) and **40.4%** at 1.14M (`3.91 B/s`) vs VM. Verified point-by-point against live Prometheus 3.17.0, ZeroMetrics reaches **160/160 semantic parity (0 real diffs)** vs VictoriaMetrics' **54 real diffs**.
- **ZeroAgent 0.8.0 vs `vmagent-prod v1.159.0` (`a95e0e1`, 4 threads)**: Standalone binary is **`11.52 MiB`** vs `20.93 MiB` (**-45%**); peak RSS is **1.9×–4.5× lower** across all three benches (`19.77–52.96 MiB` vs `86.68–123.93 MiB`); RW v2 + Zstd slashes Pull wire bandwidth by **19.7×** (`0.87` vs `17.27 B/s`), Push egress by **2.75×** (`7.05` vs `19.36 B/s`), and outage disk spool by **3.0×** (`5.85` vs `17.30 MiB`); across a 4s outage @ 200k/s ZeroAgent delivers **1.398M / 0 lost** with **`1.000s` total drain (`<1ms` net)**—**3.1× faster** total recovery than `vmagent`'s `3.13s` (`2.13s` net).
- **Transparent trade-offs**: VictoriaMetrics leads on `medium` static storage and medium/500k query RSS, while `vmagent` leads on process CPU time in Bench 1 & Bench 3 and peak synthetic Push ceiling in Bench 2. Every lead is documented in [TSDB Honest Boundaries](#vm-leads) and [Collector Honest Boundaries](#vmagent-leads).

<div class="report-cards" id="reports">
  <div v-for="report in reports" :key="report.url" class="report-card" :class="{ featured: report.featured }">
    <span class="report-card-tag">{{ report.tag }}</span>
    <h3>{{ report.title }}</h3>
    <p>{{ report.desc }}</p>
    <div class="report-card-actions">
      <a class="report-btn primary" :href="report.url" target="_blank" rel="noopener">Open English PDF</a>
      <a class="report-btn secondary" :href="report.url" download>Download PDF</a>
      <a class="report-btn secondary" :href="report.zhUrl" target="_blank" rel="noopener">Chinese PDF</a>
    </div>
  </div>
</div>

::: info Fairness & Zero-Specialization Statement
1. **Strictly general-purpose**: TSDB runs unmodified upstream `ninedb-bench` (68/92 standard queries + live Prometheus 3.17.0 Oracle). ZeroMetrics 0.8.0 (`490faf7`) generalizes 4 storage/query heuristics into physics-driven adaptive policies (core-aware `io_uring` prefetch waves, L0 age compaction, 64-point 512 B byte-budgeted `MIN2` pages, and coarse-tiered clustering).
2. **Same-host isolation**: OrbStack Linux (`ubuntu` ARM64, 17 vCPU / 31.36 GiB RAM, native Linux filesystem). Only one database runs at a time, with full process restart plus `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold query category.
3. **Fair collector comparison**: ZeroAgent 0.8.0 (`a95e0e1`) and `vmagent-prod v1.159.0` both run pinned to 4 threads on identical Pull, Push, and 4s Outage workloads, reporting complete readings for both RW v1 Snappy and RW v2 Zstd modes.
:::

## Interactive Dual-Suite Comparison (TSDB + ZeroAgent) {#interactive}

Toggle between **TSDB (ZeroMetrics 0.8.0 vs VictoriaMetrics)** and **Collector (ZeroAgent 0.8.0 vs vmagent)** below to explore all scales and workloads.

<QueryBench :embedded="true" />

---

## 1. ZeroAgent 0.8.0 vs `vmagent-prod v1.159.0` Collector Benchmarks {#zeroagent-bench}

Measured back-to-back with 4 threads (`a95e0e1`) comparing **ZeroAgent 0.8.0** in both **RW v1 Snappy** and **RW v2 Zstd** encoding modes against **vmagent-prod v1.159.0**.

### 1.1 Binary Footprint & Three-Benchmark Scorecard

| Benchmark / Metric | ZeroAgent 0.8 (`RW v1 Snappy`) | ZeroAgent 0.8 (`RW v2 Zstd`) | `vmagent-prod v1.159.0` | Verdict |
| --- | ---: | ---: | ---: | --- |
| **Standalone Binary Size** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | **ZeroAgent 45% smaller** |
| **Bench 1 (50k/s Pull) Throughput** | **50,712 s/s** | 50,493 s/s | 50,686 s/s | Parity at 50k/s target |
| **Bench 1 (50k/s Pull) Peak RSS** | **46.35 MiB** | **52.96 MiB** | 86.68 MiB | **ZeroAgent -39% to -47% (up to 1.87×)** |
| **Bench 1 (50k/s Pull) WaitReady** | **13.6 ms** | **26.7 ms** | 44.3 ms | **ZeroAgent 1.7×–3.3× faster** |
| **Bench 1 (50k/s Pull) Wire Bandwidth** | **5.77 B/s** | **0.87 B/s** | 17.27 B/s | **RW v2 Zstd 19.7× less** (RW v1 3.0× less) |
| **Bench 1 (50k/s Pull) Process CPU** | 2.23 s | 2.28 s | **1.10 s** | `vmagent` 2.0× lower CPU |
| **Bench 2 (Push 16c×2k) Throughput** | 5.81M s/s | 5.69M s/s | **10.04M s/s** | `vmagent` 1.73× higher synthetic push peak |
| **Bench 2 (Push 16c×2k) Peak RSS** | **33.25 MiB** | **28.00 MiB** | 123.93 MiB | **ZeroAgent 3.7×–4.4× lower** |
| **Bench 2 (Push 16c×2k) Wire Bandwidth** | 19.43 B/s | **7.05 B/s** | 19.36 B/s | **RW v2 Zstd 2.75× less** |
| **Bench 3 (4s Outage @ 200k/s) Delivery** | **1.398M / 0 lost** | **1.398M / 0 lost** | 1.398M / 0 lost | Zero data loss across all runs |
| **Bench 3 (4s Outage) Peak RSS** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **ZeroAgent 4.1×–4.5× lower** |
| **Bench 3 (4s Outage) Disk Spool** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **RW v2 Zstd 3.0× smaller** |
| **Bench 3 (4s Outage) Recovery Drain** | **1.000s (`<1ms` net)** | **1.000s (`<1ms` net)** | 3.13s (`2.13s` net) | **3.1× faster total · near-instant net drain** |
| **Bench 3 (4s Outage) Process CPU** | 1.53 s | 1.59 s | **1.05 s** | `vmagent` 1.5× lower CPU |

### 1.2 Honest Boundaries: Where `vmagent` vs ZeroAgent Lead {#vmagent-leads}

::: warning Balanced Collector Trade-Offs
- **Where `vmagent-prod v1.159.0` leads**:
  1. **Lower process CPU seconds**: Uses less cumulative CPU on Bench 1 (50k/s Pull: `1.10s` vs ZeroAgent `2.23–2.28s`) and Bench 3 (4s Outage: `1.05s` vs ZeroAgent `1.53–1.59s`).
  2. **Higher synthetic Push saturation ceiling**: In Bench 2 (16 concurrent clients × 2,000 samples/batch), `vmagent` peaks at `10.04M samples/s` vs ZeroAgent's `5.81M` (RW v1 Snappy) / `5.69M samples/s` (RW v2 Zstd).
- **Where `ZeroAgent 0.8.0` dominates**:
  1. **Massive WAN bandwidth & spool savings**: Native RW v2 `symbols` deduplication + Zstd cuts Pull wire bytes by **19.7×** (`0.87` vs `17.27 B/s`), Push egress by **2.75×**, and outage `ZMSPOOL1` disk footprint by **3.0×**.
  2. **1.9×–4.5× lower RSS with zero GC pauses**: Stays within `19.77–52.96 MiB` RSS across every workload (vs `vmagent`'s `86.68–123.93 MiB`), ideal for high-density DaemonSets and memory-constrained edge gateways.
  3. **Near-instant zero-loss outage recovery**: Drains `1.398M` buffered samples with `0` lost in `1.000s` total / `<1 ms` net (**3.1× faster** total than `vmagent`'s `3.13s` / `2.13s` net).
  4. **Compact standalone binary**: `11.52 MiB` (-45% vs `vmagent`), cold readiness in `13.6–26.7 ms`.
:::

---

## 2. ZeroMetrics 0.8.0 TSDB vs VictoriaMetrics v1.159.0 Full Scorecard {#scorecard}

Consolidating **ZeroMetrics 0.8.0 (`490faf7`)** verified results against **VictoriaMetrics v1.159.0** on unmodified `ninedb-bench` (**bold** indicates the leader between ZM and VM):

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Cold Total (ms, v0.8.0)** | **280.6** (-16.3% vs v0.7) vs 847.4 (**3.02×**) | **389.3** vs 3,183.3 (**8.18×**) | **428.0** (-15.9% vs v0.7) vs 6,617.7 (**15.46×**) |
| **Cold P99 (ms, v0.8.0)** | **26.2** (-45.0% vs v0.7) vs 54.0 (**2.06×**) | **92.7** vs 507.1 (**5.47×**) | **Q86 42.1 ms** (-48.7% vs v0.7) vs VM P99 1,334.4 |
| **NoCache-Warm Total (ms, v0.8.0)** | **53.4** vs 487.9 (**9.14×**) | **149.7** vs 1,981.7 (**13.24×**) | **231.5** (-20.0% vs v0.7) vs 4,898.9 (**21.16×**) |
| **Cached-Warm Total (ms)** | **23.8** vs 198.9 (**8.35×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **On-Disk Storage (B/sample)** | 1.921 vs **1.725** | **2.106** vs 3.720 (**-43.4%**) | **3.91** vs 6.556 (**-40.4%**) |
| **Uncached-Warm Peak RSS (MiB, v0.8.0)** | 681.1 vs **261.4** | 989.5 vs **783.3** | **1,028.8** (-117.4 vs v0.7) vs 1,484.0 (**-30.7%**) |
| **Ingest Peak RSS (MiB)** | 911.4 vs **818.3** | **1,159.8** vs 1,352.3 | **1,366.4** vs 1,847.3 (**-26.0%**) |
| **Cold `syscr` Read Syscalls** | **54** vs 2,232 (**-97.6%**) | **134** vs 3,340 (**-96.0%**) | **131** vs 3,007 (**-95.6%**) |
| **On-Disk File Count** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 real diffs) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 diffs) | Prometheus skipped |
| **Prometheus 3.17.0 Reference** | Ingest `2.46M/s` · Disk `13.41 B/s` · Cold `3,426.8 ms` | Ingest `2.35M/s` · Disk `17.12 B/s` · Cold `6,086.3 ms` | — |

## 3. Three-Release Evolution (`v0.6.0 → v0.7.0 → v0.8.0`) {#evolution}

On the same unmodified 3-scale `ninedb-bench` suite, ZeroMetrics advances consistently from 0.6.0 through 0.7.0 to 0.8.0 (`490faf7`):

| Scale | Metric | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | **ZeroMetrics 0.8.0 (`490faf7`)** | Improvement vs 0.6 / 0.7 |
| --- | --- | ---: | ---: | ---: | --- |
| `medium` | Cold Total (ms) | 1,069.9 | 335.4 | **280.6** | **3.81× vs 0.6 · -16.3% vs 0.7** |
| | Cold P99 (ms) | — | 47.5 | **26.2** | **-45.0% vs 0.7** |
| | NoCache-Warm (ms) | 588.9 | 56.1 | **53.4** | **11.03× vs 0.6 · -4.8% vs 0.7** |
| | NoCache-Warm RSS (MiB) | — | 718.1 | **681.1** | **-37.0 MiB vs 0.7** |
| `highcard-500k` | Cold / NoCache-Warm (ms) | 3,553.6 / 2,862.5 | 389.3 / 149.7 | **389.3 / 149.7** | **9.13× / 19.12× vs 0.6** |
| | On-Disk Storage (B/sample) | 8.60 | 2.106 | **2.106** | **-75.5% vs 0.6 · -43.4% vs VM** |
| `highcard-1.14m` | Cold Total (ms) | 7,144.7 | 508.9 | **428.0** | **16.69× vs 0.6 · -15.9% vs 0.7** |
| | NoCache-Warm (ms) | 6,653.3 | 289.5 | **231.5** | **28.74× vs 0.6 · -20.0% vs 0.7** |
| | `Q86` Tail Query (ms) | — | 82.1 | **42.1** | **-48.7% vs 0.7** |
| | NoCache-Warm Peak RSS (MiB) | — | 1,146.2 | **1,028.8** | **-117.4 MiB vs 0.7 · -30.7% vs VM** |
| | On-Disk Storage (B/sample) | 10.59 | 3.901 | **3.91** | **-63.1% vs 0.6 · -40.4% vs VM** |

Key v0.8.0 storage & query drivers (see [v0.8.0 Architecture & Verification](./docs/vs-victoriametrics.md)):
- **Adaptive 64-pt byte-budgeted `MIN2` pages**: Replaces fixed 16-pt `MINI` caps while preserving permanent 0-ULP dual-read compatibility with v0.7.0 segments.
- **Core-aware `io_uring` prefetch waves & L0 age compaction**: Removes concurrency cliffs and cuts high-cardinality ephemeral tail latency (`Q86` `-48.7%`) alongside a `117.4 MiB` RSS drop at 1.14M series.
- **Coarse-tiered series clustering**: Improves locality across arbitrary high-cardinality scans with strictly zero query specialization.

## 4. Per-Category Sweep & Representative Spotlights {#per-category}

ZeroMetrics sweeps all **13/13** categories on `medium` and all **17/17** categories on `highcard-500k` and `highcard-1.14m` across Cold, NoCache-Warm, and Cached-Warm latency (showing detailed baseline spotlights plus v0.8.0 `Q86` measurement):

### Representative Spotlight Queries (`highcard-1.14m`) {#spotlight}

| ID | Category | PromQL / API Expression | ZM Cold | VM Cold | Cold Ratio | ZM Unc-W | VM Unc-W | Unc-W Ratio |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Q18` | `mid_card_rollup` | `sum by (region) (rate(http_request_errors_total[5m]))` | 0.76 ms | 3.40 ms | **4.46×** | 0.31 ms | 1.47 ms | **4.74×** |
| `Q31` | `histogram_quantile` | `histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))` | 8.94 ms | 26.05 ms | **2.91×** | 0.97 ms | 8.23 ms | **8.50×** |
| `Q47` | `subquery_sparse` | `max_over_time(sum by (service) (rate(http_requests_total[5m]))[30m:1m])` | 4.30 ms | 10.71 ms | **2.49×** | 0.56 ms | 3.67 ms | **6.55×** |
| `Q58` | `binary_joins` | `sum by (team, node) (rate(http_requests_total{status="500"}[5m]) * on(pod, service) group_left(team, node) kube_pod_info)` | 1.57 ms | 8.93 ms | **5.69×** | 1.54 ms | 3.58 ms | **2.33×** |
| `Q64` | `window_stats` | `avg by (region) (stddev_over_time(node_memory_bytes[1h]))` | 2.03 ms | 4.57 ms | **2.25×** | 1.49 ms | **0.70 ms** | 0.47× |
| `Q71` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{pod_id=~".*deadbeef.*"}[5m]))` | 1.30 ms | 32.16 ms | **24.70×** | 0.15 ms | 0.24 ms | **1.63×** |
| `Q75` | `uhc_wide_aggr` | `sum by (region) (rate(edge_requests_total[5m]))` | 58.89 ms | 704.52 ms | **11.96×** | 9.03 ms | 300.47 ms | **33.27×** |
| `Q83` | `uhc_ephemeral` | `max by (namespace) (ephemeral_job_duration_seconds)` | 41.91 ms | 810.61 ms | **19.34×** | 41.97 ms | 806.65 ms | **19.22×** |
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))` (**v0.8.0**) | **42.10 ms** | 753.37 ms | **17.89×** | — | 813.67 ms | v0.8 -48.7% |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |

::: details Expand `highcard-1.14m` Full 17-Category Breakdown (17/17 Sweep, 92 Queries; v0.7 Baseline + v0.8 Totals -15.9% to -20.0%)

| Category | Queries | ZM Cold (ms) | VM Cold (ms) | Cold Speedup | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.84 | 17.68 | **3.65×** | 0.63 | 0.87 | **1.37×** |
| `low_card_aggr` | 6 | 3.19 | 11.41 | **3.58×** | 0.57 | 2.25 | **3.95×** |
| `mid_card_rollup` | 6 | 8.10 | 42.66 | **5.27×** | 2.68 | 15.84 | **5.90×** |
| `high_card_selective` | 6 | 4.33 | 23.23 | **5.36×** | 0.62 | 1.04 | **1.68×** |
| `high_card_fanout` | 6 | 13.38 | 91.22 | **6.82×** | 6.56 | 52.93 | **8.07×** |
| `histogram_quantile` | 6 | 16.47 | 70.53 | **4.28×** | 5.81 | 34.21 | **5.89×** |
| `high_churn` | 5 | 5.34 | 41.14 | **7.70×** | 1.65 | 8.47 | **5.13×** |
| `binary_joins` | 7 | 20.27 | 98.87 | **4.88×** | 7.59 | 37.83 | **4.99×** |
| `subquery_sparse` | 5 | 6.49 | 47.45 | **7.32×** | 1.45 | 9.02 | **6.20×** |
| `metadata` | 5 | 1.77 | 6.95 | **3.93×** | 0.76 | 1.45 | **1.91×** |
| `nested_aggr` | 2 | 4.76 | 21.13 | **4.44×** | 1.43 | 7.82 | **5.46×** |
| `window_stats` | 5 | 8.66 | 27.30 | **3.15×** | 2.25 | 5.99 | **2.67×** |
| `set_transform` | 3 | 6.66 | 36.61 | **5.50×** | 1.73 | 9.47 | **5.47×** |
| `uhc_regex_neg` | 6 | 32.92 | 218.91 | **6.65×** | 4.46 | 22.91 | **5.14×** |
| `uhc_wide_aggr` | 6 | 126.61 | 1,420.80 | **11.22×** | 69.08 | 1,015.09 | **14.69×** |
| `uhc_ephemeral` | 6 | 242.39 | 4,296.30 | **17.72×** | 180.11 | 3,574.43 | **19.85×** |
| `uhc_metadata` | 6 | 2.78 | 145.53 | **52.43×** | 2.07 | 99.29 | **48.01×** |

:::

## 5. Honest Boundaries: Where VictoriaMetrics Leads {#vm-leads}

::: warning Areas Where VictoriaMetrics v1.159.0 Leads in TSDB Benchmarks
1. **Smaller `medium` static storage**: VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)` (VM is `10.2%` smaller). At 500k and 1.14M high cardinality, ZM pulls ahead by **-43.4%** and **-40.4%**.
2. **Lower query peak RSS at medium & 500k cardinality**:
   - `medium`: Uncached-Warm RSS VM `261.4` vs ZM v0.8 `681.1 MiB`; Ingest RSS VM `818.3` vs ZM `911.4 MiB`.
   - `highcard-500k`: Uncached-Warm RSS VM `783.3` vs ZM `989.5 MiB` (while ZM uses less Ingest RSS: `1,159.8` vs `1,352.3 MiB`).
   - **Crossover**: At `highcard-1.14m`, ZM v0.8 Uncached-Warm peak RSS drops to **`1,028.8 MiB`** (**-30.7%** vs VM `1,484.0 MiB`), beating VM across Ingest, Cold, and Warm RSS alike.
3. **Slightly faster `highcard-500k` Flush + Compact**: VM `1.70 s` vs ZM `1.77 s` (ZM is faster on `medium` and `1.14m`).
4. **Slightly faster `highcard-1.14m` cold-restart `WaitReady` P50**: VM `103.8 ms` vs ZM `133.2 ms` (ZM is faster on `medium` and `500k`).
5. **Small subset of individual queries (Cold 5/252, Unc-W 12/252)**: Primarily sub-millisecond (`0.03–0.10 ms`) lookups plus `1.14m` `Q64` (Unc-W `0.70` vs `1.49 ms`).
:::

## 6. Prometheus 3.17.0 Oracle 0-ULP Correctness {#oracle}

`ninedb-bench` runs live **Prometheus 3.17.0** as the golden Oracle on `medium` (68q) and `highcard-500k` (92q), verifying every series, timestamp, and floating-point value:

| Scale (Queries) | Engine | Exact Match | Non-Deterministic Tie / `limit` Order | Semantic Parity | **Real Numerical / Semantic Diffs** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium` (68q) | **ZeroMetrics 0.8.0** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k` (92q) | **ZeroMetrics 0.8.0** | **88 / 92** | 4 (`Q86` topk tie, `Q87–89` `limit=1000`) | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **Combined (160q)** | **ZeroMetrics 0.8.0** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics' 54 real discrepancies consist of **24 value mismatches**, **16 timestamp grid alignment diffs**, **10 sample count mismatches**, **3 missing series**, and **1 semantic divergence**. ZeroMetrics maintains **0 real diffs**, backed by `2,977/2,977` official PromQL corpus replay, `660/660` upstream compliance, and `681/681` live differential checks.

## 7. Native Linux `io_uring` & Zerolang SIMD Kernels {#io-uring}

Both ZeroMetrics 0.8.0 and ZeroAgent 0.8.0 enable pure-`libc` native Linux `io_uring` by default (`fallbacks = 0`), reducing cold-query `syscr` read syscalls by **95.6%–97.6%** vs VictoriaMetrics while keeping the on-disk footprint at a clean **11 files** (vs VM's `104–114` files). Both ARM64 and x86_64 also ship **61 statically verified** [zerolang](https://github.com/vercel-labs/zerolang) native leaf kernels (122 total), togglable via `--no-zerolang` for pure-Rust baseline comparison.

## Inline PDF Report Preview {#preview}

<div v-for="report in reports" :key="report.url + '-preview'" style="margin-bottom: 18px;">
  <p><strong>{{ report.title }}</strong> ({{ report.tag }}) · <a :href="report.url" target="_blank" rel="noopener">Open in new tab</a> · <a :href="report.url" download>Download PDF</a> · <a :href="report.zhUrl" target="_blank" rel="noopener">Chinese PDF</a></p>
  <details class="details custom-block" @toggle="report.open = $event.target.open">
    <summary>Expand inline preview</summary>
    <iframe v-if="report.open" :title="report.title" :src="report.url" loading="lazy" style="display:block;width:100%;height:min(74vh,780px);border:0;margin-top:10px;border-radius:6px"></iframe>
  </details>
</div>

## Reproducible Environment & Commands {#reproduce}

- **Hardware & OS**: OrbStack Linux (`ubuntu`, aarch64, 17 vCPU, 31.36 GiB RAM, native Linux filesystem).
- **Software versions**: ZeroMetrics `0.8.0` (`490faf7`), ZeroAgent `0.8.0` (`a95e0e1`), VictoriaMetrics & `vmagent-prod` `v1.159.0`, Prometheus `3.17.0`.

```bash
# 1. Build all v0.8.0 binaries including zeroagent (inside OrbStack Linux)
make tools
make build-all

# 2. Static checks, dual-arch kernels, unit/property/golden-upgrade tests, crash recovery, and PromQL parity
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat
```
