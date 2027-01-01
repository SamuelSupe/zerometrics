---
description: Full unmodified bare-metal ninedb-bench comparison of ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 across three scales, 252 queries, real drop_caches cold runs, native Linux io_uring telemetry, and 0-ULP Prometheus 3.17.0 Oracle parity.
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from '../.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 Full Comparison Report · 9-Page Vector Charts',
    title: 'ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 Bare-Metal ninedb-bench Report',
    desc: 'Three scales (medium 68q / highcard-500k 92q / highcard-1.14m 92q), 252-query cold and warm breakdowns, native io_uring telemetry, Prometheus 3.17.0 0-ULP Oracle verification, and v0.6.0 evolution.',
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

# ZeroMetrics 0.7.0 vs VictoriaMetrics: Performance & Correctness

On the unmodified bare-metal `ninedb-bench` suite (`medium` 78.6k series / `highcard-500k` 541k series / `highcard-1.14m` 1.14M series, **252 queries total**), **ZeroMetrics 0.7.0** (`c5ef068`) and **VictoriaMetrics v1.159.0** ran back-to-back on the same OrbStack Linux ARM64 host with real kernel page-cache flushes (`sync && echo 3 > /proc/sys/vm/drop_caches`) before every cold query category.

- **Broad query speed advantage**: Cold total latency is **2.53×–13.00×** faster, uncached warm is **8.70×–16.92×** faster, and cached warm is **8.35×–53.60×** faster; across all 252 cold queries ZeroMetrics scores **245W / 5L / 2T** (247 / 5 strict).
- **Ingest throughput & high-cardinality storage**: Ingest throughput is **1.84×–2.27×** higher (`7.46M–11.72M samples/s`), while high-cardinality disk usage shrinks by **43.4%** at 500k series and **40.5%** at 1.14M series.
- **0-ULP Prometheus 3.17.0 Oracle correctness**: Verified point-by-point across 160 queries against live Prometheus 3.17.0, ZeroMetrics reaches **156/160 exact and 160/160 semantic parity (0 real diffs)** vs. VictoriaMetrics' `101/160` exact and `106/160` semantic (**54 real numerical or alignment diffs**).
- **Transparent trade-offs**: VictoriaMetrics leads on `medium` static disk size (`1.725` vs `1.921 B/sample`), `medium`/`500k` query peak RSS, `500k` Flush+Compact (`1.70s` vs `1.77s`), and `1.14m` cold-restart P50 (`103.8 ms` vs `133.2 ms`). Every item is detailed in [Honest Boundaries: Where VictoriaMetrics Leads](#vm-leads).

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

::: info Fairness & Anti-Cheating Statement
1. **Unmodified benchmark**: Uses upstream `ninedb-bench` `schema.go`, `generator.go`, `proto.go`, all 68/92 standard queries, and the Prometheus Oracle comparator verbatim—zero query specialization, zero hardcoded fast paths.
2. **Same-host back-to-back isolation**: OrbStack Linux (`ubuntu`, `7.2.12-orbstack` aarch64, 17 vCPU / 31.36 GiB RAM, native Linux filesystem). Only one database runs at a time against identical ingest batches (8 concurrent writers, 20k samples/batch).
3. **True cold starts & dual warm modes**: Every query category restarts the target database and runs `sync && echo 3 > /proc/sys/vm/drop_caches` (`per_category` ColdMode). Warm runs measure both **uncached** (VM `-search.disableCache` vs ZM `query_result_cache=false`) and **default cached** medians over 3 rounds.
:::

## Interactive 3-Scale Head-to-Head {#interactive}

Switch cardinality scales below to compare cold latency, uncached warm, cached warm, ingest throughput, on-disk storage, cold peak RSS, Oracle correctness, and `io_uring` telemetry.

<QueryBench :embedded="true" />

## Full 3-Scale Scorecard {#scorecard}

Summary of all core bare-metal metrics (ZM = ZeroMetrics `0.7.0`, VM = VictoriaMetrics `v1.159.0`, Prom = live Prometheus `3.17.0` Oracle baseline). **Bold values** mark the leader between ZM and VM.

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **Ingest Wall / CPU (s)** | **5.02 / 15.22** vs 9.79 / 55.87 | **6.09 / 19.73** vs 13.80 / 88.75 | **5.75 / 18.71** vs 10.59 / 70.70 |
| **Flush + Compact (s)** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **On-Disk Storage (MiB · B/sample)** | 107.8 (1.921) vs **96.8 (1.725)** | **115.3 (2.106)** vs 203.7 (3.720, **-43.4%**) | **159.7 (3.901)** vs 268.4 (6.556, **-40.5%**) |
| **On-Disk File Count** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **Cold Restart WaitReady P50 / Max (ms)** | **103.3 / 106.1** vs 104.6 / 109.5 | **102.8 / 109.2** vs 103.3 / 110.8 | 133.2 / 156.0 vs **103.8 / 112.8** |
| **Cold Total (ms)** | **335.4** vs 847.4 (**2.53×**) | **389.3** vs 3,183.3 (**8.18×**) | **508.9** vs 6,617.7 (**13.00×**) |
| **Cold Geomean / P50 (ms)** | **1.65 / 1.79** vs 7.03 / 6.23 | **1.16 / 1.05** vs 8.58 / 7.33 | **1.18 / 0.93** vs 8.72 / 7.12 |
| **Cold P95 / P99 (ms)** | **20.6 / 47.5** vs 40.9 / 54.0 | **22.4 / 92.7** vs 222.8 / 507.1 | **46.1 / 82.1** vs 704.5 / 1,334.4 |
| **NoCache-Warm Total (ms)** | **56.1** vs 487.9 (**8.70×**) | **149.7** vs 1,981.7 (**13.24×**) | **289.5** vs 4,898.9 (**16.92×**) |
| **NoCache-Warm P99 (ms)** | **4.2** vs 36.5 (**8.68×**) | **23.2** vs 282.7 (**12.21×**) | **72.0** vs 835.7 (**11.61×**) |
| **Cached-Warm Total (ms)** | **23.8** vs 198.9 (**8.35×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Cold Disk Read (MiB) / `syscr`** | **305.8 / 54** vs 309.5 / 2,232 | **253.0 / 134** vs 429.5 / 3,340 | **224.3 / 131** vs 474.3 / 3,007 |
| **Peak RSS: Ingest / Cold / Unc-W (MiB)** | 911.4 / 357.0 / 718.1 vs **818.3 / 160.5 / 261.4** | **1,159.8** / 722.3 / 989.5 vs 1,352.3 / **466.0 / 783.3** | **1,366.4 / 790.6 / 1,146.2** vs 1,847.3 / 1,038.7 / 1,484.0 |
| **Query W/L/T (Cold ±5% band)** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T** |
| **Query W/L/T (NoCache-Warm ±5%)** | **66W / 2L / 0T** | **87W / 5L / 0T** | **85W / 5L / 2T** |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 real diffs) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 diffs) | Prometheus skipped |
| **Prometheus 3.17.0 Reference** | Ingest `2.46M/s` · Disk `751.9 MiB (13.41 B/s)` · Cold `3,426.8 ms` · Warm `3,309.0 ms` | Ingest `2.35M/s` · Disk `937.3 MiB (17.12 B/s)` · Cold `6,086.3 ms` · Warm `5,841.1 ms` | — |

::: tip Aggregate 252-Query Win / Loss / Tie Breakdown (±5% tie band)
- **Cold**: ZeroMetrics **245W / 5L / 2T** (strict comparison **247W / 5L**, **98.0%** win rate).
- **NoCache-Warm**: ZeroMetrics **238W / 12L / 2T** (strict comparison **239W / 13L**).
- **Cached-Warm**: ZeroMetrics **241W / 10L / 1T** (strict comparison **242W / 10L**).
:::

## Per-Category Breakdown {#per-category}

ZeroMetrics leads aggregate Cold, NoCache-Warm, and Cached-Warm latency in all **13/13** categories on `medium` and all **17/17** categories on both `highcard-500k` and `highcard-1.14m`.

### `highcard-1.14m` (17/17 Category Sweep, 92 Queries)

| Category | Queries | ZM Cold (ms) | VM Cold (ms) | Cold Speedup | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W Speedup | ZM Cached-W (ms) | VM Cached-W (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.84 | 17.68 | **3.65×** | 0.63 | 0.87 | **1.37×** | 0.53 | 0.81 |
| `low_card_aggr` | 6 | 3.19 | 11.41 | **3.58×** | 0.57 | 2.25 | **3.95×** | 0.34 | 1.53 |
| `mid_card_rollup` | 6 | 8.10 | 42.66 | **5.27×** | 2.68 | 15.84 | **5.90×** | 1.02 | 9.27 |
| `high_card_selective` | 6 | 4.33 | 23.23 | **5.36×** | 0.62 | 1.04 | **1.68×** | 0.43 | 0.86 |
| `high_card_fanout` | 6 | 13.38 | 91.22 | **6.82×** | 6.56 | 52.93 | **8.07×** | 2.37 | 30.44 |
| `histogram_quantile` | 6 | 16.47 | 70.53 | **4.28×** | 5.81 | 34.21 | **5.89×** | 1.53 | 13.24 |
| `high_churn` | 5 | 5.34 | 41.14 | **7.70×** | 1.65 | 8.47 | **5.13×** | 0.49 | 10.67 |
| `binary_joins` | 7 | 20.27 | 98.87 | **4.88×** | 7.59 | 37.83 | **4.99×** | 2.32 | 14.34 |
| `subquery_sparse` | 5 | 6.49 | 47.45 | **7.32×** | 1.45 | 9.02 | **6.20×** | 1.04 | 5.26 |
| `metadata` | 5 | 1.77 | 6.95 | **3.93×** | 0.76 | 1.45 | **1.91×** | 0.73 | 1.65 |
| `nested_aggr` | 2 | 4.76 | 21.13 | **4.44×** | 1.43 | 7.82 | **5.46×** | 0.43 | 3.67 |
| `window_stats` | 5 | 8.66 | 27.30 | **3.15×** | 2.25 | 5.99 | **2.67×** | 0.78 | 6.24 |
| `set_transform` | 3 | 6.66 | 36.61 | **5.50×** | 1.73 | 9.47 | **5.47×** | 1.64 | 9.27 |
| `uhc_regex_neg` | 6 | 32.92 | 218.91 | **6.65×** | 4.46 | 22.91 | **5.14×** | 4.75 | 22.24 |
| `uhc_wide_aggr` | 6 | 126.61 | 1,420.80 | **11.22×** | 69.08 | 1,015.09 | **14.69×** | 20.75 | 615.65 |
| `uhc_ephemeral` | 6 | 242.39 | 4,296.30 | **17.72×** | 180.11 | 3,574.43 | **19.85×** | 25.59 | 2,730.11 |
| `uhc_metadata` | 6 | 2.78 | 145.53 | **52.43×** | 2.07 | 99.29 | **48.01×** | 1.89 | 96.38 |

### `medium` (13/13 Category Sweep, 68 Queries)

| Category | Queries | ZM Cold (ms) | VM Cold (ms) | Cold Speedup | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W Speedup | ZM Cached-W (ms) | VM Cached-W (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 3.96 | 16.31 | **4.12×** | 0.54 | 1.06 | **1.97×** | 0.35 | 3.17 |
| `low_card_aggr` | 6 | 6.10 | 30.15 | **4.94×** | 0.93 | 6.18 | **6.64×** | 0.29 | 5.22 |
| `mid_card_rollup` | 6 | 26.08 | 69.95 | **2.68×** | 4.45 | 39.80 | **8.95×** | 3.26 | 16.16 |
| `high_card_selective` | 6 | 10.23 | 17.29 | **1.69×** | 0.63 | 1.78 | **2.85×** | 0.36 | 2.17 |
| `high_card_fanout` | 6 | 50.20 | 177.45 | **3.53×** | 10.97 | 119.65 | **10.91×** | 3.35 | 44.30 |
| `histogram_quantile` | 6 | 62.50 | 144.43 | **2.31×** | 9.69 | 91.67 | **9.46×** | 2.42 | 26.63 |
| `high_churn` | 5 | 16.92 | 61.21 | **3.62×** | 4.53 | 39.91 | **8.80×** | 1.31 | 11.90 |
| `binary_joins` | 7 | 70.56 | 153.66 | **2.18×** | 11.33 | 97.05 | **8.56×** | 3.85 | 30.14 |
| `subquery_sparse` | 5 | 21.06 | 50.26 | **2.39×** | 2.40 | 20.44 | **8.52×** | 1.75 | 6.27 |
| `metadata` | 5 | 3.39 | 15.52 | **4.58×** | 1.67 | 6.04 | **3.62×** | 1.71 | 5.65 |
| `nested_aggr` | 2 | 17.91 | 33.74 | **1.88×** | 3.06 | 23.30 | **7.61×** | 0.84 | 9.41 |
| `window_stats` | 5 | 22.30 | 36.06 | **1.62×** | 3.19 | 19.12 | **5.99×** | 1.54 | 15.91 |
| `set_transform` | 3 | 24.19 | 41.41 | **1.71×** | 2.70 | 21.86 | **8.08×** | 2.76 | 21.97 |

::: details Expand `highcard-500k` 17-Category Breakdown (17/17 Sweep, 92 Queries)

| Category | Queries | ZM Cold (ms) | VM Cold (ms) | Cold Speedup | ZM Unc-W (ms) | VM Unc-W (ms) | Unc-W Speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `point_lookup` | 6 | 4.36 | 9.39 | **2.15×** | 0.48 | 0.88 | **1.83×** |
| `low_card_aggr` | 6 | 3.90 | 20.89 | **5.35×** | 0.69 | 3.17 | **4.58×** |
| `mid_card_rollup` | 6 | 9.93 | 48.72 | **4.91×** | 3.34 | 18.96 | **5.68×** |
| `high_card_selective` | 6 | 3.60 | 25.56 | **7.10×** | 0.62 | 1.19 | **1.93×** |
| `high_card_fanout` | 6 | 17.66 | 106.62 | **6.04×** | 7.29 | 57.50 | **7.89×** |
| `histogram_quantile` | 6 | 23.06 | 96.51 | **4.19×** | 7.81 | 39.21 | **5.02×** |
| `high_churn` | 5 | 5.78 | 45.84 | **7.93×** | 2.28 | 11.77 | **5.15×** |
| `binary_joins` | 7 | 26.07 | 119.22 | **4.57×** | 7.41 | 45.29 | **6.11×** |
| `subquery_sparse` | 5 | 7.06 | 47.49 | **6.73×** | 1.66 | 9.62 | **5.81×** |
| `metadata` | 5 | 3.19 | 17.57 | **5.51×** | 0.82 | 2.12 | **2.59×** |
| `nested_aggr` | 2 | 6.80 | 31.12 | **4.58×** | 1.67 | 9.04 | **5.40×** |
| `window_stats` | 5 | 7.55 | 34.88 | **4.62×** | 1.59 | 9.01 | **5.65×** |
| `set_transform` | 3 | 7.97 | 32.91 | **4.13×** | 1.72 | 9.93 | **5.77×** |
| `uhc_regex_neg` | 6 | 39.22 | 148.64 | **3.79×** | 3.00 | 14.49 | **4.83×** |
| `uhc_wide_aggr` | 6 | 131.80 | 983.69 | **7.46×** | 43.33 | 695.14 | **16.04×** |
| `uhc_ephemeral` | 6 | 89.36 | 1,334.59 | **14.93×** | 64.46 | 1,013.87 | **15.73×** |
| `uhc_metadata` | 6 | 1.96 | 79.62 | **40.56×** | 1.51 | 40.46 | **26.79×** |

:::

## 14 Representative Spotlight Queries (`highcard-1.14m`) {#spotlight}

Covering range rollups, quantiles, sparse subqueries, `group_left` joins, window statistics, high-cardinality substring regexes, 300k-series UHC wide aggregations, 800k ephemeral series, and metadata discovery.

| ID | Category | PromQL / API Expression | ZM Cold | VM Cold | Cold Ratio | ZM Unc-W | VM Unc-W | Unc-W Ratio |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `Q18` | `mid_card_rollup` | `sum by (region) (rate(http_request_errors_total[5m]))` | 0.76 ms | 3.40 ms | **4.46×** | 0.31 ms | 1.47 ms | **4.74×** |
| `Q31` | `histogram_quantile` | `histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[5m])))` | 8.94 ms | 26.05 ms | **2.91×** | 0.97 ms | 8.23 ms | **8.50×** |
| `Q32` | `histogram_quantile` | `histogram_quantile(0.99, sum by (le) (rate(http_request_duration_seconds_bucket{service="api-gateway"}[5m])))` | 0.67 ms | 2.34 ms | **3.52×** | 0.49 ms | 1.25 ms | **2.56×** |
| `Q47` | `subquery_sparse` | `max_over_time(sum by (service) (rate(http_requests_total[5m]))[30m:1m])` | 4.30 ms | 10.71 ms | **2.49×** | 0.56 ms | 3.67 ms | **6.55×** |
| `Q58` | `binary_joins` | `sum by (team, node) (rate(http_requests_total{status="500"}[5m]) * on(pod, service) group_left(team, node) kube_pod_info)` | 1.57 ms | 8.93 ms | **5.69×** | 1.54 ms | 3.58 ms | **2.33×** |
| `Q64` | `window_stats` | `avg by (region) (stddev_over_time(node_memory_bytes[1h]))` | 2.03 ms | 4.57 ms | **2.25×** | 1.49 ms | **0.70 ms** | 0.47× |
| `Q71` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{pod_id=~".*deadbeef.*"}[5m]))` | 1.30 ms | 32.16 ms | **24.70×** | 0.15 ms | 0.24 ms | **1.63×** |
| `Q72` | `uhc_regex_neg` | `sum by (service) (rate(edge_requests_total{client_id=~".*0042.*"}[5m]))` | 23.59 ms | 56.40 ms | **2.39×** | 0.67 ms | 2.86 ms | **4.28×** |
| `Q75` | `uhc_wide_aggr` | `sum by (region) (rate(edge_requests_total[5m]))` | 58.89 ms | 704.52 ms | **11.96×** | 9.03 ms | 300.47 ms | **33.27×** |
| `Q83` | `uhc_ephemeral` | `max by (namespace) (ephemeral_job_duration_seconds)` | 41.91 ms | 810.61 ms | **19.34×** | 41.97 ms | 806.65 ms | **19.22×** |
| `Q84` | `uhc_ephemeral` | `max_over_time(ephemeral_job_duration_seconds{service="api-gateway",worker_pool="pool-00"}[30m])` | 1.76 ms | 25.50 ms | **14.50×** | 1.77 ms | 13.72 ms | **7.76×** |
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))` | 82.10 ms | 753.37 ms | **9.18×** | 72.01 ms | 813.67 ms | **11.30×** |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |
| `Q92` | `uhc_metadata` | `labels(edge_requests_total)` | 0.12 ms | 1.03 ms | **8.45×** | 0.11 ms | 0.15 ms | **1.37×** |

## Honest Boundaries: Where VictoriaMetrics Leads {#vm-leads}

For a balanced evaluation, below are all **8 macro metrics** and every individual query where **VictoriaMetrics v1.159.0 outperforms ZeroMetrics 0.7.0** in this bare-metal benchmark:

::: warning Areas Where VictoriaMetrics Leads
1. **Smaller `medium` static storage**: VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)` (VM is `10.2%` smaller). At 78.6k series where raw sample blocks dominate, VM's block encoding is slightly denser; at 500k and 1.14M series, ZM's `ZMPS0003` + `ZMSEG007` pull ahead by **-43.4%** and **-40.5%**.
2. **Lower query peak RSS at medium / 500k cardinality**:
   - `medium`: Ingest RSS VM `818.3` vs ZM `911.4 MiB`; Cold RSS VM `160.5` vs ZM `357.0 MiB`; Uncached-Warm RSS VM `261.4` vs ZM `718.1 MiB`.
   - `highcard-500k`: Cold RSS VM `466.0` vs ZM `722.3 MiB`; Uncached-Warm RSS VM `783.3` vs ZM `989.5 MiB` (while ZM uses less Ingest RSS: `1,159.8` vs `1,352.3 MiB`).
   - **Crossover point**: At `highcard-1.14m`, ZM uses less peak RSS across all three phases—Ingest (`1,366.4` vs `1,847.3 MiB`), Cold (`790.6` vs `1,038.7 MiB`), and Uncached-Warm (`1,146.2` vs `1,484.0 MiB`).
3. **Slightly faster `highcard-500k` Flush + Compact**: VM `1.70 s` vs ZM `1.77 s` (ZM is faster on `medium` and `1.14m`).
4. **Slightly faster `highcard-1.14m` cold-restart `WaitReady` P50**: VM `103.8 ms` vs ZM `133.2 ms` (ZM is slightly faster on `medium` `103.3 vs 104.6 ms` and `500k` `102.8 vs 103.3 ms`).
:::

### Individual Queries Won by VictoriaMetrics Across All 252 Cases

- **Cold (5 queries, 2.0%)**:
  - `medium` (3): `Q23` (`high_card_selective`, `4.81` vs `6.04 ms`), `Q59` (`nested_aggr`, `13.25` vs `16.08 ms`), `Q31` (`histogram_quantile`, `40.65` vs `47.53 ms`).
  - `highcard-500k` (1): `Q55` (`metadata`, `0.39` vs `1.09 ms`).
  - `highcard-1.14m` (1): `Q01` (`point_lookup`, `1.61` vs `2.22 ms`).
- **NoCache-Warm (12 queries, 4.8%)**:
  - 11 of 12 are ultra-short `0.03–0.10 ms` point/selective lookups (`medium` `Q04`/`Q65`, `500k` `Q04`/`Q19`/`Q21`/`Q65`/`Q69`, `1.14m` `Q02`/`Q04`/`Q19`/`Q21`, absolute difference `0.01–0.05 ms`), plus `1.14m` `Q64` (`window_stats`, VM `0.70 ms` vs ZM `1.49 ms`).
- **Cached-Warm (10 queries, 4.0%)**:
  - Includes instant sparse subquery `Q47` across all 3 scales (VM caches instant subqueries at `0.09–0.14 ms` vs ZM `0.54–1.15 ms`, as ZM's result cache targets range queries), plus 7 sub-millisecond (`0.05–0.12 ms`) queries.

## Cold Disk I/O, On-Disk Layout & Native Linux `io_uring` Telemetry {#io-uring}

On Linux, ZeroMetrics 0.7.0 enables a pure-`libc` native `io_uring` backend (zero external crate dependencies) with double-buffered wave read pipelining, `IOSQE_IO_LINK` sequential write chains, and `fadvise` prefetching—slashing cold-query syscall overhead and file fragmentation.

| Scale | Engine | Cold Disk Read (MiB) | Cold `syscr` Read Syscalls | On-Disk File Layout |
| --- | --- | ---: | ---: | --- |
| `medium` | **ZM 0.7.0** | **305.8** | **54** (**-97.6%**) | **11 files**: 1 `.zms` (105.7M) + 1 `postings.idx` (1.5M) + 1 `series.log` (0.5M) |
| | VM v1.159.0 | 309.5 | 2,232 | 109 files: `data_small` (17) + `indexdb` (12) + `cache` (77) + other (3) |
| `highcard-500k` | **ZM 0.7.0** | **253.0** (**-41.1%**) | **134** (**-96.0%**) | **11 files**: 1 `.zms` (71.2M) + 1 `postings.idx` (34.5M) + 1 `series.log` (9.6M) |
| | VM v1.159.0 | 429.5 | 3,340 | 114 files: `data_small` (17) + `indexdb` (17) + `cache` (77) + other (3) |
| `highcard-1.14m` | **ZM 0.7.0** | **224.3** (**-52.7%**) | **131** (**-95.6%**) | **11 files**: 1 `.zms` (66.8M) + 1 `postings.idx` (72.6M) + 1 `series.log` (20.3M) |
| | VM v1.159.0 | 474.3 | 3,007 | 104 files: `data_small` (12) + `indexdb` (12) + `cache` (77) + other (3) |

### Live Cold-Run `zerometrics_io_uring_*` Telemetry

| Scale | `enabled` | Total SQEs | Total `enters` | Overall Batch Ratio | Query-Only Batch Ratio | `read_ops` | `fadvise_ops` | `fallbacks` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `medium` (14 cold restarts) | `1` | 1,477 | 392 | **3.77×** | **3.87×** | 1,327 | 150 | **0** |
| `highcard-500k` (18 cold restarts) | `1` | 1,283 | 360 | **3.56×** | **4.02×** | 1,006 | 277 | **0** |
| `highcard-1.14m` (18 cold restarts) | `1` | 1,075 | 410 | **2.62×** | **3.20×** | 840 | 235 | **0** |

## Prometheus 3.17.0 Oracle 0-ULP Correctness {#oracle}

`ninedb-bench` runs live **Prometheus 3.17.0** as the golden Oracle on `medium` (68q) and `highcard-500k` (92q), comparing every response from ZeroMetrics 0.7.0 and VictoriaMetrics v1.159.0 series-by-series, timestamp-by-timestamp, and float-by-float.

| Scale (Queries) | Engine | Exact Point Match | Non-Deterministic Tie / `limit` Order | Total Semantic Parity | **Real Numerical / Semantic Diffs** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium` (68q) | **ZeroMetrics 0.7.0** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k` (92q) | **ZeroMetrics 0.7.0** | **88 / 92** | 4 (`Q86` topk tie, `Q87–89` `limit=1000`) | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **Combined (160q)** | **ZeroMetrics 0.7.0** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics' 54 real discrepancies break down into **24 value mismatches** (MetricsQL `rate()`/`increase()` extrapolation differs from standard PromQL), **16 timestamp grid alignment diffs**, **10 sample count mismatches**, **3 missing series**, and **1 semantic divergence**. ZeroMetrics 0.7.0 maintains **0 real diffs**, alongside `2,977/2,977` official PromQL corpus replay, `660/660` upstream compliance (0 skipped), and `681/681` live differential checks (0 failures).

## `v0.6.0 → v0.7.0` Architecture Evolution & Hardening {#evolution}

On the exact same 3-scale `ninedb-bench` suite, ZeroMetrics 0.7.0 delivers an order-of-magnitude leap over 0.6.0:

| Scale | Metric | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | Improvement |
| --- | --- | ---: | ---: | ---: |
| `medium` | Cold Total / NoCache-Warm (ms) | 1,069.9 / 588.9 | **335.4 / 56.1** | **3.19× / 10.50×** |
| | On-Disk Storage (MiB · B/sample) | 338.6 (6.04) | **107.8 (1.92)** | **-68.2%** |
| `highcard-500k` | Cold Total / NoCache-Warm (ms) | 3,553.6 / 2,862.5 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | On-Disk Storage (MiB · B/sample) | 470.7 (8.60) | **115.3 (2.11)** | **-75.5%** |
| | Cold Peak RSS (MiB) | 2,220.7 | **722.3** | **-67.5%** |
| `highcard-1.14m` | Cold Total / NoCache-Warm (ms) | 7,144.7 / 6,653.3 | **508.9 / 289.5** | **14.04× / 22.98×** |
| | Ingest Throughput (M/s) | 6.26 | **7.46** | **+19.2%** |
| | On-Disk Storage (MiB · B/sample) | 433.7 (10.59) | **159.7 (3.90)** | **-63.2%** |
| | Cold Peak RSS / Cold Restart P50 | 3,507.7 MiB / 466.0 ms | **790.6 MiB / 133.2 ms** | **-77.5% / 3.50×** |

Key architectural drivers (full breakdown in [v0.7.0 Architecture & Engineering Verification](./docs/vs-victoriametrics.md)):

- **P0 Unified SoA Vectorized Engine**: Completed full `SeriesBatch` operator coverage and retired the legacy scalar path, eliminating whole-tree fallbacks on dynamic scalars and sibling nodes while trimming Rust production LOC by **-30.2%** (`93,174 → 65,010`).
- **P1 Persistent Index & Trigram (`ZMPS0003`)**: Persistent Roaring postings, 16-shard `MmapTrigram`, and lazy `CatalogSnapshot` remove full `series.log` replay on cold boot and accelerate high-cardinality regex and `label_values` queries by orders of magnitude.
- **P2 Compact Columnar Segments (`ZMSEG007`)**: Introduces 0-ULP exact `SCALED_DOD` / `PACKED` / `AFFINE` / `XOR` MiniBlock codecs, tiered parallel Zstd compaction, and single-column on-demand page caching—slashing million-series disk footprint and cold peak RSS together.
- **Native Linux `io_uring` & Formal Hardening**: Zero-dependency pure-`libc` `io_uring` for cold read pipelines and sync WAL; **74 critical/high bugs** fixed, **34 formal invariants** proved/fixed, and Rust unit/property coverage expanded to **335 tests** (100% mutation kill rate).

## Zerolang SIMD Native Kernel Evaluation {#kernels}

ZeroMetrics 0.7.0 enables **61 statically verified** [zerolang](https://github.com/vercel-labs/zerolang) native leaf functions by default on both Linux ARM64 and x86_64 (122 total), accelerating batch ingest collection, varint column decoding, posting set ops, ASCII/JSON scanning, native histograms, and 0-ULP vector aggregations. Compare directly against pure Rust at runtime with `--no-zerolang`, or open the [full 8-page Zerolang Evaluation PDF](#reports).

## Inline PDF Report Preview {#preview}

<div v-for="report in reports" :key="report.url + '-preview'" style="margin-bottom: 18px;">
  <p><strong>{{ report.title }}</strong> ({{ report.tag }}) · <a :href="report.url" target="_blank" rel="noopener">Open in new tab</a> · <a :href="report.url" download>Download PDF</a> · <a :href="report.zhUrl" target="_blank" rel="noopener">Chinese PDF</a></p>
  <details class="details custom-block" @toggle="report.open = $event.target.open">
    <summary>Expand inline preview</summary>
    <iframe v-if="report.open" :title="report.title" :src="report.url" loading="lazy" style="display:block;width:100%;height:min(74vh,780px);border:0;margin-top:10px;border-radius:6px"></iframe>
  </details>
</div>

## Reproducible Environment & Commands {#reproduce}

- **Hardware & OS**: OrbStack Linux (`ubuntu`, `7.2.12-orbstack-00394-gbecdd6130068` aarch64, 17 vCPU, 31.36 GiB RAM, native Linux filesystem).
- **Software versions**: ZeroMetrics `0.7.0` (`c5ef068`, `rustc 1.100.1`, `zero 0.18.2`), VictoriaMetrics `v1.159.0` (`tags-v1.159.0-0-g23dfa56644`), Prometheus `3.17.0` (`go1.27.4`), Go `1.27.5`.

Reproduce the full build, compliance, and crash-recovery checks in OrbStack Linux:

```bash
# 1. Build v0.7.0 release binaries (inside OrbStack Linux)
make tools
make build-all

# 2. Static checks, 61 dual-arch kernels, 335 unit/property tests, crash recovery, and Prometheus 3.17 parity
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat

# 3. Inspect live io_uring and Zerolang kernel status
curl -fsS -H @run/local/auth/101.platform.headers http://127.0.0.1:8428/metrics \
  | grep -E 'zerometrics_(io_uring|zerolang)_'
```
