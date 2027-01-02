---
description: Full bare-metal benchmarks of ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 — v0.8.2 73×2 (146) Zerolang SIMD A/B speedups (MIN2 finish 4.31×–5.15×, Kahan Hist 2.08×–2.71×, ZeroAgent Graphite 1.55×–1.99× / Influx 1.27×–1.30× / PromText 1.20×, Welford 1.78×, Extrema 5.4 G/s, SCALED_DOD 1.60×), v0.8.1 13-workload breakthroughs, and 15.46× Cold / 21.16× Warm ninedb-bench & 160/160 0-ULP parity.
---

<script setup>
import { ref } from 'vue'
import { withBase } from 'vitepress'
import QueryBench from './.vitepress/theme/QueryBench.vue'

const reports = ref([
  {
    featured: true,
    tag: 'v0.7.0 Baseline Report · 9-Page Vector Charts',
    title: 'ZeroMetrics vs VictoriaMetrics v1.159.0 Bare-Metal ninedb-bench Baseline Report',
    desc: 'Full three-scale breakdown (medium 68q / highcard-500k 92q / highcard-1.14m 92q), 252-query cold and warm details, native io_uring telemetry, and Prometheus 3.17.0 0-ULP verification (v0.8.0–v0.8.2 further advance this baseline by 15.9%–48.7%, add 13 adversarial workload breakthroughs, and expand Zerolang SIMD to 73×2 leaves).',
    url: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf'),
    zhUrl: withBase('/reports/zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf'),
    open: false,
  },
  {
    featured: false,
    tag: 'v0.7 Baseline · 61×2 SIMD Kernel Evaluation · 8 Pages',
    title: 'Zerolang SIMD Native Kernel Optimization & Performance Report (v0.7 61×2 Baseline)',
    desc: 'Three-build comparison, microbenchmark speedups, and zero-specialization fallback checks across the v0.7 baseline of 122 statically verified Zerolang leaf kernels (61 per architecture on ARM64 and x86_64) — expanded in v0.8.2 to 73×2 = 146 leaves across both ZeroMetrics and ZeroAgent.',
    url: withBase('/reports/zerolang-optimization-report-en.pdf'),
    zhUrl: withBase('/reports/zerolang-optimization-report.pdf'),
    open: false,
  },
])
</script>

# ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics + vmagent

This page reports four complete same-host bare-metal benchmark suites: the **v0.8.2 73×2 (146) Zerolang SIMD A/B suite** (5 kernel groups spanning `zm-storage`, `zm-agent`, and `zm-promql`, `41b6e3c` + `a1990e7`), the **v0.8.1 13-workload adversarial suite** carried into v0.8.2 (TSDB `W1–W7` + ZeroAgent `A1–A6`, `2263390` + `050e27c` / `d698e14` vs `v0.8.0 @ 197ae34` and `vmagent-prod v1.159.0`), the **3-scale 252-query `ninedb-bench` TSDB comparison** (vs **VictoriaMetrics v1.159.0** & **Prometheus 3.17.0** Oracle), and the **4-second outage durability test**.

- **v0.8.2 73×2 = 146 dual-arch statically verified Zerolang SIMD breakthroughs (`+12` new leaves, `12×2 = 24` Guard-Page C suites, 0-ULP bit-exact)**:
  - **Now accelerates both ZeroMetrics AND ZeroAgent**: Group #1 `MIN2` byte-plane SIMD speeds `MiniPageBuilder::finish` **`4.31×–5.15×`** (`458.8–541.6 M/s`) and `MiniPageView::decode` **`1.43×–2.15×`** (`362.7–760.9 M/s`); Group #2 `ZeroAgent` SIMD parsers speed **Graphite** **`1.55×–1.99×`** (`783.1+ MiB/s`), **InfluxDB** **`1.27×–1.30×`** (`472.3 MiB/s`), **PromText 50k** **`1.20×`** (`9.48 → 7.92 ms`), **OpenTSDB** **`1.10×`**, and **RW v1** **`1.01×`**.
  - **Storage codecs, PromQL SoA & Native Histograms**: Group #3 `SCALED_DOD` speeds encode **`1.13×–1.31×`** and decode **`1.10×–1.60×`**; Group #4 PromQL SoA zero-copy `dense_welford_finite` runs **`1.78×`** (`1,650 → 925 µs`, end-to-end `stddev` **`1.26×`** vs v0.8.1), `accumulate_extrema` (`min`/`max`) runs **`1.24×–1.48×`** (`5.4 G/s`), `dense_binop` runs **`1.00×–1.07×`** (0 regressions); Group #5 Native Histogram `hist_combine_kahan` boosts `HistAccumulator::add` **`2.08×–2.71×`** (`sum`) and **`1.41×–1.42×`** (`avg`) with uncompensated `add`/`sub` at **`1.00×`**.
- **v0.8.1 TSDB 7-workload adversarial breakthroughs carried into v0.8.2 (`W1–W7`, 0 timeouts, 0 deadlocks, 0 false OOMs)**:
  - **Zero false 422 OOMs on high-cardinality streaming queries**: Wave-scoped RAII memory quota refund + Wave-1 empirical adaptive sizing eliminate all 4 HTTP 422 OOM failures under the default `256 MiB` query budget across `W1` (33.3h 20M pts) and `W4` (10k native histograms 60-step `q99`/`frac`/`avg`), while trimming peak RSS by **43.6%–49.7%**.
  - **Order-of-magnitude bottleneck fixes**: `W6` 15% out-of-order late writes jump **`+26.2×`** (`0.13 → 3.41 M/s`, CPU `-13.2×`), `W2` `/label/pod/values?limit=100` speeds up **`+17.0×`** (`6.11 → 0.36 ms`), `W3` `stats=all` speeds up **`+46.7×`** (`406.9 → 8.7 ms`), `W3` 300k-series peak RSS plunges **`-80.3%`** (`1,113.37 → 219.03 MiB`, deadlock-free `Blocks` singleflight `16× → 1×` dedup), and `W7` dedicated metadata lane lifts QPS by **`3.81×`** (`label_pod_values` P50 **`+10.5×`**).
- **v0.8.1 ZeroAgent 6-workload sweep ahead of `vmagent-prod v1.159.0` (`A1–A6`, 4 threads)**:
  - **Pull CPU decisive lead over `vmagent`**: Flat byte-arena `FlatBatch` + `mimalloc` drive Pull CPU **`2.53×–3.37×` lower than `vmagent`** (`A1a` `0.32s` vs `0.81s`; `A1b` 400k@2s `0.78–0.81s` vs `2.63s`) while RW v2 Zstd cuts WAN wire traffic by **`11.2×–19.7×`**.
  - **Multi-protocol Push & RW surge**: RW v1→v1 hits **`34.58M s/s`** (**`3.80×`** vs v0.8.0, **`1.64×` less CPU** than `vmagent`), RW v2→v2 Zstd hits **`37.90M s/s`** (**`5.01×`**); **OTLP/HTTP** (`11.72M` vs `9.15M`, **+28%**), **InfluxDB** (`11.80M` vs `11.46M`, **+3%**), and **OpenTSDB** (`10.94M` vs `7.14M`, **+53%**) all outperform `vmagent` while using **`2.25×–2.75×` less RSS**.
  - **Multi-tenant & 20k target reload hardening**: 100-tenant split RSS plunges from `1,500 MiB` to **`61.8 MiB` (`-24.3×`)** with **`3.40×`** throughput and **`19.0×`** faster P99; 20k `file_sd`/`http_sd` hot reload eliminates the `STALE_NAN` storm (`active_after_reload` `0 → 2,523`) and speeds `/api/v1/targets` by **`5.1×`**.
- **TSDB `ninedb-bench` & 0-ULP correctness**: On `highcard-1.14m`, Cold runs in **`428.0 ms`** (**15.46×** vs VM), Uncached-Warm in **`231.5 ms`** (**21.16×** vs VM), Cached-Warm in **`66.6 ms`** (**53.6×** vs VM), high-cardinality disk shrinks **40.4%–43.4%**, and live Prometheus 3.17.0 verification achieves **160/160 semantic parity (0 real diffs)** vs VM's 54 real diffs.
- **Transparent trade-offs**: Every lead held by VictoriaMetrics or `vmagent` is documented in [TSDB Honest Boundaries](#vm-leads) and [Collector Honest Boundaries](#vmagent-leads).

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
1. **Strictly general-purpose**: Every optimization is physics-driven and workload-agnostic—deadlock-free `Blocks` singleflight, multi-core `decode_pool()`, RAII wave memory refund, pre-lock batched page probing, dedicated metadata concurrency lane, `FlatBatch` byte arena, and strict parity-checked RW pass-through with micro-batch coalescing. Zero metric, label, or query specialization anywhere.
2. **Same-host isolation**: OrbStack Linux (`ubuntu` ARM64, 17 vCPU / 31.36 GiB RAM, native Linux filesystem), query result cache disabled to expose true engine hot paths, with full process restart plus `sync && echo 3 > /proc/sys/vm/drop_caches` before every cold query category.
3. **Fair collector comparison**: ZeroAgent 0.8.1 and `vmagent-prod v1.159.0` both run pinned to 4 threads (`TOKIO_WORKER_THREADS=4` / `GOMAXPROCS=4`, `queues=8`, `max_block_samples=10000`) sequentially on exclusive CPU.
:::

## Interactive Four-Suite Comparison (TSDB + v0.8.2 73×2 SIMD + W1–W7 + ZeroAgent) {#interactive}

Toggle between **TSDB · ninedb-bench vs VM**, **v0.8.2 · 73×2 Zerolang SIMD**, **TSDB · v0.8.1 W1–W7 Stress**, and **Collector · ZeroAgent 0.8.2 vs vmagent** below to inspect verified readings.

<QueryBench :embedded="true" />

---

## 1. v0.8.2 73×2 Zerolang SIMD A/B Benchmarks (5 Groups, 0-ULP Bit-Exact) {#v082-simd}

**v0.8.2** expands statically verified dual-architecture [Zerolang](https://github.com/vercel-labs/zerolang) native kernels from `61×2 = 122` to **`73×2 = 146` leaf functions** (`+12` new leaves per architecture across ARM64 `aarch64` & `x86_64`, verified by **`12×2 = 24` dual-arch Guard-Page C suites**), accelerating **both ZeroMetrics and ZeroAgent** with **0-ULP IEEE-754 bit-exact parity**. All measurements below were captured on OrbStack Linux `aarch64` (`--release --locked`, commits `41b6e3c` + `a1990e7`), comparing Zerolang **OFF** (`--no-default-features` / `--no-zerolang`) vs **ON**.

### 1.1 Group #1 (`MIN2` Byte-Plane SIMD) & Group #3 (`SCALED_DOD` Codec) — `zm-storage`

| Kernel Group & Workload | Operation | Zerolang OFF | **Zerolang ON (v0.8.2)** | Verified Speedup |
| --- | --- | ---: | ---: | ---: |
| **MIN2** `8,192×16` jittered ts | `MiniPageBuilder::finish` | 1,231.3 µs (106.5 M/s) | **285.7 µs (458.8 M/s)** | **4.31×** |
| **MIN2** `8,192×16` regular ts | `MiniPageBuilder::finish` | 1,269.6 µs (103.2 M/s) | **277.4 µs (472.5 M/s)** | **4.58×** |
| **MIN2** `1,024×64` jittered ts | `MiniPageBuilder::finish` | 645.5 µs (101.5 M/s) | **125.4 µs (522.5 M/s)** | **5.15×** |
| **MIN2** `1,024×64` regular ts | `MiniPageBuilder::finish` | 587.4 µs (111.6 M/s) | **121.0 µs (541.6 M/s)** | **4.85×** |
| **MIN2** `8,192×16` jittered / regular | `MiniPageView::decode` | 518.0 / 421.0 µs | **361.4 / 279.2 µs (362.7 / 469.5 M/s)** | **1.43× / 1.51×** |
| **MIN2** `1,024×64` jittered / regular | `MiniPageView::decode` | 218.5 / 174.6 µs | **101.4 / 86.1 µs (646.5 / 760.9 M/s)** | **2.15× / 2.03×** |
| **SCALED_DOD** `k=0` int order-1 (1,024 pts) | encode / decode | 4.67 / 6.97 µs | **3.57 / 4.36 µs (286.6 / 235.0 M/s)** | **1.31× / 1.60×** |
| **SCALED_DOD** `k=0` int order-2 (1,024 pts) | encode / decode | 4.17 / 4.92 µs | **3.59 / 4.38 µs (285.2 / 233.6 M/s)** | **1.16× / 1.12×** |
| **SCALED_DOD** `k=2` dec order-1 (1,024 pts) | encode / decode | 4.50 / 4.98 µs | **3.79 / 4.51 µs (270.4 / 227.0 M/s)** | **1.19× / 1.10×** |
| **SCALED_DOD** `k=2` dec order-2 (1,024 pts) | encode / decode | 4.15 / 4.97 µs | **3.68 / 4.32 µs (278.6 / 237.0 M/s)** | **1.13× / 1.15×** |

### 1.2 Group #2 (`ZeroAgent` SIMD Parsers), Group #4 (`PromQL SoA Dense`) & Group #5 (`Native Histogram Kahan`)

| Group & Target Workload | Zerolang OFF | **Zerolang ON (v0.8.2)** | Verified Speedup | Implementation Notes |
| --- | ---: | ---: | ---: | --- |
| **#2** `parse_graphite_lines` (10k) | 1.81 ms (504.7 MiB/s) | **1.17 ms (783.1+ MiB/s)** | **1.55×–1.99×** | `find_delim4`, `parse_u64_digits`, `zm_ascii` |
| **#2** `parse_influx_lines` (10k) | 3.09 ms (364.6 MiB/s) | **2.38 ms (472.3 MiB/s)** | **1.27×–1.30×** | `find_delim4`, `parse_u64_digits` |
| **#2** `parse_text_exposition` (50k) | 9.48 ms | **7.92 ms** | **1.20×** | Whole-body SIMD UTF-8/lines + inline short tokens |
| **#2** `parse_opentsdb_telnet_line` (10k) | 2.72 ms (287.6 MiB/s) | **2.54 ms (307.8+ MiB/s)** | **1.10×** | `find_delim4` + `parse_u64_digits` |
| **#2** `decode_rw_v1_proto` (10k smp) | 822 µs | **815 µs** | **1.01×** | `UTF8_SIMD_MIN_BYTES = 64` (0 short-label regression) |
| **#4** `dense_welford_finite` (4,096×240) | 1,650 µs | **925 µs** | **1.78×** | Zero-copy finite Welford; end-to-end `stddev` **1.26×** vs v0.8.1 |
| **#4** `accumulate_extrema` (`min`/`max`, 4k×240) | 220–270 µs | **180–183 µs (`5.4 G/s`)** | **1.24×–1.48×** | SoA dense extrema (`5,379–5,427 M/s`, 0-ULP) |
| **#4** `dense_binop` (`m*2.5+1`, `a/b`) | — | — | **1.00×–1.07×** | `DENSE_BINOP_FFI_MIN = 4_096` (0 regressions; `count(m*2.5+1)` **1.07×**) |
| **#5** `HistAccumulator::add` (`sum`, Kahan) | 270–391.3 µs | **130–144.5 µs (`2.21 G bkt/s`)** | **2.08×–2.71×** | 2,000 series × 160 buckets `hist_combine_kahan` |
| **#5** `HistAccumulator::add` (`avg`, Kahan) | 474–533.3 µs | **335–378.9 µs** | **1.41×–1.42×** | Compensated Kahan bucket accumulation |
| **#5** Uncompensated `FloatHistogram::add`/`sub` | 49.7 / 48.1 µs | **49.6 / 48.2 µs** | **1.00×** | Inlined specialized `+=`/`-=` with fused zero check (0 FFI tax) |

::: info v0.8.2 Zero-Regression FFI Thresholds (`a1990e7`)
Every call site is guarded against small-input FFI overhead: short label/token scans run inline (`UTF8_SIMD_MIN_BYTES = 64`), `dense_welford_finite` runs zero-copy directly on finite buffers, `DENSE_BINOP_FFI_MIN = 4_096` avoids per-row FFI on narrow vectors, and uncompensated `FloatHistogram::add`/`sub` execute inline so all 5 groups deliver pure wins with zero regressions.
:::

---

## 2. v0.8.1 13-Workload Adversarial Breakthroughs (`W1–W7` + `A1–A6`, Carried into v0.8.2) {#v081-13workloads}

Beyond `ninedb-bench`, we built a **13-workload adversarial suite** (TSDB `W1–W7` and ZeroAgent `A1–A6`) targeting extreme real-world production cliffs, benchmarked sequentially on exclusive OrbStack Linux CPU comparing **v0.8.0 (`197ae34`)** against **v0.8.1 (`2263390` + `050e27c` / `d698e14`)**.

### 2.1 ZeroMetrics TSDB 0.8.1: `W1–W7` Before vs After (Query Cache Disabled)

**0 timeouts, 0 deadlocks, 0 false HTTP 422 OOMs** across all 7 workloads (entire suite completed in 1m 36s):

| Workload / Key Metric | v0.8.0 (`197ae34`) | **v0.8.1 (`2263390`)** | Verified Gain & Driver |
| --- | ---: | ---: | --- |
| **W1** 20M-pt full 33.3h range (@ default `256 MiB`) | **HTTP 422 OOM** | **200 OK**: cold `153.39 ms` / warm **`17.44 ms`** / `stats=all` **`19.6 ms`** | **Eliminated false 422 OOM** (streaming wave refund) |
| **W1** QueryPeak RSS / `stats=all` (`avg_6h`) | 697.34 MiB / 37.0 ms | **393.23 MiB** / **3.6 ms** | **RSS -43.6%** · `stats=all` **10.2× faster** |
| **W2** 300k churn `label/pod/values?limit=100` (warm / cold) | 6.11 / 7.68 ms | **0.36 / 2.63 ms** | **17.0× warm / 2.9× cold** (streaming early limit) |
| **W2** `stats=all` (`instant` / `range`) & Peak RSS | 79.0 / 122.0 ms · 369.52 MiB | **3.7 / 6.5 ms** · **212.72 MiB** | **`stats=all` 21.5× / 18.8×** · **RSS -42.4%** |
| **W3** 300k regex & neg matchers **QueryPeak RSS** | 1,113.37 MiB | **219.03 MiB** | **RSS -80.3% (5.1× less)** (deadlock-free singleflight) |
| **W3** `stats=all` (`neg_ns` / `multibranch` / `50way` / `neg_pod`) | 406.9 / 172.1 / 144.7 / 441.1 ms | **8.7 / 6.2 / 6.4 / 20.9 ms** | **46.7× / 27.8× / 22.6× / 21.1× faster** |
| **W3** Cold queries (`multibranch` / `50way_alt` / `neg_ns`) | 24.89 / 24.29 / 27.46 ms | **18.10 / 17.92 / 21.91 ms** | **1.38× / 1.36× / 1.25×** (eliminates 293×17 storm) |
| **W4** Native histogram 60-step `q99`/`frac`/`avg` (@ `256 MiB`) | **All 3 HTTP 422 OOM** | **All 3 200 OK**: warm **`102.79–116.08 ms`** | **0 OOM** · **RSS `-49.7%`** (`643.4 → 323.5 MiB`) |
| **W4** `stats=all` (classic `q99` inst / 60-step / native `q99`) | 89.5 / 135.9 / 52.2 ms | **6.8 / 13.7 / 19.2 ms** | **13.1× / 9.9× / 2.7× faster** |
| **W5** `topk(10)` 60-step (warm / cold / `stats=all`) | 14.74 / 18.00 / 81.5 ms | **10.15 / 11.12 / 9.8 ms** | **1.45× / 1.62× / 8.36×** (fused heap + Wave-1 sizing) |
| **W5** `group_left` / `label_replace` instant & Peak RSS | 25.27 / 14.06 ms · 863.89 MiB | **21.12 / 11.71 ms** · **744.28 MiB** | **1.20× / 1.20×** · **RSS -13.8%** |
| **W6** **15% Out-of-Order Late Writes** (rate / wall / CPU) | 0.13 M/s · 58.82s · 53.6s | **3.41 M/s · 2.20s · 4.07s** | **26.2× faster · 13.2× less CPU** · **RSS -33.6%** |
| **W7** 15s mixed load **Metadata Lane** (QPS / P50 / P99) | 60.25 qps · 22.24 / 123.68 ms | **229.52 qps · 3.50 / 47.26 ms** | **3.81× QPS · 6.35× P50 · 2.62× P99** (0 errors) |
| **W7** Concurrent `label/pod/values` / `query_exemplars` P50 | 36.15 / 43.19 ms | **3.44 / 16.09 ms** | **10.5× / 2.68× faster** (isolated `meta_queries` + index) |

::: info TSDB v0.8.1 Hardening & Trade-Off Notes
- **Deadlock-free concurrency & multi-core scaling (`2263390` + `050e27c`)**: `Blocks` singleflight strictly publishes all `Leader` slots before any `Wait`, never pre-claims Wave K+1 across waiting waves, and isolates `decode_pool()` scaled above 8 cores—proven by a 16-thread Rayon × 10-round cold stress test across 327 pages under both `ZM_IO_ENGINE=uring` and `posix` with exact `16× → 1×` deduplication and 0 deadlocks.
- **Balanced trade-off**: Lazy-page decoding that cuts peak RSS by up to 80.3% trades modest CPU on a subset of uncached warm P50 queries (e.g., W1 `avg_6h` `4.67` vs `2.62 ms`, W3 `multibranch` `6.90` vs `2.75 ms`); in W7, unlocking 3.81× higher concurrent metadata throughput shares CPU with background writers (`445.2k` vs `490.8k s/s`, 0 errors).
:::

---

## 3. ZeroAgent 0.8.2 vs `vmagent-prod v1.159.0` Collector Benchmarks {#zeroagent-bench}

Powered by a flat byte-arena `FlatBatch` + `mimalloc`, zero-`prost` streaming codecs, parity-hardened RW pass-through with micro-batch coalescing (`d698e14`), bounded global multi-tenant buffers, sharded `StreamAggr` (with SplitMix64 quantile reservoir RNG), active-target-preserving reload, and **v0.8.2 Zerolang SIMD parsers** (`Graphite 1.55×–1.99×`, `Influx 1.27×–1.30×`, `PromText 1.20×`, `OpenTSDB 1.10×`, see [§1.2](#v082-simd)), **ZeroAgent** pulls decisively ahead of **`vmagent-prod v1.159.0`** on 4-thread same-host runs.

### 3.1 `A1–A6` Six-Workload Collector Scorecard (4 Threads)

| Workload / Scenario | ZeroAgent 0.8.0 (`197ae34`) | **ZeroAgent 0.8.1 (`2263390`)** | `vmagent v1.159.0` | Verdict (vs v0.8.0 / vs `vmagent`) |
| --- | ---: | ---: | ---: | --- |
| **Standalone Binary Size** | 11.52 MiB | **11.52 MiB** | 20.93 MiB | **45% smaller than `vmagent`** |
| **A1a** Pull 100×500 (50k@1s) Raw `v1` CPU / RSS | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | **1.56× less CPU** · **2.53× less CPU than `vmagent`** |
| **A1a** Pull 100×500 Gzip `v1` CPU / RSS | 0.54s / 65.0 MiB | **0.53s / 39.6 MiB** | 0.80s / 74.5 MiB | **-39% RSS** · **1.51× less CPU & 1.88× less RSS vs `vmagent`** |
| **A1b** Pull 200×2k (400k@2s) `v1` CPU / RSS | 2.19s / 142.7 MiB | **0.81s / 110.8 MiB** | 2.63s / 99.0 MiB | **2.70× less CPU** · **3.25× less CPU than `vmagent`** |
| **A1b** Pull 200×2k (400k@2s) `v2` Zstd CPU / wire | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | **3.37× less CPU & 11.2× less wire vs `vmagent`** |
| **A1c** Pull OpenMetrics + Exemplars `v1`/`v2` CPU | 0.52s / 1.05s | **0.35s / 0.38s** | — | **1.49× (`v1`) / 2.76× (`v2`) less CPU** |
| **A2** Push **RW v1→v1** sps / CPU / RSS / P99 | 9.09M / 26.5s / 24.5M / 8.7ms | **34.58M / 12.9s / 29.4M / 5.3ms** | 39.74M / 21.2s / 35.6M / 4.0ms | **3.80× sps · 2.05× less CPU** (**1.64× less CPU vs `vmagent`**) |
| **A2** Push **RW v1→v2 Zstd** sps / RSS / P99 | 8.37M / 23.1M / 10.4ms | **20.90M / 19.0M / 5.1ms** | — | **2.50× sps · 2.04× faster P99** |
| **A2** Push **RW v2→v2 Zstd** sps / CPU / RSS / P99 | 7.57M / 27.9s / 22.8M / 9.4ms | **37.90M / 14.2s / 19.7M / 4.2ms** | — | **5.01× sps · 1.97× less CPU · 2.25× P99** |
| **A2** Push **OTLP/HTTP** sps / RSS / P99 | 2.75M / 56.4M / 15.5ms | **11.72M / 38.5M / 2.9ms** | 9.15M / 105.8M / 5.5ms | **4.26×** · **+28% faster & 2.75× less RSS vs `vmagent`** |
| **A2** Push **OTLP/gRPC** sps / RSS / P99 | 2.36M / 49.8M / 16.6ms | **4.56M / 37.8M / 6.9ms** | — | **1.93× sps · 2.39× faster P99** |
| **A2** Push **InfluxDB** sps / RSS / P99 | 3.40M / 40.3M / 11.1ms | **11.80M / 38.3M / 2.9ms** | 11.46M / 86.3M / 5.3ms | **3.47×** · **+3% faster & 2.25× less RSS vs `vmagent`** |
| **A2** Push **OpenTSDB** sps / RSS / P99 | 3.02M / 37.8M / 8.4ms | **10.94M / 32.6M / 1.7ms** | 7.14M / 84.2M / 4.6ms | **3.62×** · **+53% faster & 2.58× less RSS vs `vmagent`** |
| **A2** Push **Graphite TCP** sps / RSS | 4.07M / 32.2M | **5.01M / 18.5M** | 11.24M / 65.9M | **+23% sps · -43% RSS** (**3.56× less RSS vs `vmagent`**) |
| **A3** 20-Rule Relabel sps / P99 | 0.64M / 90.7ms | **1.85M / 31.8ms** | — | **2.88× sps · 2.85× faster P99** |
| **A3** **100-Tenant Split** sps / RSS / P99 | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **3.40× sps · 24.3× less RSS · 19.0× faster P99** |
| **A3** 20-Rule + 100-Tenant sps / RSS / P99 | 0.47M / 589M / 288ms | **1.83M / 68.2M / 30.9ms** | — | **3.94× sps · 8.6× less RSS · 9.3× faster P99** |
| **A4** StreamAggr + Dedup (100k / 250k) CPU / RSS | 1.25s/261M · 3.45s/546M | **0.63s/119M · 2.22s/334M** | — | **1.98×/1.55× CPU · -54%/-39% RSS · 4.1× max** |
| **A5** 1→4 Fanout (4-OK / 3-OK+1-503) sps | 3.72M / 4.10M | **8.60M / 8.52M** | — | **2.31× / 2.08× · 0 HOL loss (99.1% of 4-OK)** |
| **A5** Paced 500k HOL P50 / P99 / CPU | 7.41 / 11.98ms / 8.18s | **0.94 / 2.88ms / 1.43s** | — | **7.88× P50 · 4.16× P99 · 5.72× less CPU** |
| **A6** 20k `file_sd` / `http_sd` `/targets` & Reload | 76.3 / 73.3ms · **`active=0`** | **14.8 / 14.3ms · `active=2,523`** | — | **5.1× `/targets` · -33%/-39% RSS · 0 `STALE_NAN` storm** |

### 3.2 4-Second Outage Buffering & Drain (@ 200k/s, 1.398M Total Samples)

| Benchmark / Metric | ZeroAgent (`RW v1 Snappy`) | ZeroAgent (`RW v2 Zstd`) | `vmagent-prod v1.159.0` | Verdict |
| --- | ---: | ---: | ---: | --- |
| **Delivery Completeness** | **1.398M / 0 lost** | **1.398M / 0 lost** | 1.398M / 0 lost | Zero data loss across all runs |
| **Peak RSS During Outage** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **ZeroAgent 4.1×–4.5× lower** |
| **Disk Spool Footprint** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **RW v2 Zstd 3.0× smaller** |
| **Recovery Total Drain Time** | **1.000s (`<1ms` net)** | **1.000s (`<1ms` net)** | 3.13s (`2.13s` net) | **3.1× faster total · near-instant net drain** |
| **50k/s Pull Wire & WaitReady** | **5.77 B/s · 13.6 ms** | **0.87 B/s · 26.7 ms** | 17.27 B/s · 44.3 ms | **RW v2 Zstd 19.7× less · 1.7×–3.3× faster boot** |

### 3.3 Honest Boundaries: ZeroAgent 0.8.2 vs `vmagent` {#vmagent-leads}

::: warning Balanced Collector Trade-Offs (Updated for v0.8.2)
- **Where `ZeroAgent 0.8.2` dominates**:
  1. **Pull scrape CPU ahead of `vmagent`**: Uses **2.53× less CPU** on 50k@1s (`0.32s` vs `0.81s`) and **3.25×–3.37× less CPU** on 400k@2s (`0.78–0.81s` vs `2.63s`).
  2. **Multi-protocol Push & v0.8.2 Zerolang SIMD parsers**: Outperforms `vmagent` on OTLP/HTTP (**+28%**), InfluxDB (**+3%**), and OpenTSDB (**+53%**) while using **2.25×–2.75× less RSS** and ~2× lower P99 latency; RW v1→v1 also consumes **1.64× less CPU** than `vmagent`, RW v2→v2 Zstd hits **37.90M s/s**, and v0.8.2 adds Zerolang SIMD parser acceleration (Graphite **1.55×–1.99×**, Influx **1.27×–1.30×**, PromText **1.20×**, OpenTSDB **1.10×**).
  3. **WAN egress & outage spool efficiency**: RW v2 `symbols` + Zstd cuts Pull wire bytes by **11.2×–19.7×** (`0.87–1.85` vs `17.27–20.74 B/s`), shrinks outage `ZMSPOOL1` disk usage by **3.0×**, and drains in **`<1 ms` net** (**3.1× faster** total).
  4. **Compact footprint & reload safety**: `11.52 MiB` binary (-45%), 100-tenant split at `61.8 MiB` RSS (-24.3× vs v0.8.0), and 0 `STALE_NAN` storms across 20k target hot reloads.
- **Where `vmagent-prod v1.159.0` retains an edge**:
  1. **Synthetic raw RW v1→v1 peak ceiling**: `39.74M` vs ZeroAgent `34.58M s/s` (~15% higher ceiling, though ZeroAgent uses **1.64× less CPU** and lower RSS `29.4` vs `35.6 MiB`).
  2. **Graphite TCP raw throughput (v0.8.1 4-thread baseline)**: `11.24M` vs ZeroAgent `5.01M s/s` (ZeroAgent uses **3.56× less RSS**: `18.5` vs `65.9 MiB`, and v0.8.2 accelerates `parse_graphite_lines` by **1.55×–1.99×** via Zerolang SIMD).
  3. **A1b 400k@2s Pull peak RSS**: `99.0 MiB` vs ZeroAgent `110.8 MiB` (ZeroAgent uses **3.25×–3.37× less CPU**).
:::

---

## 4. ZeroMetrics 0.8.2 TSDB vs VictoriaMetrics v1.159.0 Full Scorecard {#scorecard}

Verified `ninedb-bench` results comparing ZeroMetrics (`v0.8.x`, carrying forward the `490faf7` general-purpose baseline plus v0.8.1 `W1–W7` hardening and v0.8.2 `73×2` Zerolang SIMD kernels) against **VictoriaMetrics v1.159.0** (**bold** indicates the leader between ZM and VM):

| Metric | `medium` (78.6k series / 58.8M pts / 68q) | `highcard-500k` (541k series / 57.4M pts / 92q) | `highcard-1.14m` (1.14M series / 42.9M pts / 92q) |
| --- | --- | --- | --- |
| **Cold Total (ms)** | **280.6** (-16.3% vs v0.7) vs 847.4 (**3.02×**) | **389.3** vs 3,183.3 (**8.18×**) | **428.0** (-15.9% vs v0.7) vs 6,617.7 (**15.46×**) |
| **Cold P99 (ms)** | **26.2** (-45.0% vs v0.7) vs 54.0 (**2.06×**) | **92.7** vs 507.1 (**5.47×**) | **Q86 42.1 ms** (-48.7% vs v0.7) vs VM P99 1,334.4 |
| **NoCache-Warm Total (ms)** | **53.4** vs 487.9 (**9.14×**) | **149.7** vs 1,981.7 (**13.24×**) | **231.5** (-20.0% vs v0.7) vs 4,898.9 (**21.16×**) |
| **Cached-Warm Total (ms)** | **23.8** vs 198.9 (**8.35×**) | **43.0** vs 851.5 (**19.81×**) | **66.6** vs 3,571.6 (**53.60×**) |
| **Ingest Throughput (M/s)** | **11.72** vs 6.00 (**1.95×**) | **9.43** vs 4.16 (**2.27×**) | **7.46** vs 4.05 (**1.84×**) |
| **On-Disk Storage (B/sample)** | 1.921 vs **1.725** | **2.106** vs 3.720 (**-43.4%**) | **3.91** vs 6.556 (**-40.4%**) |
| **Uncached-Warm Peak RSS (MiB)** | 681.1 vs **261.4** | 989.5 vs **783.3** | **1,028.8** (-117.4 vs v0.7) vs 1,484.0 (**-30.7%**) |
| **Ingest Peak RSS (MiB)** | 911.4 vs **818.3** | **1,159.8** vs 1,352.3 | **1,366.4** vs 1,847.3 (**-26.0%**) |
| **Cold `syscr` Read Syscalls** | **54** vs 2,232 (**-97.6%**) | **134** vs 3,340 (**-96.0%**) | **131** vs 3,007 (**-95.6%**) |
| **On-Disk File Count** | **11** vs 109 | **11** vs 114 | **11** vs 104 |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68 (VM 19 real diffs) | **88/92 exact · 92/92 semantic** vs 53/92 (VM 35 diffs) | Prometheus skipped |
| **Prometheus 3.17.0 Reference** | Ingest `2.46M/s` · Disk `13.41 B/s` · Cold `3,426.8 ms` | Ingest `2.35M/s` · Disk `17.12 B/s` · Cold `6,086.3 ms` | — |

## 5. Multi-Release Evolution (`v0.6.0 → v0.7.0 → v0.8.0 → v0.8.1 → v0.8.2`) {#evolution}

| Scale / Workload | Metric | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | ZeroMetrics 0.8.0 | ZeroMetrics 0.8.1 | **ZeroMetrics 0.8.2** |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `medium` | Cold / NoCache-Warm (ms) | 1,069.9 / 588.9 | 335.4 / 56.1 | 280.6 / 53.4 | 280.6 / 53.4 | **280.6 / 53.4** (**3.81× / 11.03×** vs 0.6) |
| `highcard-500k` | Cold / NoCache-Warm (ms) | 3,553.6 / 2,862.5 | 389.3 / 149.7 | 389.3 / 149.7 | 389.3 / 149.7 | **389.3 / 149.7** (Disk **2.106 B/s**, -43.4% vs VM) |
| `highcard-1.14m` | Cold / NoCache-Warm (ms) | 7,144.7 / 6,653.3 | 508.9 / 289.5 | 428.0 / 231.5 | 428.0 / 231.5 | **428.0 / 231.5** (**16.69× / 28.74×** vs 0.6) |
| `highcard-1.14m` | Peak RSS / `Q86` Tail | 3,507.7 MiB / — | 1,146.2 MiB / 82.1 ms | 1,028.8 MiB / 42.1 ms | 1,028.8 MiB / 42.1 ms | **1,028.8 MiB / 42.1 ms** (-30.7% vs VM) |
| **Adversarial Stress** | `W6` Late / `W3` RSS / `stats=all` | — | — | 0.13 M/s · 1,113 MiB · 406.9 ms | 3.41 M/s · 219 MiB · 8.7 ms | **3.41 M/s (+26.2×) · 219 MiB (-80.3%) · 8.7 ms (+46.7×) · 0 OOM** |
| **ZeroAgent** | RW v1 / RW v2 / 100-Tenant RSS | — | — | 9.09M / 7.57M · 1,500 MiB | 34.58M / 37.90M · 61.8 MiB | **34.58M / 37.90M s/s · 61.8 MiB + SIMD Parsers (1.99× Graphite)** |
| **Zerolang SIMD** | Dual-Arch Verified Leaves / Highlights | — | 61×2 (122) | 61×2 (122) | 61×2 (122) | **73×2 (146) · MIN2 5.15× · Kahan Hist 2.71× · Welford 1.78×** |

See [v0.8.2 Architecture & Verification](./docs/vs-victoriametrics.md) for deep technical details.

## 6. Per-Category Sweep & Representative Spotlights {#per-category}

ZeroMetrics sweeps all **13/13** categories on `medium` and all **17/17** categories on `highcard-500k` and `highcard-1.14m` across Cold, NoCache-Warm, and Cached-Warm latency:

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
| `Q86` | `uhc_ephemeral` | `topk(10, max by (worker_pool) (ephemeral_job_duration_seconds))` (**v0.8.x**) | **42.10 ms** | 753.37 ms | **17.89×** | — | 813.67 ms | v0.8 -48.7% |
| `Q89` | `uhc_metadata` | `label_values(job_id, ephemeral_job_duration_seconds{namespace="prod"}) [limit=1000]` | 0.54 ms | 94.08 ms | **173.89×** | 0.49 ms | 85.00 ms | **172.42×** |

::: details Expand `highcard-1.14m` Full 17-Category Breakdown (17/17 Sweep, 92 Queries)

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

## 7. Honest Boundaries: Where VictoriaMetrics Leads {#vm-leads}

::: warning Areas Where VictoriaMetrics v1.159.0 Leads in TSDB Benchmarks
1. **Smaller `medium` static storage**: VM `96.8 MiB (1.725 B/sample)` vs ZM `107.8 MiB (1.921 B/sample)` (VM is `10.2%` smaller). At 500k and 1.14M high cardinality, ZM pulls ahead by **-43.4%** and **-40.4%**.
2. **Lower query peak RSS at medium & 500k cardinality**:
   - `medium`: Uncached-Warm RSS VM `261.4` vs ZM `681.1 MiB`; Ingest RSS VM `818.3` vs ZM `911.4 MiB`.
   - `highcard-500k`: Uncached-Warm RSS VM `783.3` vs ZM `989.5 MiB` (while ZM uses less Ingest RSS: `1,159.8` vs `1,352.3 MiB`).
   - **Crossover**: At `highcard-1.14m`, ZM Uncached-Warm peak RSS drops to **`1,028.8 MiB`** (**-30.7%** vs VM `1,484.0 MiB`); in v0.8.1 adversarial stress tests, 300k-series query peak RSS drops even further to **`219.03 MiB`** (**-80.3%**).
3. **Slightly faster `highcard-500k` Flush + Compact**: VM `1.70 s` vs ZM `1.77 s` (ZM is faster on `medium` and `1.14m`).
4. **Slightly faster `highcard-1.14m` cold-restart `WaitReady` P50**: VM `103.8 ms` vs ZM `133.2 ms` (ZM is faster on `medium` and `500k`).
5. **Small subset of individual queries (Cold 5/252, Unc-W 12/252)**: Primarily sub-millisecond (`0.03–0.10 ms`) lookups plus `1.14m` `Q64` (Unc-W `0.70` vs `1.49 ms`).
:::

## 8. Prometheus 3.17.0 Oracle 0-ULP Correctness {#oracle}

`ninedb-bench` runs live **Prometheus 3.17.0** as the golden Oracle on `medium` (68q) and `highcard-500k` (92q), verifying every series, timestamp, and floating-point value:

| Scale (Queries) | Engine | Exact Match | Non-Deterministic Tie / `limit` Order | Semantic Parity | **Real Numerical / Semantic Diffs** |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium` (68q) | **ZeroMetrics 0.8.2** | **68 / 68** | 0 | **68 / 68 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 48 / 68 | 1 | 49 / 68 (72.1%) | **19** |
| `highcard-500k` (92q) | **ZeroMetrics 0.8.2** | **88 / 92** | 4 (`Q86` topk tie, `Q87–89` `limit=1000`) | **92 / 92 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 53 / 92 | 4 | 57 / 92 (62.0%) | **35** |
| **Combined (160q)** | **ZeroMetrics 0.8.2** | **156 / 160** | 4 | **160 / 160 (100%)** | **0** |
| | VictoriaMetrics v1.159.0 | 101 / 160 | 5 | 106 / 160 (66.3%) | **54** |

VictoriaMetrics' 54 real discrepancies consist of **24 value mismatches**, **16 timestamp grid alignment diffs**, **10 sample count mismatches**, **3 missing series**, and **1 semantic divergence**. ZeroMetrics maintains **0 real diffs**, backed by `2,977/2,977` official PromQL corpus replay, `660/660` upstream compliance, and `681/681` live differential checks.

## 9. Native Linux `io_uring` & 73×2 Zerolang SIMD Kernels {#io-uring}

Both ZeroMetrics 0.8.2 and ZeroAgent 0.8.2 enable pure-`libc` native Linux `io_uring` by default (`fallbacks = 0`), reducing cold-query `syscr` read syscalls by **95.6%–97.6%** vs VictoriaMetrics while keeping the on-disk footprint at a clean **11 files** (vs VM's `104–114` files). Both ARM64 (`aarch64`) and `x86_64` also ship **73 statically verified** [zerolang](https://github.com/vercel-labs/zerolang) native leaf kernels (**146 total**, `+12×2` over v0.8.1, verified by **12×2 = 24 Guard-Page C suites**) accelerating **both ZeroMetrics and ZeroAgent**, togglable via `--no-zerolang` for pure-Rust 0-ULP baseline comparison.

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
- **Software versions**: ZeroMetrics `0.8.2` & ZeroAgent `0.8.2` (v0.8.2 SIMD `41b6e3c` + `a1990e7`; v0.8.1 `W1–W7`/`A1–A6` baseline `2263390` + `050e27c` / `d698e14`), VictoriaMetrics & `vmagent-prod` `v1.159.0`, Prometheus `3.17.0`.

```bash
# 1. Build all v0.8.2 binaries including zeroagent (inside OrbStack Linux)
make tools
make build-all

# 2. Static checks, 73x2 dual-arch kernels (12x2 Guard-Page C suites), unit/property/golden-upgrade tests, crash recovery, and PromQL parity
make lint
make leaves
make unit
ZM_IO_ENGINE=uring python3 tests/crash.py
ZM_IO_ENGINE=posix python3 tests/crash.py
make compat
```
