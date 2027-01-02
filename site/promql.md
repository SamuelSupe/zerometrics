---
description: Using ZeroMetrics 0.8.2's unified SoA vectorized PromQL engine with 73×2 Zerolang SIMD (Welford 1.78×, Extrema 5.4 G/s, Kahan Native Histograms 2.71×), 0-OOM high-cardinality streaming, stats=all columnar fast path, native persistent Exemplars, TSDB cardinality diagnostics, zero-bypass AST Label RBAC, and 0-ULP Prometheus 3.17.0 parity.
---

# PromQL, Exemplars & Compatibility

Start with `vector(1)` to verify tenant credentials and routing, then query `up` to inspect live samples. **ZeroMetrics 0.8.2** parses and evaluates PromQL in-process using a unified pure-Rust SoA vectorized engine (`crates/zm-promql` + `SeriesBatch`, zero Go, zero CGO) accelerated by **73×2 = 146** statically verified Zerolang SIMD leaf kernels. Paired with adaptive 64-point byte-budgeted `MIN2` pages, core-aware `io_uring` prefetch waves, deadlock-free `Blocks` singleflight, and streaming wave memory refund, million-series cold queries run up to **15.46× faster** and uncached warm queries up to **21.16× faster** than VictoriaMetrics—while keeping **Prometheus 3.17.0** as its 0-ULP semantic baseline.

## Run Instant & Range Queries

After starting standalone ZeroMetrics via [Quick Start](./start.md) (for clusters, point `base` to `zm-select` at `http://127.0.0.1:8429`), you can run queries via `curl` or directly inside the embedded Web UI at `http://127.0.0.1:8428/`:

```bash
base=http://127.0.0.1:8428
auth=run/local/auth/101.read.headers

# Instant query
curl -fsSG -H @"$auth" "$base/api/v1/query" \
  --data-urlencode 'query=vector(1)'

# Range query (last 15 minutes at 30s step)
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_range" \
  --data-urlencode 'query=up{job="zerometrics"}' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end" \
  --data-urlencode 'step=30s'
```

- `start` and `end` accept Unix seconds or RFC 3339 timestamps; positive `step` defines the interval between evaluation steps.
- `[5m]` in `rate(http_requests_total[5m])` controls the per-step lookback window; instant vector selectors default to a 5-minute lookback delta, and subqueries without a step default to 60 seconds.
- When a query hits tenant quotas or memory/sample hard budgets, consult [Slow Queries & Resource Governance](./docs/queries.md).

## v0.8.2 Query Engine & Enterprise Highlights

- **v0.8.2 Zerolang SoA Dense & Native Histogram SIMD (0-ULP bit-exact)**: Expands PromQL and storage execution to **73×2 = 146** statically verified dual-arch Zerolang leaves (`12×2` Guard-Page C suites): zero-copy `dense_welford_finite` accelerates **`1.78×`** (`1,650 → 925 µs`, end-to-end `stddev` **`1.26×`** vs v0.8.1), `accumulate_extrema` (`min`/`max`) accelerates **`1.24×–1.48×`** (`5.4 G/s`), `dense_binop` runs at **`1.00×–1.07×`** with zero regressions (`DENSE_BINOP_FFI_MIN = 4_096`), and Native Histogram `hist_combine_kahan` boosts Kahan-compensated `HistAccumulator::add` by **`2.08×–2.71×`** (`sum`, `2.21 G bkt/s`) and **`1.41×–1.42×`** (`avg`) while uncompensated `add`/`sub` stay at **`1.00×`** inline parity.
- **0 false OOMs on 100k–500k high-cardinality streaming & -80.3% peak RSS**: Introduced in v0.8.1 and carried forward into v0.8.2, wave-scoped RAII memory refund and Wave-1 adaptive sizing in `eval_fused_morsel_agg` and `eval_fused_morsel_topk` eliminate all HTTP 422 false OOMs under the default `256 MiB` query budget across `W1` (33.3h 20M pts) and `W4` (10k native histograms 60-step). Combined with deadlock-free `Blocks` singleflight (`16× → 1×` cold page dedup) and multi-core `decode_pool()`, `W3` 300k-series peak RSS plunges **`-80.3%`** (`1,113.37 → 219.03 MiB`).
- **Columnar `stats=all`, early `limit=100` & parallel heavy operators**: Restoring columnar/fused fast paths under `stats=all` speeds diagnostic queries up to **`+46.7×`** (`W3 neg_ns` `406.9 → 8.7 ms`); incremental `/api/v1/label/*/values?limit=100` probing speeds up **`+17.0×`** (`6.11 → 0.36 ms`); parallelized `topk`, `group_left`, `label_replace`, and large JSON sorts accelerate heavy dashboards; a dedicated `meta_queries` lane lifts concurrent metadata QPS by **`3.81×`** (`label_pod_values` P50 **`+10.5×`**).
- **Adaptive `MIN2` & core-aware waves**: Carries forward the full `ninedb-bench` sweep—`medium` Cold **`280.6 ms`** (P99 **`26.2 ms`**), `highcard-1.14m` Cold **`428.0 ms`** (**15.46×** vs VM), Uncached-Warm **`231.5 ms`** (**21.16×** vs VM), `Q86` **`42.1 ms`**, and 1.14M peak RSS **`1,028.8 MiB`** (-30.7% vs VM).
- **Native Persistent Exemplars (`ZMEX0001`)**: Ingests exemplars natively via Prometheus Remote Write v1/v2 and OTLP (`exemplars.mode: store|drop|reject`, auto hex-encoding OTLP binary `trace_id`/`span_id`), persists atomic snapshots in `exemplars.bin`, and indexes `ExemplarStore` with off-lock canonicalization in v0.8.1 for **`2.68×`** faster concurrent `/api/v1/query_exemplars` P50.
- **Zero-Bypass AST Label-Level RBAC**: Under `auth.mode: oidc` with `rbac_roles`, role `label_selectors` are injected directly into the PromQL AST before `RangeCache` lookup and write—preventing cross-role cache leaks across `/query`, `/query_range`, `/series`, `/labels`, `/label/<name>/values`, `/query_exemplars`, and `/read`.
- **Live TSDB & Cardinality Diagnostics**: `/api/v1/status/tsdb` exposes Prometheus-standard `headStats` and top metric/label cardinality tables, while `/api/v1/status/cardinality` reports active per-metric/per-label limits and rejection counters.

### Querying Exemplars

```bash
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_exemplars" \
  --data-urlencode 'query=rate(http_request_duration_seconds_bucket[5m])' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end"
```

## Query Raw Samples vs. Downsampled Rollups

**Raw metric names always read raw samples.** Extending a Grafana range or step never silently switches tiers. After raw samples expire, query retained rollups explicitly via `` `<metric>:zm:<tier>:<agg>` ``.

For example, [tiers.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/tiers.yaml) retains 72 hours of raw samples alongside a 30-day 5-minute `five` rollup tier:

| Target Data | PromQL |
| --- | --- |
| Max raw CPU usage over the last hour | `max_over_time(cpu_usage[1h])` |
| Peak CPU usage across completed 5m windows over 7 days | `max_over_time(cpu_usage:zm:five:max[7d])` |
| Request increment by service in the latest 5m window | `sum by (service) (requests_total:zm:five:increase)` |
| Estimated P95 latency from the latest native histogram rollup | `histogram_quantile(0.95, latency_seconds:zm:five:histogram)` |

Rollup windows align to UTC and stamp results at the right boundary. See [Standalone Ops, Web UI & Reload](./docs/operations.md) for tiering setup.

## HTTP Query & Diagnostic APIs

All paths below live under `/api/v1` and accept GET query parameters or POST form fields:

| Task | Method & Path | Usage & Scope |
| --- | --- | --- |
| PromQL evaluation | GET / POST `/query`, `/query_range` | `read`; enforces OIDC/JWKS label-level RBAC automatically |
| **Exemplars query** | GET / POST `/query_exemplars` | `read`; returns `trace_id`/`span_id` exemplars for selector + `[start, end]` |
| Expression debugging | GET / POST `/format_query`, `/parse_query` | `read`; canonical formatted PromQL or AST output |
| Series & label discovery | GET / POST `/series`, `/labels`, `/label/<name>/values` | `read`; supports Prometheus 3.x `U__` UTF-8 label escaping |
| Metric metadata | GET `/metadata` | `read`; inspects metric type, help text, and unit |
| **TSDB & cardinality status** | GET `/status/tsdb`, `/status/cardinality` | `operate`; head stats, top high-cardinality series/labels, and limiter rejections |
| Remote Read | POST `/read` | `read`; supports Snappy `SAMPLES` and CRC32C-checked `STREAMED_XOR_CHUNKS` |

## Compatibility Scope

The engine supports UTF-8 quoted syntax (`{"metric.name", "utf8.label"="val"}`), `@` modifiers, negative `offset`, subqueries, and native histogram operations up to parse nesting depth 128:

- **Counter start timestamps**: Send `-H 'X-Prometheus-Use-Start-Timestamps: true'` so `rate`, `increase`, and related functions honor `start_timestamp` ingested via Remote Write v2.
- **Range modifiers**: `smoothed` (`O(steps + samples)` two-pointer sweep) works with `delta`, `increase`, and `rate`; `anchored` additionally supports `changes` and `resets`. The two cannot be combined and do not apply to histogram samples.
- **Experimental syntax**: Rejects experimental aggregators (`limitk`, `limit_ratio`), [experimental functions](https://github.com/SamuelSupe/zerometrics/blob/main/crates/zm-promql/src/parser.rs) (`info()`, `mad_over_time()`, `sort_by_label()`, etc.), and binary `fill(...)` modifiers. A regular metric named `fill` remains queryable.
- **Alerting & recording rules**: ZeroMetrics focuses on storage and query execution rather than in-process rule scheduling; `/api/v1/rules` returns an empty success payload for client discovery probes.

## Reproducing 0-ULP Compatibility Verification

ZeroMetrics 0.8.2 passes continuous live verification against Prometheus 3.17.0 across standalone, cluster, and bare-metal `ninedb-bench` runs (see [Benchmarks · Oracle Parity](./benchmarks.md#oracle) and [Build & Verification](./docs/testing.md)):

| Suite | Verified Result | Scope |
| --- | --- | --- |
| `ninedb-bench` live Oracle parity | **156/160 exact · 160/160 semantic (0 real diffs)** | `medium` (68/68) + `highcard-500k` (88/92 exact + 4 non-deterministic tie/`limit` order); VictoriaMetrics v1.159.0 has 54 real diffs |
| [Official PromQL corpus replay](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compare.py) | **2,977 / 2,977** | 2,559 matching results + 418 equivalent errors |
| [Upstream compliance suite](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compliance.sh) | **660 / 660, 0 skipped** | Verifies scraped input alignment first, then compares query results |
| [Live differential testing](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/differential.py) | **681 / 681, 0 failures** | Compares parsing, deep expressions, floating-point evaluation, histograms, and start timestamps against Prometheus 3.17.0 |
| Rust unit, property & golden upgrade suites | **100% passing (incl. `MINI`/`MIN2` compat & RBAC)** | Covers core invariants, Exemplar persistence, OIDC/JWKS, and zero-bypass AST label filtering |

After preparing OrbStack Linux per [Build & Verification](./docs/testing.md), run from the repository root:

```bash
make cluster-setup
make unit
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```
