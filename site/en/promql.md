---
description: Using ZeroMetrics 0.7.0's unified SoA vectorized PromQL engine, HTTP query APIs, downsampled rollup tiers, and 0-ULP Prometheus 3.17.0 parity verification.
---

# PromQL & Compatibility

Start with `vector(1)` to confirm tenant credentials and query routing, then query `up` to verify live Prometheus samples. **ZeroMetrics 0.7.0** parses and evaluates PromQL in-process using a unified pure-Rust SoA vectorized engine (`crates/zm-promql` + `SeriesBatch`, with the legacy scalar fallback path fully retired—zero Go, zero CGO), targeting **Prometheus 3.17.0** default semantics as its 0-ULP baseline.

## Run an Instant Query

After starting standalone ZeroMetrics via [Quick Start](./start.md), run the commands below from your release or repository directory. The examples reuse `base` and `auth`:

```bash
base=http://127.0.0.1:8428
auth=run/local/auth/101.read.headers
curl -fsSG -H @"$auth" "$base/api/v1/query" \
  --data-urlencode 'query=vector(1)'
```

The response should have `status: "success"`, `data.resultType: "vector"`, and value `"1"` on the first sample without requiring any ingested data. When `time` is omitted, the server evaluates at the current timestamp.

Against a [local cluster](./docs/cluster.md), point `base` to `http://127.0.0.1:8429` and `auth` to `run/v05/cluster/auth/101.read.headers`. Send business queries to `zm-select` with a single tenant's `read` credentials per request.

## Query the Last 15 Minutes

Once Prometheus is scraping via [Connect & Grafana](./connect.md), query the `zerometrics` scrape job over a 15-minute window at a 30-second step (31 evaluation timestamps including both endpoints):

```bash
end=$(date +%s)
curl -fsSG -H @"$auth" "$base/api/v1/query_range" \
  --data-urlencode 'query=up{job="zerometrics"}' \
  --data-urlencode "start=$((end - 900))" \
  --data-urlencode "end=$end" \
  --data-urlencode 'step=30s'
```

Range queries return a `matrix` with chronologically ordered `values` per series (`1` for healthy scrapes, `0` for failures). Right after startup, early timestamps may have no samples. If `result` is empty, drop the `job` matcher first and double-check that ingest and query use the same tenant ID.

- `start` and `end` accept Unix seconds or RFC 3339 timestamps; positive `step` controls the interval between evaluation points.
- The range selector `[5m]` in `rate(http_requests_total[5m])` determines the lookback window for each step—even with `step=30s`, every step looks back 5 minutes.
- Instant vector selectors default to a 5-minute lookback delta; subqueries without an explicit step default to 60 seconds. If a query hits tenant quotas or memory/sample budgets, see [Slow Queries & Resource Governance](./docs/queries.md).

## v0.7.0 Unified SoA Execution Engine Highlights

- **Zero legacy fallback**: In 0.7.0, `SeriesBatch` natively covers all vector selectors, dynamic scalars (such as `quantile(scalar(q), x)`), `timestamp()` sibling nodes, native histogram overlays, and chunked concurrent subqueries—eliminating scalar point-by-point fallback cliffs.
- **Morsel parallelism with hard budgets**: High-cardinality aggregations execute via morsel-driven parallel merges while atomically enforcing `query_memory_mib` and `SAMPLE_LIMIT` budgets to protect host memory stability.
- **Property-tested formal invariants**: Deterministic shrinking property tests cover 17 classes of PromQL edge cases—including `predict_linear(... offset ...)`, large label values (`>= 64 KiB`), `@` timestamp `i64` boundaries, classic/native histogram `span` overflows, and `stdvar` large-magnitude scaling—with 100% mutation kill rate.

## Query Raw Samples vs. Downsampled Rollups

**Raw metric names always read raw samples.** Extending the Grafana time range or increasing the step never silently switches tiers. After raw samples expire, query retained rollups explicitly with `` `<metric>:zm:<tier>:<agg>` ``.

For example, [tiers.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/tiers.yaml) retains 72 hours of raw samples for tenant `101` alongside a `five` tier storing 30 days of 5-minute rollups:

| Target Data | PromQL |
| --- | --- |
| Max raw CPU usage over the last hour | `max_over_time(cpu_usage[1h])` |
| Peak CPU usage across completed 5m windows over 7 days | `max_over_time(cpu_usage:zm:five:max[7d])` |
| Request increment by service in the latest 5m window | `sum by (service) (requests_total:zm:five:increase)` |
| Estimated P95 latency from the latest native histogram rollup | `histogram_quantile(0.95, latency_seconds:zm:five:histogram)` |

Rollup windows align to UTC and stamp results at the right window boundary. Counter `:increase` stores exact observed increments, whereas PromQL `increase()` extrapolates to window edges, so the two can differ. When querying rollup intervals longer than the default lookback delta, align timestamps/steps or use an explicit range selector. See [Standalone Configuration & Ops](./docs/operations.md) for tiering configuration.

## HTTP Query APIs

All paths below sit under `/api/v1`. Expressions can be supplied as GET query parameters or POST form fields.

| Task | Method & Path | Usage |
| --- | --- | --- |
| Evaluation | GET / POST `/query`, `/query_range` | Pass `query` and time/step parameters |
| Expression debugging | GET / POST `/format_query`, `/parse_query` | Return canonical formatted PromQL or AST |
| Series & label discovery | GET / POST `/series`, `/labels`, `/label/<name>/values` | Supports Prometheus 3.x `U__` UTF-8 label escaping |
| Metric metadata | GET `/metadata` | Inspect metric type, help text, and unit |
| Remote Read | POST `/read` | Supports Snappy `SAMPLES` and CRC32C-checked `STREAMED_XOR_CHUNKS`; see [Slow Queries & Resource Governance](./docs/queries.md) |

## Compatibility Scope

The engine supports UTF-8 quoted syntax such as `{"metric.name", "utf8.label"="val"}`, `@` modifiers, negative `offset`, subqueries, and native histogram operations, with a maximum parse nesting depth of 128.

- **Counter start timestamps**: Send `-H 'X-Prometheus-Use-Start-Timestamps: true'` so `rate`, `increase`, and related functions honor start timestamps ingested via Remote Write v2.
- **Range modifiers**: `smoothed` (optimized in 0.7.0 to an `O(steps + samples)` two-pointer sweep) works with `delta`, `increase`, and `rate`; `anchored` additionally supports `changes` and `resets`. The two cannot be combined and do not apply to histogram samples.
- **Experimental syntax**: 0.7.0 rejects experimental aggregators (`limitk`, `limit_ratio`), [experimental functions](https://github.com/SamuelSupe/zerometrics/blob/main/crates/zm-promql/src/parser.rs) (`info()`, `mad_over_time()`, `sort_by_label()`, etc.), and binary `fill(...)` / `fill_left(...)` / `fill_right(...)` modifiers. A regular metric named `fill` remains queryable.
- **Rules & exemplars**: ZeroMetrics does not execute alerting/recording rules or store exemplars. `/api/v1/rules` and `/api/v1/query_exemplars` return empty success payloads for client discovery probes.

## Reproducing 0-ULP Compatibility Verification

ZeroMetrics 0.7.0 passes continuous live verification against Prometheus 3.17.0 across standalone, cluster, and bare-metal `ninedb-bench` runs (see [Benchmarks · Oracle Parity](./benchmarks.md#oracle) and [Build & Verification](./docs/testing.md)):

| Suite | v0.7.0 Verified Result | Scope |
| --- | --- | --- |
| `ninedb-bench` live Oracle parity | **156/160 exact · 160/160 semantic (0 real diffs)** | `medium` (68/68) + `highcard-500k` (88/92 exact + 4 non-deterministic tie/`limit` order); VictoriaMetrics v1.159.0 has 54 real diffs |
| [Official PromQL corpus replay](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compare.py) | **2,977 / 2,977** | 2,559 matching results + 418 equivalent errors |
| [Upstream compliance suite](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/compliance.sh) | **660 / 660, 0 skipped** | Verifies scraped input alignment first, then compares query results |
| [Live differential testing](https://github.com/SamuelSupe/zerometrics/blob/main/tests/compat/differential.py) | **681 / 681, 0 failures** | Compares parsing, deep expressions, floating-point evaluation, histograms, and start timestamps against Prometheus 3.17.0 |
| Rust unit & property tests | **335 tests (multi-seed fuzzing)** | Covers all 74 bug fixes and 34 formal invariants; 100% mutation kill rate |

After setting up your Linux / OrbStack Linux workspace per [Build & Verification](./docs/testing.md), run from the repository root:

```bash
make cluster-setup
make unit
make compat
make cluster-compat
make cluster-compat-async
make cluster-compat-handoff
```

The last three targets validate `quorum`, `async` (with batching and index logging), and `all` with dynamic hinted-handoff when one storage node is offline—each executing the 2,977-case corpus across 3 workers followed by 660 compliance queries across native pushdown, raw scan, and Rust fallback paths.
