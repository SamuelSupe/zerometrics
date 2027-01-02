# Query Analysis, Cancellation, and Resource Governance

Both standalone instances and cluster query gateways support pure-Rust PromQL instant/range queries (`/api/v1/query`, `/api/v1/query_range`), exemplar queries (`/api/v1/query_exemplars`), expression formatting and AST parsing (`/api/v1/format_query`, `/api/v1/parse_query`), Prometheus 3.x `U__` UTF-8 label name decoding (`/api/v1/label/<name>/values`), Start Timestamps (header `X-Prometheus-Use-Start-Timestamps: true`), and Prometheus Remote Read. Every request carries a single tenant ID and matching credentials. Since v0.8.0, enterprise OIDC/JWKS and zero-bypass label-scoped RBAC inject mandatory label constraints into the PromQL AST before `RangeCache` lookup across queries, series, labels, metadata, exemplars, and Remote Read (see [Multi-Tenancy Operations](tenancy.md)). Queries and the read-only endpoints above require `read`; diagnostics and cancellation require `operate` for the same tenant (label-restricted roles are denied non-filterable tenant diagnostic endpoints). In a cluster, you can inspect and cancel queries from a different `zm-select` instance.

## v0.8.2 Query Engine Zerolang SIMD Vectorization (73×2 Expansion)

- **PromQL SoA Dense SIMD Leaves (`dense_extrema`, `dense_binop_f64`, `dense_welford` + zero-copy `dense_welford_finite`)**: Verified 0-ULP bit-exact on OrbStack Linux `aarch64` (`a1990e7`), zero-copy `dense_welford_finite` runs **1.78×** faster (`1,650 → 925 µs` on 4,096×240, end-to-end `stddev` **1.26×** vs v0.8.1 baseline), `accumulate_extrema` reaches **1.24×–1.48×** (`5.4 G/s`), and `m * 2.5 + 1.0` / `a / b` achieve **1.00×–1.07×** with zero short-slice FFI tax.
- **Native Histogram Kahan SIMD Combine (`hist_combine_kahan`)**: Accelerates `HistAccumulator::add` Kahan `sum` by **2.08×–2.71×** (`130–145 µs` on 2k×160 buckets) and `avg` by **1.41×–1.42×**, while uncompensated `FloatHistogram::add`/`sub` uses a specialized inline fast path at **1.00×** (zero regressions).

## v0.8.1 Query Engine & Concurrency Governance Improvements

- **Streaming Wave Memory Refund & Wave-1 Adaptive Sizing (Eliminates High-Cardinality 422 False OOM)**: Both `eval_fused_morsel_agg` and `eval_fused_morsel_topk` (`050e27c`) refund transient per-wave memory charges as each wave folds into `AggState`/`MorselTopK` and adapt subsequent wave widths from Wave-1's empirical per-series footprint. Under the default `256 MiB` budget, this eliminates false HTTP `422` OOM rejections on 100k–500k high-cardinality `sum`/`avg`/`quantile`/`topk`, W1 33.3h dense range queries, and all W4 60-step Native Histogram range queries (cutting W1–W4 query peak RSS by **-42.4% to -80.3%**).
- **Zero-Penalty `stats=all` & Streaming `limit` Label Scans**: Diagnostic queries carrying `stats=all` retain full columnar/morsel fast paths (accelerating W3 `neg_ns` **46.7×**: `406.9 → 8.7 ms`, and W2 **21.5×**); `/api/v1/label/<name>/values?limit=N` now stops early once `limit` matches are collected (W2 `limit=100` warm **17.0× faster**: `6.11 → 0.36 ms`).
- **Parallel Heavy PromQL & JSON Serialization**: Parallelizes native histogram `fold_mixed` aggregation, wave-local `topk`/`bottomk` heaps, `join` key construction, `label_replace`, and result sorting in JSON serialization.
- **Isolated HTTP Metadata Lane (`meta_queries`) & Deadlock-Free Singleflight Cold Reads**: Routes lightweight `/api/v1/labels`, `/api/v1/label/*/values`, `/api/v1/series`, `/api/v1/metadata`, and `/api/v1/query_exemplars` through a dedicated bounded concurrency lane (`meta_queries`) so heavy PromQL queries never starve dashboard dropdowns or exemplar lookups (W7 mixed load: meta QPS **3.81×**, `label/pod/values` p50 **10.5× faster**, `query_exemplars` p50 **2.68× faster**). Simultaneously, `Blocks` singleflight eliminates cross-wave AB-BA and Rayon work-stealing deadlocks (`2263390`, exact `17× → 1×` cold dedup) and scales its leaf-only `decode_pool()` cleanly above 8 cores up to 32 threads (`050e27c`).

## Finding Slow Queries

```bash
base=http://127.0.0.1:8429
auth=run/v05/cluster/auth/101.operate.headers
curl -fsS -H @"$auth" "$base/api/v1/status/queries"
curl -fsS -H @"$auth" "$base/api/v1/status/usage"
```

For standalone deployments, use port `8428` and `run/local/auth`. Status endpoints return a Prometheus-style `data` object.

| Field | Usage |
| --- | --- |
| `active`, `activeCount` | Find requests in `queued`, `running`, or `canceling` states. The list is length-capped while the count includes truncated entries |
| `recent`, `slow` | Recently completed requests and requests exceeding the slow-query threshold, ordered newest-first by start time |
| `slowGroups` | Current returned slow queries aggregated by fingerprint, sorted descending by `totalMs`, including `count` and `maxMs` |
| `gateways`, `partial`, `missingGateways` | Determine diagnostic coverage. When a gateway is unreachable, history from other gateways is still returned; completeness requirements for business queries are unaffected |
| `completedCount`, `slowCount`, `canceledCount`, `timeoutCount`, `rejectedCount`, `disconnectedCount` | Cumulative counters on the current tracker; unaffected by list truncation |

Each record includes request `id`, `kind`, start time, total duration, queue duration, execution duration, HTTP status, and response byte size. Combine `selectors`, `selectedSeries`, `selectionBytes`, `cacheHit`, and `rangeMs` to diagnose whether a query is slow due to an overly wide time range, insufficient concurrency, or excessive read cost. Queue duration includes pre-admission preparation, while execution duration excludes the time spent streaming the response body to the client. Counters reset on process restart or tracker rebuild, so long-term analysis requires external scraping. Expression summaries strip comments, redact string literals, and truncate long inputs, though metric names, label names, and numeric literals may still appear.

## Canceling a Single Query

Replace the variable below with `active[].id`. The `x-zerometrics-query-id` response header returned on the original request can also be used for post-hoc correlation.

```bash
id='select-a.0123456789abcdef0123456789abcdef'
curl -fsS -X POST -H @"$auth" "$base/api/v1/admin/queries/$id/cancel"
```

A successful response returns `canceled: true`, confirming that the cancellation signal was delivered. The queued or running original request returns HTTP 503 with `errorType` set to `canceled`. Timeouts return HTTP 503 with `timeout`. Cancellation aborts subsequent scans; any currently blocked operation releases its execution permit once it exits. Client disconnects and tenant revocations also trigger early exit. Malformed IDs return 400, finished requests or IDs belonging to another tenant return 404, and an unreachable target gateway returns 503. If a race occurs where the original query finishes right as cancellation arrives, treat the original response and `recent` as authoritative.

## Configuring Quotas and Limits

The following YAML snippet can be merged into an existing node configuration. In clusters, new gateway shares are distributed via signed configuration publication; in standalone mode, quotas are updated through the tenant management API; `slow_query_ms`, `query_timeout_ms`, and `query_history` also support zero-downtime live hot reload via `POST /-/reload` or `SIGHUP` (see [Standalone Operations](operations.md)). Aside from the default values listed under `node_resources`, the remaining numbers are illustrative examples.

```yaml
node_resources:
  query_queue_capacity: 1024
  query_timeout_ms: 120000
  slow_query_ms: 1000
  query_history: 100
tenants:
  - id: "101"
    name: observability
    quotas:
      concurrent_queries: 8
      queued_queries: 32
      query_queue_timeout_ms: 500
      query_timeout_ms: 15000
      query_max_range_ms: 604800000
      query_max_points: 11001
      query_max_response_bytes: 16777216
      query_max_series: 200000
      query_max_samples: 20000000
      query_memory_mib: 128
      cold_read_requests: 10000
      cold_read_mib_per_second: 100
```

Node queue limits and tenant quotas apply simultaneously. Clusters allocate concurrency and queue shares per query gateway identity: `strict_static` does not borrow shares from offline gateways, whereas `elastic_local` permits local bursting. Query `/api/v1/status/usage?local=true` to inspect each gateway's local ledger. Admission waits are bounded by both queue timeout and the overall deadline; the earliest deadline among the request, tenant, node, and current authorization expiry wins. Individual requests cannot relax server-side limits. When quotas are exceeded, inspect HTTP 429 responses and `ledger.rejected` in `status/usage`. When sizing memory, account for concurrent queries, caches, block decompression, series labels, and runtime overhead—a per-request budget is not a process-wide memory cap.

`query_max_range_ms` limits the PromQL evaluation span or the time range of each Remote Read sub-query. `query_max_points` caps evaluation timestamps for PromQL and cumulative samples across sub-queries for Remote Read. Inputs read by long lookback functions remain subject to sample, series, cold-read, and memory budgets. `query_max_response_bytes` caps successful response size and never returns a truncated success payload.

## Prometheus Remote Read

Send requests to `POST /api/v1/read` with content type `application/x-protobuf` and a Snappy block-encoded `prompb.ReadRequest` body. Start and end timestamps are inclusive milliseconds. Both `SAMPLES` and `STREAMED_XOR_CHUNKS` are supported in client preference order: the former returns a Snappy-compressed `ReadResponse`, while the latter returns length-prefixed, CRC32C-checksummed `ChunkedReadResponse` frames. Native histograms and Stale NaN are supported. To enforce coverage and response-size budgets, the server validates the entire result before returning success. Split large historical migrations into time windows; see the [Migration Guide](migration.md).

## Troubleshooting Blocked Cold Reads

Each storage node reserves two dedicated status query slots shared by `status/archive` and `status/usage`. These calls access only local manifests and counters while still verifying tenant permissions, snapshot coverage, and response budgets. Even when cold-read requests saturate `resources.query_concurrency`, you can inspect `shards[].replicas[]` per node for `inFlightReads`, `joinedReads`, and `repairRequired`. When multiple requests share the same download, each request cancels independently and the underlying download is released only after the last reader exits. Download request counts are metered per participating physical replica.

With tenant cold-read metering enabled, you can reconcile deltas across three stages over a restart-free window. First confirm that `replicaCount` is complete for every slot, wait until `inFlightReads` and all in-flight queries return to zero, and then sum each stage separately.

| Stage | Request Count | Byte Count |
| --- | --- | --- |
| Tenant ledger in `status/usage` | `ledger.chargedRequestsTotal` | `ledger.chargedColdBytesTotal` |
| Grants received per physical replica in `status/archive` | `approvedRequests` | `approvedBytes` |
| Object downloads per physical replica | `requests` | `downloadedBytes` |
| Background maintenance reading raw blocks (rollups, verification, etc.) | `maintenanceRequests` | `maintenanceDownloadBytes` |

Authorization occurs before the actual object download. A disconnect between ledger charging and grant delivery to storage, or query cancellation after authorization, can cause differences among the first three rows. Failures, cancellations, and restarts must be reconciled separately. Per-replica counters follow process and binding lifecycles and cannot be subtracted across restarts. Cache hits and waiters coalesced onto an existing download are not double-charged. Background maintenance uses separate rate limits and counters.
