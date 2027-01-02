# ZeroMetrics 0.8.2 Standalone Operations Guide

Start first-time deployments on an empty volume. For authentication, quotas, OpenDAL object storage, online backup, and tenant deletion, see [Multi-Tenancy and Tiered Storage Operations](tenancy.md).

## First Deployment

Unpack the release inside local OrbStack Linux (or your target Linux host). Place the data directory on a persistent filesystem that supports exclusive file locks, atomic renames, and file/directory `fsync`. The process must be able to create, sync, rename, and delete files in that directory. Never open the same data directory from multiple processes simultaneously. Use matching binary versions and configurations on startup.

```bash
python3 scripts/tenant_dev.py --init
python3 scripts/tenant_dev.py --tenant 202
./zerometrics --check-config -c examples/standalone.yaml
./zerometrics -c examples/standalone.yaml --data-dir "$HOME/zerometrics-data"
```

Configuration validation checks fields, durations, limits, and rules. Data files, listening ports, and previously persisted tier rules are checked on actual startup. Omitted fields inherit defaults; unknown fields produce an error. Command-line flags take precedence over YAML settings. `--init` is solely for generating local walkthrough keys. Static listeners and data directories require a restart, while `log_level`, cardinality rules, exemplars, OIDC/JWT/RBAC verifiers, and query limits support live reload via `SIGHUP` or `POST /-/reload` (see [Live Hot Configuration Reload](#live-hot-configuration-reload-sighup--post--reload)). Tenant definitions in YAML are only used for initial bootstrap; on existing volumes, policies, quotas, and permissions are managed by the persistent directory and the tenant management API.

| Config Field | Default | Tuning Guidance |
| --- | --- | --- |
| `data_dir` | `data` | Relative to the process working directory. Use an absolute path in production |
| `http_addr`, `grpc_addr` | `127.0.0.1:8428`, `127.0.0.1:4317` | Listen addresses for Prometheus API + OTLP/HTTP and OTLP/gRPC respectively |
| `wal` | `sync` | Also accepts `async`; both modes share the same recovery format |
| `io_engine` | `auto` | Linux I/O engine: `auto` (probes native `io_uring` and falls back to POSIX when restricted), `uring` (requires `io_uring`), or `posix`. Overridable via `--io-engine` or `ZM_IO_ENGINE` |
| `verify_segments` | `footer_and_index` | Verifies segment footers and index checksums on startup for fast cold restarts; set to `full` for deep inspection (`--verify-segments`) |
| `segment_compression` | `auto` | `auto` (LZ4 for L0 hot segments, parallel Zstd for L1+ compacted segments), `lz4`, or `zstd` (`--segment-compression`) |
| `flush_interval` | `1s` | Target sync interval in async mode; may slip when I/O is blocked |
| `tenants[].policy.backfill_window` | `2h` | Lower bound on accepted sample timestamps (`receive_time - backfill_window`). Points exactly at the boundary are accepted; expired ranges cannot be recreated |
| `tenants[].policy.raw_retention` | `0s` | Disables automatic expiration. A finite retention must exceed `backfill_window` and cover at least `backfill_window` plus the longest rollup interval |
| `checkpoint_points`, `checkpoint_interval` | `30,000,000`, `60s` | Triggers WAL rotation when samples are present and either threshold is met or WAL reaches 1 GiB. Evaluated between batches |
| `expected_series` | `65,536` | Initial series dictionary capacity hint. Pre-size when higher cardinality is known ahead of time |
| `max_series` | `20,000,000` | Admission cap. Dictionary IDs are never reused; counts all registered label sets in the directory |
| `max_request_mib` | `32` | Limit for HTTP body / decompressed payload and decoded gRPC message size. Valid range: `1–128` |
| `max_ingest_mib` | `512` | Total memory budget for batches queued for writing. Pre-decode connection buffers are accounted separately |
| `query_concurrency` | `8` | Maximum concurrently executing queries and series lookups. HTTP queuing counts toward the PromQL timeout |
| `query_memory_mib`, `query_max_series` | `256`, `1,000,000` | Per-query sample/label byte budget passed to the engine and max matched series per selector. Engine workspace, response payload, and decompression buffers are separate |
| `query_block_cache_mib` | `2048` | Instance-wide float page cache budget, grown on demand. Long fixed-width columns stay compact as XOR deltas. Set to `0` to disable page reuse. Columns still pinned by active queries after eviction, hash tables, and scratch decode buffers are separate |
| `query_result_cache` | `true` | Reuses full or overlapping historical range results within snapshot boundaries. Disable temporarily with `--no-query-cache` while retaining storage page caching |
| `batch_queries` | `true` | Enables batched float window evaluation on type-checked PromQL expressions. Disable temporarily with `--no-batch-queries` |
| `zerolang` | `true` | Enables 73 statically verified native leaf kernels by default on Linux ARM64 and x86_64 (73×2 = 146 total). Use `--no-zerolang` for A/B comparisons |
| `tenants[].policy.tiers` | `[]` | Enable as needed; see [tiers.yaml](../../examples/tiers.yaml) |

### Acknowledgments, Retries, and Overload

Production batch sizes are bounded by both HTTP request size and WAL frame size. A large request can expand after label parsing or metadata escaping. The server estimates worst-case WAL frame size before queuing; if it exceeds the 256 MiB budget, split requests into smaller batches. Remote Write returns HTTP 413 and OTLP returns `INVALID_ARGUMENT` in this case.

1. In `sync` mode, new dictionary definitions are synced first, then sample WAL frames are appended and synced, the query-visible version is published, and finally success is returned. Concurrent writes can share a single `fsync`. Acknowledged samples are recoverable assuming underlying filesystem sync semantics hold and disks remain intact.
2. In `async` mode, WAL records are appended, visibility is published, and the request is acknowledged immediately while a background thread syncs at `flush_interval`. Rotation and graceful shutdown also sync. After a hard kill, records still in the OS page cache may survive, whereas power loss, host crash, or volume failure can lose un-flushed data. Monitor the gap between sync progress and acknowledged writes rather than treating 1 second as a strict maximum loss window.
3. On network timeout or connection reset, retry with the exact original labels, timestamps, and values. Each series retains at most one sample per millisecond. Identical retries (matching value, type, and timing details) are idempotent; conflicting samples at the same timestamp are rejected. Retries past the backfill window are still rejected by timestamp validation.
4. HTTP 503 and gRPC `UNAVAILABLE` indicate retryable overload or storage faults. HTTP responses include `Retry-After: 1`. Inspect `/-/ready` and the write queue. Use jittered backoff and avoid unbounded concurrency growth. Fix malformed payloads, conflicts, and out-of-window data before retrying.
5. Remote Write returns HTTP 204 on full success. When some samples in an otherwise valid request are rejected, it returns HTTP 400 with the first rejection reason while remaining valid samples may still have been persisted. Remote Write v2 returns `X-Prometheus-Remote-Write-{Samples,Histograms,Exemplars}-Written`; idempotent retries do not inflate physical point counts. OTLP clients must inspect `partial_success.rejected_data_points` and error messages to avoid resending an entire partially accepted batch.

### Ingestion Conventions

- Series with the same metric name are distinguished by their complete canonical label set. Labels are ordered lexicographically by name bytes; empty values are treated as absent; duplicate label names are rejected. Each series allows up to 256 labels and at most 65,535 bytes in canonical encoding. Both names and values support UTF-8; use PromQL quoted syntax for special characters.
- Remote Write accepts `Content-Type: application/x-protobuf` with `Content-Encoding: snappy` or `zstd` (bounded streaming Zstd decompression supported since v0.8.0; decompression bombs return HTTP `413` and unsupported/stacked encodings return HTTP `415`). Remote Write v2 adds `proto=io.prometheus.write.v2.Request`. Exemplars are supported across Remote Write v1/v2 and OTLP (controlled by `exemplars.mode`: `store`, `drop`, or `reject`), with v2 returning the exact count in `X-Prometheus-Remote-Write-Exemplars-Written`. Custom-bucket native histograms require v2. For edge collection, pair with [ZeroAgent 0.8.2](zeroagent.md)'s default RW v2 + Zstd outbound pipeline.
- OTLP preserves original metric names. Resource attribute `service.name` maps to `job` (or `namespace/service` when `service.namespace` is set), `service.instance.id` maps to `instance`, and other resource attributes receive the `resource_` prefix. Instrumentation scope name, version, schema URL, and scope attributes are preserved. Data point attributes keep their original names and must not collide with generated labels.
- Supported OTLP types include Gauge, Sum, explicit-bucket and exponential Histograms, and Summary. Summaries expand into count, sum, and quantile series; a conflict in any member rejects the entire input point. OTLP end timestamps align to milliseconds while preserving nanosecond start/end precision separately; distinct nanosecond points within the same millisecond conflict.
- Delta points require a start timestamp strictly earlier than the end timestamp. Contiguous intervals accumulate continuously; gaps, staleness markers, or histogram layout changes reset the accumulation baseline. Overlapping intervals are rejected. Backfilling a gap immediately updates subsequent queries based on repaired chronological order. A single label set cannot switch between Delta and Cumulative temporality. Use distinct metric names or labels for different sources, units, or semantics.

## Tiering and Downsampling

Each tier reads directly from raw data and aligns windows to the UTC Unix timeline. Windows are half-open `[start, end)`, emitted with the right endpoint as their timestamp; currently open windows are not returned. Every tier requires a unique `name`, a positive `interval`, and a `retention` covering at least one window. Tier intervals do not need to be multiples of one another.

Each rule's `metric` is a full-match regular expression against the metric name, evaluated in configuration order (first match wins). Omitting `group_by` retains all raw labels; an explicit `[]` aggregates everything into one group. Use `kind` to declare the metric type explicitly—especially helpful for Remote Write v1 inputs that carry no metadata. When `stats` is omitted, defaults are chosen by type:

| Metric Type | Default Stats |
| --- | --- |
| `gauge` | `min`, `max`, `sum`, `count`, `last`, `last_time` |
| `counter` | `first`, `first_time`, `last`, `last_time`, `increase`, `resets`, `count` |
| `histogram`, `gaugehistogram` | `histogram`, `count`, `sum` |
| other or unknown | `min`, `max`, `sum`, `count`, `last` |

`first_time` and `last_time` are Unix seconds. Counters resolve resets and pre-window baselines per raw series before summing across instances. `increase` records observed deltas without PromQL window extrapolation. Counter histograms store incremental window distributions; gauge histograms retain the last distribution. Direct histogram merging requires identical bucket layouts and zero thresholds; incompatible layouts return an error on query or maintenance and record the reason in status endpoints. Isolate heterogeneous layouts with separate labels or rules in production.

For example, with [tiers.yaml](../../examples/tiers.yaml) enabled, you can query:

```promql
max_over_time(cpu_usage:zm:five:max[24h])
sum by (service) (requests_total:zm:five:increase)
histogram_quantile(0.95, latency_seconds:zm:five:histogram)
```

Account for PromQL's default 5-minute lookback when querying historical windows. When a tier interval exceeds the lookback delta, align query steps and timestamps to window boundaries or use explicit range selectors. Rollup series are exposed under `<metric>:zm:<tier>:<stat>`—reserve this naming convention for derived metrics. Expiring raw data does not automatically substitute rollup points in raw queries.

Backfills invalidate any affected windows. Already-running queries keep reading the old snapshot while new queries recompute on demand. Raw data becomes eligible for expiration only after checkpoints cover the source range and dependent windows are materialized. Retention controls query visibility; physical deletion may trail behind due to queuing or open snapshots. Always back up before modifying rules. Existing tiers cannot have their rules, intervals, or storage types altered or removed in place. Create a new tier name for new semantics and inspect `tier_since` and `incomplete_before_ms`. Object-backed tiers retain required local source data until remote versions are verified; see the [OpenDAL example](../../examples/object-storage.yaml) for a two-tenant setup.

## Diagnostics and Monitoring

```bash
base=http://127.0.0.1:8428
curl -fsS "$base/-/healthy"
curl -fsS "$base/-/ready"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tsdb"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/tiers"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/queries"
curl -fsS -H @run/local/auth/101.operate.headers "$base/api/v1/status/config"
curl -fsS -H @run/local/auth/101.platform.headers "$base/metrics"
curl -fsS -H @run/local/auth/101.archive.headers "$base/api/v1/status/archive"
```

`/-/healthy` reports process liveness. `/-/ready` verifies storage health and background threads; normal requests are rejected during startup recovery. If readiness fails, stop routing new writes to the instance and preserve logs and the existing data directory for investigation.

- `status/tsdb` reports dictionary cardinality, top 20 high-cardinality metrics and labels, blocks, WAL, merge backlog, and storage errors. `status/tiers` reports windows per tier, oldest backlog timestamp, active tasks, on-demand recomputation counts, and recent errors.
- `status/queries` returns up to 100 active queries and the 100 most recent slow queries (1-second default threshold). Both threshold and history length are configurable, listing redacted expressions, queue/execution times, time ranges, response sizes, and statuses per tenant. See [Query Analysis, Cancellation, and Governance](queries.md). `status/config` redacts all directory paths, secret references, and URL credentials/query tokens while isolating results strictly to the calling tenant. `status/buildinfo` reports both Prometheus compatibility version and ZeroMetrics version separately.
- Discovery and helper endpoints include `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<label>/values` (with Prometheus 3.x `U__` UTF-8 label decoding), `/api/v1/metadata`, `/api/v1/format_query`, `/api/v1/parse_query`, and `/api/v1/query_exemplars`; queries accept `X-Prometheus-Use-Start-Timestamps: true` to enable Start Timestamps semantics. Narrow scans with `match[]` and time bounds. Grafana probes to `/api/v1/rules` return an empty set.
- `POST /api/v1/admin/tsdb/checkpoint` triggers and awaits a checkpoint, returning the latest checkpoint number. Intended for maintenance only—do not invoke per write request.

The table below omits the `zerometrics_` metric prefix. `_total` metrics are per-process counters. Progress gauges include recovered baselines; compare counters within the same process lifecycle after restart.

| Category | Metrics |
| --- | --- |
| Service | `up`, `uptime_seconds`, `recovery_seconds`, `index_recovered_series`, `zerolang_enabled`, `storage_errors_total` |
| Ingest | `series`, `samples_inserted_total`, `samples_recovered`, `samples_durable`, `samples_rejected_total`, `samples_duplicate_total`, `samples_late_total` |
| Queue & Commit | `queue_requests`, `queue_bytes`, `queue_rejections_total`, `group_wait_seconds_total`, `group_wait_max_seconds`, `commits_total`, `commit_seconds_total`, `commit_max_seconds` |
| WAL | `wal_active_bytes`, `wal_appended_bytes_total`, `wal_syncs_total`, `wal_sync_seconds_total`, `wal_sync_max_seconds`, `wal_sync_duration_seconds` (histogram), `wal_periodic_gap_seconds`, `wal_periodic_max_gap_seconds`, `wal_periodic_missed_total`, `rotation_max_seconds` |
| Checkpoint & Compaction | `checkpoint_pending`, `checkpoints_total`, `head_points`, `head_bytes`, `block_points`, `block_bytes`, `blocks`, `merges_total`, `merge_pending_bytes`, `merge_oldest_seconds` |
| Tiering | `tier_bytes`, `tier_windows`, `tier_pending_windows`, `tier_eligible_windows`, `tier_oldest_seconds` (labeled by `tier`) |
| Queries | `queries_total`, `queries_active`, `queries_slow_total`, `query_errors_total`, `query_seconds_total`, `range_cache_hits_total`, `range_cache_shift_hits_total`, `range_cache_bytes` |
| Native `io_uring` | `io_uring_enabled`, `io_uring_submissions_total`, `io_uring_enters_total`, `io_uring_read_ops_total`, `io_uring_read_bytes_total`, `io_uring_write_ops_total`, `io_uring_write_bytes_total`, `io_uring_fsync_ops_total`, `io_uring_fadvise_ops_total`, `io_uring_fallbacks_total` |
| Batch Evaluation | `batch_queries_total`, `batch_fallbacks_total`, `query_block_hits_total`, `query_block_misses_total`, `query_block_cache_bytes` |

To benchmark a specific query with and without batch evaluation, disable the range result cache on both instances, use independent copies of the same checkpoint, and pass `--no-batch-queries` to one instance while keeping expression, data version, timestamps, and step identical. To isolate the effect of machine-code kernels, keep batch evaluation enabled and pass `--no-zerolang` on one side. All three flags are orthogonal.

ZeroMetrics 0.8.2 enables **73** statically verified Zerolang leaf kernels by default on both Linux ARM64 and x86_64 (**146** dual-architecture leaf functions total, +12 dual-arch leaves over v0.8.1's 61×2), covering `MIN2` byte-plane transpose, `ZeroAgent` SIMD parsers, `SCALED_DOD` float codecs, batch ingest, checkpointing and variable-width column codecs, postings set operations, ASCII/JSON scanning, replica merging, native histogram Kahan combining, and 0-ULP vectorized PromQL SoA evaluation (see the [Zerolang Optimization & Benchmark Report (PDF)](../zerolang-optimization-report-en.pdf) for the historical v0.7 61×2 baseline study). Building with `--features profile-kernels` exposes `zerometrics_zerolang_calls_total` to inspect actual kernel dispatches; always use a standard release build for formal benchmarks.

### v0.8.2 Zerolang SIMD Expansion (73×2 Leaves) Operational Reference

| Group | New Leaves (+12×2) | Accelerated Components & Paths | Verified Gain (OrbStack `aarch64`, 0-ULP) |
| --- | --- | --- | --- |
| **#1 `MIN2` Transpose** | `transpose_u32/u64`, `untranspose_u32/u64` | `zm-storage` `MiniPageBuilder::finish` / `MiniPageView::decode` | Finish **4.31×–5.15×** (`458.8–541.6 M/s`); Decode **1.43×–2.15×** (`362.7–760.9 M/s`) |
| **#2 `ZeroAgent` Parsers** | `find_delim4`, `parse_u64_digits` + `zm_ascii` | First Zerolang SIMD acceleration in `zm-agent` parsers | Graphite **1.55×–1.99×** (`783.1+ MiB/s`); Influx **1.27×–1.30×**; PromText **1.20×**; OpenTSDB **1.10×**; RW v1 proto **1.01×** |
| **#3 `SCALED_DOD`** | `scaled_dod_check`, `scaled_dod_reconstruct` | `zm-storage` 1,024-pt float column codec | Encode **1.13×–1.31×** (`286.6 M/s`); Decode **1.10×–1.60×** (`237.0 M/s`) |
| **#4 `PromQL` SoA** | `dense_extrema`, `dense_binop_f64`, `dense_welford` | `zm-promql` `dense_welford_finite` / `accumulate_extrema` / pointwise ops | `dense_welford_finite` **1.78×** (end-to-end `stddev` **1.26×**); `accumulate_extrema` **1.24×–1.48×** (`5.4 G/s`); pointwise **1.00×–1.07×** |
| **#5 Native Histogram** | `hist_combine_kahan` | `zm-promql` `HistAccumulator::add` (Kahan `sum`/`avg`) | Kahan `sum` **2.08×–2.71×** (`130–145 µs`); Kahan `avg` **1.41×–1.42×**; uncompensated `add`/`sub` **1.00×** |

`batch_fallbacks_total` only increments for requests that entered batch evaluation and subsequently fell back to the general engine. Complex expressions or requests asking for query stats bypass batch evaluation directly. Page cache hits are counted per page read; a single query may touch multiple pages. On memory-constrained hosts, tune `query_block_cache_mib` alongside container limits, ingest spikes, and observed hit ratios, reserving separate headroom for cache, concurrent query workspaces, and write buffers.

When diagnosing ingest latency, correlate client-side end-to-end latency percentiles against server-side sync wait, queue depth, and merge age. The PromQL expression below counts WAL syncs slower than 100 ms per instance over the last 5 minutes (a single sync may cover multiple grouped requests):

```promql
increase(zerometrics_wal_sync_duration_seconds_count[5m])
  - ignoring(le) increase(zerometrics_wal_sync_duration_seconds_bucket{le="0.1"}[5m])
```

In `async` mode, `samples_recovered + samples_inserted_total - samples_durable` estimates published samples not yet confirmed synced. WAL rotation also syncs and advances durability progress. `wal_periodic_gap_seconds` measures only intervals between completed background periodic syncs (starting from thread launch, including idle time before the first write); rotation syncs may occur between periodic syncs. Evaluate `wal_periodic_missed_total`, durable sample counts, and sync latencies together to detect sustained backlog.

`tier_pending_windows` includes windows not yet closed, whereas `tier_eligible_windows` counts only windows ready to materialize. If `tier_eligible_windows` grows continuously, inspect `lastError` along with disk and CPU headroom.

## Offline Backup and Restore

ZeroMetrics 0.8.2 permanently maintains in-place read compatibility for tenant-scoped volumes written by `>= v0.7.0` (`MINI`/`MIN2` dual-read and transparent compaction upgrade; see [Storage Upgrade Compatibility](upgrade.md)). Changing WAL mode, I/O engine, or the `zerolang` toggle does not alter tenant identity. Under the root data directory, `directory/TENANTS`, `directory/AUDIT.log`, and `directory/LEDGER.{snap,log}` hold authoritative tenant records, audit logs, and sharded quota ledgers, while each tenant stores its dictionary, segments, manifest, exemplars, and WAL under `shards/0000/tenants/<id>`. For online single-tenant backup and restore, see [Standalone Backup and Restore](tenancy.md#standalone-backup-and-restore).

1. Pause upstream writes and verify the write queue has drained. Trigger a checkpoint, send `SIGTERM`, and wait for a clean exit.
2. Back up the entire data directory, configuration, and the SHA-256 digest of the running binary. Checkpoints, dictionaries, and WAL segments share a common version boundary; copying only a subset does not yield a valid backup. Keep independent copies. When object tiers are enabled, copying the local volume alone cannot recover evicted raw blocks or rollups—you must preserve all referenced remote objects, bindings, credentials, and encryption keys, or create an independent tenant backup.
3. Restore into a clean empty directory and start with the same version and configuration. Verify `/-/ready`, recovered point counts, recent and historical queries, and read/write health using a dedicated probe series. Check clock skew before resuming upstream traffic.
4. After an unexpected crash, restart directly against the original directory. The server validates manifests, dictionaries, pages, and WAL files, discarding only incomplete trailing appends in the active WAL. Checksum errors in committed records or data blocks prevent startup—preserve the directory for forensics and restore from a known-good backup rather than manually truncating logs, deleting manifests, or splicing directories.
5. On out-of-space or disk write errors, check filesystem free space, permissions, kernel logs, and the last checkpoint. Preserve the current directory, resolve the underlying storage issue, and restart. Retry any batches that did not receive a definitive response and reconcile by timestamp and content.

## Native `io_uring`, Segment Verification, Compression, and Package Paths

### `--io-engine` and `io_uring` Runtime Tuning

- **Precedence**: CLI `--io-engine auto|uring|posix` (accepting `io_uring` and `io-uring` aliases) overrides environment variable `ZM_IO_ENGINE`, and both override the YAML `io_engine` field.
- **Locked memory & file descriptors**: Linux `io_uring` requires adequate locked memory and file descriptor limits. In production, configure `LimitMEMLOCK=infinity` and `LimitNOFILE=1048576` in systemd units, and `ulimits.memlock: unlimited` in container specs.
- **Monitoring & fallback troubleshooting**: Watch `zerometrics_io_uring_enabled` (expected `1`), batch submission efficiency `rate(zerometrics_io_uring_submissions_total[5m]) / rate(zerometrics_io_uring_enters_total[5m])`, and `zerometrics_io_uring_fallbacks_total` (expected `0` under healthy operation) on `/metrics`. If a container seccomp profile blocks `io_uring_setup`, default `auto` mode logs a warning and falls back gracefully to POSIX, whereas explicit `--io-engine uring` fails fast at startup so misconfigurations surface immediately.

### `--verify-segments` and `--segment-compression`

- **`--verify-segments footer_and_index|full`** (YAML `verify_segments`, default `footer_and_index`): `footer_and_index` validates segment footers and index integrity on startup (~103–133 ms cold restart at 1M series). After storage media incidents, pass `--verify-segments full` temporarily on restart to perform a full-page checksum sweep.
- **`--segment-compression auto|lz4|zstd`** (YAML `segment_compression`, default `auto`): `auto` uses LZ4 for L0 hot segments to maximize ingest throughput and automatically switches to parallel Zstd during L1+ compaction to minimize disk footprint. Set `zstd` explicitly when disk space is tightly constrained, or `lz4` to prioritize minimal decompression CPU.

### Standard Directory Layout for System Packages (`.deb` / `.rpm` / `install.sh --systemd`)

Installing via the official `.deb`, `.rpm`, or `scripts/install.sh --systemd` establishes the following standard operational paths:

| Purpose | Standard Path |
| --- | --- |
| Binaries | `/usr/bin/{zerometrics,zm-storage,zm-insert,zm-select,zm-ops,zeroagent,zmmigrate}` (`/usr/local/bin` by default for `install.sh`; `zeroagent` also ships as an independent package) |
| Main config | `/etc/zerometrics/zerometrics.yaml` (local edits preserved across package upgrades) |
| Environment file | `/etc/default/zerometrics` (defaults to `ZM_IO_ENGINE=auto`, `RUST_LOG=info`) |
| Data & log directories | `/var/lib/zerometrics`, `/var/log/zerometrics` (owned by `zerometrics:zerometrics`) |
| systemd service units | `/lib/systemd/system/zerometrics.service` (`/usr/lib/systemd/system/` on RPM) plus cluster role units `zerometrics-{storage,insert,select}.service` |

## Embedded Web UI, Exemplars, Cardinality Limits, and Live Hot Reload

### Embedded Single-Binary Web UI (Zero External CDN)

- Served directly from the binary at `GET /`, `GET /ui`, and `GET /ui/` with strict **SHA-256 CSP** (zero `'unsafe-inline'`, `object-src 'none'`) and zero external script, font, or stylesheet URLs (100% air-gapped ready), without interfering with `/api/v1/*`, `/v1/metrics`, `/-/healthy`, `/-/ready`, `/-/reload`, or `/metrics`.
- Features dark/light theming, optional `X-Scope-OrgID` and Bearer token inputs stored in browser `sessionStorage`, and 5 built-in views: **PromQL Explorer** (instant/range/exemplars queries, metric/label autocomplete, interactive SVG line chart with crosshair & legend), **Cardinality Analyzer** (`/api/v1/status/tsdb` + `/api/v1/status/cardinality`), **Queries** (active & slow queries with 1-click Cancel), **Cluster & Archive** (ring topology, reshard progress, discovery peers, archive & usage), and **Config & Reload** (sanitized YAML view & live reload).

### Exemplars, TSDB Status, and Granular Cardinality Protection

- **Exemplars**: Bounded circular exemplar store (`exemplars: { mode: store|drop|reject, max_entries: 100000, retention: 6h }`) atomically persisted to `exemplars.bin`. Accepts exemplars from Remote Write v1/v2 and OTLP HTTP/gRPC (hex-encoding `trace_id`/`span_id`) and serves Prometheus-spec JSON on `GET/POST /api/v1/query_exemplars`.
- **TSDB & Cardinality Status**: `GET /api/v1/status/tsdb?limit=10` returns Prometheus-spec `headStats`, `seriesCountByMetricName`, `labelValueCountByLabelName`, `memoryInBytesByLabelName`, and `seriesCountByLabelValuePair`. `GET /api/v1/status/cardinality` exposes active cardinality limits, rejection counts, and top offending metrics/labels.
- **Per-Series Isolation**: `cardinality` supports `max_series_per_metric`, `max_values_per_label`, `max_label_names_per_series`, `max_label_value_len`, plus per-metric (`metric_limits`) and per-label (`label_limits`) overrides—rejecting runaway series cleanly without starving healthy metrics in the same batch or existing series.

### Live Hot Configuration Reload (`SIGHUP` + `POST /-/reload`)

- Reload live settings without restarting by sending `SIGHUP` or calling authenticated `POST /-/reload` (empty body reloads `--config` from disk; optional `<= 4 MiB` JSON/YAML patch body applies targeted runtime updates). Concurrent reloads serialize behind a mutex and strictly **validate before swap**: invalid configs or attempts to toggle `trusted_gateway_mtls` live return HTTP `400`/`413`/`422` and leave live state untouched.
- Hot-reloads `log_level` (via `tracing_subscriber::reload`), `cardinality` limits, `exemplars` mode/retention/capacity, OIDC/JWT/RBAC verifiers (preserving warm JWKS caches), and `slow_query_ms` / `query_timeout_ms` / `query_history`.
- Exposes Prometheus metrics: `zerometrics_config_last_reload_successful`, `zerometrics_config_last_reload_success_timestamp_seconds`, `zerometrics_config_reloads_total`, `zerometrics_exemplars_{stored,ingested,dropped,rejected}_total`, and `zerometrics_cardinality_rejected_{metric,label,shape}_total`.
