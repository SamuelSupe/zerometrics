# ZeroAgent 0.8.2 Metric Collector & Operations Guide

`zeroagent` is the lightweight, high-throughput metric collection and forwarding agent for **ZeroMetrics 0.8.2** (matching and advancing beyond `vmagent`). It is engineered for large-scale Prometheus scraping, multi-protocol push ingestion, edge stream aggregation, and zero-loss buffered Remote Write delivery.

`zeroagent` depends strictly on the leaf crate `zm-core` (leveraging `zm-core`'s statically verified Zerolang SIMD parser leaves for the first time in v0.8.2)—with **zero** dependency on `zm-storage`, `zm-promql`, `zm-cluster`, or `zm-http`—producing a compact standalone binary (`/usr/bin/zeroagent`, **11.52 MiB** stripped, 45% smaller than `vmagent-prod`) with minimal RSS overhead and deterministic tail latency on both edge nodes and high-cardinality clusters.

---

## 1. Architecture Overview & Pipeline

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                    Pull Scraping & Multi-Protocol Push                  │
  │  Pull (6 SDs: Static/File/HTTP/DNS/K8s/Consul + Consistent-Hash Shard)  │
  │  Push (RW v1/v2 · OTLP HTTP/gRPC · InfluxDB · Graphite TCP · OpenTSDB)  │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Stage 1/2 Relabeling (relabel_configs -> metric_relabel_configs)       │
  │  All 15 actions + live /relabel-debug step-by-step tracer               │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Edge Governance: Stream Aggregation · Dedup · Per-Metric Cardinality   │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  Stage 3 Per-URL Isolated Fanout (write_relabel_configs + tenant_label) │
  │  Each Remote Write URL owns an isolated dual-tier queue:                │
  │    [Bounded Memory Queue] ──spill──> [ZMSPOOL1 Disk Spool (io_uring)]   │
  │  Wire Protocol: Prometheus Remote Write v2 (symbols + Zstd) / v1 Snappy │
  └─────────────────────────────────────────────────────────────────────────┘
```

### Key Highlights

- **Ultra-Lightweight Footprint**: No storage engine or PromQL overhead; a single process handles tens of thousands of scrape targets and millions of active series.
- **Drop-In `prometheus.yml` Compatibility**: Reuse existing Prometheus scrape jobs, service discoveries, and relabel rules directly.
- **Native Remote Write v2 + Zstd**: Uses deduplicated `symbols` string tables while preserving `start_timestamp`, Native Histograms, Exemplars, and metric metadata with dramatically lower wire bandwidth than RW v1 + Snappy.
- **Zero-Loss Outage Buffering**: Per-destination `ZMSPOOL1` segmented disk spools backed by native Linux `io_uring` (with automatic POSIX fallback) and explicit `ack`/`nack` delivery semantics survive downstream outages and restarts without dropping buffered batches.
- **Multi-Tenant Routing & Edge Cardinality Isolation**: Isolates runaway metrics or label explosions per series without starving healthy metrics, and splits batches dynamically by `tenant_label` into `X-Scope-OrgID` headers.

---

## 2. Feature Parity & Bare-Metal Comparison vs `vmagent`

| Capability | `zeroagent` (ZeroMetrics 0.8.2) | `vmagent` (VictoriaMetrics v1.159.0) |
| --- | --- | --- |
| **Runtime & Memory Profile** | Pure Rust + `zm-core` + Zerolang SIMD parser leaves (**11.52 MiB** stripped, no GC pauses, predictable latency) | Go (**20.93 MiB** stripped, garbage-collected) |
| **Prometheus Remote Write v2** | **First-class native support** (`symbols` deduplication + Zstd/Snappy + `start_timestamp` + Native Histograms + Exemplars + metadata, with zero-loss HTTP 415 `Zstd → Snappy` auto-downgrade) | Primarily RW v1 and VM-proprietary extensions |
| **Persistent Disk Spool** | **`ZMSPOOL1` segmented frame store** (per-frame CRC32, `O_NOFOLLOW` symlink safety, strict `max_disk_usage` eviction, native Linux `io_uring` with automatic POSIX fallback) | `persistentqueue` (standard POSIX file I/O) |
| **`prometheus.yml` Compatibility** | Drop-in support for `global`, `scrape_configs`, `relabel_configs`, `metric_relabel_configs`, `remote_write` | Broad scrape & relabel compatibility |
| **Service Discovery (SD)** | **6 core SDs**: Static, File, HTTP, DNS, Kubernetes, Consul | Broad cloud & standard SDs |
| **Horizontal Scrape Sharding** | Consistent-hash sharding (`members_count` / `member_num` / `replication_factor`) with zero-config `POD_NAME` ordinal parsing in Kubernetes StatefulSets | `-promscrape.cluster.*` sharding |
| **Relabel Engine & Debugger** | **All 15 actions** (incl. `keep_metrics`/`drop_metrics`/`keep_if_equal`/`drop_if_equal`), ReDoS-bounded regex compilation, interactive `/relabel-debug` trace | Extended relabeling + `/target-relabel-debug` |
| **Multi-Protocol Push Ingest** | RW v1/v2, OTLP HTTP/gRPC, InfluxDB v1/v2, Graphite TCP, OpenTSDB HTTP | Multiple push protocols |
| **Edge Stream Aggr & Dedup** | Native `stream_aggr` (9 outputs incl. `quantiles(phi)` + `drop_input`) and `dedup_min_scrape_interval` | `-streamAggr.*` and deduplication |
| **Edge Cardinality Guard** | Native `cardinality` limits isolating runaway metrics/labels without impacting healthy series | Cardinality limiter |
| **Kubernetes Operator Integration** | Native `ZeroMetricsCluster` `spec.agent` provisioning auto-wired to `http://<cluster>-insert:8428/api/v1/write` with zero-restart hot reload | Separate `VMAgent` CRD |

### Bare-Metal Benchmark Summary (`ZeroAgent 0.8.x` vs `vmagent-prod v1.159.0`)

Measured back-to-back on OrbStack Linux `aarch64` (pinned to 4 threads, `queues=8`, `max_block_samples=10000`; full 6-workload matrix and objective boundaries in the [Full-Stack Comparison Guide](vs-victoriametrics.md)):

| Benchmark / Metric | `vmagent-prod v1.159.0` | `ZeroAgent 0.8.0` (`197ae34`) | `ZeroAgent 0.8.1` (`2263390`+) |
| --- | ---: | ---: | ---: |
| **Stripped Binary Size** | 20.93 MiB | **11.52 MiB (-45%)** | **11.52 MiB (-45%)** |
| **A1a 50k@1s Raw Pull · CPU / RSS** | 0.81s · 69.7 MiB | 0.50s · 67.5 MiB | **0.32s (2.53× less CPU)** · **52.8 MiB** |
| **A1b 400k@2s Pull (RW v2 Zstd) · CPU / Wire** | 2.63s · 20.74 B/s (RW v1) | 2.04s · 1.85 B/s | **0.78s (3.37× less CPU)** · **1.85 B/s (11.2× less wire)** |
| **A2 Push RW v1→v1 · Rate / CPU / RSS / p99** | **39.74M s/s** · 21.2s · 35.6M · 4.0ms | 9.09M · 26.5s · 24.5M · 8.7ms | **34.58M s/s (3.80×)** · **12.9s (1.64× less CPU)** · **29.4M** · **5.3ms** |
| **A2 Push RW v2→v2 Zstd · Rate / CPU / RSS / p99** | — | 7.57M · 27.9s · 22.8M · 9.4ms | **37.90M s/s (5.01×)** · **14.2s** · **19.7M** · **4.2ms** |
| **A2 OTLP HTTP / Influx / OpenTSDB Push** | 9.15M / 11.46M / 7.14M s/s | 2.75M / 3.40M / 3.02M s/s | **11.72M (+28%) / 11.80M (+3%) / 10.94M (+53%) s/s** (**2.25×–2.75×** less RSS) |
| **A3 100-Tenant Split · Rate / Peak RSS / p99** | — | 1.95M s/s · 1,500 MiB · 319ms | **6.61M s/s (3.40×)** · **61.8 MiB (-24.3× RSS)** · **16.8ms** |
| **A5 1→4 Fanout (1 target 503-spooled, `uring`)** | — | 4.10M s/s · p99 28.1ms | **8.52M s/s (0 HOL loss)** · **p99 19.4ms** |
| **A6 20k `file_sd` Active After Reload / `/targets`** | — | `active=0` (`STALE_NAN` storm) · 76.3ms | **`active=2,523` (0 storm)** · **14.8ms (5.14×)** |

### v0.8.2 ZeroAgent First Zerolang SIMD Parser Acceleration (73×2 Expansion, `41b6e3c` + `a1990e7`)

**ZeroAgent 0.8.2** introduces ZeroAgent's first Zerolang SIMD acceleration by wiring `zm-core`'s dual-arch statically verified `find_delim4`, `parse_u64_digits`, and existing `zm_ascii` leaves directly into `crates/zm-agent` (verified by guard-page C suite `leaves_v8_agent.c`), while keeping short-token scans inline (`UTF8_SIMD_MIN_BYTES = 64`) to eliminate FFI overhead. Verified 0-ULP sample-exact A/B results on OrbStack Linux `aarch64` (`--release --locked`):

| Parser (`crates/zm-agent`) | Wired Zerolang SIMD Primitives | Verified Release A/B Speedup (`aarch64`, 0-ULP) |
| --- | --- | --- |
| **`parse_graphite_lines`** | Whole-body ASCII/UTF-8 check + `find_delim4` delimiter scan + `parse_u64_digits` | **1.55×–1.99×** (**`783.1+ MiB/s`**) |
| **`parse_influx_lines`** | Whole-body ASCII fast path + `find_delim4` field/tag scanning + integer parsing | **1.27×–1.30×** (**`472.3 MiB/s`**) |
| **`parse_text_exposition`** (50k lines) | Whole-body `validate_utf8` + `split_lines` + numeric parse + inline short-token scans | **1.20×** (`9.48 → 7.92 ms`) |
| **`parse_opentsdb_telnet`** | SIMD whitespace/newline scanning + timestamp digit parsing | **1.10×** |
| **`decode_rw_v1_proto`** | Length-gated SIMD UTF-8 validation (`>= 64 B`) | **1.01×** (zero regression) |

### v0.8.1 Engine Optimizations & Reliability Highlights (`26556f0`, `d698e14`)

- **Flat Byte-Arena `FlatBatch` & Zero-`prost` Streaming Codecs**: Reduces hot-path per-sample heap allocations to **0** (RW v1 decode `128.5 → 18.9 ns`, RW v2 decode allocs `13.25 → 0.00/sample`), encodes Exemplars and Native Histograms inline on the fast path, and accelerates OTLP/InfluxDB/OpenTSDB/Graphite ingestion.
- **Validated RW v1/v2 Pass-Through with Exact Parity (`d698e14`)**: Validates and forwards matching compressed payloads without re-encoding when no edge transforms are active; enforces `obs >= direct_encode_threshold` to preserve micro-batch coalescing and transparently falls back to canonical decode/encode for RW v1 custom-bucket histograms (`schema == -53`), unsorted/duplicate labels, and over-limit exemplars.
- **32-Shard StreamAggr/Dedup & SplitMix64 Reservoir RNG (`d698e14`)**: Eliminates global mutex contention with 32 fingerprint shards, zero-alloc streaming `Xxh3` group keys, O(1) window swaps, and an unbiased **SplitMix64** quantile reservoir RNG free of power-of-two low-bit modulo bias.
- **Bounded Multi-Tenant Fanout, Shared Encoding & Zero-`STALE_NAN` Hot Reload**: Lock-free tenant partitioning with a global uncompressed buffered-bytes cap slashes 100-tenant RSS **-24.3×**; identical-spec multi-URL destinations share O(1) `Bytes::clone()` payloads with async spool offload (`ZMSPOOL1` 256 KiB read-ahead + single durable cursor fsync); hot reload preserves dynamic SD snapshots until the fresh poll completes, eliminating the 20k-target `STALE_NAN` storm and speeding up `/api/v1/targets` **5.1×**.

---

## 3. CLI Flags & Configuration Reference

### 1. CLI Flags

| Flag | Default | Description |
| --- | --- | --- |
| `--config <path>` | Required | Path to the YAML configuration file (Prometheus-compatible + `zeroagent` extensions) |
| `--http-addr <addr>` | `0.0.0.0:8429` | HTTP listen address for Web UI, diagnostics, push ingest, `/metrics`, health probes, and hot reload |
| `--grpc-addr <addr>` | Unset (optional) | OTLP/gRPC push receiver address (e.g. `0.0.0.0:4317`) |
| `--spool-dir <path>` | `/var/lib/zeroagent/spool` | Root directory for per-destination `ZMSPOOL1` persistent disk spools |
| `--io-engine <auto\|uring\|posix>` | `auto` | Linux disk I/O engine: `auto` (prefers `io_uring`, falls back to POSIX when restricted), `uring`, or `posix` |
| `--cluster-members-count <N>` | `1` | Total number of `zeroagent` instances participating in scrape sharding |
| `--cluster-member-num <K>` | Auto-derived from `POD_NAME` | Zero-based shard ordinal (`0..N-1`); auto-parsed from trailing `-<ordinal>` in `POD_NAME` when omitted |
| `--cluster-replication-factor <R>` | `1` | Number of agent replicas scraping each target (`1 <= R <= N`) |
| `--check-config` | `false` | Validate YAML schema, URLs, regexes, sharding bounds, and limits, then exit |

### 2. Top-Level YAML Structure

```yaml
http_addr: "0.0.0.0:8429"
grpc_addr: "0.0.0.0:4317"            # Optional: enable OTLP/gRPC
# graphite_addr: "0.0.0.0:2003"      # Optional: enable Graphite TCP
spool_dir: /var/lib/zeroagent/spool
log_level: info
io_engine: auto

global:
  scrape_interval: 15s
  scrape_timeout: 10s
  external_labels:
    cluster: prod-us-east-1
    agent: zeroagent

cluster:
  members_count: 1
  # member_num: 0                    # Leave unset in K8s StatefulSets to auto-parse POD_NAME
  replication_factor: 1

dedup_min_scrape_interval: 15s       # Optional edge deduplication window

cardinality:
  max_series_per_metric: 100000
  max_values_per_label: 50000

stream_aggr: []
scrape_configs: []
remote_write: []
```

Validate before starting or reloading:

```bash
zeroagent --check-config --config /etc/zeroagent/zeroagent.yaml
```

---

## 4. Drop-In `prometheus.yml` Compatibility & Migration

`zeroagent` directly parses standard Prometheus scrape and remote-write sections:

1. **Directly Reusable Sections**: `global` (`scrape_interval`, `scrape_timeout`, `external_labels`), `scrape_configs` (`job_name`, `metrics_path`, `scheme`, `honor_labels`, `honor_timestamps`, `sample_limit`, `target_limit`, `label_limit`, `basic_auth`, `bearer_token`/`bearer_token_file`, `tls_config`, all 6 `*_sd_configs`, `relabel_configs`, `metric_relabel_configs`), and `remote_write` (`url`, `write_relabel_configs`, `basic_auth`, `bearer_token`/`bearer_token_file`, `tls_config`, `send_exemplars`, `send_native_histograms`).
2. **Recommended `zeroagent` Upgrades**:
   - Set `remote_write[].protocol: v2` and `compression: zstd` when pushing to ZeroMetrics 0.8.2 for maximum compression and full Native Histogram / Exemplar / Start Timestamp fidelity (if a legacy downstream returns HTTP 415 for Zstd, `zeroagent` automatically downgrades to Snappy without losing batches).
   - Configure `spool_dir` and `remote_write[].max_disk_usage` (e.g., `1073741824` = 1 GiB) to absorb downstream maintenance windows cleanly.
   - Enable `cardinality` guardrails and optional `stream_aggr` rules to protect downstream TSDB capacity at the edge.
3. **Verify Before Cutover**: Run `zeroagent --check-config --config prometheus.yml`, then inspect `/targets` and `/relabel-debug` to confirm target discovery and relabel parity.

---

## 5. Six Service Discoveries & Least-Privilege Kubernetes RBAC

All 6 service discoveries reload live without restarting `zeroagent`:

1. **`static_configs`**: Static host:port targets with optional labels.
2. **`file_sd_configs`**: Watches local JSON/YAML target files (supporting globs and refresh intervals).
3. **`http_sd_configs`**: Polls HTTP JSON target endpoints with TLS/auth support.
4. **`dns_sd_configs`**: Discovers peers dynamically from DNS `SRV`, `A`, and `AAAA` records.
5. **`kubernetes_sd_configs`**: Connects natively to the Kubernetes API Server for `node`, `service`, `endpoints`, `endpointslice`, `pod`, and `ingress` roles.
6. **`consul_sd_configs`**: Discovers services and health metadata from Consul Catalog.

### Kubernetes Pod Discovery Example

```yaml
scrape_configs:
  - job_name: kubernetes-pods
    kubernetes_sd_configs:
      - role: pod
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_scrape]
        action: keep
        regex: "true"
      - source_labels: [__meta_kubernetes_pod_annotation_prometheus_io_path]
        action: replace
        target_label: __metrics_path__
        regex: "(.+)"
      - source_labels: [__address__, __meta_kubernetes_pod_annotation_prometheus_io_port]
        action: replace
        regex: "([^:]+)(?::\\d+)?;(\\d+)"
        replacement: "$1:$2"
        target_label: __address__
      - source_labels: [__meta_kubernetes_namespace]
        action: replace
        target_label: namespace
      - source_labels: [__meta_kubernetes_pod_name]
        action: replace
        target_label: pod
```

### Least-Privilege Kubernetes RBAC

The Helm chart (`deploy/helm/zeroagent/templates/rbac.yaml`) provisions the following read-only `ClusterRole`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: zeroagent
rules:
  - apiGroups: [""]
    resources: ["nodes", "nodes/proxy", "nodes/metrics", "services", "endpoints", "pods"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["get", "list", "watch"]
  - apiGroups: ["networking.k8s.io"]
    resources: ["ingresses"]
    verbs: ["get", "list", "watch"]
  - nonResourceURLs: ["/metrics", "/metrics/cadvisor"]
    verbs: ["get"]
```

---

## 6. Horizontal Cluster Scrape Sharding

Scale target scraping horizontally without a central coordinator by running multiple `zeroagent` replicas in sharded mode:

- **Consistent Hashing**: Discovered targets are hashed deterministically onto `replication_factor` members in `[0, members_count)`, minimizing target movement during scale events.
- **Zero-Config Kubernetes StatefulSet Sharding**: In StatefulSet mode, injecting `POD_NAME` (e.g. `zeroagent-0`, `zeroagent-1`, `zeroagent-2`) alongside `--cluster-members-count=3` allows each pod to derive its own `member_num` automatically while sharing a single ConfigMap.
- **HA Redundant Scraping**: Set `replication_factor: 2` (with `replicas >= 2`) so every target is scraped by two distinct agent shards; pair with `dedup_min_scrape_interval` or backend deduplication for zero scrape gaps during node maintenance.

---

## 7. Three-Stage Relabeling & `/relabel-debug`

`zeroagent` compiles all relabel rules up front with Prometheus anchored regex semantics (`^(?:...)$`) and a `10 MiB` compiled regex size cap to prevent ReDoS:

1. **Stage 1 — `scrape_configs[].relabel_configs`**: Runs before scraping against discovery metadata labels (`__meta_*`, `__address__`, `__scheme__`, `__metrics_path__`).
2. **Stage 2 — `scrape_configs[].metric_relabel_configs`**: Runs after parsing scraped samples to drop unwanted series, normalize label names, or strip high-cardinality labels.
3. **Stage 3 — `remote_write[].write_relabel_configs`**: Runs per destination URL to route subsets of metrics to specialized clusters or tenants.

### All 15 Supported Actions

| Group | Actions | Notes |
| --- | --- | --- |
| **Standard Prometheus Actions** | `replace`, `keep`, `drop`, `hashmod`, `labelmap`, `labeldrop`, `labelkeep`, `lowercase`, `uppercase`, `keepequal`, `dropequal` | Full Prometheus template expansion (`$1`, `${1}`, `${name}`) and configurable `separator` (default `;`) |
| **Fast Metric Filters** | `keep_metrics`, `drop_metrics` | O(1) `HashSet`-backed metric name allow/deny filtering |
| **Label Equality Filters** | `keep_if_equal`, `drop_if_equal` | Keeps or drops series when all `source_labels` hold identical values |

### Live Debugging via `/relabel-debug`

Open `http://<zeroagent>:8429/relabel-debug` to test any set of input labels against relabel rules and inspect the step-by-step `RelabelTrace` (before/after labels and exact drop step) without restarting the agent.

---

## 8. Multi-Protocol Push Ingest

In addition to scraping, `zeroagent` acts as a unified edge push collector routing every ingested protocol through the same relabel, stream aggregation, disk spool, and Remote Write v2 pipeline:

| Protocol | Endpoint / Port | Notes |
| --- | --- | --- |
| **Prometheus Remote Write v1 / v2** | `POST /api/v1/write` (HTTP `:8429`) | Supports Snappy & Zstd, preserving Native Histograms, Exemplars, and metadata |
| **OpenTelemetry OTLP/HTTP** | `POST /v1/metrics` (HTTP `:8429`) | Protobuf / gzip ingestion for Gauge, Sum, explicit & exponential Histograms, and Summary |
| **OpenTelemetry OTLP/gRPC** | gRPC `:4317` (enable via `--grpc-addr`) | Standard `opentelemetry.proto.collector.metrics.v1.MetricsService/Export` |
| **InfluxDB Line Protocol** | `POST /write`, `POST /api/v2/write` (HTTP `:8429`) | Compatible with Telegraf and InfluxDB v1/v2 writers |
| **Graphite Plaintext** | TCP `:2003` (optional via `graphite_addr`) | Accepts `<metric> <value> <timestamp>` line streams |
| **OpenTSDB HTTP** | `POST /api/put` (HTTP `:8429`) | Accepts OpenTSDB JSON batch payloads |

---

## 9. Edge Stream Aggregation, Deduplication & Cardinality Guardrails

### 1. Edge Stream Aggregation (`stream_aggr`)

Aggregate high-cardinality series at the edge before forwarding over the WAN to central storage:

```yaml
stream_aggr:
  - match: "http_request_duration_seconds.*"
    interval: 1m
    by: ["job", "service", "status"]
    outputs: ["sum_samples", "avg", "min", "max", "count_samples", "count_series", "quantiles(0.5,0.95,0.99)"]
    drop_input: true
    keep_metric_names: false
  - match: "http_requests_total"
    interval: 30s
    without: ["pod", "instance"]
    outputs: ["increase", "total"]
    drop_input: false
```

Supported outputs: `sum_samples`, `avg`, `min`, `max`, `count_samples`, `count_series`, `increase`, `total`, and `quantiles(phi1,phi2,...)`. Setting `drop_input: true` forwards only the aggregated rollups and drops the raw high-cardinality inputs.

### 2. Edge Deduplication (`dedup_min_scrape_interval`)

When `dedup_min_scrape_interval` is set (e.g. `15s`), `zeroagent` retains only the latest sample per `(series_hash, bucket)` inside a bounded map with periodic stale-entry eviction—eliminating duplicate points from HA scrapers or retry storms.

### 3. Edge Cardinality Guard (`cardinality`)

```yaml
cardinality:
  max_series_per_metric: 100000
  max_values_per_label: 50000
```

Runaway metrics or high-cardinality label explosions are isolated and rejected per metric/label with explicit metrics, never starving healthy series in the same scrape or push batch.

---

## 10. Remote Write Fanout, `ZMSPOOL1` Disk Spool & `io_uring`

### 1. Isolated Multi-Destination Fanout & Dynamic Tenant Routing

Each configured `remote_write` target owns an independent memory queue, disk spool directory, and worker pool (`queues`), so an outage in one downstream cluster never slows down any other destination:

```yaml
remote_write:
  - url: http://zerometrics-insert:8428/api/v1/write
    protocol: v2                      # v2 | v1 | auto
    compression: zstd                 # zstd | snappy
    remote_timeout: 30s
    flush_interval: 1s
    queues: 4
    max_disk_usage: 1073741824        # 1 GiB persistent spool budget
    tenant_label: tenant_id           # Dynamically splits batches into X-Scope-OrgID
    send_exemplars: true
    send_native_histograms: true
    send_metadata: true
    write_relabel_configs:
      - source_labels: [__name__]
        action: drop_metrics
        regex: "go_gc_.*"
```

- **Retry, Backoff & Graceful Downgrade**: Exponential backoff on transport failures, HTTP `429`, and `5xx`; on HTTP `415` from a downstream that does not support Zstd, `zeroagent` automatically downgrades `Zstd → Snappy` across both live and spool delivery paths without dropping batches regardless of `protocol` (`auto`, `v2`, or `v1`). Other non-retryable `4xx` responses are dropped and counted while capping error body reads at `64 KiB`.
- **Live Credential Rotation**: `bearer_token_file` is re-read automatically on disk changes (ideal for projected Kubernetes ServiceAccount tokens and Vault Agent templates).

### 2. `ZMSPOOL1` Persistent Disk Spool & Native Linux `io_uring`

When the bounded in-memory channel (`max_inmemory_blocks`) fills under backpressure or backend downtime, compressed request payloads spill seamlessly to `spool_dir`:

- **On-Disk Segment Format**: Sequential segment files `seg-<020u>.spool` storing framed records `[magic: "ZMS1" (4B)][len: u32 LE][crc32: u32 LE][payload]`.
- **Safety & Crash Recovery**:
  - Opens spool files with `O_NOFOLLOW` to prevent symlink attacks, executing `sync_all` + directory `fsync` on rotation.
  - Streaming recovery validates `len <= 32 MiB` against remaining file bytes before allocating, preventing OOM on corrupt files, and safely truncates incomplete trailing frames after power loss without losing prior committed frames.
  - Explicit `ack()`/`nack()` queue semantics guarantee a failed HTTP send never drops a popped block.
  - Strict `max_disk_usage` enforcement evicts the oldest segment(s) once over quota and exposes `dropped_bytes` / `dropped_frames`.
- **Native `io_uring`**: Under `io_engine: auto`, Linux 5.10+ hosts use `zm-core`'s native `io_uring` ring for spool I/O; when container `RuntimeDefault` seccomp profiles restrict `io_uring` syscalls, `zeroagent` automatically falls back to POSIX I/O cleanly.

---

## 11. Zero-Downtime Hot Reload & Diagnostic Endpoints

### 1. Hot Reload

Reload configuration atomically with zero dropped connections (invalid configs are rejected while keeping the previous live config active):

```bash
# Option 1: HTTP POST
curl -fsS -X POST http://127.0.0.1:8429/-/reload

# Option 2: SIGHUP (or systemd reload)
systemctl reload zeroagent
```

### 2. Web UI & HTTP Diagnostic Endpoints

| Path | Method | Purpose |
| --- | --- | --- |
| `/`, `/ui/` | `GET` | Built-in ZeroAgent Web diagnostic UI (strict SHA-256 CSP, zero `'unsafe-inline'`, `object-src 'none'`) |
| `/targets`, `/api/v1/targets` | `GET` | Active/dropped scrape targets, health, last duration, and scrape errors |
| `/service-discovery` | `GET` | Raw service discovery metadata labels and post-relabel results across all 6 SDs |
| `/relabel-debug` | `GET` / `POST` | Interactive 3-stage Relabeling debugger with per-rule trace |
| `/api/v1/status/remotewrite` | `GET` | Per-URL queue depth, spool bytes/segments, throughput, retries, drops, and last error |
| `/api/v1/status/config` | `GET` | Active configuration snapshot with all tokens, passwords, and key paths redacted |
| `/metrics` | `GET` | Prometheus-format `zeroagent_*` self-monitoring metrics |
| `/-/healthy`, `/-/ready` | `GET` | Liveness and readiness probes |
| `/-/reload` | `POST` | Trigger atomic live configuration reload |

---

## 12. Production Deployment Guides

### 1. Systemd & `.deb` / `.rpm` Packages

Use the standalone nFPM manifest `packaging/nfpm-zeroagent.yaml` and hardened systemd unit `packaging/systemd/zeroagent.service`:

```bash
# Build standalone lightweight .deb / .rpm packages
ZM_BIN_DIR=target/release ZM_ARCH=amd64 nfpm package -f packaging/nfpm-zeroagent.yaml -p deb -t out/
ZM_BIN_DIR=target/release ZM_ARCH=arm64 nfpm package -f packaging/nfpm-zeroagent.yaml -p rpm -t out/

# Install & manage (runs as non-root `zerometrics`, ProtectSystem=strict, LimitNOFILE=1048576)
sudo dpkg -i out/zeroagent_0.8.2_amd64.deb
sudo systemctl enable --now zeroagent
sudo systemctl reload zeroagent
```

Standard package paths:
- Binary: `/usr/bin/zeroagent`
- Configuration: `/etc/zeroagent/zeroagent.yaml`
- Environment defaults: `/etc/default/zeroagent`
- Persistent spool: `/var/lib/zeroagent/spool`

### 2. Docker & Docker Compose

```bash
# Build minimal standalone zeroagent image (compiles ONLY --bin zeroagent, non-root UID 10001)
docker build -f deploy/docker/Dockerfile.zeroagent -t zeroagent:0.8.2 .

# Launch ready-to-run ZeroMetrics + ZeroAgent stack (RW v2 + Zstd + persistent spool volume)
cd deploy/docker
docker compose -f docker-compose.agent.yml up -d
curl -fsS http://127.0.0.1:8429/-/ready
```

### 3. Helm v3 Chart (`deploy/helm/zeroagent/`)

Supports `statefulset`, `deployment`, and `daemonset` modes, least-privilege Kubernetes SD RBAC, and optional OTLP/gRPC on `:4317`:

```bash
# Mode A: StatefulSet consistent-hash scrape sharding (auto POD_NAME + PVC disk spool)
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset \
  --set replicas=3 \
  --set otlpGrpc.enabled=true \
  --set persistence.size=20Gi

# Mode B: DaemonSet node-local scraper (one pod per node with NODE_NAME injected)
helm upgrade --install zeroagent-node deploy/helm/zeroagent \
  --namespace observability \
  --set mode=daemonset

# Mode C: Deployment stateless push receiver
helm upgrade --install zeroagent-push deploy/helm/zeroagent \
  --namespace observability \
  --set mode=deployment \
  --set replicas=2 \
  --set otlpGrpc.enabled=true
```

### 4. Kubernetes Operator Integration (`ZeroMetricsCluster` `spec.agent`)

`zm-operator` natively manages an integrated `zeroagent` StatefulSet when `spec.agent.enabled: true` is configured on a `ZeroMetricsCluster`:

- Reconciles the `<cluster>-agent` Headless Service (`:8429` HTTP and optional `:4317` OTLP/gRPC).
- Generates `<cluster>-agent-config` ConfigMap **auto-wired** to `http://<cluster>-insert:8428/api/v1/write` with RW v2 + Zstd and `cluster.members_count`.
- Reconciles `<cluster>-agent` StatefulSet injecting `POD_NAME` for zero-config consistent-hash scrape sharding and PVC-backed `ZMSPOOL1` disk spooling.
- Live hot-reloads `<cluster>-agent-*` pods via `POST /-/reload` when `spec.agent` config changes under `spec.hotReload.enabled: true`—triggering **zero pod restarts**.

```yaml
apiVersion: zerometrics.io/v1alpha1
kind: ZeroMetricsCluster
metadata:
  name: prod-metrics
  namespace: observability
spec:
  storage:
    replicas: 3
  insert:
    replicas: 2
  select:
    replicas: 2
  hotReload:
    enabled: true
    endpointPath: /-/reload
  agent:
    enabled: true
    replicas: 2
    replicationFactor: 1
    storageClassName: gp3
    spoolVolumeSize: 20Gi
    scrapeInterval: 15s
    enableOtlpGrpc: true
    protocol: v2
    compression: zstd
    scrapeTargets:
      - jobName: app-services
        metricsPath: /metrics
        targets:
          - checkout-api.payments.svc.cluster.local:9090
    streamAggr:
      - match: http_requests_total
        interval: 1m
        by: ["job", "status"]
        outputs: ["increase", "sum_samples"]
```

See the full sample manifest at [zerometrics_v1alpha1_cluster.yaml](../../deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml).

---

## 13. Self-Monitoring `/metrics` & Alerting

`zeroagent` exposes Prometheus metrics under `http://<addr>:8429/metrics` using the `zeroagent_` prefix:

| Area | Key Metrics (prefix `zeroagent_`) | Operational Focus |
| --- | --- | --- |
| **Process & Reload** | `up`, `uptime_seconds`, `config_reloads_total`, `config_reload_errors_total` | Detect failed live config reloads |
| **Scraping & SD** | `targets_active`, `targets_dropped`, `scrapes_total`, `scrape_errors_total`, `scrape_samples_total` | Track down targets, timeouts, and `sample_limit` breaches |
| **Push Ingest** | `push_requests_total`, `push_errors_total`, `push_samples_total` (by protocol) | Monitor RW, OTLP, InfluxDB, Graphite, and OpenTSDB ingest health |
| **Edge Governance** | `stream_aggr_input_samples_total`, `stream_aggr_output_samples_total`, `dedup_dropped_samples_total`, `cardinality_rejected_samples_total` | Measure aggregation ratios, deduplication, and cardinality isolation |
| **Remote Write & `ZMSPOOL1`** | `remotewrite_sent_samples_total`, `remotewrite_sent_bytes_total`, `remotewrite_retries_total`, `remotewrite_dropped_samples_total`, `remotewrite_pending_blocks`, `remotewrite_spool_bytes`, `remotewrite_spool_segments`, `remotewrite_spool_dropped_bytes_total` | Primary alerting surface for downstream outages and spool quota pressure |

### Recommended PromQL Alerting Rules

```promql
# 1. Persistent Remote Write disk spool backlog (> 512 MiB for 5m)
zeroagent_remotewrite_spool_bytes > 536870912

# 2. Disk spool quota exceeded and evicting oldest buffered segments
rate(zeroagent_remotewrite_spool_dropped_bytes_total[5m]) > 0

# 3. High scrape error ratio (> 5% per job)
sum by (job) (rate(zeroagent_scrape_errors_total[5m]))
  / clamp_min(sum by (job) (rate(zeroagent_scrapes_total[5m])), 1) > 0.05

# 4. Edge cardinality guard actively rejecting runaway series
rate(zeroagent_cardinality_rejected_samples_total[5m]) > 0
```
