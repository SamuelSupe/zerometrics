---
description: Ingest live metrics via ZeroAgent 0.8.2, Prometheus Remote Write v1/v2 (Zstd/Snappy + Exemplars), or OpenTelemetry OTLP, and explore them in the built-in Web UI or Grafana.
---

# Connect & Grafana

Keep the ZeroMetrics 0.8.2 standalone instance from [Quick Start](./start.md) running. The table below summarizes every ingest and query endpoint (for production scraping and multi-protocol forwarding, we recommend **[ZeroAgent 0.8.2](./zeroagent.md)** with Zerolang SIMD parsers, `34.58M–37.90M s/s` RW forwarding, `2.5–3.4×` lower Pull CPU than `vmagent`, RW v2 + Zstd wire savings up to `19.7×`, and zero-loss `ZMSPOOL1` disk buffering):

| Client / Protocol | Standalone Endpoint | Compression & Capabilities | Tenant 101 Credential |
| --- | --- | --- | --- |
| **ZeroAgent 0.8.2** (Recommended) | `http://127.0.0.1:8428/api/v1/write` | RW v2 + **Zstd** / Snappy · Exemplars · Native Histograms · `ZMSPOOL1` | `101.write.token` |
| Prometheus Remote Write v1 / v2 | `http://127.0.0.1:8428/api/v1/write` | Supports **`Content-Encoding: zstd` & `snappy`**, Exemplars, Start Timestamps | `101.write.token` |
| Prometheus scraping service metrics | `http://127.0.0.1:8428/metrics` | Prometheus exposition format | `101.platform.token` |
| OpenTelemetry OTLP/gRPC | `127.0.0.1:4317` | Gauge / Sum / Histogram / ExpHistogram / Summary + **Exemplars** | `101.write.token` |
| OpenTelemetry OTLP/HTTP | `http://127.0.0.1:8428/v1/metrics` | Protobuf / gzip + **Exemplars** | `101.write.token` |
| **Built-In Zero-CDN Web UI** | `http://127.0.0.1:8428/` & `/ui/` | Instant/range PromQL, Exemplars, TSDB/cardinality diagnostics, hot reload | `101.read.token` / `operate` / OIDC |
| Grafana Prometheus datasource | `http://127.0.0.1:8428` | 0-ULP PromQL + `/api/v1/query_exemplars` | `101.read.token` or OIDC Bearer |

::: tip Production Authentication: OIDC/JWKS & Label-Level RBAC
Beyond locally issued tokens, ZeroMetrics 0.8.2 natively supports `auth.mode: oidc` (asymmetric JWKS `RS/ES/EdDSA` with Keycloak, Okta, Dex, or Auth0) paired with zero-bypass AST **label-level RBAC**, automatically scoping each team's queries to allowed `namespace` or `service` selectors. See [Ambient IAM, OIDC RBAC & Tiering](./docs/tenancy.md).
:::

## Collect & Forward with ZeroAgent 0.8.2 (Recommended) {#zeroagent}

`zeroagent` is drop-in compatible with `prometheus.yml` and adds 6 service discoveries, 6 push protocols (RW v1/v2, OTLP HTTP/gRPC, InfluxDB, Graphite TCP, OpenTSDB), edge stream aggregation, cardinality guardrails, and `ZMSPOOL1` persistent disk spooling. Create a minimal `zeroagent.yaml`:

```yaml
http_addr: "127.0.0.1:8429"
grpc_addr: "127.0.0.1:14317"         # Optional edge OTLP/gRPC receiver
spool_dir: run/local/zeroagent-spool

global:
  scrape_interval: 15s

scrape_configs:
  - job_name: zerometrics
    authorization:
      credentials_file: run/local/auth/101.platform.token
    static_configs:
      - targets: ["127.0.0.1:8428"]

remote_write:
  - url: http://127.0.0.1:8428/api/v1/write
    protocol: v2                      # Native RW v2 (symbols dedup + Exemplars + Native Histograms)
    compression: zstd                 # Zstd cuts Pull wire bytes by 19.7× vs vmagent
    headers:
      X-Scope-OrgID: "101"
    bearer_token_file: run/local/auth/101.write.token
    send_exemplars: true
    send_native_histograms: true
    max_disk_usage: 1073741824        # 1 GiB zero-loss disk spool budget
```

Validate and start:

```bash
./zeroagent --check-config --config zeroagent.yaml
./zeroagent --config zeroagent.yaml
```

Open `http://127.0.0.1:8429/` to inspect live scrape targets (`/targets`), Remote Write queue and spool state (`/api/v1/status/remotewrite`), and the interactive **`/relabel-debug`** tracer; reload config changes atomically via `curl -fsS -X POST http://127.0.0.1:8429/-/reload` (preserving active targets across reloads with 0 `STALE_NAN` storms). See [ZeroAgent 0.8.2 Overview](./zeroagent.md) and [ZeroAgent Operations Guide](./docs/zeroagent.md).

## Ingest and Query Back with Prometheus {#prometheus}

[prometheus.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/prometheus.yaml) scrapes ZeroMetrics `/metrics` every 15 seconds with `platform` credentials and forwards samples to tenant `101` via `write` credentials. ZeroMetrics 0.8.2 `/api/v1/write` natively supports both **Remote Write v1 & v2** and **Zstd & Snappy** compression, reporting written exemplar counts via `X-Prometheus-Remote-Write-Exemplars-Written`.

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
promtool check config examples/prometheus.yaml
prometheus --config.file=examples/prometheus.yaml \
  --storage.tsdb.path=run/local/prometheus \
  --web.listen-address=127.0.0.1:9090
```

Wait one or two scrape intervals, then query **ZeroMetrics on port 8428**:

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=zerometrics_up{job="zerometrics"}'
```

The returned series should carry `job="zerometrics"` with value `"1"`. When relocating `prometheus.yaml`, adjust `credentials_file` relative to the config path.

## Forward Metrics & Exemplars with OpenTelemetry Collector {#opentelemetry}

[collector.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/collector.yaml) accepts OTLP/gRPC on `14317` and OTLP/HTTP on `14318`, then exports over OTLP/gRPC to ZeroMetrics on `4317` (or send OTLP directly to ZeroMetrics HTTP `/v1/metrics` or through ZeroAgent):

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
export ZM_WRITE_TOKEN="$(cat run/local/auth/101.write.token)"
otelcol --config examples/collector.yaml
```

If you ran `make cluster-setup`, emit a counter sample via the cached Python SDK:

```bash
"${ZMBASE:-$HOME/.cache/zerometrics}/py/bin/python" - <<'PY'
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource

exporter = OTLPMetricExporter(endpoint="http://127.0.0.1:14318/v1/metrics")
provider = MeterProvider(
    resource=Resource({"service.name": "checkout"}),
    metric_readers=[PeriodicExportingMetricReader(exporter)],
)
provider.get_meter("demo").create_counter("orders_total").add(3)
provider.force_flush()
provider.shutdown()
PY
```

ZeroMetrics preserves the metric name, maps `service.name` to `job` (or `<namespace>/<service>` when `service.namespace` is present) and `service.instance.id` to `instance`, and automatically hex-encodes binary OTLP `trace_id` / `span_id` into the native Exemplars store (queryable via `/api/v1/query_exemplars`). Verify after the collector flushes:

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=orders_total{job="checkout"}'
```

## Explore Metrics in the Built-In Web UI or Grafana {#grafana}

### Option A: ZeroMetrics 0.8.2 Embedded Zero-CDN Web UI

Open `http://127.0.0.1:8428/` directly (or `zm-select` on `:8429` in cluster mode)—with zero external frontend dependencies or CDN assets—for:
- Instant and range PromQL execution, charting, and expression formatting;
- Exemplar (`trace_id`/`span_id`) exploration;
- Live TSDB cardinality leaderboards (`/api/v1/status/tsdb`) and limiter rejection counters (`/api/v1/status/cardinality`);
- Redacted live config inspection and one-click `/-/reload` triggers.

### Option B: Grafana Prometheus Datasource

1. Add a **Prometheus** datasource pointing to `http://127.0.0.1:8428`, HTTP method `POST`, scrape interval `15s` (enable Grafana **Exemplars** to link latency spikes directly to Tempo or Jaeger traces).
2. Configure custom HTTP headers: `X-Scope-OrgID` set to `101`, and `Authorization` set to `Bearer ` followed by `run/local/auth/101.read.token` (or an OIDC/JWKS JWT Bearer token).
3. Click **Save & test**, then open **Explore** to chart `zerometrics_up{job="zerometrics"}` or `orders_total{job="checkout"}`.

For provisioned Grafana deployments, drop [datasource.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/grafana/datasource.yaml) into `provisioning/datasources/` and set `ZM_READ_TOKEN` in the **Grafana process** environment.

::: warning Networking and Token Rotation
Loopback addresses require clients and ZeroMetrics to share a network namespace; use trusted TLS across hosts. Demo tokens expire after one hour—after renewal, update client tokens (`zeroagent`'s `bearer_token_file` automatically hot-detects rotated token files without restarts).
:::

In a [Cluster Deployment](./docs/cluster.md), send Remote Write and OTLP traffic to `zm-insert` (`:8428` / `:4317`) and point Grafana, the Web UI, and Remote Read to `zm-select` (`:8429`). See [PromQL, Exemplars & Parity](./promql.md) for query and exemplar details.
