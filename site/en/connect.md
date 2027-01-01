---
description: Ingest live samples via Prometheus Remote Write or OpenTelemetry Collector, query them back with PromQL, and configure tenant-scoped Grafana datasources.
---

# Connect & Grafana

Keep the standalone instance from [Quick Start](./start.md) running. Pick an ingestion path below, then explore the same tenant's data in Grafana. To see a live curve right away without deploying an application, start by scraping ZeroMetrics' own `/metrics` endpoint with Prometheus.

| Client | Standalone Endpoint | Credential for Tenant 101 |
| --- | --- | --- |
| Prometheus scraping service metrics | `http://127.0.0.1:8428/metrics` | `101.platform.token` |
| Prometheus Remote Write | `http://127.0.0.1:8428/api/v1/write` | `101.write.token` |
| OTLP/gRPC | `127.0.0.1:4317` | `101.write.token` |
| OTLP/HTTP | `http://127.0.0.1:8428/v1/metrics` | `101.write.token` |
| Grafana Prometheus datasource | `http://127.0.0.1:8428` | `101.read.token` |

Run the commands below in the same Linux / OrbStack Linux directory where you started ZeroMetrics. The release archive includes all example configs; collectors are installed separately. You can use binaries already in `PATH`, or follow [Build & Verification](./docs/testing.md) in the source repository and run `make cluster-setup` to cache pinned versions of Prometheus, OpenTelemetry Collector, and the Python SDK.

## Ingest and Query Back with Prometheus {#prometheus}

[prometheus.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/prometheus.yaml) scrapes ZeroMetrics `/metrics` every 15 seconds using `platform` credentials and forwards samples to tenant `101` via `write` credentials. If you only need to forward existing application metrics, copy the `remote_write` block and omit the platform token.

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
promtool check config examples/prometheus.yaml
prometheus --config.file=examples/prometheus.yaml \
  --storage.tsdb.path=run/local/prometheus \
  --web.listen-address=127.0.0.1:9090
```

Wait one or two scrape intervals, then query the ingested metric from **ZeroMetrics on port 8428** in another terminal:

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=zerometrics_up{job="zerometrics"}'
```

The returned series should include `job="zerometrics"` with value `"1"`. If `result` is empty, inspect **Status → Target health** in Prometheus first, then check Prometheus logs for Remote Write errors. When relocating `prometheus.yaml`, update `credentials_file` relative to the new config path.

## Forward Metrics with OpenTelemetry Collector {#opentelemetry}

[collector.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/collector.yaml) listens on `14317` for OTLP/gRPC and `14318` for OTLP/HTTP from SDKs, then forwards metrics over gRPC to ZeroMetrics on `4317`. Pass only the write token when launching the collector:

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
export ZM_WRITE_TOKEN="$(cat run/local/auth/101.write.token)"
otelcol --config examples/collector.yaml
```

If you ran `make cluster-setup`, emit a demo counter sample using the cached Python SDK in another terminal:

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

ZeroMetrics preserves the metric name and maps `service.name` to `job`. After the collector flushes a batch, this query should return `"3"`:

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=orders_total{job="checkout"}'
```

If the resource also sets `service.namespace`, query `job` as `<namespace>/<service>`. `service.instance.id` maps to `instance`.

## Explore Metrics in Grafana {#grafana}

1. Add a **Prometheus** datasource with URL `http://127.0.0.1:8428`, HTTP method `POST`, and scrape interval `15s`.
2. Add two custom HTTP headers: `X-Scope-OrgID` set to `101`, and `Authorization` set to `Bearer ` followed by the contents of `run/local/auth/101.read.token` (preserving the space after `Bearer`).
3. Click **Save & test**, then open **Explore**, select the datasource, and query `zerometrics_up{job="zerometrics"}` or `orders_total{job="checkout"}` across a range covering your write timestamps.

For provisioned deployments, place [datasource.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/grafana/datasource.yaml) in Grafana's `provisioning/datasources/` directory and export `ZM_READ_TOKEN` (raw token without `Bearer `) in the **Grafana process** environment—the template prepends `Bearer`. Provision one datasource per tenant with a distinct name and UID.

::: warning Networking and Token Rotation
Loopback addresses in the local examples require clients and ZeroMetrics to share a network namespace. Because Grafana proxies requests server-side, the URL must be reachable from the Grafana process itself. Use a trusted TLS ingress across hosts. Demo tokens expire after one hour—after renewal, update client environment variables or header files and reload collector/Grafana configs.
:::

When switching to a [Cluster Deployment](./docs/cluster.md), send Remote Write and OTLP traffic to `zm-insert` and point Grafana and Remote Read to `zm-select`. The local cluster example exposes HTTP write on `8428` and query on `8429` using cluster-issued credentials. See [PromQL & Compatibility](./promql.md) for more query examples.
