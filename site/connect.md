---
description: 用 Prometheus Remote Write 或 OpenTelemetry Collector 写入真实样本，通过 PromQL 读回，并在 Grafana 中配置租户数据源。
---

# 接入指标与看板

完成[快速开始](./start.md)后，保持单机实例运行。选一条写入路径，再用 Grafana 查同一租户的数据。想先看到一条曲线，可以从 Prometheus 抓取 ZeroMetrics 自身指标开始，无需准备业务应用。

| 客户端 | 单机地址 | 租户 101 使用的凭据 |
| --- | --- | --- |
| Prometheus 抓取服务指标 | `http://127.0.0.1:8428/metrics` | `101.platform.token` |
| Prometheus Remote Write | `http://127.0.0.1:8428/api/v1/write` | `101.write.token` |
| OTLP/gRPC | `127.0.0.1:4317` | `101.write.token` |
| OTLP/HTTP | `http://127.0.0.1:8428/v1/metrics` | `101.write.token` |
| Grafana 的 Prometheus 数据源 | `http://127.0.0.1:8428` | `101.read.token` |

下面的命令都在 OrbStack Linux 中启动 ZeroMetrics 的目录执行。发行包包含示例配置，采集器需单独准备。可以使用 `PATH` 中已有的客户端，也可以在源码仓库按[构建与验证](./docs/testing.md)准备 Go、Python venv 等依赖，执行 `make cluster-setup` 将指定版本的 Prometheus、Collector 和 Python SDK 装入缓存，再回到服务目录。

## 用 Prometheus 写入并读回 {#prometheus}

[prometheus.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/prometheus.yaml) 每 15 秒用 `platform` 凭据抓取一次 ZeroMetrics 的 `/metrics`，再用 `write` 凭据把样本写入租户 `101`。若只需转发已有业务指标，合并配置中的 `remote_write` 段即可，无需分发平台令牌。

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
promtool check config examples/prometheus.yaml
prometheus --config.file=examples/prometheus.yaml \
  --storage.tsdb.path=run/local/prometheus \
  --web.listen-address=127.0.0.1:9090
```

等一到两个抓取周期，在另一个终端向 **ZeroMetrics 的 8428 端口**查询刚写入的指标。

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=zerometrics_up{job="zerometrics"}'
```

返回的序列应包含 `job="zerometrics"`，样本值为 `"1"`。如果 `result` 为空，先在 Prometheus 的 **Status → Target health** 检查抓取目标，再查 Prometheus 日志中 Remote Write 的发送状态。移动配置文件时，同步调整 `credentials_file` 相对于配置文件的路径。

## 用 OpenTelemetry Collector 转发 {#opentelemetry}

[collector.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/collector.yaml) 用 `14317` 接收 SDK 的 gRPC 请求，或用 `14318` 接收 HTTP 请求，再把指标通过 gRPC 转发到 ZeroMetrics 的 `4317`。启动 Collector 时只传写入令牌。

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
export ZM_WRITE_TOKEN="$(cat run/local/auth/101.write.token)"
otelcol --config examples/collector.yaml
```

如果使用了 `make cluster-setup`，可以在另一个终端通过缓存中的 Python SDK 向 Collector 发送一个计数器样本。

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

ZeroMetrics 保留原始指标名，将 `service.name` 映射为 `job`。等待 Collector 发出批次后，以下查询应返回值 `"3"`。

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=orders_total{job="checkout"}'
```

如果资源还设置了 `service.namespace`，查询时把 `job` 改为 `命名空间/服务名`。`service.instance.id` 会映射为 `instance`。

## 在 Grafana 中查看指标 {#grafana}

1. 新增 **Prometheus** 类型的数据源，URL 填 `http://127.0.0.1:8428`，HTTP 方法选 `POST`，抓取间隔设为 `15s`。
2. 添加两个自定义 HTTP 请求头。`X-Scope-OrgID` 填 `101`，`Authorization` 填 `Bearer ` 后接 `run/local/auth/101.read.token` 的内容，保留中间的空格。
3. 点击 **Save & test**，然后在 **Explore** 中选择这个数据源，查询 `zerometrics_up{job="zerometrics"}` 或 `orders_total{job="checkout"}`。选择覆盖写入时刻的时间范围。

使用配置文件部署时，把 [datasource.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/grafana/datasource.yaml) 放入 Grafana 的 `provisioning/datasources/` 目录，并在 **Grafana 进程**的环境中将 `ZM_READ_TOKEN` 设为只读令牌原文。模板会添加 `Bearer` 前缀。每个租户单独配置一个数据源，使用不同的名称和 UID。

::: warning 网络与凭据
示例中的回环地址要求客户端与服务共享网络环境。Grafana 使用服务端代理，地址必须从 Grafana 进程可达。跨主机时使用受信的 TLS 入口。演练令牌一小时后过期，续签后记得更新客户端读取的环境变量或请求头，并重新加载相应配置。
:::

切换到[集群部署](./docs/cluster.md)时，Remote Write 和 OTLP 发往 `zm-insert`，Grafana 和 Remote Read 指向 `zm-select`。本地集群示例的写入 HTTP 端口是 `8428`，查询端口是 `8429`，需换用集群签发的凭据。更多表达式用法见 [PromQL 查询](./promql.md)。
