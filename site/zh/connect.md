---
description: 通过 ZeroAgent 0.8.2、Prometheus Remote Write v1/v2（Zstd/Snappy + Exemplars）或 OpenTelemetry OTLP 写入真实样本，并在内置 Web UI 或 Grafana 中可视化查询。
---

# 接入指标与看板

完成[快速开始](./start.md)后，保持 ZeroMetrics 0.8.2 单机实例运行。下面汇总所有读写入口与推荐采集路径（生产环境优先推荐轻量级 **[ZeroAgent 0.8.2](./zeroagent.md)**，内置 Zerolang SIMD 解析器，支持 `34.58M–37.90M s/s` RW 转发、比 `vmagent` 低 `2.5–3.4×` 的 Pull CPU、RW v2 + Zstd 节省高达 `19.7×` 线缆带宽与断网零丢失磁盘缓冲）：

| 客户端 / 协议 | 单机地址 | 压缩 / 特性 | 租户 101 使用的凭据 |
| --- | --- | --- | --- |
| **ZeroAgent 0.8.2**（推荐） | `http://127.0.0.1:8428/api/v1/write` | RW v2 + **Zstd** / Snappy · Exemplars · 原生直方图 · `ZMSPOOL1` | `101.write.token` |
| Prometheus Remote Write v1 / v2 | `http://127.0.0.1:8428/api/v1/write` | 支持 **`Content-Encoding: zstd` 与 `snappy`**、Exemplars、Start Timestamps | `101.write.token` |
| Prometheus 抓取服务指标 | `http://127.0.0.1:8428/metrics` | Prometheus 文本暴露格式 | `101.platform.token` |
| OpenTelemetry OTLP/gRPC | `127.0.0.1:4317` | Gauge / Sum / Histogram / ExpHistogram / Summary + **Exemplars** | `101.write.token` |
| OpenTelemetry OTLP/HTTP | `http://127.0.0.1:8428/v1/metrics` | Protobuf / gzip + **Exemplars** | `101.write.token` |
| **内置零 CDN Web UI** | `http://127.0.0.1:8428/` 与 `/ui/` | 即时/范围查询、Exemplars、TSDB/基数诊断、热重载 | `101.read.token` / `operate` / OIDC |
| Grafana Prometheus 数据源 | `http://127.0.0.1:8428` | 0-ULP PromQL + `/api/v1/query_exemplars` | `101.read.token` 或 OIDC Bearer |

::: tip 生产鉴权：OIDC/JWKS 与标签级 RBAC
除本地签发令牌外，ZeroMetrics 0.8.2 原生支持 `auth.mode: oidc`（Keycloak / Okta / Dex / Auth0 非对称 JWKS `RS/ES/EdDSA` 验签）与 AST 层零绕过**标签级 RBAC**，可将不同研发团队的查询自动限定在指定 `namespace` / `service` 作用域内。详见[多云无密 IAM 与 OIDC RBAC](./docs/tenancy.md)。
:::

## 用 ZeroAgent 0.8.2 采集并转发（推荐） {#zeroagent}

`zeroagent` 直接兼容 `prometheus.yml`，并内置 6 种服务发现、6 类推送接入（RW v1/v2、OTLP HTTP/gRPC、InfluxDB、Graphite TCP、OpenTSDB）、边缘流式聚合、基数防护与 `ZMSPOOL1` 磁盘缓冲。创建最小配置 `zeroagent.yaml`：

```yaml
http_addr: "127.0.0.1:8429"
grpc_addr: "127.0.0.1:14317"         # 可选：边缘接收 OTLP/gRPC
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
    protocol: v2                      # 原生 RW v2（符号表去重 + Exemplars + 原生直方图）
    compression: zstd                 # Zstd 压缩，Pull 线缆带宽较 vmagent 低 19.7×
    headers:
      X-Scope-OrgID: "101"
    bearer_token_file: run/local/auth/101.write.token
    send_exemplars: true
    send_native_histograms: true
    max_disk_usage: 1073741824        # 1 GiB 断网零丢失磁盘缓冲
```

校验配置并启动：

```bash
./zeroagent --check-config --config zeroagent.yaml
./zeroagent --config zeroagent.yaml
```

打开 `http://127.0.0.1:8429/` 可查看抓取目标健康状态（`/targets`）、Remote Write 缓冲深度（`/api/v1/status/remotewrite`）与在线 **`/relabel-debug`** 调试器；修改配置后执行 `curl -fsS -X POST http://127.0.0.1:8429/-/reload` 即可无重启生效（平滑保留活跃目标，0 `STALE_NAN` 风暴）。更多说明见 [ZeroAgent 0.8.2 产品概览](./zeroagent.md) 与 [ZeroAgent 运维手册](./docs/zeroagent.md)。

## 用 Prometheus 写入并读回 {#prometheus}

[prometheus.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/prometheus.yaml) 每 15 秒用 `platform` 凭据抓取一次 ZeroMetrics 的 `/metrics`，再用 `write` 凭据把样本写入租户 `101`。ZeroMetrics 0.8.2 的 `/api/v1/write` 同时原生支持 **Remote Write v1 & v2** 以及 **Zstd & Snappy** 压缩（并在接收 Exemplars 时于响应头 `X-Prometheus-Remote-Write-Exemplars-Written` 返回实际写入条数）。

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
promtool check config examples/prometheus.yaml
prometheus --config.file=examples/prometheus.yaml \
  --storage.tsdb.path=run/local/prometheus \
  --web.listen-address=127.0.0.1:9090
```

等一到两个抓取周期，在另一个终端向 **ZeroMetrics 的 8428 端口**查询刚写入的指标：

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=zerometrics_up{job="zerometrics"}'
```

返回的序列应包含 `job="zerometrics"`，样本值为 `"1"`。如若 `result` 为空，先检查目标健康状态与 Remote Write 日志，移动配置文件时同步调整 `credentials_file` 相对路径。

## 用 OpenTelemetry Collector 转发（含 Exemplars） {#opentelemetry}

[collector.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/collector.yaml) 用 `14317` 接收 SDK 的 gRPC 请求，或用 `14318` 接收 HTTP 请求，再把指标通过 OTLP/gRPC 转发到 ZeroMetrics 的 `4317`（也可直连 ZeroMetrics 的 HTTP `/v1/metrics` 或通过 ZeroAgent 中转）。

```bash
export PATH="${ZMBASE:-$HOME/.cache/zerometrics}/bin:$PATH"
export ZM_WRITE_TOKEN="$(cat run/local/auth/101.write.token)"
otelcol --config examples/collector.yaml
```

如果使用了 `make cluster-setup`，可以在另一个终端通过缓存中的 Python SDK 向 Collector 发送一个计数器样本：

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

ZeroMetrics 保留原始指标名，将 `service.name` 映射为 `job`（带 `service.namespace` 时映射为 `命名空间/服务名`），将 `service.instance.id` 映射为 `instance`，并自动将 OTLP 样本中的二进制 `trace_id` / `span_id` 转为十六进制存入原生 Exemplars 引擎（可通过 `/api/v1/query_exemplars` 检索）。等待 Collector 发出批次后验证：

```bash
curl -fsSG -H @run/local/auth/101.read.headers \
  http://127.0.0.1:8428/api/v1/query \
  --data-urlencode 'query=orders_total{job="checkout"}'
```

## 在内置 Web UI 或 Grafana 中查看指标 {#grafana}

### 方式 A：使用 ZeroMetrics 0.8.2 内置零 CDN Web UI

直接打开 `http://127.0.0.1:8428/`（集群模式访问 `zm-select` 的 `8429`），无需额外安装任何前端依赖或公网 CDN，即可完成：
- PromQL 即时与范围查询可视化及表达式格式化；
- Exemplars（`trace_id`/`span_id`）检索与关联分析；
- TSDB 基数排行榜（`/api/v1/status/tsdb`）与限流器拒绝统计（`/api/v1/status/cardinality`）；
- 运行配置查看（敏感凭据自动脱敏）与在线 `/-/reload` 热重载。

### 方式 B：接入 Grafana Prometheus 数据源

1. 新增 **Prometheus** 类型的数据源，URL 填 `http://127.0.0.1:8428`，HTTP 方法选 `POST`，抓取间隔设为 `15s`（在 Grafana 中可直接开启 **Exemplars** 选项联动 Tempo/Jaeger 链路追踪）。
2. 添加两个自定义 HTTP 请求头：`X-Scope-OrgID` 填 `101`，`Authorization` 填 `Bearer ` 后接 `run/local/auth/101.read.token` 的内容（保留中间空格）；若启用了 OIDC/JWKS，则传递 IdP 签发的 JWT Bearer Token。
3. 点击 **Save & test**，在 **Explore** 中查询 `zerometrics_up{job="zerometrics"}` 或 `orders_total{job="checkout"}`。

使用配置文件部署时，把 [datasource.yaml](https://github.com/SamuelSupe/zerometrics/blob/main/examples/grafana/datasource.yaml) 放入 Grafana 的 `provisioning/datasources/` 目录，并在 **Grafana 进程**环境中设置 `ZM_READ_TOKEN`。

::: warning 网络与凭据
示例中的回环地址要求客户端与服务共享网络环境；跨主机时请使用受信的 TLS 入口。演练令牌一小时后过期，续签后更新客户端令牌文件或环境变量（`zeroagent` 的 `bearer_token_file` 支持自动热感知轮换）。
:::

切换到[集群部署](./docs/cluster.md)时，Remote Write 和 OTLP 发往 `zm-insert`（`:8428` / `:4317`），Grafana、Web UI 和 Remote Read 指向 `zm-select`（`:8429`）。更多查询与 Exemplars 用法见 [PromQL、Exemplars 与兼容性](./promql.md)。
