---
description: ZeroAgent 0.8.0 产品概览：11.52 MiB 纯 Rust 指标采集代理，支持 6 种服务发现、兼容 prometheus.yml、6 类推送协议、流式聚合、ZMSPOOL1 断网零丢失缓冲、/relabel-debug 调试器与 vs vmagent 实测对比。
---

# ZeroAgent 0.8.0 边缘指标采集代理

`zeroagent` 是 **ZeroMetrics 0.8.0** 生态中的轻量级、高吞吐指标采集与多协议汇聚代理（对标并超越 `vmagent`），专为大规模 Prometheus 拉取抓取、多协议推送接入、边缘流式聚合、高基数防护与断网零丢失远程写入打造，采用 [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE) 协议开源。

`zeroagent` 仅依赖核心底层库 `zm-core`，**零引入** `zm-storage`、`zm-promql`、`zm-cluster` 或 `zm-http`，静态友好独立二进制仅 **11.52 MiB**（比 `vmagent-prod v1.159.0` 的 `20.93 MiB` 小 **45%**），在边缘节点、DaemonSet 与高基数 Kubernetes 集群中均保持超低内存占用与无 GC 抖动的确定性尾延迟。

## 端到端数据流水线 {#architecture}

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                         采集与多协议接入层                                 │
  │  Pull (6 种 SD: Static/File/HTTP/DNS/K8s/Consul + 一致性哈希分片)          │
  │  Push (RW v1/v2 · OTLP HTTP/gRPC · InfluxDB · Graphite TCP · OpenTSDB)  │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  阶段 1/2 Relabeling (relabel_configs -> metric_relabel_configs)        │
  │  15 种动作 + ReDoS 防护 + /relabel-debug 在线逐步追踪调试器                │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  边缘治理管线: StreamAggr (9 类输出) · Dedup · Per-Metric Cardinality     │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  阶段 3 Per-URL 隔离扇出 (write_relabel_configs + tenant_label 动态路由)  │
  │    [有界内存队列] ──背压/故障溢写──> [ZMSPOOL1 持久化磁盘缓冲 (io_uring)]   │
  │  编码协议: Prometheus Remote Write v2 (symbols + Zstd) / v1 (Snappy)    │
  └─────────────────────────────────────────────────────────────────────────┘
```

## 核心能力全景 {#capabilities}

### 1. 6 种服务发现与零配置抓取分片
- **全量 6 种热加载 SD**：`static_configs`、`file_sd_configs`、`http_sd_configs`、`dns_sd_configs`、`kubernetes_sd_configs`（`node`/`service`/`endpoints`/`endpointslice`/`pod`/`ingress`）与 `consul_sd_configs`。
- **一致性哈希水平分片**：配置 `cluster.members_count` 与 `cluster.replication_factor` 即可无中心分片；Kubernetes StatefulSet 中注入 `POD_NAME` 后自动从序号后缀推导 `member_num`，零额外配置。

### 2. 开箱兼容 `prometheus.yml` 的 Pull Scraper + 6 类 Push 协议
- **Pull 抓取**：直接兼容 `prometheus.yml` 的 `global`、`scrape_configs`、`relabel_configs`、`metric_relabel_configs` 与 `remote_write`，零改造迁移现有抓取任务。
- **6 类推送接入**：统一接收 **Prometheus Remote Write v1/v2**（Snappy/Zstd，`POST /api/v1/write`）、**OTLP/HTTP**（`POST /v1/metrics`）、**OTLP/gRPC**（`:4317`）、**InfluxDB Line Protocol**（`POST /write` & `/api/v2/write`）、**Graphite Plaintext**（TCP `:2003`）与 **OpenTSDB HTTP**（`POST /api/put`）。

### 3. 边缘流式聚合（`StreamAggr`）、去重与基数防爆
- **边缘预聚合**：`stream_aggr` 支持 9 类聚合输出（`sum_samples`、`avg`、`min`、`max`、`count_samples`、`count_series`、`increase`、`total` 与 `quantiles(phi1,phi2,...)`），开启 `drop_input: true` 直接在边缘降维消峰。
- **去重与基数防护**：内置 `dedup_min_scrape_interval` 边缘去重与按指标/标签隔离的 `cardinality` 限流器，异常高基数绝不阻塞同批次健康序列。

### 4. `ZMSPOOL1` 持久化磁盘缓冲与 Remote Write v2 + Zstd
- **原生 RW v2 + Zstd**：基于去重字符串符号表（`symbols`），完整保留 `start_timestamp`、Native Histograms、Exemplars 与元数据，在 50k/s Pull 实测中将传输带宽压至 **`0.87 B/样本`**（较 `vmagent` `17.27 B/样本` 减少 **19.7×**）。
- **断网零丢失**：每个远端 URL 拥有隔离的有界内存队列与 `ZMSPOOL1` 分段磁盘缓冲（逐帧 `CRC32`、`O_NOFOLLOW`、`max_disk_usage` 淘汰、原生 Linux `io_uring` + POSIX 自动回退、显式 `ack`/`nack` 确认），后端 4 秒全中断 @ 200k/s 实测交付 **139.8 万样本 / 0 丢失**，恢复净排空 **`<1 ms`**。

### 5. 内置 Web 诊断台、`/relabel-debug` 与零停机热重载
- **内置零 CDN UI（`:8429`）**：提供 `/`、`/ui/`、`/targets`、`/service-discovery`、`/api/v1/status/remotewrite`、脱敏 `/api/v1/status/config` 与交互式 **`/relabel-debug`** 3 阶段逐步追踪调试器（支持 15 种动作含 `keep_metrics`/`drop_metrics`/`keep_if_equal`/`drop_if_equal`）。
- **热重载**：发送 `SIGHUP`（`systemctl reload zeroagent`）或调用 `POST /-/reload`，先全量校验配置再原子切换，错误配置自动拒绝且不断流。

## 与 `vmagent-prod v1.159.0` 实测亮点 {#vs-vmagent}

在同机 4 线程背靠背实测（`a95e0e1`）中，**ZeroAgent 0.8.0**（RW v1 Snappy / RW v2 Zstd）对比 **vmagent-prod v1.159.0**：

| 测试维度 | ZeroAgent 0.8 (RW v1 Snappy) | ZeroAgent 0.8 (RW v2 Zstd) | `vmagent-prod v1.159.0` | 对比结论 |
| --- | ---: | ---: | ---: | --- |
| **二进制体积** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | **小 45%** |
| **Bench 1 (50k/s Pull) 峰值 RSS** | **46.35 MiB** | **52.96 MiB** | 86.68 MiB | **低 39%–47%** |
| **Bench 1 (50k/s Pull) 线缆带宽** | **5.77 B/s** | **0.87 B/s** | 17.27 B/s | **RW v2 Zstd 省 19.7×** |
| **Bench 1 (50k/s Pull) 启动 WaitReady** | **13.6 ms** | **26.7 ms** | 44.3 ms | **快 1.7×–3.3×** |
| **Bench 2 (Push 16c×2k) 峰值 RSS** | **33.25 MiB** | **28.00 MiB** | 123.93 MiB | **低 3.7×–4.4×** |
| **Bench 2 (Push 16c×2k) 出口带宽** | 19.43 B/s | **7.05 B/s** | 19.36 B/s | **RW v2 Zstd 省 2.75×** |
| **Bench 3 (4s 断网 @ 200k/s) 峰值 RSS** | **21.61 MiB** | **19.77 MiB** | 89.53 MiB | **低 4.1×–4.5×** |
| **Bench 3 (4s 断网) 磁盘缓冲体积** | **16.28 MiB** | **5.85 MiB** | 17.30 MiB | **RW v2 Zstd 小 3.0×** |
| **Bench 3 (4s 断网) 恢复总排空耗时** | **1.000s（净 <1ms）** | **1.000s（净 <1ms）** | 3.13s（净 2.13s） | **总恢复快 3.1×，0 丢失** |

::: info 客观边界说明
在同批测试中，`vmagent-prod v1.159.0` 在 Bench 1 / Bench 3 的进程 CPU 耗时更低（`1.10s` vs `2.23–2.28s`，`1.05s` vs `1.53–1.59s`），并在 Bench 2 的合成极限 Push 吞吐上限更高（`10.04M` vs `5.81M/5.69M samples/s`）。完整数据与分析请查阅 [ZeroMetrics & ZeroAgent vs VM 基准对比](./benchmarks.md#zeroagent-bench)。
:::

## 快速体验与生产部署 {#quickstart}

::: code-group

```bash [独立 .deb / .rpm]
# Debian / Ubuntu
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0/zeroagent_0.8.0_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.0_${ARCH}.deb"
sudo systemctl enable --now zeroagent

# RHEL / Rocky / Fedora
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.0/zeroagent-0.8.0-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.0-1.${ARCH}.rpm"
```

```bash [Docker Compose 全栈]
# 一键启动 ZeroMetrics 0.8.0 + ZeroAgent 0.8.0（RW v2 Zstd + ZMSPOOL1 持久化卷）
docker compose -f deploy/docker/docker-compose.agent.yml up -d
curl -fsS http://127.0.0.1:8429/-/ready
# 打开浏览器访问内置诊断台与 /relabel-debug: http://127.0.0.1:8429/
```

```bash [Helm v3 Chart]
# StatefulSet 一致性哈希分片模式（自动注入 POD_NAME + PVC 磁盘缓冲）
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset --set replicas=3 --set otlpGrpc.enabled=true
```

```yaml [Kubernetes Operator (spec.agent)]
apiVersion: zerometrics.io/v1alpha1
kind: ZeroMetricsCluster
metadata:
  name: prod-metrics
spec:
  hotReload:
    enabled: true
  agent:
    enabled: true
    replicas: 2
    protocol: v2
    compression: zstd
    enableOtlpGrpc: true
    spoolVolumeSize: 20Gi
```

:::

### 下一步阅读

- [ZeroAgent 0.8.0 完整使用与运维手册](./docs/zeroagent.md)：全部 CLI 参数、YAML Schema、6 种 SD 配置、最小权限 RBAC、15 种 Relabel 动作与告警规则。
- [ZeroMetrics & ZeroAgent vs VM 完整基准](./benchmarks.md)：查看 TSDB 与采集代理全部三档压测明细与交互图表。
- [部署、打包与 K8s Operator 指南](./deploy.md)：查看 systemd、Docker、Helm 与 Operator `ZeroMetricsCluster` 生产拓扑。
