---
description: ZeroAgent 0.8.1 产品概览：11.52 MiB 纯 Rust 指标采集代理，FlatBatch 零分配内存池、34.58M–37.90M s/s Remote Write 转发、Pull CPU 比 vmagent 低 2.5–3.4×、OTLP/Influx/OpenTSDB 全面领先、100 租户 RSS 降 24.3× 与 20k 目标零风暴热重载。
---

# ZeroAgent 0.8.1 边缘指标采集代理

`zeroagent` 是 **ZeroMetrics 0.8.1** 生态中的轻量级、超高吞吐指标采集与多协议汇聚代理（全面对标并在核心指标上反超 `vmagent`），专为大规模 Prometheus 拉取抓取、多协议推送接入、边缘流式聚合、高基数防护与断网零丢失远程写入打造，采用 [Apache License 2.0 (Apache-2.0)](https://github.com/SamuelSupe/zerometrics/blob/main/LICENSE) 协议开源。

`zeroagent` 仅依赖核心底层库 `zm-core`，**零引入** `zm-storage`、`zm-promql`、`zm-cluster` 或 `zm-http`，静态友好独立二进制仅 **11.52 MiB**（比 `vmagent-prod v1.159.0` 的 `20.93 MiB` 小 **45%**）。在 **v0.8.1** 中，`zeroagent` 通过扁平字节内存池 `FlatBatch` + `mimalloc`、零 `prost` 流式编解码器与严格校验的 RW 透传管线，将 Pull CPU 压低至 `vmagent` 的 **1/2.5–1/3.4**，将 RW v1 / RW v2 推送吞吐推高至 **34.58M / 37.90M s/s**，并在 OTLP/HTTP、InfluxDB 与 OpenTSDB 上全面反超 `vmagent`。

## 端到端数据流水线 {#architecture}

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                         采集与多协议接入层                                 │
  │  Pull (6 种 SD: Static/File/HTTP/DNS/K8s/Consul + 一致性哈希分片)          │
  │  Push (RW v1/v2 校验透传 · OTLP HTTP/gRPC · InfluxDB · Graphite · TSDB)   │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  FlatBatch 扁平字节内存池 (0 allocs/sample) + 阶段 1/2 Relabeling         │
  │  15 种动作 + 字面量/精确集快路径 + ReDoS 防护 + /relabel-debug 调试器       │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  边缘治理: 分片 StreamAggr (9 类输出 + SplitMix64) · Dedup · 基数防爆      │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  阶段 3 Per-URL 共享编码扇出 (write_relabel + 有界多租户分流 -24.3× RSS)   │
  │    [有界内存队列] ──背压/故障溢写──> [ZMSPOOL1 持久化磁盘缓冲 (io_uring)]   │
  │  编码协议: Prometheus Remote Write v2 (symbols + Zstd) / v1 (Snappy)    │
  └─────────────────────────────────────────────────────────────────────────┘
```

## v0.8.1 引擎核心突破与能力全景 {#capabilities}

### 1. 扁平字节池 `FlatBatch`、零 `prost` 解码与校验透传
- **零堆分配热路径**：v0.8.1 将样本批次重构为可复用扁平字节内存池 `FlatBatch` + `mimalloc`，RW v2 解码每样本堆分配由 `13.25` 次降至 **`0.00` 次**，RW v1 解码延迟由 `128.5 ns` 降至 **`18.9 ns`（6.80×）**。
- **严格对齐的 RW 校验透传（`d698e14`）**：在零边缘变换的 RW v1→v1 / RW v2→v2 转发中，校验后直接复用已压缩帧并遵守微批合并阈值与精确语义边界（自动对自定义桶直方图、未排序/重复标签与超限 Exemplars 回退标准编解码，0 偏差），RW v1 达 **`34.58M s/s`**、RW v2 Zstd 达 **`37.90M s/s`**。

### 2. 6 种服务发现、20k 零风暴热重载与零配置抓取分片
- **全量 6 种热加载 SD**：`static_configs`、`file_sd_configs`、`http_sd_configs`、`dns_sd_configs`、`kubernetes_sd_configs`（`node`/`service`/`endpoints`/`endpointslice`/`pod`/`ingress`）与 `consul_sd_configs`。
- **热重载 0 `STALE_NAN` 风暴**：v0.8.1 在 `SIGHUP` / `POST /-/reload` 期间平滑保留旧 provider 活跃目标直至新一轮发现就绪，彻底消除 2 万目标热重载瞬间的 `active=0` 掉点与 `STALE_NAN` 风暴，同时 `/api/v1/targets` 响应提速 **5.1×**（`76.3 → 14.8 ms`）、SD 内存降 **33%–39%**。
- **一致性哈希水平分片**：配置 `cluster.members_count` 与 `cluster.replication_factor` 即可无中心分片；Kubernetes StatefulSet 注入 `POD_NAME` 后自动推导 `member_num`。

### 3. 开箱兼容 `prometheus.yml` 的 Pull Scraper + 6 类 Push 协议
- **Pull 抓取**：直接复用 `prometheus.yml` 的 `global`、`scrape_configs`、`relabel_configs`、`metric_relabel_configs` 与 `remote_write`；400k@2s 抓取 CPU 较 `vmagent` 低 **`3.25×–3.37×`**，OpenMetrics + Exemplars RW v2 内联快路径 CPU 降 **`2.76×`**。
- **6 类推送接入**：统一接收 **Prometheus Remote Write v1/v2**（Snappy/Zstd，`POST /api/v1/write`）、**OTLP/HTTP**（`11.72M s/s`，`POST /v1/metrics`）、**OTLP/gRPC**（`4.56M s/s`，`:4317`）、**InfluxDB Line Protocol**（`11.80M s/s`）、**Graphite Plaintext**（TCP `:2003`）与 **OpenTSDB HTTP**（`10.94M s/s`）。

### 4. 分片流式聚合（`StreamAggr`）、有界百租户分流与基数防爆
- **边缘预聚合**：`stream_aggr` 支持 9 类聚合输出（含 `quantiles(phi1,phi2,...)`，v0.8.1 升级为分片零分配组哈希 + **SplitMix64** 无偏蓄水池采样），100k/s CPU 降 **1.98×**、峰值毛刺降 **4.1×**、RSS 降 **54%**。
- **有界多租户分流**：100 租户 `tenant_label` 路由增设全局未压缩缓冲硬顶与锁外并发编码，峰值 RSS 由 `1,500 MiB` 暴降至 **`61.8 MiB`（`-24.3×`）**，吞吐提升 **`3.40×`**，P99 降 **`19.0×`**。
- **去重与基数防护**：内置 `dedup_min_scrape_interval`（锁外释放）与按指标/标签隔离的 `cardinality` 限流器。

### 5. `ZMSPOOL1` 持久化磁盘缓冲、共享扇出与内置 `/relabel-debug`
- **原生 RW v2 + Zstd 与多 URL 共享编码**：同配置目标一次编码 O(1) 共享 `Bytes`，1→4 扇出提速 **2.31×**；单路下游 503 宕机时其余健康目标保持 **99.1%** 吞吐（0 队头阻塞），稳态 500k 队头 P50 快 **7.88×**、CPU 降 **5.72×**。
- **断网零丢失**：Per-URL `ZMSPOOL1` 分段磁盘缓冲（逐帧 `CRC32`、`O_NOFOLLOW`、`max_disk_usage` 淘汰、原生 Linux `io_uring` + POSIX 自动回退、显式 `ack`/`nack`），4 秒全中断 @ 200k/s 交付 **139.8 万样本 / 0 丢失**，净排空 **`<1 ms`**。
- **内置零 CDN UI（`:8429`）**：提供 `/`、`/ui/`、`/targets`、`/service-discovery`、`/api/v1/status/remotewrite`、脱敏 `/api/v1/status/config` 与交互式 **`/relabel-debug`** 3 阶段逐步追踪调试器。

## 与 `vmagent-prod v1.159.0` 实测亮点（v0.8.1，4 线程） {#vs-vmagent}

在同机 4 线程背靠背实测（`2263390` + `d698e14`）中，**ZeroAgent 0.8.1** 对比 **vmagent-prod v1.159.0** 与 **v0.8.0**：

| 测试维度 | ZeroAgent 0.8.0 | **ZeroAgent 0.8.1** | `vmagent-prod v1.159.0` | 对比结论 |
| --- | ---: | ---: | ---: | --- |
| **独立二进制体积** | 11.52 MiB | **11.52 MiB** | 20.93 MiB | **小 45%** |
| **A1a Pull 50k@1s Raw CPU / RSS** | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | **CPU 比 `vmagent` 低 2.53×** |
| **A1b Pull 400k@2s (`v2` Zstd) CPU / 带宽** | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | **CPU 低 3.37× · 省带宽 11.2×** |
| **A2 Push RW v1→v1 吞吐 / CPU** | 9.09M / 26.5s | **34.58M / 12.9s** | 39.74M / 21.2s | **3.80× vs 0.8.0 · CPU 低 1.64× vs `vmagent`** |
| **A2 Push RW v2→v2 Zstd 吞吐 / RSS** | 7.57M / 22.8 MiB | **37.90M / 19.7 MiB** | — | **5.01× vs 0.8.0 · P99 4.2 ms** |
| **A2 Push OTLP/HTTP 吞吐 / RSS** | 2.75M / 56.4 MiB | **11.72M / 38.5 MiB** | 9.15M / 105.8 MiB | **快 28% · 内存低 2.75×** |
| **A2 Push InfluxDB 吞吐 / RSS** | 3.40M / 40.3 MiB | **11.80M / 38.3 MiB** | 11.46M / 86.3 MiB | **快 3% · 内存低 2.25×** |
| **A2 Push OpenTSDB 吞吐 / RSS** | 3.02M / 37.8 MiB | **10.94M / 32.6 MiB** | 7.14M / 84.2 MiB | **快 53% · 内存低 2.58×** |
| **A3 100 租户分流 吞吐 / RSS / P99** | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **RSS 降 24.3× · 吞吐 3.40× · P99 19.0×** |
| **A6 20k Target `/targets` & 热重载** | 76.3ms · `active=0` | **14.8ms · `active=2,523`** | — | **快 5.14× · 0 `STALE_NAN` 风暴** |
| **4s 断网 @ 200k/s RSS / 排空 / 丢数** | 19.77M / 1.000s / 0 | **19.77M / 1.000s (`<1ms` 净) / 0** | 89.53M / 3.13s / 0 | **RSS 低 4.5× · 排空快 3.1× · 0 丢失** |

::: info 客观边界说明
在同批 4 线程对比中，`vmagent-prod v1.159.0` 在合成极限 RW v1→v1 峰值（`39.74M` vs `34.58M s/s`，但 ZeroAgent CPU 低 1.64×）、Graphite TCP 原始吞吐（`11.24M` vs `5.01M s/s`，ZeroAgent RSS 低 3.56×）及 400k@2s Pull RSS（`99.0` vs `110.8 MiB`，ZeroAgent CPU 低 3.25×–3.37×）上仍有优势。完整数据请查阅 [ZeroMetrics & ZeroAgent vs VM 基准对比](./benchmarks.md#zeroagent-bench)。
:::

## 快速体验与生产部署 {#quickstart}

::: code-group

```bash [独立 .deb / .rpm]
# Debian / Ubuntu
ARCH=$(dpkg --print-architecture)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zeroagent_0.8.1_${ARCH}.deb"
sudo dpkg -i "zeroagent_0.8.1_${ARCH}.deb"
sudo systemctl enable --now zeroagent

# RHEL / Rocky / Fedora
ARCH=$(uname -m)
curl -fLsS -O "https://github.com/SamuelSupe/zerometrics/releases/download/v0.8.1/zeroagent-0.8.1-1.${ARCH}.rpm"
sudo dnf install -y "./zeroagent-0.8.1-1.${ARCH}.rpm"
```

```bash [Docker Compose 全栈]
# 一键启动 ZeroMetrics 0.8.1 + ZeroAgent 0.8.1（RW v2 Zstd + ZMSPOOL1 持久化卷）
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

- [ZeroAgent 0.8.1 完整使用与运维手册](./docs/zeroagent.md)：全部 CLI 参数、YAML Schema、6 种 SD 配置、最小权限 RBAC、15 种 Relabel 动作与告警规则。
- [ZeroMetrics & ZeroAgent vs VM 完整基准](./benchmarks.md)：查看 TSDB、13 类对抗压测与采集代理全部明细及交互图表。
- [部署、打包与 K8s Operator 指南](./deploy.md)：查看 systemd、Docker、Helm 与 Operator `ZeroMetricsCluster` 生产拓扑。
