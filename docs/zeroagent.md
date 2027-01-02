# ZeroAgent 0.8.2 指标采集代理使用与运维手册

`zeroagent` 是 **ZeroMetrics 0.8.2** 生态中的轻量级、高吞吐指标采集与转发代理（对标并超越 `vmagent`），专为大规模 Prometheus 拉取采集、多协议推送接入、边缘流式聚合与断网零丢失远程写入而设计。

`zeroagent` 仅依赖核心底层库 `zm-core`（并在 v0.8.2 中首次直接集成 `zm-core` 静态验证的 Zerolang SIMD 解析叶内核），**不引入** `zm-storage`、`zm-promql`、`zm-cluster` 或 `zm-http`，编译为单一静态友好二进制 `/usr/bin/zeroagent`（stripped 仅 **11.52 MiB**，较 `vmagent-prod` 缩小 45%），在低内存与高基数边缘节点上同样具备极低资源占用与确定性延迟。

---

## 一、架构总览与数据流水线

```text
  ┌─────────────────────────────────────────────────────────────────────────┐
  │                         采集与多协议接入层                                 │
  │  Pull (6 种 SD: Static/File/HTTP/DNS/K8s/Consul + 一致性哈希分片)          │
  │  Push (RW v1/v2 · OTLP HTTP/gRPC · InfluxDB · Graphite TCP · OpenTSDB)  │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  阶段 1/2 Relabeling (relabel_configs -> metric_relabel_configs)        │
  │  全量 15 种动作 + /relabel-debug 逐步追踪调试器                             │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  边缘治理管线: Stream Aggregation · Dedup · Per-Metric Cardinality Guard │
  └───────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
  ┌─────────────────────────────────────────────────────────────────────────┐
  │  阶段 3 Per-URL 独立分发扇出 (write_relabel_configs + tenant_label 路由)  │
  │  每个 Remote Write URL 拥有完全隔离的双层缓冲:                              │
  │    [有界内存队列] ──背压/故障溢写──> [ZMSPOOL1 持久化磁盘缓冲 (io_uring)]   │
  │  编码协议: Prometheus Remote Write v2 (符号表去重 + Zstd) / v1 (Snappy)   │
  └─────────────────────────────────────────────────────────────────────────┘
```

### 核心特性一览

- **极简依赖与轻量运行**：零 TSDB/PromQL 引擎负担，单进程即可支撑数万采集目标与百万级时间序列。
- **开箱兼容 `prometheus.yml`**：无缝复用 Prometheus 抓取配置、标签重写与多种服务发现，迁移零改造成本。
- **原生 Remote Write v2 + Zstd**：采用去重字符串符号表（`symbols`），完整保留 `start_timestamp`、原生直方图（Native Histograms）、Exemplars 与指标元数据，网络带宽较 RW v1 + Snappy 显著下降。
- **端到端断网零丢失**：每个目标端独立维护 `ZMSPOOL1` 分段磁盘缓冲队列，配合 Linux 原生 `io_uring` 与 `ack`/`nack` 确认机制，后端维护或网络抖动期间不丢数据，恢复后自动续传。
- **多租户隔离与高基数防爆**：内置边缘 `CardinalityGuard`，单指标/单标签异常爆炸绝不影响同批次健康指标；支持按 `tenant_label` 动态拆分并注入 `X-Scope-OrgID`。

---

## 二、与 `vmagent` 的特性与裸机实测对比

| 能力维度 | `zeroagent` (ZeroMetrics 0.8.2) | `vmagent` (VictoriaMetrics v1.159.0) |
| --- | --- | --- |
| **实现语言与运行时** | Pure Rust + `zm-core` + Zerolang SIMD 解析内核（**11.52 MiB** stripped，无 GC 抖动，确定性尾延迟） | Go（**20.93 MiB** stripped，带 GC） |
| **Remote Write v2 原生支持** | **原生一等支持**（`symbols` 符号表去重 + Zstd/Snappy + `start_timestamp` + 原生直方图 + Exemplars + 元数据，遇 HTTP 415 自动零丢失降级 `Zstd → Snappy`） | 以 RW v1 / VM 私有扩展协议为主 |
| **持久化磁盘缓冲** | **`ZMSPOOL1` 分段帧格式**（每帧独立 CRC32、`O_NOFOLLOW` 防符号链接攻击、严格 `max_disk_usage` 淘汰、原生 `io_uring` + POSIX 自动回退） | `persistentqueue`（标准 POSIX 文件 I/O） |
| **`prometheus.yml` 兼容** | 原生兼容 `global`、`scrape_configs`、`relabel_configs`、`metric_relabel_configs`、`remote_write` | 兼容大部分抓取与 relabel 配置 |
| **服务发现（SD）** | **6 种主流 SD**：Static、File、HTTP、DNS、Kubernetes、Consul | 支持多种云厂商与常见 SD |
| **水平抓取分片** | 一致性哈希分片（`members_count` / `member_num` / `replication_factor`），StatefulSet 自动解析 `POD_NAME` 序号实现零配置分片 | `-promscrape.cluster.*` 分片 |
| **Relabeling 引擎与调试** | **15 种全量动作**（含 `keep_metrics`/`drop_metrics`/`keep_if_equal`/`drop_if_equal`），ReDoS 大小限制，内置 `/relabel-debug` 逐步追踪 | 支持扩展动作与 `/target-relabel-debug` |
| **多协议 Push 接入** | RW v1/v2、OTLP HTTP/gRPC、InfluxDB v1/v2、Graphite TCP、OpenTSDB HTTP | 支持多种推送协议 |
| **边缘流式聚合与去重** | 原生 `stream_aggr`（9 类输出含 `quantiles` + `drop_input`）与 `dedup_min_scrape_interval` | 支持 `-streamAggr.*` 与去重 |
| **高基数边缘保护** | 原生 `cardinality`（按指标/按标签隔离拒绝，不波及健康序列） | 支持基数限制器 |
| **Kubernetes Operator 深度集成** | `ZeroMetricsCluster` `spec.agent` 原生托管，自动绑定 `http://<cluster>-insert:8428/api/v1/write` 并支持无重启热加载 | 需独立部署 `VMAgent` CRD |

### 裸机实测摘要（`ZeroAgent 0.8.x` vs `vmagent-prod v1.159.0`）

OrbStack Linux `aarch64` 同机背靠背实测（锁定 4 线程、`queues=8`、`max_block_samples=10000`，完整 6 类负载矩阵与客观边界见 [全栈对比手册](vs-victoriametrics.md)）：

| 基准场景 / 指标 | `vmagent-prod v1.159.0` | `ZeroAgent 0.8.0`（`197ae34`） | `ZeroAgent 0.8.1`（`2263390`+） |
| --- | ---: | ---: | ---: |
| **Stripped 二进制体积** | 20.93 MiB | **11.52 MiB（-45%）** | **11.52 MiB（-45%）** |
| **A1a 50k@1s Raw 拉取 CPU / RSS** | 0.81s · 69.7 MiB | 0.50s · 67.5 MiB | **0.32s（2.53× 省 CPU）** · **52.8 MiB** |
| **A1b 400k@2s 拉取（RW v2 Zstd）CPU / 带宽** | 2.63s · 20.74 B/s（RW v1） | 2.04s · 1.85 B/s | **0.78s（3.37× 省 CPU）** · **1.85 B/s（11.2× 省带宽）** |
| **A2 Push RW v1→v1 吞吐 / CPU / RSS / p99** | **39.74M s/s** · 21.2s · 35.6M · 4.0ms | 9.09M · 26.5s · 24.5M · 8.7ms | **34.58M s/s（3.80×）** · **12.9s（1.64× 省 CPU）** · **29.4M** · **5.3ms** |
| **A2 Push RW v2→v2 Zstd 吞吐 / CPU / RSS / p99** | — | 7.57M · 27.9s · 22.8M · 9.4ms | **37.90M s/s（5.01×）** · **14.2s** · **19.7M** · **4.2ms** |
| **A2 OTLP HTTP / Influx / OpenTSDB 推送** | 9.15M / 11.46M / 7.14M s/s | 2.75M / 3.40M / 3.02M s/s | **11.72M（+28%） / 11.80M（+3%） / 10.94M（+53%）s/s**（RSS 低 **2.25×–2.75×**） |
| **A3 100 租户分流 吞吐 / 峰值 RSS / p99** | — | 1.95M s/s · 1,500 MiB · 319ms | **6.61M s/s（3.40×）** · **61.8 MiB（-24.3× RSS）** · **16.8ms** |
| **A5 1→4 扇出（含 1 路 503 落盘，`uring`）** | — | 4.10M s/s · p99 28.1ms | **8.52M s/s（0 队头阻塞）** · **p99 19.4ms** |
| **A6 20k `file_sd` 热重载活跃数 / `/targets`** | — | `active=0`（`STALE_NAN` 风暴） · 76.3ms | **`active=2,523`（0 风暴）** · **14.8ms（5.14×）** |

### v0.8.2 ZeroAgent 首次 Zerolang SIMD 解析加速（73×2 扩展，`41b6e3c` + `a1990e7`）

**ZeroAgent 0.8.2** 首次直接启用 `zm-core` 中经双架构静态验证的 Zerolang SIMD 叶内核（新增 `find_delim4`、`parse_u64_digits` 并协同既有 `zm_ascii`，对应保护页 C 套件 `leaves_v8_agent.c`），同时在短标签/短 Token 路径保持内联标量扫描（`UTF8_SIMD_MIN_BYTES = 64`）彻底消除 FFI 税。OrbStack Linux `aarch64`（`--release --locked`）0-ULP 逐样本等价实测：

| 解析器（`crates/zm-agent`） | 接入的 Zerolang SIMD 能力 | Release A/B 实测提速（`aarch64`，0-ULP） |
| --- | --- | --- |
| **`parse_graphite_lines`** | 整包 ASCII/UTF-8 校验 + `find_delim4` 分隔扫描 + `parse_u64_digits` | **1.55×–1.99×**（**`783.1+ MiB/s`**） |
| **`parse_influx_lines`** | 整包 ASCII 快路径 + `find_delim4` 字段/标签扫描 + 整数解析 | **1.27×–1.30×**（**`472.3 MiB/s`**） |
| **`parse_text_exposition`**（50k 行） | 整包 `validate_utf8` + `split_lines` + 数值解析 + 短 Token 内联免 FFI 税 | **1.20×**（`9.48 → 7.92 ms`） |
| **`parse_opentsdb_telnet`** | 空白与行界 SIMD 扫描 + 时间戳解析 | **1.10×** |
| **`decode_rw_v1_proto`** | 长度阈值门控 SIMD UTF-8 校验（`>= 64 B`） | **1.01×**（零回退） |

### v0.8.1 引擎核心优化与稳定性亮点（`26556f0`、`d698e14`）

- **扁平字节 Arena `FlatBatch` 与零 `prost` 流式编解码**：将热路径每样本堆分配压降至 **0 次**（RW v1 解码 `128.5 → 18.9 ns`，RW v2 解码分配 `13.25 → 0.00 次/样本`），原生内联编码 Exemplars/Native Histograms 并为 OTLP/InfluxDB/OpenTSDB/Graphite 全面提速。
- **经校验的 RW v1/v2 透传与严格对等（`d698e14`）**：无边缘变换且目标规格匹配时校验后零重编透传压缩帧；强制要求 `obs >= direct_encode_threshold` 保留微批合并能力，并对 RW v1 自定义桶直方图（`schema == -53`）、未排序/重复标签与超限 Exemplars 无缝回退规范编码保证 100% 语义一致。
- **32 分片流式聚合/去重与 SplitMix64 蓄水池 RNG（`d698e14`）**：消除多核互斥锁瓶颈，采用流式 `Xxh3` 组指纹与 O(1) 窗口交换；分位数有界蓄水池采用无偏 **SplitMix64** 混洗，消除 2 次幂样本流下的低位偏置。
- **有界多租户分流、共享多 URL 扇出与零 `STALE_NAN` 热重载**：锁外租户切分与全局未压缩内存硬顶使 100 租户 RSS 暴降 **-24.3×**；同规格多 URL 共享 O(1) `Bytes` 编码并异步落盘（`ZMSPOOL1` 256 KiB 预读 + 单次游标 `fsync`）；热重载保留动态 SD 旧快照直至新轮首拉就绪，根除 20k 目标 `STALE_NAN` 风暴并将 `/api/v1/targets` 提速 **5.1×**。

---

## 三、命令行参数与配置文件参考

### 1. CLI 参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--config <path>` | 必填 | YAML 配置文件路径（兼容 `prometheus.yml` 与 `zeroagent` 扩展字段） |
| `--http-addr <addr>` | `0.0.0.0:8429` | HTTP 监听地址（Web UI、诊断接口、Push 接入、`/metrics`、健康检查与热加载） |
| `--grpc-addr <addr>` | 无（可选） | OTLP/gRPC 监听地址（如 `0.0.0.0:4317`） |
| `--spool-dir <path>` | `/var/lib/zeroagent/spool` | `ZMSPOOL1` 持久化磁盘缓冲根目录 |
| `--io-engine <auto\|uring\|posix>` | `auto` | Linux 磁盘 I/O 引擎：`auto`（自动探测 `io_uring` 并在受限时无缝回退 POSIX）、`uring` 或 `posix` |
| `--cluster-members-count <N>` | `1` | 集群抓取分片总成员数 |
| `--cluster-member-num <K>` | 自动从 `POD_NAME` 推导 | 当前成员序号（`0..N-1`）；未指定时自动解析 `POD_NAME` 末尾 `-<ordinal>` |
| `--cluster-replication-factor <R>` | `1` | 每个目标被重复抓取的副本数（`1 <= R <= N`） |
| `--check-config` | `false` | 校验配置语法、URL、正则、分片边界及限制项后退出（不启动服务） |

### 2. YAML 顶层配置结构

```yaml
http_addr: "0.0.0.0:8429"
grpc_addr: "0.0.0.0:4317"            # 可选：启用 OTLP/gRPC
# graphite_addr: "0.0.0.0:2003"      # 可选：启用 Graphite TCP
spool_dir: /var/lib/zeroagent/spool
log_level: info
io_engine: auto

global:
  scrape_interval: 15s
  scrape_timeout: 10s
  external_labels:
    cluster: prod-cn-east-1
    agent: zeroagent

cluster:
  members_count: 1
  # member_num: 0                    # K8s StatefulSet 中留空以自动读取 POD_NAME
  replication_factor: 1

dedup_min_scrape_interval: 15s       # 可选：边缘去重窗口

cardinality:
  max_series_per_metric: 100000
  max_values_per_label: 50000

stream_aggr: []
scrape_configs: []
remote_write: []
```

校验配置：

```bash
zeroagent --check-config --config /etc/zeroagent/zeroagent.yaml
```

---

## 四、`prometheus.yml` 平滑迁移指南

`zeroagent` 直接支持标准 Prometheus 抓取与远程写入配置，可直接复用现有 `prometheus.yml`：

1. **直接复用段落**：`global`（`scrape_interval`、`scrape_timeout`、`external_labels`）、`scrape_configs`（`job_name`、`metrics_path`、`scheme`、`honor_labels`、`honor_timestamps`、`sample_limit`、`target_limit`、`label_limit`、`basic_auth`、`bearer_token`/`bearer_token_file`、`tls_config`、6 种 `*_sd_configs`、`relabel_configs`、`metric_relabel_configs`）以及 `remote_write`（`url`、`write_relabel_configs`、`basic_auth`、`bearer_token`/`bearer_token_file`、`tls_config`、`send_exemplars`、`send_native_histograms`）。
2. **建议开启的 `zeroagent` 增强项**：
   - 将 `remote_write[].protocol` 设为 `v2`，`compression` 设为 `zstd`（推送到 ZeroMetrics 0.8.2 时压缩率与吞吐最优；若下游仅支持 Snappy 并返回 HTTP 415，将自动无损降级至 Snappy）。
   - 配置 `spool_dir` 与 `remote_write[].max_disk_usage`（例如 `1073741824` = 1 GiB），在后端维护或网络抖动时自动落盘缓冲。
   - 在高基数环境下配置 `cardinality` 与 `stream_aggr`，在采集侧提前消峰。
3. **验证与切换**：先使用 `zeroagent --check-config --config prometheus.yml` 校验，再通过 `/targets` 与 `/relabel-debug` 核对目标发现和标签重写结果。

---

## 五、6 种服务发现与 Kubernetes 最小权限 RBAC

`zeroagent` 支持以下 6 种服务发现机制（均可热加载，无需重启进程）：

1. **`static_configs`**：静态目标列表与附加标签。
2. **`file_sd_configs`**：监听本地 JSON/YAML 目标文件（支持通配符与刷新间隔）。
3. **`http_sd_configs`**：定时轮询 HTTP JSON 目标发现接口（支持认证与 TLS）。
4. **`dns_sd_configs`**：基于 DNS `SRV` / `A` / `AAAA` 记录动态发现目标。
5. **`kubernetes_sd_configs`**：原生对接 Kubernetes API Server，支持 `node`、`service`、`endpoints`、`endpointslice`、`pod`、`ingress` 角色。
6. **`consul_sd_configs`**：对接 Consul Catalog 动态发现服务实例与健康状态标签。

### Kubernetes 抓取配置示例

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

### Kubernetes 最小权限只读 RBAC

`deploy/helm/zeroagent/templates/rbac.yaml` 已内置以下最小权限 `ClusterRole`（仅授予只读 `get`/`list`/`watch`）：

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

## 六、水平集群抓取分片（Cluster Scrape Sharding）

当单一采集器无法承受超大规模目标抓取时，可部署多副本 `zeroagent` 构成无中心一致哈希分片集群：

- **确定性一致性哈希**：每个发现的目标按规范化地址与任务标签计算哈希，稳定映射到 `[0, members_count)` 中的 `replication_factor` 个副本上，扩缩容时仅迁移最少目标。
- **StatefulSet 零配置自动分片**：当在 Kubernetes StatefulSet 中运行时，只需注入 `POD_NAME`（`metadata.name`，如 `zeroagent-0`、`zeroagent-1`、`zeroagent-2`）并传递 `--cluster-members-count=3`，每个 Pod 会自动从 `POD_NAME` 后缀提取 `member_num`，无需为每个实例单独维护配置文件。
- **高可用冗余抓取**：将 `replication_factor` 设为 `2`（要求 `replicas >= 2`）即可让每个目标由两个不同分片节点同时抓取，配合后端或汇聚层去重（`dedup_min_scrape_interval`）实现单节点宕机零采样缺口。

---

## 七、三阶段 Relabeling 与 `/relabel-debug`

`zeroagent` 提供完整三阶段标签重写管线，且对所有正则表达式强制启用锚定（`^(?:...)$`）与编译大小上限（`10 MiB`）防止 ReDoS：

1. **阶段 1 — `scrape_configs[].relabel_configs`**：抓取前作用于服务发现元标签（`__meta_*`、`__address__`、`__scheme__`、`__metrics_path__`），用于筛选目标或构造抓取地址。
2. **阶段 2 — `scrape_configs[].metric_relabel_configs`**：抓取解析后作用于每条时间序列，用于剔除无用指标、清洗高基数标签或统一标签命名。
3. **阶段 3 — `remote_write[].write_relabel_configs`**：按目标端独立执行，可将不同业务指标路由至不同的后端集群或租户。

### 全部 15 种 Relabel 动作

| 类别 | 支持动作 | 说明 |
| --- | --- | --- |
| **标准 Prometheus 动作** | `replace`、`keep`、`drop`、`hashmod`、`labelmap`、`labeldrop`、`labelkeep`、`lowercase`、`uppercase`、`keepequal`、`dropequal` | 完整兼容 Prometheus 语义与 `$1`/`${1}`/`${name}` 模板展开 |
| **高性能扩展动作** | `keep_metrics`、`drop_metrics` | 基于 `HashSet` 的 O(1) 指标名快速白名单/黑名单过滤 |
| **标签等值判断动作** | `keep_if_equal`、`drop_if_equal` | 当 `source_labels` 全部相等时保留或丢弃序列 |

### 在线调试 `/relabel-debug`

访问 `http://<zeroagent>:8429/relabel-debug` 可输入任意样本标签与规则列表，实时查看每条规则执行前后的标签变更、命中状态与丢弃原因（`RelabelTrace`），无需重启采集器即可验证复杂重写逻辑。

---

## 八、多协议 Push 推送接入

除主动抓取外，`zeroagent` 还可作为边缘汇聚网关接收各类推送协议，并统一经由边缘聚合、磁盘缓冲与 Remote Write v2 转发至 ZeroMetrics：

| 协议 | 端点 / 端口 | 说明 |
| --- | --- | --- |
| **Prometheus Remote Write v1 / v2** | `POST /api/v1/write`（HTTP `:8429`） | 支持 Snappy / Zstd 压缩，完整保留原生直方图、Exemplars 与元数据 |
| **OpenTelemetry OTLP/HTTP** | `POST /v1/metrics`（HTTP `:8429`） | 支持 Protobuf / gzip 推送，支持 Gauge、Sum、Histogram、Exponential Histogram、Summary |
| **OpenTelemetry OTLP/gRPC** | gRPC `:4317`（需启用 `--grpc-addr`） | 标准 `opentelemetry.proto.collector.metrics.v1.MetricsService/Export` |
| **InfluxDB Line Protocol** | `POST /write`、`POST /api/v2/write`（HTTP `:8429`） | 兼容 Telegraf 与 InfluxDB v1/v2 写入客户端 |
| **Graphite Plaintext** | TCP `:2003`（可选，通过 `graphite_addr` 启用） | 接收 `<metric> <value> <timestamp>` 文本流 |
| **OpenTSDB HTTP** | `POST /api/put`（HTTP `:8429`） | 接收 OpenTSDB JSON 批量指标上报 |

---

## 九、边缘流式聚合、去重与基数保护

### 1. 边缘流式聚合（`stream_aggr`）

在将指标发往中心存储之前，`zeroagent` 可在边缘按时间窗口进行预聚合，大幅削减跨机房带宽与后端存储基数：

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

支持的聚合输出包括：`sum_samples`、`avg`、`min`、`max`、`count_samples`、`count_series`、`increase`、`total` 以及 `quantiles(phi1,phi2,...)`。`drop_input: true` 时仅发送聚合后的降维序列，原始高基数序列不再转发。

### 2. 边缘去重（`dedup_min_scrape_interval`）

配置 `dedup_min_scrape_interval: 15s` 后，对同一时间桶内的重复序列仅保留最新样本，内置有界哈希表与周期过期清理，常用于多副本 HA 采集汇聚或重复推送去重。

### 3. 高基数防护（`cardinality`）

```yaml
cardinality:
  max_series_per_metric: 100000
  max_values_per_label: 50000
```

单个指标或标签触发上限时仅隔离拒绝超限的新序列并累加拒绝指标，**绝不阻塞**同批次中的其他健康指标或已注册序列。

---

## 十、Remote Write 扇出、`ZMSPOOL1` 持久化缓冲与 `io_uring`

### 1. 多目标隔离扇出与动态租户路由

`remote_write` 支持配置多个独立目标端，每个 URL 拥有独立的内存队列、磁盘缓冲目录与并发发送协程（`queues`），单个远端故障绝不会阻塞其他目标端：

```yaml
remote_write:
  - url: http://zerometrics-insert:8428/api/v1/write
    protocol: v2                      # v2 | v1 | auto
    compression: zstd                 # zstd | snappy
    remote_timeout: 30s
    flush_interval: 1s
    queues: 4
    max_disk_usage: 1073741824        # 1 GiB 磁盘配额
    tenant_label: tenant_id           # 按标签值自动拆分批次并设置 X-Scope-OrgID
    send_exemplars: true
    send_native_histograms: true
    send_metadata: true
    write_relabel_configs:
      - source_labels: [__name__]
        action: drop_metrics
        regex: "go_gc_.*"
```

- **重试与协议降级语义**：对网络错误、HTTP `429` 和 `5xx` 执行指数退避重试；遇不支持 Zstd 的旧下游返回 HTTP `415` 时，无论 `protocol` 为 `auto`/`v2`/`v1`，均自动在内存与磁盘缓冲双路径无损降级为 `Snappy` 重试；对其他不可重试的 `4xx` 丢弃并记录丢弃计数，同时对错误响应体实施 `<= 64 KiB` 有界读取。
- **凭据轮换**：`bearer_token_file` 在运行时自动感知文件更新，无需重启即可完成 Kubernetes ServiceAccount Token 或 Vault 密钥轮换。

### 2. `ZMSPOOL1` 持久化磁盘缓冲与 Linux `io_uring`

当内存队列（`max_inmemory_blocks`）满载或后端不可达时，压缩后的请求块自动无缝溢写至 `spool_dir`：

- **磁盘格式**：分段文件 `seg-<020u>.spool`，顺序追加自校验帧 `[magic: "ZMS1" (4B)][len: u32 LE][crc32: u32 LE][payload]`。
- **安全与崩溃恢复**：
  - 使用 `O_NOFOLLOW` 打开文件，阻断符号链接劫持；分段轮转执行 `sync_all` 与目录 `fsync`。
  - 流式读取器在分配内存前先校验 `len <= 32 MiB` 及文件剩余长度，彻底杜绝损坏帧导致的 OOM；崩溃恢复时仅安全截断末尾残缺帧，完整保留所有已落盘有效数据。
  - 发送端采用显式 `ack()`/`nack()` 机制，HTTP 发送失败绝不丢失已弹出块。
  - 达到 `max_disk_usage` 上限时按最旧分段顺序淘汰并上报 `dropped_bytes` / `dropped_frames`。
- **原生 `io_uring`**：`io_engine: auto` 在 Linux 5.10+ 上自动使用 `zm-core` 的原生 `io_uring` 异步读写与刷盘；若容器 `RuntimeDefault` seccomp 策略限制 `io_uring` 系统调用，则自动平滑回退到 POSIX I/O 并在日志与 `/metrics` 中体现。

---

## 十一、零停机热加载与诊断端点

### 1. 热加载（Zero-Downtime Hot Reload）

修改配置文件后，可通过任一方式触发零停机原子重载（自动重新校验配置，校验失败时保持旧配置继续运行）：

```bash
# 方式 1：HTTP 接口
curl -fsS -X POST http://127.0.0.1:8429/-/reload

# 方式 2：向进程发送 SIGHUP（systemd 对应 systemctl reload zeroagent）
systemctl reload zeroagent
```

### 2. Web UI 与诊断 API

| 路径 | 方法 | 用途 |
| --- | --- | --- |
| `/`、`/ui/` | `GET` | 内置 ZeroAgent Web 诊断控制台（严格 SHA-256 CSP，零 `'unsafe-inline'`，`object-src 'none'`） |
| `/targets`、`/api/v1/targets` | `GET` | 查看全部活跃/丢弃抓取目标、健康状态、最近抓取耗时与错误信息 |
| `/service-discovery` | `GET` | 查看 6 种服务发现原始元数据标签与 relabel 后结果 |
| `/relabel-debug` | `GET` / `POST` | 交互式 3 阶段 Relabeling 逐步调试工具 |
| `/api/v1/status/remotewrite` | `GET` | 查看每个 Remote Write URL 的队列深度、磁盘缓冲字节、发送速率、重试与最近错误 |
| `/api/v1/status/config` | `GET` | 查看当前生效配置（所有 Token、密码与密钥路径自动脱敏） |
| `/metrics` | `GET` | 导出 Prometheus 格式 `zeroagent_*` 自监控指标 |
| `/-/healthy`、`/-/ready` | `GET` | 存活探针与就绪探针 |
| `/-/reload` | `POST` | 触发配置原子热加载 |

---

## 十二、生产部署方式

### 1. Systemd 与 Linux 软件包（`.deb` / `.rpm`）

仓库提供独立的轻量包定义 `packaging/nfpm-zeroagent.yaml` 与加固 systemd 单元 `packaging/systemd/zeroagent.service`：

```bash
# 使用 nFPM 构建独立 zeroagent .deb / .rpm 包
ZM_BIN_DIR=target/release ZM_ARCH=amd64 nfpm package -f packaging/nfpm-zeroagent.yaml -p deb -t out/
ZM_BIN_DIR=target/release ZM_ARCH=arm64 nfpm package -f packaging/nfpm-zeroagent.yaml -p rpm -t out/

# 安装并启动（非 root zerometrics 用户，ProtectSystem=strict，LimitNOFILE=1048576）
sudo dpkg -i out/zeroagent_0.8.2_amd64.deb
sudo systemctl enable --now zeroagent
sudo systemctl reload zeroagent
```

核心文件路径：
- 二进制：`/usr/bin/zeroagent`
- 主配置：`/etc/zeroagent/zeroagent.yaml`
- 环境变量：`/etc/default/zeroagent`
- 磁盘缓冲：`/var/lib/zeroagent/spool`

### 2. Docker 与 Docker Compose

```bash
# 仅编译 zeroagent 轻量镜像（多阶段构建，非 root 用户 10001）
docker build -f deploy/docker/Dockerfile.zeroagent -t zeroagent:0.8.2 .

# 一键启动 ZeroMetrics + ZeroAgent 端到端本地验证栈（RW v2 + Zstd + 持久化 spool 卷）
cd deploy/docker
docker compose -f docker-compose.agent.yml up -d
curl -fsS http://127.0.0.1:8429/-/ready
```

### 3. Helm v3 Chart（`deploy/helm/zeroagent/`）

Chart 原生支持 3 种工作负载模式（`statefulset` / `deployment` / `daemonset`）、最小权限 Kubernetes SD RBAC 与可选 OTLP/gRPC `:4317`：

```bash
# 模式 A：StatefulSet 一致性哈希分片（推荐大规模抓取，自动注入 POD_NAME + PVC 持久化 spool）
helm upgrade --install zeroagent deploy/helm/zeroagent \
  --namespace observability --create-namespace \
  --set mode=statefulset \
  --set replicas=3 \
  --set otlpGrpc.enabled=true \
  --set persistence.size=20Gi

# 模式 B：DaemonSet 节点级采集（每节点一个实例，自动注入 NODE_NAME）
helm upgrade --install zeroagent-node deploy/helm/zeroagent \
  --namespace observability \
  --set mode=daemonset

# 模式 C：Deployment 无状态推送汇聚网关
helm upgrade --install zeroagent-push deploy/helm/zeroagent \
  --namespace observability \
  --set mode=deployment \
  --set replicas=2 \
  --set otlpGrpc.enabled=true
```

### 4. Kubernetes Operator 集成（`ZeroMetricsCluster` `spec.agent`）

`zm-operator` 直接支持在 `ZeroMetricsCluster` CR 中声明 `spec.agent`，自动完成以下编排：

- 创建 `<cluster>-agent` Headless Service（暴露 `:8429` HTTP 与可选 `:4317` OTLP/gRPC）。
- 生成 `<cluster>-agent-config` ConfigMap，**自动绑定** `http://<cluster>-insert:8428/api/v1/write`（默认 `protocol: v2`、`compression: zstd`）并注入 `cluster.members_count`。
- 部署 `<cluster>-agent` StatefulSet，自动注入 `POD_NAME` 实现一致性哈希分片，并挂载 PVC 磁盘缓冲卷。
- 当 `spec.agent` 配置变更且 `spec.hotReload.enabled: true` 时，Operator 仅对 `<cluster>-agent-*` Pod 发送 `POST /-/reload`，实现**零重启热生效**。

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

完整示例见 [zerometrics_v1alpha1_cluster.yaml](../deploy/operator/config/samples/zerometrics_v1alpha1_cluster.yaml)。

---

## 十三、自监控 `/metrics` 与告警建议

`zeroagent` 在 `http://<addr>:8429/metrics` 导出 Prometheus 格式的 `zeroagent_*` 指标，覆盖以下核心观测维度：

| 类别 | 关键指标（前缀 `zeroagent_`） | 关注要点 |
| --- | --- | --- |
| **进程与重载** | `up`、`uptime_seconds`、`config_reloads_total`、`config_reload_errors_total` | 监控配置热加载是否失败 |
| **抓取与 SD** | `targets_active`、`targets_dropped`、`scrapes_total`、`scrape_errors_total`、`scrape_samples_total` | 排查目标失联、超时或 `sample_limit` 触发 |
| **Push 接入** | `push_requests_total`、`push_errors_total`、`push_samples_total`（按协议分组） | 监控 RW/OTLP/Influx/Graphite/OpenTSDB 推送速率与错误 |
| **边缘治理** | `stream_aggr_input_samples_total`、`stream_aggr_output_samples_total`、`dedup_dropped_samples_total`、`cardinality_rejected_samples_total` | 观察聚合压缩比、去重比例与高基数隔离事件 |
| **Remote Write 与 `ZMSPOOL1`** | `remotewrite_sent_samples_total`、`remotewrite_sent_bytes_total`、`remotewrite_retries_total`、`remotewrite_dropped_samples_total`、`remotewrite_pending_blocks`、`remotewrite_spool_bytes`、`remotewrite_spool_segments`、`remotewrite_spool_dropped_bytes_total` | **最核心告警指标**：发现后端故障积压与磁盘配额淘汰 |

### 推荐告警 PromQL 示例

```promql
# 1. Remote Write 磁盘缓冲持续积压（> 512 MiB 持续 5 分钟）
zeroagent_remotewrite_spool_bytes > 536870912

# 2. Remote Write 磁盘缓冲达到配额开始丢弃最旧数据
rate(zeroagent_remotewrite_spool_dropped_bytes_total[5m]) > 0

# 3. 抓取失败率过高（> 5%）
sum by (job) (rate(zeroagent_scrape_errors_total[5m]))
  / clamp_min(sum by (job) (rate(zeroagent_scrapes_total[5m])), 1) > 0.05

# 4. 边缘高基数防护持续触发拒绝
rate(zeroagent_cardinality_rejected_samples_total[5m]) > 0
```
