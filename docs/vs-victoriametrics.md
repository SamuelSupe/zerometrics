简体中文 | [English](en/vs-victoriametrics.md)

# ZeroMetrics 0.8.2 + ZeroAgent 0.8.2 vs VictoriaMetrics v1.159.0 + vmagent v1.159.0 全栈对比

本文基于 **ZeroMetrics 0.8.2 + ZeroAgent 0.8.2**（`main` @ `a1990e7`，在 v0.8.1 `2263390` / `050e27c` / `d698e14` 13 类多形态负载实测基线之上，新增 5 组 12 对双架构静态验证 Zerolang SIMD 叶内核至 **73×2 = 146 个**，并首次为 ZeroAgent 引入 Zerolang SIMD 解析加速）与 **VictoriaMetrics v1.159.0 + vmagent-prod v1.159.0**（及 **Prometheus 3.17.0** Oracle），提供涵盖全栈架构能力矩阵、TSDB 引擎与边缘采集器裸机实测、v0.8.2 73×2 SIMD 扩展收益、客观领先边界、安全与并发加固、存储永久升级兼容与全量工程验收的完整技术对比。

- **历史 9 页矢量图表 PDF 基线报告（v0.7.0 `ninedb-bench`）**：[ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 裸机对比报告 (PDF)](zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)（[English PDF](zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)）
- **历史 v0.7 61×2 Zerolang 原生内核专题报告**：[Zerolang SIMD 内核优化与性能评估 (PDF)](zerolang-optimization-report.pdf)（[English PDF](zerolang-optimization-report-en.pdf)）
- **配套手册**：[ZeroAgent 0.8.2 采集器手册](zeroagent.md) · [升级兼容性手册](upgrade.md) · [工程永久不变量 (`AGENTS.md`)](../AGENTS.md)

---

## 一、全栈架构与能力矩阵（`ZeroMetrics + ZeroAgent 0.8.2` vs `VictoriaMetrics + vmagent v1.159.0`）

### 1.1 时序数据库引擎对比（`ZeroMetrics 0.8.2` vs `VictoriaMetrics v1.159.0`）

| 能力维度 | ZeroMetrics 0.8.2 | VictoriaMetrics v1.159.0 |
| --- | --- | --- |
| **实现语言与运行时** | 纯 **Rust**（0 Go / 0 CGO）+ **73×2**（146 个）静态验证 Zerolang 原生 SIMD 叶内核，无 GC 停顿 | Go（带 GC 运行时） |
| **PromQL 3.17.0 严格兼容** | **100% 语义兼容**：`2,977/2,977` `promqltest` 语料、`660/660` 上游合规（0 跳过）、`681/681` 实时差分（0 失败）、`160/160` 裸机 Oracle 语义一致 | MetricsQL 扩展丰富，但默认语义在 `ninedb-bench` 160 题 Prometheus 3.17.0 Oracle 中存在 **54 项**实质偏差 |
| **Prometheus 3.x 高级特性** | 原生支持 **Native Histograms**、**Start Timestamps**（`X-Prometheus-Use-Start-Timestamps`）、`U__` UTF-8 标签解码、`/api/v1/format_query` 与 `/api/v1/parse_query` | 支持部分 Prometheus 兼容接口与自有扩展 |
| **Exemplars 存储与查询** | 内置线程安全有界环形 `ExemplarStore`（`exemplars.bin` `ZMEX0001` 原子快照，损坏安全降级），支持 RW v1/v2 与 OTLP 写入（`store`/`drop`/`reject`）及 `/api/v1/query_exemplars` | 开源版不内置独立 Exemplar 引擎 |
| **内嵌 Web UI 与基数分析** | 单二进制零 CDN 内嵌 Web UI（严格 SHA-256 CSP，零 `'unsafe-inline'`），内置 PromQL Explorer、Cardinality Analyzer（`/api/v1/status/tsdb` + `/api/v1/status/cardinality`）、Queries 取消、Cluster/Archive 与 Config 热重载 | 内置 `vmui` 与基数统计页面 |
| **细粒度基数限流** | 原生按指标/按标签实时限流（`max_series_per_metric`、`max_values_per_label`、`max_label_names_per_series`、`max_label_value_len` 与 `metric_limits`/`label_limits` 白名单），逐序列隔离拒绝，绝不饿死同批健康指标 | 企业版提供完整基数限制器（开源版功能受限） |
| **认证与零绕过标签级 RBAC** | 原生 **OIDC/JWKS**（`RS256/384/512`、`ES256/384`、`EdDSA`）+ **零绕过标签级 RBAC**（在 `RangeCache` 查表前注入 PromQL AST，统一覆盖查询、序列、标签、元数据、Exemplars、Remote Read 与写入路径） | 多租户认证/RBAC 需依赖 `vmauth` 或企业版组件 |
| **多云对象存储冷热分层与无密 IAM** | 统一 OpenDAL 支持 **6 种**存储后端（`fs`、`s3`/`minio`、`gcs`、`azblob`、`oss`、`cos`）+ **Ambient IAM**（AWS IRSA/IMDSv2、GCP Workload Identity、Azure Managed Identity、阿里云 RRSA、腾讯云 CAM），零静态密钥 | 开源版对象存储冷分层能力受限（部分特性属企业版） |
| **集群架构与弹性扩缩容** | Shared Nothing RF3 集群 + 动态节点发现（`static`/`seeds`/`dns_srv`）+ 最小迁移在线自动重分片（`ReshardCoordinator`、`POST /api/v1/admin/cluster/scale`）+ **纯 Go 零外部依赖 Kubernetes Operator**（`deploy/operator`） | `vminsert`/`vmselect`/`vmstorage` 分离集群 + 成熟 `victoriametrics-operator` |
| **配置热重载** | 原生 `SIGHUP` + `POST /-/reload`（先全量校验、序列化互斥、再原子切换，热更新 `log_level`、基数限额、Exemplars、OIDC/RBAC 与查询参数） | 支持 `SIGHUP` / `/-/reload` 重载部分配置 |
| **Linux 异步 I/O** | 纯 `libc` 原生 Linux **`io_uring`**（双缓冲波次冷读 + WAL 链式同步 + 自动回退 POSIX），冷查 `syscr` 较 VM 降低 **95.6%–97.6%** | 标准 POSIX / `pread` + OS 页缓存 |
| **存储升级兼容性** | **永久保证 `>= v0.7.0` 磁盘向后兼容**（`MINI`/`MIN2` MiniBlock 双读、后台压实无感升级、黄金二进制升级测试门禁） | 长期稳定的跨版本磁盘向后兼容 |
| **Remote Write 协议与压缩** | 原生支持 **RW v1/v2** + **Snappy 与有界流式 Zstd**（`Content-Encoding: snappy \| zstd`，自动防解压炸弹返回 HTTP 413、不支持编码返回 HTTP 415） | 支持 RW v1（Snappy）及 VM 扩展 Zstd 协议 |

### 1.2 边缘采集代理对比（`ZeroAgent 0.8.2` vs `vmagent v1.159.0`）

| 能力维度 | ZeroAgent 0.8.2 | `vmagent` v1.159.0 |
| --- | --- | --- |
| **二进制与运行时** | 单一 **11.52 MiB**（stripped）纯 Rust 二进制，仅依赖 `zm-core` + Zerolang SIMD 解析内核（零 GC、零 TSDB/PromQL 依赖） | **20.93 MiB**（stripped）Go 二进制（带 GC） |
| **服务发现（SD）** | **6 种主流 SD**：Static、File、HTTP、DNS、Kubernetes（6 角色：`node`/`service`/`endpoints`/`endpointslice`/`pod`/`ingress`）、Consul | 覆盖广泛（含 EC2/GCE/Azure/DigitalOcean 等众多云厂商 SD） |
| **拉取采集（Pull Scraper）** | Text 0.0.4 + OpenMetrics + Exemplars + Protobuf Native Histograms + `STALE_NAN` + 一致性哈希分片（StatefulSet `POD_NAME` 自动解析） | 高性能 Prometheus 拉取 + `-promscrape.cluster.*` 分片 |
| **多协议推送（Push Ingest）** | **6 种推送协议**：Remote Write v1/v2、OTLP HTTP + gRPC（`:4317`）、InfluxDB v1/v2、Graphite TCP、OpenTSDB HTTP | 支持多种推送协议（RW、OTLP、InfluxDB、Graphite、OpenTSDB 等） |
| **Relabel 引擎与调试** | **15 种全量动作**（11 标准 + `keep_metrics`/`drop_metrics`/`keep_if_equal`/`drop_if_equal`）+ ReDoS 限制 + 内置 `/relabel-debug` 逐步追踪 | 支持扩展 Relabel 动作 + `/target-relabel-debug` |
| **边缘流式治理** | 原生 `stream_aggr`（9 类输出含 `quantiles` + `drop_input`）+ `dedup_min_scrape_interval` + 按指标/标签隔离的 `CardinalityGuard` | 支持 `-streamAggr.*`、去重与基数限制 |
| **持久化磁盘缓冲** | **`ZMSPOOL1`** 分段磁盘队列（每帧 CRC32、`O_NOFOLLOW`、`ack`/`nack`、原生 Linux `io_uring` + POSIX 自动回退） | `persistentqueue`（POSIX 文件队列） |
| **出站协议与压缩** | 默认 **Remote Write v2 + Zstd**（符号表去重，较 RW v1 Snappy 最高省 **19.7×** 线缆带宽），支持 HTTP 415 零丢失自动降级 `Zstd → Snappy` | 以 RW v1 Snappy / VM 私有压缩协议为主 |
| **Web UI、热重载与 Operator** | 严格 SHA-256 CSP 内嵌 Web UI、`SIGHUP` + `POST /-/reload`、`ZeroMetricsCluster` `spec.agent` 原生托管 | 内置 Web UI、`SIGHUP`/`/-/reload`、独立 `VMAgent` CRD |

---

## 二、裸机 TSDB 引擎基准测试（`ninedb-bench` vs VictoriaMetrics v1.159.0 & Prometheus 3.17.0）

所有测试均在 **OrbStack Linux**（`ubuntu`，`7.2.12-orbstack` `aarch64`，17 vCPU / 31.36 GiB RAM，原生 Linux 文件系统）上背靠背运行未修改的 `ninedb-bench` 套件，每次冷查类别前执行完整进程重启与真实 `sync && echo 3 > /proc/sys/vm/drop_caches`。

### 2.1 三档规模核心对比（ZeroMetrics 0.8.x vs VictoriaMetrics v1.159.0）

> 注：下表中的 `medium` 与 `highcard-1.14m` 查询/内存/占盘列已更新为 **v0.8.0 通用化四项启发式偏置后（`490faf7`）** 的裸机复测值；`highcard-500k` 以及吞吐/系统调用/`io_uring` 遥测沿用同环境经核验的基线实测值。

| 指标 | `medium`（78.6k 序列 / 58.8M 点 / 68q） | `highcard-500k`（541k 序列 / 57.4M 点 / 92q） | `highcard-1.14m`（1.14M 序列 / 42.9M 点 / 92q） |
| --- | --- | --- | --- |
| **写入吞吐（M/s）** | **11.72** vs 6.00（**1.95×**） | **9.43** vs 4.16（**2.27×**） | **7.46** vs 4.05（**1.84×**） |
| **Flush + Compact（s）** | **1.52** vs 1.55 | 1.77 vs **1.70** | **1.80** vs 2.42 |
| **静态占盘（B/样本）** | 1.9204 vs **1.725** | **2.106** vs 3.720（**-43.4%**） | **3.91** vs 6.56（**-40.4%**） |
| **冷重启 WaitReady P50（ms）** | **103.3** vs 104.6 | **102.8** vs 103.3 | 133.2 vs **103.8** |
| **Cold Total（ms）** | **280.60** vs 847.4（**3.02×**） | **389.3** vs 3,183.3（**8.18×**） | **428.03** vs 6,617.7（**15.46×**） |
| **NoCache-Warm Total（ms）** | **53.36** vs 487.9（**9.14×**） | **149.7** vs 1,981.7（**13.24×**） | **231.51** vs 4,898.9（**21.16×**） |
| **Cached-Warm Total（ms）** | **23.39** vs 198.9（**8.50×**） | **43.0** vs 851.5（**19.81×**） | **66.6** vs 3,571.6（**53.60×**） |
| **Cold 磁盘读 / `syscr`** | **305.8 MiB / 54** vs 309.5 MiB / 2,232（**-97.6%**） | **253.0 MiB / 134** vs 429.5 MiB / 3,340（**-96.0%**） | **224.3 MiB / 131** vs 474.3 MiB / 3,007（**-95.6%**） |
| **查询峰值 RSS（NoCache-Warm）** | 681.1 vs **261 MiB** | 990 vs **783 MiB** | **1,028.8** vs 1,484 MiB（**-30.7%**） |
| **单查询冷查胜负（v0.7 基线 ±5%）** | **64W / 3L / 1T** | **90W / 1L / 1T** | **91W / 1L / 0T**（总计 **245W / 5L / 2T**） |
| **Prometheus 3.17.0 Oracle** | **68/68** vs 48/68（VM 19 项实质偏差） | **88/92 精确 · 92/92 语义** vs 53/92（VM 35 项偏差） | 160 题总计：**ZM `156/160` 精确 · `160/160` 语义（0 真实偏差）** vs **VM 54 项偏差** |
| **`io_uring` 冷查遥测** | `enabled=1`，1,477/392（**3.77×**），`fallbacks=0` | `enabled=1`，1,283/360（**3.56×**），`fallbacks=0` | `enabled=1`，1,075/410（**2.62×**），`fallbacks=0` |

### 2.2 v0.8.0 四项通用化优化裸机增益（`v0.7.0 → v0.8.0` @ `490faf7`）

在 v0.8.0 开发中，我们彻底通用化了 v0.7.0 中的四项固定启发式参数（核心数感知与内存受限 Morsel 波次调度、持续写入 L0 年龄触发压实、按 512 B 预算扩展至 64 点的 `MIN2` MiniPages、抗到达顺序抖动的粗粒度分层聚类），未引入任何数据集特化，同时带来显著的端到端延迟与内存下降：

| 规模与指标 | v0.7.0 基线 | v0.8.0（`490faf7` 后） | 相对 v0.7.0 变化 | 对比 VictoriaMetrics v1.159.0 |
| --- | ---: | ---: | ---: | --- |
| **`medium`（68q）Cold Total** | 335.39 ms | **280.60 ms** | **-16.3%** | **3.02×**（vs 847.4 ms） |
| **`medium`（68q）Cold P99** | 47.53 ms | **26.16 ms** | **-45.0%** | 尾延迟大幅收敛 |
| **`medium`（68q）NoCache-Warm** | 56.09 ms | **53.36 ms** | **-4.9%** | **9.14×**（vs 487.9 ms） |
| **`medium`（68q）Cached-Warm** | 23.81 ms | **23.39 ms** | **-1.8%** | **8.50×**（vs 198.9 ms） |
| **`medium`（68q）Disk / Query Peak RSS** | 1.9212 B/s · 718.1 MiB | **1.9204 B/s · 681.1 MiB** | **-0.04% · -36.9 MiB** | VM 1.725 B/s · 261 MiB |
| **`highcard-1.14m`（92q）Cold Total** | 508.94 ms | **428.03 ms** | **-15.9%** | **15.46×**（vs 6,617.7 ms） |
| **`highcard-1.14m`（92q）Cold P99** | 82.10 ms | **70.61 ms** | **-14.0%** | 高基数尾延迟进一步下探 |
| **`highcard-1.14m`（92q）NoCache-Warm** | 289.45 ms | **231.51 ms** | **-20.0%** | **21.16×**（vs 4,898.9 ms） |
| **`highcard-1.14m`（92q）NoCache-Warm P99** | 72.01 ms | **48.03 ms** | **-33.3%** | — |
| **`highcard-1.14m` 代表长尾 `Q86` Cold** | 82.10 ms | **42.09 ms** | **-48.7%** | 近似翻倍提速 |
| **`highcard-1.14m` 其他代表查询 Cold** | `Q76` 53.62 / `Q82` 46.13 / `Q83` 41.91 ms | **`Q76` 38.50 / `Q82` 34.78 / `Q83` 33.27 ms** | **-28.2% / -24.6% / -20.6%** | 全线提速 |
| **`highcard-1.14m` Disk / Query Peak RSS** | 3.9013 B/s · 1,146.2 MiB | **3.9109 B/s · 1,028.8 MiB** | +0.25% · **-117.4 MiB** | 占盘 **-40.4%** · RSS **-30.7%**（vs VM 1,484 MiB） |

### 2.3 纵向代际演进（`v0.6.0 → v0.7.0 → v0.8.0`）

| 规模 | 指标 | ZeroMetrics 0.6.0 | ZeroMetrics 0.7.0 | ZeroMetrics 0.8.0 | 相对 0.6.0 总提升 |
| --- | --- | ---: | ---: | ---: | ---: |
| `medium` | Cold / NoCache-Warm（ms） | 1,069.9 / 588.9 | 335.4 / 56.1 | **280.60 / 53.36** | **3.81× / 11.04×** |
| | 静态存储（B/样本） | 6.04 | 1.9212 | **1.9204** | **-68.2%** |
| `highcard-500k` | Cold / NoCache-Warm（ms） | 3,553.6 / 2,862.5 | 389.3 / 149.7 | **389.3 / 149.7** | **9.13× / 19.12×** |
| | 静态存储（B/样本） | 8.60 | 2.106 | **2.106** | **-75.5%** |
| `highcard-1.14m` | Cold / NoCache-Warm（ms） | 7,144.7 / 6,653.3 | 508.9 / 289.5 | **428.03 / 231.51** | **16.69× / 28.74×** |
| | 静态存储（B/样本） / 查询峰值 RSS | 10.59 B/s · 3,507.7 MiB（冷） | 3.90 B/s · 1,146.2 MiB（热） | **3.91 B/s · 1,028.8 MiB（热）** | 占盘 **-63.1%** |

### 2.4 v0.8.1 多形态高难负载深度优化（TSDB W1–W7：`v0.8.0` `197ae34` → `v0.8.1` `2263390` + `050e27c`）

在 `ninedb-bench` 之外，v0.8.1 针对 7 类更严苛的生产负载（长周期稠密历史、300k 瞬态 Pod 换代、300k 复杂正则/否定匹配、经典桶与原生直方图、重型 PromQL 算子与 300 万点 JSON、15% 乱序迟到写入、15s 混合读写与元数据/Exemplars）实施了 10 项全通用引擎重构（`a5e6c8d`、`29f4d87`、`2263390`、`050e27c`）。同机关闭查询结果缓存复测：**全套 7 类负载 0 超时、0 死锁、0 误报 HTTP 422 OOM**：

| 负载 / 关键指标 | v0.8.0 基线（`197ae34`） | v0.8.1 实测（`2263390`） | 关键增益与根因消除 |
| --- | ---: | ---: | --- |
| **W1 长周期稠密**（10k×2,000 点，33.3h，默认 `256 MiB`）`full33h sum(rate)` | **HTTP 422 误报 OOM** | **200 OK**（冷 **153.39ms** / 温 **17.44ms** / `stats=all` **19.6ms**） | 流式波次内存退还 + Wave-1 自适应波次（`eval_fused_morsel_agg`/`topk`） |
| **W1** 查询峰值 RSS / `stats=all`（`avg_6h` / `deriv_1h`） | 697.34 MiB · 37.0 / 22.7 ms | **393.23 MiB（-43.6%）** · **3.6 / 3.3 ms** | RSS 降 **-43.6%**，`stats=all` 提速 **10.2× / 7.0×** |
| **W2 极端换代**（300k，90% 已死亡）`/label/pod/values?limit=100`（温 / 冷） | 6.11 / 7.68 ms | **0.36 / 2.63 ms** | **17.0× 温查 / 2.9× 冷查**（流式提前截断） |
| **W2** `stats=all`（`instant_rate` / `range_rate`） / 查询峰值 RSS | 79.0 / 122.0 ms · 369.52 MiB | **3.7 / 6.5 ms** · **212.72 MiB（-42.4%）** | `stats=all` 提速 **21.5× / 18.8×** |
| **W3 300k 复杂正则/否定** 查询峰值 RSS / 冷查 `cache_misses` | 1,113.37 MiB · **4,981**（`293×17`） | **219.03 MiB（-80.3%，5.1× 省内存）** · **293** | 精确 **`17× → 1×`** 单飞去重 + 聚类页序 Morsel + 消除跨波次 AB-BA/Rayon 死锁（`2263390`） |
| **W3** `stats=all`（`neg_ns` / `multibranch` / `50way` / `neg_pod`） | 406.9 / 172.1 / 144.7 / 441.1 ms | **8.7 / 6.2 / 6.4 / 20.9 ms** | 最高 **46.7×**（`21.1×–46.7×` 全线保留列存融合快路径） |
| **W4 原生直方图**（10k 原生 + 100k 经典，默认 `256 MiB`）60 步 `q99`/`frac`/`avg` | **全部 HTTP 422 误报 OOM** | **全部 200 OK**（冷 **104.5–115.2ms** / 温 **102.8–116.1ms**） | 查询峰值 RSS `643.4 → 323.5 MiB`（**-49.7%**）；并行 `fold_mixed` |
| **W5 重型 PromQL** `topk(10)` 60 步（温 / 冷 / `stats=all`） / `join` & `label_replace` | 14.74 / 18.00 / 81.5 ms · 25.27 / 14.06 ms | **10.15 / 11.12 / 9.8 ms** · **21.12 / 11.71 ms** | 波次融合 `topk` + 并行 `join`/`label_replace`/JSON 排序；RSS **-13.8%** |
| **W6 15% 乱序迟到写入**（50k×150 = 7.5M 点）总吞吐 / 耗时 / CPU / 段数 | 0.13 M/s · 58.82s · 53.6s · 10 段 | **3.41 M/s · 2.20s · 4.07s · 2 段** | **+26.2× 吞吐 / 13.2× 省 CPU**（迟到子集 `0.02 → 1.65 M/s`），重叠 `late` 段自动压实合并；查询 RSS **-33.6%** |
| **W7 15s 混合并发** 独立元数据泳道 `meta_queries`（QPS / p50 / p99；0 错） | 60.25 qps · 22.24 / 123.68 ms | **229.52 qps · 3.50 / 47.26 ms** | **3.81× QPS / 6.35× p50**；`label_pod_values` p50 **10.5×**（`36.15 → 3.44ms`）、`query_exemplars` p50 **2.68×**（`43.19 → 16.09ms`） |

> 注：在 `050e27c` 中，`Blocks::decode_pool()` 的硬编码 `.min(8)` 线程上限替换为纯函数 `decode_pool_threads(n)`（`<=1 → 0`，`2..=8 → n`，`>8 → (n/2).clamp(8, 32)`），在保持纯叶线程池零死锁的前提下释放多核冷页解压扩展性；同时将 `eval_fused_morsel_topk` 与 `eval_fused_morsel_agg` 统一至相同的 Wave-1 探针自适应波次尺寸框架。

### 2.5 v0.8.2 Zerolang SIMD 扩展（73×2 = 146 个叶内核，`a1990e7`）

在 v0.8.1 19 项通用引擎优化之上，**v0.8.2**（`7d75347..a1990e7`）将静态验证双架构 Zerolang 原生叶内核从 **61×2（122 个）** 扩展至 **73×2（146 个）**（新增 5 组 12 对 `aarch64`/`x86_64` 叶内核，`tests/leaves.sh` 扩展至 **12×2 = 24** 套保护页 C 验证套件），并首次为 `ZeroAgent` 接入 Zerolang SIMD 解析加速。下表为 OrbStack Linux `aarch64`（`--release --locked`）全量 **0-ULP 逐位一致**交错 A/B 实测结果：

| 加速分组 | 新增叶内核（+12×2） | 核心调用点 | Release A/B 实测增益（`aarch64`，0-ULP） |
| --- | --- | --- | --- |
| **#1 `MIN2` 字节平面 SIMD 转置** | `transpose_u32`、`untranspose_u32`、`transpose_u64`、`untranspose_u64` | `MiniPageBuilder::finish`、`MiniPageView::decode`（`zm-storage`） | `finish` **4.31×–5.15×**（`458.8–541.6 M/s`）；`decode` **1.43×–2.15×**（`362.7–760.9 M/s`） |
| **#2 `ZeroAgent` SIMD 解析器** | `find_delim4`、`parse_u64_digits` + 复用 `zm_ascii` | `parse_graphite_lines`、`parse_influx_lines`、`parse_text_exposition`、`parse_opentsdb_telnet`、`decode_rw_v1_proto`（`zm-agent`） | Graphite **1.55×–1.99×**（`783.1+ MiB/s`）；Influx **1.27×–1.30×**（`472.3 MiB/s`）；PromText **1.20×**（50k 行 `9.48 → 7.92 ms`）；OpenTSDB **1.10×**；RW v1 proto **1.01×** |
| **#3 `SCALED_DOD` 浮点编解码** | `scaled_dod_check`、`scaled_dod_reconstruct` | 1,024 点 `SCALED_DOD` 小数/整数列编解码（`zm-storage`） | 编码 **1.13×–1.31×**（`286.6 M/s`）；解码 **1.10×–1.60×**（`237.0 M/s`） |
| **#4 `PromQL` SoA 稠密计算** | `dense_extrema`、`dense_binop_f64`、`dense_welford`（+ 零拷贝 `dense_welford_finite`） | `dense_welford_finite`、`accumulate_extrema`、逐点二元算子（`zm-promql`） | `dense_welford_finite` **1.78×**（4,096×240 `1,650 → 925 µs`，端到端 `stddev` 较 v0.8.1 基线 **1.26×**）；`accumulate_extrema` **1.24×–1.48×**（`5.4 G/s`）；`m*2.5+1.0` / `a/b` **1.00×–1.07×**（零 FFI 税） |
| **#5 原生直方图聚合** | `hist_combine_kahan` | `HistAccumulator::add`（Kahan `sum`/`avg`）与无补偿内联快路径（`zm-promql`） | Kahan `sum` **2.08×–2.71×**（2k×160 桶 `130–145 µs`）；Kahan `avg` **1.41×–1.42×**；无补偿 `FloatHistogram::add`/`sub` **1.00×**（零回退） |

---

## 三、裸机采集器基准测试（`ZeroAgent 0.8.x` vs `vmagent-prod v1.159.0`）

测试在同台 **OrbStack Linux `aarch64`** 宿主机上执行（`v0.8.0` `197ae34` vs `v0.8.1` `2263390` vs `vmagent-prod v1.159.0`，后续 `d698e14` 进一步加固透传对等性与蓄水池 RNG），两侧采集器均严格锁定 **4 线程**（`GOMAXPROCS=4` / `TOKIO_WORKER_THREADS=4`）、`queues=8`、`max_block_samples=10000`；峰值内存采自 `/proc/<pid>/status` 的 `VmHWM`，CPU 耗时采自 `/proc/<pid>/stat`。

### 3.1 v0.8.1 六类采集与转发负载实测矩阵（A1–A6）

| 负载 / 测试场景 | `ZeroAgent 0.8.0`（`197ae34`） | `ZeroAgent 0.8.1`（`2263390`） | `vmagent-prod v1.159.0` | 核心对比结论（vs v0.8.0 / vs `vmagent`） |
| --- | ---: | ---: | ---: | --- |
| **Stripped 二进制体积** | **11.52 MiB** | **11.52 MiB** | 20.93 MiB | 体积缩小 **-45%** |
| **A1a Pull 100×500 (50k@1s) Raw（v1）CPU / RSS** | 0.50s / 67.5 MiB | **0.32s / 52.8 MiB** | 0.81s / 69.7 MiB | 较 v0.8.0 省 **1.56× CPU**；较 `vmagent` 省 **2.53× CPU** |
| **A1a Pull 100×500 Gzip（v1）CPU / RSS** | 0.54s / 65.0 MiB | **0.53s / 39.6 MiB** | 0.80s / 74.5 MiB | RSS **-39%**；较 `vmagent` 省 **1.51× CPU、1.88× RSS** |
| **A1b Pull 200×2k (400k@2s) v1 CPU / RSS** | 2.19s / 142.7 MiB | **0.81s / 110.8 MiB** | 2.63s / 99.0 MiB | 较 v0.8.0 省 **2.70× CPU**；较 `vmagent` 省 **3.25× CPU** |
| **A1b Pull 400k@2s v2 Zstd CPU / 带宽** | 2.04s / 1.85 B/s | **0.78s / 1.85 B/s** | 2.63s / 20.74 B/s | 较 `vmagent` 省 **3.37× CPU、11.2× 线缆带宽** |
| **A1c Pull OpenMetrics + Exemplars（v1 / v2）CPU** | 0.52s / 1.05s | **0.35s / 0.38s** | — | 省 **1.49× / 2.76× CPU**（消除 Exemplar 退回 `prost`） |
| **A2 Push RW v1→v1 吞吐 / CPU / RSS / p99** | 9.09M / 26.5s / 24.5M / 8.7ms | **34.58M / 12.9s / 29.4M / 5.3ms** | **39.74M** / 21.2s / 35.6M / 4.0ms | **3.80× 吞吐、2.05× 省 CPU**；较 `vmagent` 省 **1.64× CPU** 与内存 |
| **A2 Push RW v1→v2 Zstd 吞吐 / RSS / p99** | 8.37M / 23.1M / 10.4ms | **20.90M / 19.0M / 5.1ms** | — | **2.50× 吞吐、2.04× p99** |
| **A2 Push RW v2→v2 Zstd 吞吐 / CPU / RSS / p99** | 7.57M / 27.9s / 22.8M / 9.4ms | **37.90M / 14.2s / 19.7M / 4.2ms** | — | **5.01× 吞吐、1.97× 省 CPU、2.25× p99** |
| **A2 Push OTLP/HTTP 吞吐 / RSS / p99** | 2.75M / 56.4M / 15.5ms | **11.72M / 38.5M / 2.9ms** | 9.15M / 105.8M / 5.5ms | **4.26×**；反超 `vmagent` **+28% 吞吐、2.75× 省内存** |
| **A2 Push OTLP/gRPC 吞吐 / RSS / p99** | 2.36M / 49.8M / 16.6ms | **4.56M / 37.8M / 6.9ms** | — | **1.93× 吞吐、2.39× p99** |
| **A2 Push InfluxDB 吞吐 / RSS / p99** | 3.40M / 40.3M / 11.1ms | **11.80M / 38.3M / 2.9ms** | 11.46M / 86.3M / 5.3ms | **3.47×**；反超 `vmagent` **+3% 吞吐、2.25× 省内存** |
| **A2 Push OpenTSDB 吞吐 / RSS / p99** | 3.02M / 37.8M / 8.4ms | **10.94M / 32.6M / 1.7ms** | 7.14M / 84.2M / 4.6ms | **3.62×**；反超 `vmagent` **+53% 吞吐、2.58× 省内存** |
| **A2 Push Graphite TCP 吞吐 / RSS** | 4.07M / 32.2M | **5.01M / 18.5M** | **11.24M** / 65.9M | 较 v0.8.0 **+23%、-43% RSS**（较 `vmagent` 省 **3.56× 内存**） |
| **A3 20 规则 Relabel（1 租户）吞吐 / p99** | 0.64M / 90.7ms | **1.85M / 31.8ms** | — | **2.88× 吞吐、2.85× p99** |
| **A3 100 租户分流 吞吐 / 峰值 RSS / p99** | 1.95M / 1,500M / 319ms | **6.61M / 61.8M / 16.8ms** | — | **3.40× 吞吐、24.3× 省内存（-95.9%）、19.0× p99** |
| **A3 20 规则 + 100 租户 吞吐 / RSS / p99** | 0.47M / 589M / 288ms | **1.83M / 68.2M / 30.9ms** | — | **3.94× 吞吐、8.6× 省内存、9.3× p99** |
| **A4 100k StreamAggr+Dedup CPU / RSS / p99 / max** | 1.25s / 260.7M / 13.6 / 28.5ms | **0.63s / 119.4M / 5.0 / 7.0ms** | — | **1.98× 省 CPU、-54% RSS、2.7× p99、4.1× max** |
| **A5 1→4 扇出（全健康 / 1 路 503 落盘，`uring`）** | 3.72M / 4.10M s/s | **8.60M / 8.52M s/s**（p99 16.4/19.4ms） | — | **2.31× / 2.08×**；1 路故障时 **0 队头阻塞**（维持 99.1% 吞吐） |
| **A5 500k 限速 HOL 隔离（p50 / p99 / CPU）** | 7.41 / 11.98ms / 8.18s | **0.94 / 2.88ms / 1.43s** | — | **7.88× p50、4.16× p99、5.72× 省 CPU** |
| **A6 20k `file_sd` / `http_sd` (m8) RSS / `/targets` / 重载活跃数** | 224/189M · 76.3/73.3ms · **0 / 0** | **149/115M · 14.8/14.3ms · 2,523 / 2,523** | — | **-33%/-39% RSS、5.1× `/targets`、0 `STALE_NAN` 风暴** |

> **关键微剖析与工程加固注记（`26556f0`、`d698e14`）**：扁平字节 Arena `FlatBatch` 将 RW v1 解码从 `128.5 → 18.9 ns/样本`（**6.80×**）、批次释放从 `85.0 → 0.02 ns`、RW v2 解码堆分配从 `13.25 → 0.00 次/样本`、`StreamAggr` 分位数窗口刷新从 `5.01 → 0.44 ms`（**11.4×**）。`d698e14` 进一步收紧了 RW v1/v2 透传边界（要求 `obs >= direct_encode_threshold` 防止微批绕过合并，并对自定义桶直方图 `schema=-53`、未排序/重复标签与超限 Exemplars 无缝回退至规范编码以保证 100% 语义对等），并将 `stream_aggr` 分位数蓄水池 RNG 升级为无偏 **SplitMix64**。在原 Bench 3 断网 4s（200k/s）对比中，ZeroAgent 相比 `vmagent` 保持 **0 丢失**、**4.1×–4.5× 更低宕机内存**（`19.77–21.61` vs `89.53 MiB`）、**3.0× 更小磁盘缓冲**（`5.85` vs `17.30 MiB`）与 `<1 ms` 净恢复排空。

### 3.2 v0.8.2 ZeroAgent 首次 Zerolang SIMD 解析加速（`41b6e3c` + `a1990e7`）

在 v0.8.1 零分配 `FlatBatch` 基线之上，**ZeroAgent 0.8.2** 首次直接复用 `zm-core` 的 Zerolang SIMD 叶内核（`find_delim4`、`parse_u64_digits` 与 `zm_ascii`），并对短 Token 采用内联标量扫描（`UTF8_SIMD_MIN_BYTES = 64`）彻底消除 FFI 税。OrbStack Linux `aarch64`（`--release --locked`）0-ULP 逐样本等价 A/B 实测：

- **`parse_graphite_lines`**：**1.55×–1.99×**（吞吐跃升至 **`783.1+ MiB/s`**）
- **`parse_influx_lines`**：**1.27×–1.30×**（**`472.3 MiB/s`**）
- **`parse_text_exposition`**（50k 行）：**1.20×**（`9.48 → 7.92 ms`）
- **`parse_opentsdb_telnet`**：**1.10×**；**`decode_rw_v1_proto`**：**1.01×**（零回退）

---

## 四、客观边界（VictoriaMetrics 与 `vmagent` 仍领先的领域）

我们坚持以透明、可复现的实测数据呈现技术选型边界：

### 4.1 TSDB 引擎（VictoriaMetrics v1.159.0 领先项）

- **中低基数静态占盘与查询内存**：在 `medium`（78.6k 序列）上 VM 静态占盘更小（`1.725` vs `1.9204 B/样本`），且在 `medium` 三态及 `highcard-500k` 查询峰值 RSS 上保持领先（至百万序列 `highcard-1.14m` 规模时，ZeroMetrics 的查询速度、写入吞吐、占盘与查询峰值 RSS 全面领先）。
- **单点维护与少数短查询**：`highcard-500k` Flush+Compact VM 略快（`1.70s` vs `1.77s`）；`highcard-1.14m` 冷重启 WaitReady P50 VM 略快（`103.8 ms` vs `133.2 ms`）；全部 252 题基准中 VM 在 5 条 Cold、12 条 NoCache-Warm（其中 11 条为 sub-0.1 ms 极短查询）与 10 条 Cached-Warm 单查询上领先。
- **查询语法糖与生态成熟度**：MetricsQL 提供了大量便捷的非标准扩展函数，以及久经大规模生产考验的第三方工具与社区生态。

### 4.2 采集器（`vmagent v1.159.0` 领先项）

- **4 线程极限 RW v1→v1 吞吐与 Graphite TCP 推转**：经过 v0.8.1 零分配重构与 v0.8.2 SIMD 解析扩展，ZeroAgent 已在拉取抓取 CPU（**低 2.5×–3.4×**）、OTLP/HTTP（**+28%**）、InfluxDB（**+3%**）、OpenTSDB（**+53%**）及绝大多数内存与带宽维度上反超 `vmagent`；`vmagent v1.159.0` 目前仍在 4 线程 RW v1→v1 极限推转峰值吞吐（`39.74M` vs `34.58M s/s`，但 ZeroAgent CPU 低 **1.64×** 且 RSS 更低）与 Graphite TCP 推转吞吐（v0.8.1 A2 实测 `11.24M` vs `5.01M s/s`—v0.8.2 已进一步引入 **1.55×–1.99×** SIMD Graphite 解析加速，且内存低 **3.56×**）上保持领先。
- **云厂商 SD 目录广度**：`vmagent` 内置更多专有云服务发现（如 EC2、GCE、Azure、DigitalOcean、Nomad 等），而 `ZeroAgent 0.8.2` 聚焦最核心的 6 种通用/云原生 SD（Static、File、HTTP、DNS、Kubernetes、Consul）。

---

## 五、安全加固、存储升级兼容与全量工程验证（`v0.8.2`）

### 5.1 永久存储向后兼容保证（`>= v0.7.0`）

依据 [AGENTS.md](../AGENTS.md) 确立的永久工程不变量，从 **v0.7.0** 起每个后续版本都强制满足三项条件：

1. **无损双读**：Reader 同时以 0-ULP IEEE-754 位级精度读取历史 v0.7.0 `MINI`（`0x4D49_4E49`）与新版 `MIN2`（`0x4D49_4E32`）MiniBlock 页、标准列页、LZ4/Zstd 压缩页、`ZMPS0003` 持久化索引、`MANIFEST` v3+、`ZMLAST03` 与 `ZMEX0001` `exemplars.bin`。
2. **后台压实无感升级**：L0→L1 与分层压实自动将历史 `MINI` 分段重写为 `MIN2`，全程零停机、无需手工迁移。
3. **黄金二进制升级测试门禁**：`crates/zm-storage/src/storage/tests/upgrade_compat.rs` 构造真实 v0.7.0 磁盘快照，在 `VerifySegments::Full` 与 `FooterAndIndex` 双模式下验证打开、查询、新写入、后台压实升级与重启后 0 丢失逐位一致。

### 5.2 红队安全与稳定性加固亮点（`65ff07d` / `73cf17b` / `8d6a479` / `2b1fef1`）

- **认证、零绕过 RBAC、Web UI 与热重载（`8d6a479`）**：
  - 封堵 `/api/v1/metadata`、Remote Write v1/v2、OTLP 及所有不可按标签过滤的管理端点上的跨命名空间越权；对 `RangeCache` 与 `ShiftPrefix` 滑动缓存强制注入规范化域隔离 `rbac_scope_hash`，并使用平衡 `O(log N)` OR 树与括号解包消除复杂多角色 AST 绕过与深度溢出。
  - OIDC/JWKS 拉取改为 1 MiB 流式读取 + 3s 连接 / 5s 总超时 + 未知 `kid`/失效 IdP 冷却退避；严格校验 `sub`/`iss`/`aud`/`exp`/`nbf` 与 16 KiB Token 上限。
  - `/api/v1/status/config` 完整脱敏密钥路径、URL 凭据/查询串并按调用租户严格隔离；ZeroMetrics 与 ZeroAgent Web UI 均移除 `'unsafe-inline'`，切换为精确 **SHA-256 CSP** 与 `object-src 'none'`。
  - `ReloadState` 加互斥锁序列化并发 `POST /-/reload` 与 `SIGHUP`，限制载荷不超过 4 MiB 并禁止在线切换 `trusted_gateway_mtls` 防降级。
- **存储解析、Exemplars、有界 Zstd 与对象后端（`73cf17b`、`2b1fef1`）**：
  - `MINI`/`MIN2` 解析器强制校验严格升序唯一 `series_ids`、精确前缀和与 `i128` 时间戳溢出防护；`ZMEX0001` 替换为零 OOM 流式解码器 + `O_NOFOLLOW | O_NONBLOCK` 64 MiB 上限 + 15 分钟未来时间戳防毒化 + 原子 `tempfile` 持久化。
  - Remote Write 接入新增有界流式 Zstd 解压（`window_log_max` + `Read::take(max + 1)`），解压炸弹返回 HTTP `413`、不支持或堆叠编码返回 HTTP `415`，ZeroAgent 遇 HTTP `415` 自动无损降级 `Zstd → Snappy`。
  - 6 云对象存储凭据读取限定 1 MiB 常规文件且全部构造错误脱敏至 `e.kind()`，绝不泄露云密钥。
- **集群自动扩缩容、发现与 Kubernetes Operator（`65ff07d`）**：
  - 引入 RAII `ReshardExecutionGuard` 消除并发扩缩容竞态与取消/崩溃锁泄漏；节点发现探测封堵 CRLF 请求走私、限制 `MAX_PEERS = 4096`、`5s` DNS 超时与 `64 KiB` 响应上限。
  - Go Operator 实施严格 JSON 子集 YAML 转义（`yamlSafeEnum`）封堵 YAML 注入，所有 K8s API/Watch 读取限定 16 MiB 并拦截 DNS-1123 路径穿越，缩容在瞬时 HTTP 500/503/超时或陈旧 `operation_id` 下绝不误缩 `StatefulSet`。

- **v0.8.1 并发稳定性、波次自适应与透传对等加固（`2263390`、`050e27c`、`d698e14`）**：
  - **`Blocks` 单飞防死锁与多核解压扩展（`2263390`、`050e27c`）**：在 `run_uring_waves` 遇到 `WaveItem::Wait` 时绝不预申领 Wave K+1 `LeaderGuard`，并将非 Rayon 调用方的冷页解压隔离至纯 CPU 叶池 `decode_pool()`（`<=1 → 0`，`2..=8 → n`，`>8 → (n/2).clamp(8, 32)`），彻底消除跨波次 AB-BA 与 Rayon 工作窃取死锁。
  - **统一自适应波次内存护卫（`050e27c`）**：将 `eval_fused_morsel_agg` 与 `eval_fused_morsel_topk` 统一接入 `first_wave_probe_chunk` / `adapt_morsel_wave`，在严格内存配额下仍保持 0-ULP 精确结果。
  - **ZeroAgent 透传精确对等与无偏分位数 RNG（`d698e14`）**：透传路径要求达到 `direct_encode_threshold` 避免放大下游小包 RPS，并对 RW v1 自定义桶直方图（`schema == -53`）、未排序/重复标签与超限 Exemplars 自动无缝回退规范编解码；`stream_aggr` 分位数蓄水池升级为 **SplitMix64**。

### 5.3 全量工程验收记录（OrbStack Linux `main` @ `a1990e7` + 0.8.x 回归基线，`--locked`）

| 门禁套件 | 执行范围 | 实测结果 |
| --- | --- | --- |
| **73×2 Zerolang 叶内核与保护页 C 套件** | `bash tests/leaves.sh`（`a1990e7`：**73×2 = 146** 个静态验证/lint/打包叶内核 + **12×2 = 24** 套保护页 C 套件，含 5 套 `leaves_v8_{miniblock,agent,scaled_dod,promql_dense,hist_combine}.c`） | **146/146 叶内核 + 24/24 C 套件 PASS** |
| **静态检查与跨架构编译** | `cargo fmt --all -- --check` + `cargo clippy --locked --workspace --all-targets --features bench,fault-injection,profile-kernels -- -D warnings` + `cargo check --locked --workspace --target x86_64-unknown-linux-gnu`（`a1990e7`） | **ALL PASS（0 警告，`x86_64` 73 叶全量链接）** |
| **Rust 默认与纯 Rust 无内核库测试** | `a1990e7` 全工作区默认库测试（`--features bench`）与 `--no-default-features` 无内核回退库测试；配套 Go + Python 单元测试 | **557/557 默认 & 555/555 无内核 PASS + 3 Go + 27 Python PASS** |
| **黄金存储升级与单飞并发压力测试** | `a1990e7` `upgrade_compat`（`>= v0.7.0` `MINI→MIN2`）+ `blocks_singleflight_rayon_multiwave_stress`（16 线程 Rayon + 外部线程，327 页 × 10 轮冷读，`io_uring` & `posix` 精确 `16× → 1×` 去重） | **`upgrade_compat` 2/2 PASS · 单飞压测 PASS** |
| **跨种子 0-ULP 属性与模糊测试** | `a1990e7` `ZM_PROP_SEED=1..2`（`zm-core prop` **30/30**）+ `ZM_PROP_CASES=2000` 双架构 0-ULP 压测 + 0.8.1 全 5 crate `ZM_PROP_SEED=1..3`（1,479 次运行） | **30/30 + `ZM_PROP_CASES=2000` 0-ULP ALL PASS** |
| **PromQL 3.17.0 兼容性矩阵** | `make compat`：`promqltest` 语料 + 上游合规 + 实时 Prometheus 3.17.0 差分 | **`2,977/2,977` + `660/660`（0 跳过）+ `681/681`（0 失败）** |
| **崩溃故障注入与端到端 API** | `make faults`（`crash.py`）+ `make api`（`e2e`/`columns`/`batch` 173,408 样本与 567 PromQL/`otlp`） | **13/13 崩溃阶段 PASS · 4/4 API 套件 PASS** |
| **对象存储、多租户与集群** | `make object-check`（8/8）+ `make tenancy-check`（7/7）+ `make cluster-check`（25/25 + `windows` 173,420 样本 / 571 分布式查询） | **ALL PASS** |
| **Kubernetes Operator & Helm** | `deploy/operator` `gofmt` + `go vet` + `go test -count=1 -v -race ./...` + `go build`；`helm lint`（`zerometrics` + `zeroagent`） | **36 顶层测试（86 含子测试）`-race` PASS · Helm 0 错误** |
| **5 组 SIMD Release A/B & 13 负载回归** | `a1990e7` 5 组 0-ULP Release A/B（`MIN2` 最高 5.15×、ZeroAgent Graphite 1.99×、Kahan 2.71×）+ 0.8.1 W1–W7 & A1–A6 | **0 回退 · 0 超时 · 0 死锁 · 0 误报 422 · 0 丢失** |
