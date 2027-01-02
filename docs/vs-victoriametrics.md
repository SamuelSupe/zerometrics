简体中文 | [English](en/vs-victoriametrics.md)

# ZeroMetrics 0.8.0 + ZeroAgent 0.8.0 vs VictoriaMetrics v1.159.0 + vmagent v1.159.0 全栈对比

本文基于 **ZeroMetrics 0.8.0 + ZeroAgent 0.8.0**（`main` @ `a95e0e1`）与 **VictoriaMetrics v1.159.0 + vmagent-prod v1.159.0**（及 **Prometheus 3.17.0** Oracle），提供涵盖全栈架构能力矩阵、TSDB 引擎与边缘采集器裸机实测、客观领先边界、安全加固、存储永久升级兼容与全量工程验收的完整技术对比。

- **历史 9 页矢量图表 PDF 基线报告（v0.7.0 `ninedb-bench`）**：[ZeroMetrics 0.7.0 vs VictoriaMetrics v1.159.0 裸机对比报告 (PDF)](zerometrics-v07-vs-victoriametrics-ninedb-bench.pdf)（[English PDF](zerometrics-v07-vs-victoriametrics-ninedb-bench-en.pdf)）
- **Zerolang 原生内核专题报告**：[Zerolang SIMD 内核优化与性能评估 (PDF)](zerolang-optimization-report.pdf)（[English PDF](zerolang-optimization-report-en.pdf)）
- **配套手册**：[ZeroAgent 0.8.0 采集器手册](zeroagent.md) · [升级兼容性手册](upgrade.md) · [工程永久不变量 (`AGENTS.md`)](../AGENTS.md)

---

## 一、全栈架构与能力矩阵（`ZeroMetrics + ZeroAgent 0.8.0` vs `VictoriaMetrics + vmagent v1.159.0`）

### 1.1 时序数据库引擎对比（`ZeroMetrics 0.8.0` vs `VictoriaMetrics v1.159.0`）

| 能力维度 | ZeroMetrics 0.8.0 | VictoriaMetrics v1.159.0 |
| --- | --- | --- |
| **实现语言与运行时** | 纯 **Rust**（0 Go / 0 CGO）+ **61×2** 静态验证 Zerolang 原生 SIMD 叶内核，无 GC 停顿 | Go（带 GC 运行时） |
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

### 1.2 边缘采集代理对比（`ZeroAgent 0.8.0` vs `vmagent v1.159.0`）

| 能力维度 | ZeroAgent 0.8.0 | `vmagent` v1.159.0 |
| --- | --- | --- |
| **二进制与运行时** | 单一 **11.52 MiB**（stripped）纯 Rust 二进制，仅依赖 `zm-core`（零 GC、零 TSDB/PromQL 依赖） | **20.93 MiB**（stripped）Go 二进制（带 GC） |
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

### 2.1 三档规模核心对比（ZeroMetrics 0.8.0 vs VictoriaMetrics v1.159.0）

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

---

## 三、裸机采集器基准测试（`ZeroAgent 0.8.0` vs `vmagent-prod v1.159.0`）

测试在同台 **OrbStack Linux `aarch64`** 宿主机上执行（`main` @ `a95e0e1`），两侧采集器均严格锁定 **4 线程**（`GOMAXPROCS=4` / `TOKIO_WORKER_THREADS=4`）、`queues=8`、`max_block_samples=10000`，Go HTTP 接收端与压测发生器运行于其余 13 核；峰值内存采自 `/proc/<pid>/status` 的 `VmHWM`，CPU 耗时采自 `/proc/<pid>/stat`。

| 测试项 / 指标 | `vmagent-prod v1.159.0`（RW v1 Snappy） | `ZeroAgent 0.8.0`（RW v1 Snappy） | `ZeroAgent 0.8.0`（RW v2 Zstd） | 关键对比结论 |
| --- | ---: | ---: | ---: | --- |
| **Stripped 二进制体积** | 20.93 MiB（21.95 MB） | **11.52 MiB** | **11.52 MiB** | 体积缩小 **-45%** |
| **Bench 1 · 拉取抓取（100 目标 × 500 序列 = 50k @ 1s，15s）** | | | | |
| 持续吞吐（samples/s） | 50,686 s/s | **50,712 s/s** | **50,493 s/s** | 三者均满载达标，0 丢点 |
| 峰值 RSS（`VmHWM`） | 86.68 MiB | **46.35 MiB（-47%）** | **52.96 MiB（-39%）** | ZeroAgent 内存省 **39%–47%** |
| 冷启动 `WaitReady` | 44.3 ms | **13.6 ms（3.26× 更快）** | **26.7 ms（1.66× 更快）** | 启动更轻量迅速 |
| 出站线缆带宽（B/样本） | 17.27 B/s | **5.77 B/s（省 3.0×）** | **0.87 B/s（省 19.7×）** | RW v2 符号表 + Zstd 跨机房带宽锐减 **19.7×** |
| 15s 窗口 CPU 耗时 | **1.10s**（总 1.58s） | 2.23s | 2.28s | `vmagent` 在抓取解析 CPU 上领先约 **2×** |
| **Bench 2 · 推送转发（16 并发 × 2k/req RW v1，10s + drain）** | | | | |
| 排空后吞吐（samples/s） | **10.04M s/s**（总 111.72M，0 丢失） | 5.81M s/s（总 65.91M，0 丢失） | 5.69M s/s（总 63.68M，0 丢失） | `vmagent` 在 4 线程 RW v1 推转吞吐领先 **1.7×**（三者均 0 丢失） |
| 峰值 RSS（`VmHWM`） | 123.93 MiB | **33.25 MiB（省 3.7×）** | **28.00 MiB（省 4.4×）** | ZeroAgent 内存低至 `vmagent` 的 **22.6%** |
| 出站线缆带宽（B/样本） | 19.36 B/s | 19.43 B/s | **7.05 B/s（省 2.75×）** | RW v2 + Zstd 推送带宽省 **2.75×** |
| 总 CPU 耗时 | **27.58s** | 34.25s | 35.74s | `vmagent` 推转 CPU 效率更高 |
| **Bench 3 · 下游宕机 4s 磁盘缓冲与恢复（200k/s）** | | | | |
| 最终送达 / 丢失样本 | 1.398M / **0 丢失** | **1.398M / 0 丢失** | **1.398M / 0 丢失** | 端到端强一致零丢失 |
| 宕机期间峰值 RSS（`VmHWM`） | 89.53 MiB | **21.61 MiB（省 4.1×）** | **19.77 MiB（省 4.5×）** | 边缘断网内存占用低至 **1/4.5** |
| 峰值磁盘缓冲体积 | 17.30 MiB | **16.28 MiB** | **5.85 MiB（省 3.0×）** | Zstd `ZMSPOOL1` 磁盘空间省 **3.0×** |
| 恢复排空耗时（含恢复后 1.00s 持续推送） | 3.13s（净排空 2.13s） | **1.000s（净排空 `<1 ms`，总计快 3.1×）** | **1.000s（净排空 `<1 ms`，总计快 3.1×）** | 重启后即时泄洪排空，无尾部积压 |
| 总 CPU 耗时 | **1.05s** | 1.53s | 1.59s | `vmagent` 宕机场景 CPU 略低 |

> **关键工程演进注记（`a95e0e1`）**：ZeroAgent 0.8.0 在最终性能重构中消除了发送热路径的 `O(N²)` 块字节估算、单目标深拷贝与发送协程锁竞争，使推送吞吐飙升 **+117×**（`49.6k → 5.81M s/s`）、抓取 CPU 降低 **7.3×**、宕机恢复排空提速 **10.6×**（净排空耗时降至 `<1 ms`）。

---

## 四、客观边界（VictoriaMetrics 与 `vmagent` 仍领先的领域）

我们坚持以透明、可复现的实测数据呈现技术选型边界：

### 4.1 TSDB 引擎（VictoriaMetrics v1.159.0 领先项）

- **中低基数静态占盘与查询内存**：在 `medium`（78.6k 序列）上 VM 静态占盘更小（`1.725` vs `1.9204 B/样本`），且在 `medium` 三态及 `highcard-500k` 查询峰值 RSS 上保持领先（至百万序列 `highcard-1.14m` 规模时，ZeroMetrics 的查询速度、写入吞吐、占盘与查询峰值 RSS 全面领先）。
- **单点维护与少数短查询**：`highcard-500k` Flush+Compact VM 略快（`1.70s` vs `1.77s`）；`highcard-1.14m` 冷重启 WaitReady P50 VM 略快（`103.8 ms` vs `133.2 ms`）；全部 252 题基准中 VM 在 5 条 Cold、12 条 NoCache-Warm（其中 11 条为 sub-0.1 ms 极短查询）与 10 条 Cached-Warm 单查询上领先。
- **查询语法糖与生态成熟度**：MetricsQL 提供了大量便捷的非标准扩展函数，以及久经大规模生产考验的第三方工具与社区生态。

### 4.2 采集器（`vmagent v1.159.0` 领先项）

- **拉取抓取 CPU 与 4 线程 RW v1 纯推转峰值吞吐**：在 Bench 1 抓取场景中 `vmagent` CPU 耗时低约 **2×**（`1.10s` vs `2.23–2.28s`）；在 Bench 2 极限 4 线程 RW v1 推转中 `vmagent` 吞吐领先 **1.7×**（`10.04M` vs `5.81M s/s`）且总 CPU 更低（`27.58s` vs `34.25s`）；在 Bench 3 中 `vmagent` 总 CPU 略低（`1.05s` vs `1.53–1.59s`）。
- **云厂商 SD 目录广度**：`vmagent` 内置更多专有云服务发现（如 EC2、GCE、Azure、DigitalOcean、Nomad 等），而 `ZeroAgent 0.8.0` 聚焦最核心的 6 种通用/云原生 SD（Static、File、HTTP、DNS、Kubernetes、Consul）。

---

## 五、安全加固、存储升级兼容与全量工程验证（`v0.8.0`）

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

### 5.3 全量工程验收记录（OrbStack Linux `main` @ `a95e0e1`，`--locked`）

| 门禁套件 | 执行范围 | 实测结果 |
| --- | --- | --- |
| **静态检查与跨架构编译** | `make lint`（`fmt` + `clippy --all-targets --features bench,fault-injection,profile-kernels -D warnings` + `gofmt` + `vet.py`）+ `x86_64-unknown-linux-gnu` 交叉检查 | **ALL PASS（0 警告）** |
| **Rust / Go / Python 单元测试** | `make unit`（含 `zm-agent` **68/68**、`zm-storage` 190、`zm-http` 22、`zm-cluster` 86、`zm-core` 87、`zm-promql` 36、根 crate 3）+ Go `bench` 3/3 + Python 27/27 | **492 Rust PASS + 3 Go + 27 Python PASS** |
| **纯 Rust 无内核回退路径** | `--no-default-features` Clippy + 全工作区 `--lib` 测试 | **490 PASS，0 失败** |
| **确定性种子属性与模糊测试** | `ZM_PROP_SEED=1..3 ZM_PROP_CASES=256`（覆盖 `zm-core`、`zm-storage`、`zm-promql`、`zm-cluster`，含 `MINI`/`MIN2` 与 `ZMEX0001` 畸形输入模糊） | **1,191 次跨种子测试运行（397×3）ALL PASS** |
| **PromQL 3.17.0 兼容性矩阵** | `make compat`：`promqltest` 语料 + 上游合规 + 实时 Prometheus 3.17.0 差分 | **`2,977/2,977` + `660/660`（0 跳过）+ `681/681`（0 失败）** |
| **崩溃故障注入与端到端 API** | `make faults`（`crash.py`）+ `make api`（`e2e`/`columns`/`batch` 173,408 样本与 567 PromQL/`otlp`） | **13/13 崩溃阶段 PASS · 4/4 API 套件 PASS** |
| **对象存储、多租户与集群** | `make object-check`（8/8）+ `make tenancy-check`（7/7）+ `make cluster-check`（18/18 套件 / 28/28 用例，含 `windows` 571 分布式查询） | **ALL PASS** |
| **Kubernetes Operator & Helm** | `deploy/operator` `gofmt` + `go vet` + `go test -count=1 -v -race ./...` + `go build`；`helm lint`（`zerometrics` + `zeroagent`） | **36 顶层测试（86 含子测试）`-race` PASS · Helm 0 错误** |
| **实时 `ZeroAgent → ZeroMetrics` E2E** | 默认 RW v2 + Zstd + Exemplars 端到端推送 + 强杀下游 `3.66s` 后 `ZMSPOOL1` 自动恢复 | **0 丢失 · `0.31s` 自动排空 · SHA-256 CSP 校验通过** |
